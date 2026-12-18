// Copyright (C) 2026- The University of Notre Dame
// This software is distributed under the GNU General Public License.
// See the file COPYING for details.

// This program shows every feature of package vg. Start it, and then start Workers with "vine_worker localhost 9123".
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	vg "github.com/cooperative-computing-lab/cctools/vine_graph/src/bindings/go"
)

func load(path vg.File) (numbers []float64, err error) {
	file, err := os.Open(string(path))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	for {
		var x float64
		if n, _ := fmt.Fscan(file, &x); n == 0 {
			return numbers, nil
		}
		numbers = append(numbers, x)
	}
}

func scale(numbers []float64, by float64) []float64 {
	for i := range numbers {
		numbers[i] *= by
	}
	return numbers
}

func sum(parts [][]float64) (total float64) {
	for _, part := range parts {
		for _, x := range part {
			total += x
		}
	}
	return total
}

func divide(a, b int) (int, error) {
	if b == 0 {
		return 0, errors.New("division by zero")
	}
	return a / b, nil
}

func nap(seconds int) int {
	time.Sleep(time.Duration(seconds) * time.Second)
	return seconds
}

func report(total float64, sorted vg.File) (vg.File, error) {
	lines, err := os.ReadFile(string(sorted))
	if err != nil {
		return "", err
	}
	text := fmt.Sprintf("total %g\n%s", total, lines)
	return "report.txt", os.WriteFile("report.txt", []byte(text), 0666)
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	vg.Main(load, scale, sum, divide, nap, report)
	port := flag.Int("port", 9123, "the port for Workers")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	ex, err := vg.Open(vg.Options{Port: *port, Tune: map[string]string{"max-retries": "10"}})
	check(err)
	defer ex.Close()
	fmt.Println("waiting for Workers on port", ex.Port())

	// Functions, with the results of tasks as arguments, also inside a slice.
	check(os.WriteFile("numbers.txt", []byte("3 1 2\n"), 0666))
	numbers := ex.Call(load, vg.File("numbers.txt"))
	var parts []*vg.Task
	for by := range 4 {
		parts = append(parts, ex.Call(scale, numbers, by))
	}
	total := ex.With(vg.Settings{Cores: 2, Memory: 500, Retries: 3}).Call(sum, parts)
	value, err := total.Result[float64](ctx)
	check(err)
	fmt.Println("the sum is", value)

	// Commands. What one prints is its first output, and a number is a value for a function.
	sorted := ex.Command("tr ' ' '\\n' < %s | sort -n > %s && wc -l < %[2]s", vg.File("numbers.txt"), vg.Out("sorted.txt"))
	half, err := ex.Call(divide, sorted, 2).Result[int](ctx)
	check(err)
	fmt.Println("half of the lines is", half)
	check(ex.Call(report, total, sorted.File("sorted.txt")).Save(ctx, "report.txt"))
	greeting, err := ex.Command("echo %s", "it's done").Read(ctx)
	check(err)
	fmt.Print(strings.ToUpper(string(greeting)))

	// Tasks in the order they end.
	for t, err := range ex.AsCompleted(ctx, ex.Call(nap, 2), ex.Call(nap, 0), ex.Call(nap, 1)) {
		check(err)
		seconds, _ := t.Result[int](ctx)
		fmt.Println("slept", seconds)
	}

	// A failure names the task that failed first, also when the error is that of a task that depends on it.
	bad := ex.With(vg.Settings{Name: "bad division", Retries: 1}).Call(divide, 1, 0)
	err = ex.Call(nap, bad).Wait(ctx)
	if failed, ok := errors.AsType[*vg.Error](err); ok {
		fmt.Printf("%q failed after %d attempts\n", failed.Task, failed.Attempts)
	}
	fmt.Println(err)
	fmt.Println(ex.Command("echo oops >&2; exit 3").Wait(ctx))
	fmt.Println(ex.Call(load, vg.File("missing.txt")).Wait(ctx))
	fmt.Println(ex.With(vg.Settings{TimeLimit: time.Second}).Call(nap, 60).Wait(ctx))

	// Cancelling, and a wait that its context ends.
	long := ex.Call(nap, 600)
	short, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	fmt.Println("waiting ended with:", long.Wait(short))
	long.Cancel()
	err = long.Wait(ctx)
	fmt.Println(err, errors.Is(err, vg.ErrCancelled))
	fmt.Printf("%+v\n", ex.Progress())
}
