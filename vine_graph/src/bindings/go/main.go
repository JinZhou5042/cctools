// Copyright (C) 2026- The University of Notre Dame
// This software is distributed under the GNU General Public License.
// See the file COPYING for details.

package vg

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"runtime"
	"strconv"
)

// The names of files in the directory of a task, which C gives to no input because of how they start, the argument that
// tells the program to run the task, and the command that does, on as many cores as the task requested. The shell stays
// until the program ended, because C learns only from the status of the shell that a signal killed the program.
const (
	programFile   = "vine-graph-program"
	callFile      = "vine-graph-call"
	resultFile    = "vine-graph-result"
	workerFlag    = "vine-graph-task"
	workerCommand = "GOMAXPROCS=$CORES ./" + programFile + " " + workerFlag + "; exit $?"
)

// inputMark stands in the arguments for an input, which the Worker replaces. No string looks like it, because JSON
// escapes the quotes in a string.
const inputMark = `{"vg-input":%d}`

var (
	marks     = regexp.MustCompile(`\{"vg-input":(\d+)\}`)
	functions = map[string]reflect.Value{}
)

// call is what a Worker gets to know of a call.
type call struct {
	Function string
	Args     jsontext.Value
	Inputs   []input
}

// input is a file in the directory of the task.
type input struct {
	Name  string
	Value bool // whether the argument is the value in the file and not its path
}

// retryStatus is VINE_GRAPH_RETRY_STATUS, by which an error of a function uses up a retry.
const retryStatus = 75

// Main names the functions that tasks may call, and comes first in main. On a Worker it runs the task and exits. A
// function may return a value, an error, or both. A panic is a failure that is not tried again.
func Main(list ...any) {
	for _, f := range list {
		name := nameOf(f)
		if _, twice := functions[name]; twice {
			panic("vg.Main got two functions with the name " + name)
		}
		functions[name] = reflect.ValueOf(f)
	}
	if !onWorker() {
		return
	}
	if err := runTask(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(retryStatus)
	}
	os.Exit(0)
}

func onWorker() bool { return len(os.Args) == 2 && os.Args[1] == workerFlag }

func nameOf(f any) string { return runtime.FuncForPC(reflect.ValueOf(f).Pointer()).Name() }

// runTask runs the call that the directory of the task describes.
func runTask() error {
	var c call
	spec, _ := os.ReadFile(callFile)
	if err := json.Unmarshal(spec, &c); err != nil {
		return err
	}
	var args []jsontext.Value
	err := json.Unmarshal(marks.ReplaceAllFunc(c.Args, func(mark []byte) []byte {
		i, _ := strconv.Atoi(string(marks.FindSubmatch(mark)[1]))
		data, _ := json.Marshal(c.Inputs[i].Name)
		if c.Inputs[i].Value {
			data, _ = os.ReadFile(c.Inputs[i].Name)
		}
		return data
	}), &args)
	if err != nil {
		return fmt.Errorf("an argument is no JSON: %w", err)
	}
	f := functions[c.Function]
	if len(args) != f.Type().NumIn() {
		return fmt.Errorf("%s takes %d arguments and got %d", c.Function, f.Type().NumIn(), len(args))
	}
	values := make([]reflect.Value, len(args))
	for i, arg := range args {
		value := reflect.New(f.Type().In(i))
		if err := json.Unmarshal(arg, value.Interface()); err != nil {
			return fmt.Errorf("argument %d of %s: %w", i+1, c.Function, err)
		}
		values[i] = value.Elem()
	}
	var result any
	for _, v := range f.Call(values) {
		switch v := v.Interface().(type) {
		case error:
			return v
		case File:
			return os.Rename(string(v), resultFile)
		case nil:
		default:
			result = v
		}
	}
	data, err := json.Marshal(result)
	if err != nil {
		return err
	}
	return os.WriteFile(resultFile, data, 0666)
}
