// Copyright (C) 2026- The University of Notre Dame
// This software is distributed under the GNU General Public License.
// See the file COPYING for details.

// Package vg runs graphs of tasks on the Workers of TaskVine. A task is a call of a Go function or a shell command, and
// an argument may be another task, which makes the one wait for the other. The program itself travels to the Workers
// and runs the functions there, so nothing is installed on them.
//
//	func main() {
//		vg.Main(load, fit)
//		ex, err := vg.Open(vg.Options{Port: 9123})
//		...
//		defer ex.Close()
//		data := ex.Call(load, vg.File("data.txt"))
//		best := ex.With(vg.Settings{Cores: 2, Retries: 3}).Call(fit, data, 2.0)
//		v, err := best.Result[float64](ctx)
//	}
package vg

/*
#cgo CFLAGS: -I${SRCDIR}/../../core
#cgo LDFLAGS: ${SRCDIR}/../../core/libvine_graph.a ${SRCDIR}/../../../../taskvine/src/manager/libtaskvine.a
#cgo LDFLAGS: ${SRCDIR}/../../../../dttools/src/libdttools.a -lssl -lcrypto -lz -lresolv -ldl -lm
#include "vine_graph_executor.h"
*/
import "C"

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"syscall"
	"time"
	"unsafe"
)

// ErrClosed says that the Executor was closed.
var ErrClosed = errors.New("the executor is closed")

// ErrCancelled is wrapped by the error of a task that was cancelled, or that needs one that was.
var ErrCancelled = errors.New("cancelled")

// Error says why a task failed.
type Error struct {
	Task     string // the task that failed first, the one that was asked about or one that it depends on
	Message  string // what went wrong, with all that the task printed
	ExitCode int    // the exit status of its command, or -1
	Attempts int    // how often it ran and failed
}

func (e *Error) Error() string { return fmt.Sprintf("task %s failed: %s", e.Task, e.Message) }

// Options say how to open an Executor.
type Options struct {
	Port, LastPort int               // the range of ports to use, where a zero Port is any and a zero LastPort is Port
	Name           string            // the name in the catalog of TaskVine, if any
	SSL            bool              // whether to talk to Workers over SSL
	Store          string            // a directory that keeps the outputs of tasks with Settings.Cache for every program
	Tune           map[string]string // settings of the graph and of TaskVine, such as "max-retries"
}

// Settings say what a task requests. Zero is one core and no limit.
type Settings struct {
	Name        string // for messages, instead of the function or command
	Cores, GPUs int
	Memory      int           // in MB
	TimeLimit   time.Duration // in whole seconds
	Retries     int           // new attempts after an error, a limit that was passed, or a lost Worker
	Keep        bool          // keep the outputs while the program holds the Task, also after other tasks read them
	Cache       bool          // take the outputs from Options.Store, or keep them there, if all that it reads is cached too
}

// Progress counts the tasks by how far they are.
type Progress struct{ Total, Running, Completed, Failed, Cancelled int }

// run is what the Executors of one Open and their Tasks share. C frees it once the program holds none of them.
type run struct {
	e     *C.struct_vine_graph_executor
	ended chan struct{}
}

// Executor submits tasks. Every method may be called from any goroutine.
type Executor struct {
	*run
	settings Settings
}

// Open starts an Executor, to which Workers connect at its Port.
func Open(o Options) (*Executor, error) {
	if onWorker() {
		return nil, errors.New("call vg.Main before vg.Open")
	}
	var p runtime.Pinner
	defer p.Unpin()
	options := C.struct_vine_graph_options{low_port: C.int(o.Port), high_port: C.int(max(o.Port, o.LastPort)), name: text(&p, o.Name)}
	if o.SSL {
		options.ssl = 1
	}
	r := &run{C.vine_graph_executor_open(&options), make(chan struct{})}
	if r.e == nil {
		return nil, errors.New(C.GoString(&options.error[0]))
	}
	runtime.AddCleanup(r, func(e *C.struct_vine_graph_executor) { C.vine_graph_executor_delete(e) }, r.e)
	go func() {
		C.vine_graph_executor_run(r.e)
		close(r.ended)
	}()
	ex := &Executor{run: r}
	if o.Store != "" {
		if why := C.vine_graph_executor_set_store(r.e, text(&p, o.Store)); why != 0 {
			ex.Close()
			return nil, fmt.Errorf("store %s: %w", o.Store, syscall.Errno(why))
		}
	}
	for name, value := range o.Tune {
		if why := C.vine_graph_executor_tune(r.e, text(&p, name), text(&p, value)); why != nil {
			ex.Close()
			return nil, fmt.Errorf("setting %s: %s", name, C.GoString(why))
		}
	}
	return ex, nil
}

// Close cancels what still runs, ends the run, and waits for its end.
func (ex *Executor) Close() {
	C.vine_graph_executor_stop(ex.e)
	<-ex.ended
}

// Port returns the port to which Workers connect.
func (ex *Executor) Port() int {
	defer runtime.KeepAlive(ex)
	return int(C.vine_graph_executor_get_port(ex.e))
}

// Progress returns how far the tasks are.
func (ex *Executor) Progress() Progress {
	defer runtime.KeepAlive(ex)
	p := C.vine_graph_executor_get_progress(ex.e)
	return Progress{int(p.total), int(p.running), int(p.completed), int(p.failed), int(p.cancelled)}
}

// With returns an Executor of the same run that submits tasks with these settings.
func (ex *Executor) With(s Settings) *Executor { return &Executor{ex.run, s} }

// err returns why a wait that ended so cannot go on, or nil.
func (r *run) err(ctx context.Context, how C.vine_graph_wait_t) error {
	if how != C.VINE_GRAPH_WAIT_STOPPED {
		return ctx.Err()
	}
	if why := C.vine_graph_executor_get_error(r.e); why != nil {
		return errors.New(C.GoString(why))
	}
	return ErrClosed
}

// pin returns the address of a slice for C, which may keep it until p is unpinned.
func pin[T any](p *runtime.Pinner, s []T) *T {
	if len(s) == 0 {
		return nil
	}
	p.Pin(&s[0])
	return &s[0]
}

// text returns a string for C, which may keep it until p is unpinned.
func text(p *runtime.Pinner, s string) *C.char {
	return (*C.char)(unsafe.Pointer(pin(p, append([]byte(s), 0))))
}
