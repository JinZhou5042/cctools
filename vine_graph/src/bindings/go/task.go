// Copyright (C) 2026- The University of Notre Dame
// This software is distributed under the GNU General Public License.
// See the file COPYING for details.

package vg

// #include <stdlib.h>
// #include "vine_graph_executor.h"
import "C"

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"iter"
	"os"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

// slice is how many milliseconds a read stays in C before it looks at its context.
const slice = 100

// Task is a submitted task, and stands for its first output, which is the value of a function or what a command
// printed. Outputs that the program no longer holds and no task needs are deleted.
type Task struct {
	Output
	ex      *Executor
	node    C.uint64_t
	outputs []string
}

// Output is one file or directory that a task writes.
type Output struct {
	task  *Task
	index int
}

// File is the path of a local file or a URL. As an argument it brings the file to the task, which gets the path of its
// copy. A function that returns a File hands over the file or directory at that path as its output.
type File string

// Out is an argument of a command and names a file that the command writes besides its standard output.
type Out string

// source is an argument that a task reads from a file.
type source interface {
	// input says what the file is. The path gives it a name.
	input() (from *Output, path string)
}

func (t *Task) input() (*Output, string)   { return &t.Output, t.outputs[0] }
func (o *Output) input() (*Output, string) { return o, o.task.outputs[o.index] }
func (f File) input() (*Output, string)    { return nil, string(f) }

// inputs is what a task reads, as C takes it. What it points to is pinned until the submission.
type inputs struct {
	runtime.Pinner
	list  []C.struct_vine_graph_input
	from  []*Output
	names *C.char
}

func (in *inputs) add(s source) {
	from, path := s.input()
	read := C.struct_vine_graph_input{path: text(&in.Pinner, path)}
	if from != nil {
		read.node, read.output = from.task.node, C.int(from.index)
	}
	in.list, in.from = append(in.list, read), append(in.from, from)
}

// name chooses the names of the files, which are neither those of the outputs nor equal.
func (in *inputs) name(outputs []string) {
	C.vine_graph_name_files(pin(&in.Pinner, in.list), C.int(len(in.list)), texts(&in.Pinner, outputs), C.int(len(outputs)), &in.names)
}

func (in *inputs) nameOf(i int) string { return C.GoString(in.list[i].task_path) }

func (in *inputs) free() {
	C.free(unsafe.Pointer(in.names))
	in.Unpin()
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// Call submits a call of a function that was given to Main. The arguments travel as JSON. A Task anywhere in them stands
// for its value, and a File or an Output for the path of a copy of that file.
func (ex *Executor) Call(function any, args ...any) *Task {
	var in inputs
	defer in.free()
	c := call{Function: nameOf(function)}
	mark := func(to *jsontext.Encoder, s source) error {
		in.add(s)
		_, isTask := s.(*Task)
		c.Inputs = append(c.Inputs, input{Value: isTask})
		return to.WriteValue(jsontext.Value(fmt.Sprintf(inputMark, len(in.list)-1)))
	}
	var err error
	c.Args, err = json.Marshal(args, json.WithMarshalers(json.MarshalToFunc(mark)))
	if _, known := functions[c.Function]; !known {
		err = errors.New("the function was not given to vg.Main")
	}
	in.name(nil)
	for i := range c.Inputs {
		c.Inputs[i].Name = in.nameOf(i)
	}
	spec, _ := json.Marshal(c)
	program, _ := os.Executable()
	in.list = append(in.list,
		C.struct_vine_graph_input{path: text(&in.Pinner, program), task_path: text(&in.Pinner, programFile)},
		C.struct_vine_graph_input{data: text(&in.Pinner, string(spec)), length: C.size_t(len(spec)), task_path: text(&in.Pinner, callFile)})
	return ex.submit(c.Function, workerCommand, string(spec), C.VINE_GRAPH_TASK_RUNNER, &in, []string{resultFile}, err)
}

// Command submits a shell command, formatted as by fmt.Sprintf. A Task, an Output, and a File become the path of a copy
// of that file, an Out becomes its name, and strings are quoted.
func (ex *Executor) Command(format string, args ...any) *Task {
	var in inputs
	defer in.free()
	outputs, words := []string{"stdout"}, slices.Clone(args)
	for i, arg := range args {
		switch a := arg.(type) {
		case source:
			in.add(a)
		case Out:
			outputs, words[i] = append(outputs, string(a)), quote(string(a))
		case string:
			words[i] = quote(a)
		}
	}
	in.name(outputs)
	read := 0
	for i, arg := range args {
		if _, ok := arg.(source); ok {
			words[i] = quote(in.nameOf(read))
			read++
		}
	}
	command := fmt.Sprintf(format, words...)
	return ex.submit(command, command, "", 0, &in, outputs, nil)
}

// submit hands a task to C, which fails it when err says that it could not be prepared. The command and what it calls say
// what the task is, and C adds the files, with the program among them.
func (ex *Executor) submit(name, command, calls string, flags C.int, in *inputs, outputs []string, err error) *Task {
	r, s := ex.run, ex.settings
	t := &Task{ex: ex, node: C.vine_graph_executor_new_node(r.e), outputs: outputs}
	t.Output = Output{task: t}
	node := t.node
	runtime.AddCleanup(t, func(r *run) { C.vine_graph_executor_drop(r.e, node) }, r)

	p := &in.Pinner
	for _, from := range in.from {
		if from != nil && from.task.ex.run != r {
			err = errors.New("it reads a task of another Executor")
		}
	}
	if s.Name != "" {
		name = s.Name
	}
	if s.Keep {
		flags |= C.VINE_GRAPH_TASK_WANTED
	}
	task := C.struct_vine_graph_task{name: text(p, name), command: text(p, command), flags: flags,
		output_count: C.int(len(outputs)), outputs: texts(p, outputs), input_count: C.int(len(in.list)), inputs: pin(p, in.list)}
	task.profile = C.struct_vine_graph_profile{cores: C.int(s.Cores), memory: C.int64_t(s.Memory), gpus: C.int(s.GPUs),
		time_limit: C.int64_t((s.TimeLimit + time.Second - 1) / time.Second), retries: C.int(s.Retries)}
	if s.Cache {
		task.flags |= C.VINE_GRAPH_TASK_CACHE
		task.digest = text(p, command+"\n"+calls)
	}
	if err != nil {
		task.error, task.input_count = text(p, err.Error()), 0
	}
	C.vine_graph_executor_submit(r.e, t.node, &task)
	runtime.KeepAlive(in)
	return t
}

// texts returns strings for C, which may keep them until p is unpinned.
func texts(p *runtime.Pinner, list []string) **C.char {
	all := make([]*C.char, len(list))
	for i, s := range list {
		all[i] = text(p, s)
	}
	return pin(p, all)
}

// File returns the output of a command that an Out named, or nil.
func (t *Task) File(name Out) *Output {
	if i := slices.Index(t.outputs, string(name)); i >= 0 {
		return &Output{t, i}
	}
	return nil
}

// Cancel stops a task and every task that depends on it. It returns whether the task had not ended before.
func (t *Task) Cancel() bool {
	defer runtime.KeepAlive(t)
	return C.vine_graph_executor_cancel(t.ex.e, t.node) == 1
}

// Wait waits for the end of a task and returns why it failed, if it did.
func (t *Task) Wait(ctx context.Context) error {
	for _, err := range t.ex.AsCompleted(ctx, t) {
		return err
	}
	return nil
}

// AsCompleted hands out the tasks in the order they end, each with why it failed, if it did. When the context or the run
// ends first, it hands out a nil Task with the reason and ends. No thread waits meanwhile.
func (ex *Executor) AsCompleted(ctx context.Context, tasks ...*Task) iter.Seq2[*Task, error] {
	return func(yield func(*Task, error) bool) {
		w := C.vine_graph_executor_watch(ex.e, 0)
		defer func() {
			C.vine_graph_watch_delete(w)
			runtime.KeepAlive(ex)
		}()
		fd, err := syscall.Dup(int(C.vine_graph_watch_get_fd(w)))
		if err != nil {
			yield(nil, err)
			return
		}
		ready := os.NewFile(uintptr(fd), "watch")
		defer ready.Close()
		defer context.AfterFunc(ctx, func() { ready.SetReadDeadline(time.Unix(1, 0)) })()
		signal, _ := ready.SyscallConn()
		waiting := map[C.uint64_t]*Task{}
		for _, t := range tasks {
			waiting[t.node] = t
		}
		for node := range waiting {
			C.vine_graph_watch_add(w, node)
		}
		for len(waiting) > 0 {
			var node C.uint64_t
			var how C.vine_graph_wait_t
			signal.Read(func(uintptr) bool {
				how = C.vine_graph_watch_next(w, 0, &node)
				return how != C.VINE_GRAPH_WAIT_TIMEOUT
			})
			if how != C.VINE_GRAPH_WAIT_DONE {
				yield(nil, ex.err(ctx, how))
				return
			}
			t := waiting[node]
			delete(waiting, node)
			var failed error
			if C.vine_graph_executor_get_state(ex.e, node) != C.VINE_GRAPH_STATE_COMPLETED {
				failed = t.failure()
			}
			if !yield(t, failed) {
				return
			}
		}
	}
}

// failure returns why a task did not complete, or why an output of a completed one cannot be read, or nil.
func (t *Task) failure() error {
	defer runtime.KeepAlive(t)
	var f C.struct_vine_graph_failure
	if C.vine_graph_executor_get_failure(t.ex.e, t.node, &f) != 0 {
		return nil
	}
	if f.kind == C.VINE_GRAPH_FAILURE_CANCELLED {
		return fmt.Errorf("task %s was %w", C.GoString(f.name), ErrCancelled)
	}
	return &Error{C.GoString(f.name), C.GoString(f.message), int(f.exit_code), int(f.attempts)}
}

// Result waits for a task and returns the value of its function. The output of a command is a value when it is JSON, as
// a number is.
func (t *Task) Result[T any](ctx context.Context) (value T, err error) {
	data, err := t.Read(ctx)
	if err == nil {
		err = json.Unmarshal(data, &value)
	}
	return value, err
}

// Read waits for an output and returns its bytes.
func (o *Output) Read(ctx context.Context) (data []byte, err error) {
	err = o.fetch(ctx, C.VINE_GRAPH_READ_BYTES, func(d *C.struct_vine_graph_data) error {
		if d.bytes == nil {
			return &os.PathError{Op: "read", Path: C.GoString(d.path), Err: syscall.EISDIR}
		}
		data = []byte(unsafe.String((*byte)(unsafe.Pointer(d.bytes)), d.length))
		return nil
	})
	return data, err
}

// Save waits for an output and puts the file or directory at a local path.
func (o *Output) Save(ctx context.Context, path string) error {
	return o.fetch(ctx, 0, func(d *C.struct_vine_graph_data) error {
		var p runtime.Pinner
		defer p.Unpin()
		if errno := C.vine_graph_data_save(d, text(&p, path)); errno != 0 {
			return &os.PathError{Op: "save", Path: path, Err: syscall.Errno(errno)}
		}
		return nil
	})
}

// fetch waits until an output is at the Manager and uses it.
func (o *Output) fetch(ctx context.Context, flags C.int, use func(*C.struct_vine_graph_data) error) error {
	defer runtime.KeepAlive(o)
	t := o.task
	for timeout := C.int(0); ; timeout = slice {
		var d C.struct_vine_graph_data
		switch C.vine_graph_executor_read(t.ex.e, t.node, C.int(o.index), C.VINE_GRAPH_READ_KEEP|flags, timeout, &d) {
		case C.VINE_GRAPH_WAIT_DONE:
			defer C.vine_graph_data_free(&d)
			return use(&d)
		case C.VINE_GRAPH_WAIT_FAILED:
			return t.failure()
		}
		// The read goes on in C while this waits for the task without a thread.
		if err := cmp.Or(t.Wait(ctx), ctx.Err()); err != nil {
			return err
		}
	}
}
