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
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"
	"unsafe"
)

// slice is how many milliseconds a wait stays in C before it looks at its context.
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

// input is something that a task reads, an output, a file, or bytes. A function learns Name and Value.
type input struct {
	Name   string // in the directory of the task
	Value  bool   // whether the argument is the value in the file and not its path
	task   *Task
	output int
	path   string
	data   []byte
}

// source is an argument that a task reads from a file.
type source interface{ input() *input }

func (t *Task) input() *input { return &input{Value: true, task: t, path: t.outputs[0]} }
func (o *Output) input() *input {
	return &input{task: o.task, output: o.index, path: o.task.outputs[o.index]}
}
func (f File) input() *input { return &input{path: string(f)} }

// String returns the name as a word of the shell.
func (in *input) String() string { return quote(in.Name) }

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// Call submits a call of a function that was given to Main. The arguments travel as JSON. A Task anywhere in them stands
// for its value, and a File or an Output for the path of a copy of that file.
func (ex *Executor) Call(function any, args ...any) *Task {
	var inputs []*input
	name := nameOf(function)
	mark := func(to *jsontext.Encoder, s source) error {
		inputs = append(inputs, s.input())
		return to.WriteValue(jsontext.Value(fmt.Sprintf(inputMark, len(inputs)-1)))
	}
	values, err := json.Marshal(args, json.WithMarshalers(json.MarshalToFunc(mark)))
	if _, known := functions[name]; !known {
		err = errors.New("the function was not given to vg.Main")
	}
	nameInputs(inputs, nil)
	spec, _ := json.Marshal(call{name, values, inputs})
	program, _ := os.Executable()
	inputs = append(inputs, &input{Name: programFile, path: program}, &input{Name: callFile, data: spec})
	return ex.submit(name, workerCommand, C.VINE_GRAPH_TASK_RUNNER, inputs, []string{resultFile}, err)
}

// Command submits a shell command, formatted as by fmt.Sprintf. A Task, an Output, and a File become the path of a copy
// of that file, an Out becomes its name, and strings are quoted.
func (ex *Executor) Command(format string, args ...any) *Task {
	var inputs []*input
	outputs, words := []string{"stdout"}, slices.Clone(args)
	for i, arg := range args {
		switch a := arg.(type) {
		case source:
			in := a.input()
			inputs, words[i] = append(inputs, in), in
		case Out:
			outputs, words[i] = append(outputs, string(a)), quote(string(a))
		case string:
			words[i] = quote(a)
		}
	}
	nameInputs(inputs, outputs)
	var p runtime.Pinner
	defer p.Unpin()
	command := fmt.Sprintf(format, words...)
	script := C.vine_graph_command_text(text(&p, command), texts(&p, outputs), C.int(len(outputs)), 0)
	defer C.free(unsafe.Pointer(script))
	return ex.submit(command, C.GoString(script), 0, inputs, outputs, nil)
}

// nameInputs chooses a name for each input that is neither that of another nor taken.
func nameInputs(inputs []*input, taken []string) {
	var p runtime.Pinner
	defer p.Unpin()
	files := make([]C.struct_vine_graph_file, len(inputs))
	for i, in := range inputs {
		files[i].path = text(&p, in.path)
	}
	C.vine_graph_name_files(pin(&p, files), C.int(len(files)), texts(&p, taken), C.int(len(taken)))
	for i, in := range inputs {
		in.Name = C.GoString(&files[i].task_path[0])
	}
}

// submit hands a task to C, which fails it when err says that it could not be prepared.
func (ex *Executor) submit(name, command string, flags C.int, inputs []*input, outputs []string, err error) *Task {
	r, s := ex.run, ex.settings
	t := &Task{ex: ex, node: C.vine_graph_executor_new_node(r.e), outputs: outputs}
	t.Output = Output{task: t}
	node := t.node
	runtime.AddCleanup(t, func(r *run) { C.vine_graph_executor_drop(r.e, node) }, r)

	var p runtime.Pinner
	defer p.Unpin()
	reads := make([]C.struct_vine_graph_input, len(inputs))
	for i, in := range inputs {
		reads[i].task_path = text(&p, in.Name)
		switch {
		case in.task != nil:
			reads[i].node, reads[i].output = in.task.node, C.int(in.output)
			if in.task.ex.run != r {
				err = errors.New("it reads a task of another Executor")
			}
		case in.data != nil:
			reads[i].data, reads[i].length = (*C.char)(unsafe.Pointer(pin(&p, in.data))), C.size_t(len(in.data))
		default:
			path, kind := in.path, C.int(C.VINE_GRAPH_FILE_URL)
			if !strings.Contains(path, "://") {
				path, _ = filepath.Abs(path)
				kind = 0
			}
			reads[i].file = C.vine_graph_executor_add_file(r.e, text(&p, path), kind)
		}
	}
	if s.Name != "" {
		name = s.Name
	}
	if s.Keep {
		flags |= C.VINE_GRAPH_TASK_WANTED
	}
	task := C.struct_vine_graph_task{name: text(&p, name), command: text(&p, command), flags: flags,
		output_count: C.int(len(outputs)), outputs: texts(&p, outputs), input_count: C.int(len(reads)), inputs: pin(&p, reads)}
	task.profile = C.struct_vine_graph_profile{cores: C.int(s.Cores), memory: C.int64_t(s.Memory), gpus: C.int(s.GPUs),
		time_limit: C.int64_t((s.TimeLimit + time.Second - 1) / time.Second), retries: C.int(s.Retries),
		retry: C.VINE_GRAPH_RETRY_TIMEOUT | C.VINE_GRAPH_RETRY_RESOURCES | C.VINE_GRAPH_RETRY_COMMAND}
	if err != nil {
		task.error, task.input_count = text(&p, err.Error()), 0
	}
	C.vine_graph_executor_submit(r.e, t.node, &task)
	runtime.KeepAlive(inputs)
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
// ends first, it hands out a nil Task with the reason and ends.
func (ex *Executor) AsCompleted(ctx context.Context, tasks ...*Task) iter.Seq2[*Task, error] {
	return func(yield func(*Task, error) bool) {
		w := C.vine_graph_executor_watch(ex.e, 0)
		defer func() {
			C.vine_graph_watch_delete(w)
			runtime.KeepAlive(ex)
		}()
		waiting := map[C.uint64_t]*Task{}
		for _, t := range tasks {
			waiting[t.node] = t
		}
		for node := range waiting {
			C.vine_graph_watch_add(w, node)
		}
		for len(waiting) > 0 {
			node := C.vine_graph_watch_next(w, slice)
			if node != 0 {
				t := waiting[node]
				delete(waiting, node)
				if !yield(t, t.failure()) {
					return
				}
			} else if err := ex.err(ctx); err != nil {
				yield(nil, err)
				return
			}
		}
	}
}

// failure returns why a task that ended did not complete or its output cannot be read, or nil.
func (t *Task) failure() error {
	defer runtime.KeepAlive(t)
	var f C.struct_vine_graph_failure
	if C.vine_graph_executor_get_failure(t.ex.e, t.node, &f) != 0 {
		return nil
	}
	if f.kind == C.VINE_GRAPH_FAILURE_CANCELLED {
		return fmt.Errorf("task %s was %w", C.GoString(f.name), ErrCancelled)
	}
	return &Error{C.GoString(f.name), strings.TrimSpace(C.GoString(f.message)), int(f.exit_code), int(f.attempts)}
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
	err = o.fetch(ctx, func(d *C.struct_vine_graph_data) (err error) {
		if d.path != nil {
			data, err = os.ReadFile(C.GoString(d.path))
		} else {
			data = C.GoBytes(unsafe.Pointer(d.bytes), C.int(d.length))
		}
		return err
	})
	return data, err
}

// Save waits for an output and puts the file or directory at a local path.
func (o *Output) Save(ctx context.Context, path string) error {
	return o.fetch(ctx, func(d *C.struct_vine_graph_data) error {
		var p runtime.Pinner
		defer p.Unpin()
		if errno := C.vine_graph_data_save(d, text(&p, path)); errno != 0 {
			return &os.PathError{Op: "save", Path: path, Err: syscall.Errno(errno)}
		}
		return nil
	})
}

// fetch waits until an output is at the Manager and uses it.
func (o *Output) fetch(ctx context.Context, use func(*C.struct_vine_graph_data) error) error {
	defer runtime.KeepAlive(o)
	t := o.task
	for {
		var d C.struct_vine_graph_data
		switch C.vine_graph_executor_read(t.ex.e, t.node, C.int(o.index), 1, slice, &d) {
		case C.VINE_GRAPH_READ_DONE:
			defer C.vine_graph_data_free(&d)
			return use(&d)
		case C.VINE_GRAPH_READ_WAITING:
			if err := t.ex.err(ctx); err != nil {
				return err
			}
		case C.VINE_GRAPH_READ_UNSENDABLE:
			return errors.New("the Worker cannot send the output")
		default:
			return cmp.Or(t.failure(), t.ex.err(ctx), ErrClosed)
		}
	}
}
