/* SWIG interface for the vine_graph executor. The graph module is internal and is not wrapped. */
%module vine_graph_capi

%{
#include "int_sizes.h"
#include "vine_graph.h"
#include "vine_graph_executor.h"
#include "progress_bar.h"
%}

%include "stdint.i"
%include "int_sizes.h"

/* Import existing SWIG interface for type information (do not wrap again) */
%import "../bindings/python3/taskvine.i"

/* The module is built with -threads, which makes every wrapper release the GIL around its call. A thread that releases
 * the GIL must wait for it again afterwards, which takes up to the interpreter's switch interval (5 ms) while another
 * thread runs Python, and the frontend's background thread makes several calls of a few microseconds for every node.
 * So only the calls that can wait release the GIL: vine_graph_executor_wait runs the Manager and polls its links, and
 * vine_graph_executor_stop, which vine_graph_executor_delete calls, cancels tasks and waits for the threads of the vault. Every other call works on memory. It
 * may take the lock of the executor with the GIL held, because the run thread never needs the GIL while it holds that
 * lock. No call calls back into Python. */
%nothread;
%thread vine_graph_executor_wait;
%thread vine_graph_executor_stop;
%thread vine_graph_executor_delete;

/* A task is a tuple of its name, command, profile, flags, outputs, inputs, and adopted files, as in struct
 * vine_graph_task, with None for NULL. An input is a tuple of its members. The task points into the objects of the
 * tuple, which the caller holds until the call returns. */
%{
static int vine_graph_string_of(PyObject *object, const char **string)
{
	*string = object == Py_None ? NULL : PyUnicode_AsUTF8(object);
	return *string || object == Py_None;
}

/* Return an owned array of the strings of a tuple, and how many there are, or NULL with an error set. */
static const char **vine_graph_strings_of(PyObject *tuple, int *count)
{
	if (!PyTuple_Check(tuple) || PyTuple_GET_SIZE(tuple) > INT_MAX) {
		PyErr_SetString(PyExc_TypeError, "a tuple of strings is required");
		return NULL;
	}
	*count = (int)PyTuple_GET_SIZE(tuple);
	const char **strings = calloc(*count + 1, sizeof(*strings));
	if (!strings) {
		PyErr_NoMemory();
		return NULL;
	}
	for (int i = 0; i < *count; i++) {
		if (!vine_graph_string_of(PyTuple_GET_ITEM(tuple, i), &strings[i])) {
			free(strings);
			return NULL;
		}
	}
	return strings;
}

static struct vine_graph_input *vine_graph_inputs_of(PyObject *list, int *count)
{
	if (!PyList_Check(list) || PyList_GET_SIZE(list) > INT_MAX) {
		PyErr_SetString(PyExc_TypeError, "the inputs of a task are a list");
		return NULL;
	}
	*count = (int)PyList_GET_SIZE(list);
	struct vine_graph_input *inputs = calloc(*count + 1, sizeof(*inputs));
	if (!inputs) {
		PyErr_NoMemory();
		return NULL;
	}
	for (int i = 0; i < *count; i++) {
		PyObject *item = PyList_GET_ITEM(list, i);
		unsigned long long node, file;
		Py_ssize_t length = 0;
		if (!PyTuple_Check(item) || !PyArg_ParseTuple(item, "KiKz#z", &node, &inputs[i].output, &file, &inputs[i].data, &length, &inputs[i].task_path)) {
			if (!PyErr_Occurred()) {
				PyErr_SetString(PyExc_TypeError, "an input is a tuple");
			}
			free(inputs);
			return NULL;
		}
		inputs[i].node = node;
		inputs[i].file = file;
		inputs[i].length = (size_t)length;
	}
	return inputs;
}
%}

%typemap(in) const struct vine_graph_task *t (struct vine_graph_task task = {0})
{
	memset(&task, 0, sizeof(task));
	$1 = &task;
	PyObject *name, *command, *profile, *outputs, *inputs, *adopt;
	void *requests = NULL;
	if (!PyTuple_Check($input) || !PyArg_ParseTuple($input, "OOOiOOO", &name, &command, &profile, &task.flags, &outputs, &inputs, &adopt)) {
		SWIG_fail;
	}
	if (!vine_graph_string_of(name, &task.name) || !vine_graph_string_of(command, &task.command)) {
		SWIG_fail;
	}
	if (profile != Py_None) {
		if (!SWIG_IsOK(SWIG_ConvertPtr(profile, &requests, $descriptor(struct vine_graph_profile *), 0)) || !requests) {
			PyErr_SetString(PyExc_TypeError, "a vine_graph_profile is required");
			SWIG_fail;
		}
		task.profile = *(struct vine_graph_profile *)requests;
	}
	task.outputs = vine_graph_strings_of(outputs, &task.output_count);
	task.inputs = task.outputs ? vine_graph_inputs_of(inputs, &task.input_count) : NULL;
	if (!task.inputs) {
		SWIG_fail;
	}
	if (adopt != Py_None) {
		int count;
		task.adopt = vine_graph_strings_of(adopt, &count);
		if (task.adopt && count != task.output_count) {
			PyErr_SetString(PyExc_ValueError, "every output needs an adopted file");
		}
		if (PyErr_Occurred()) {
			SWIG_fail;
		}
	}
}
%typemap(freearg) const struct vine_graph_task *t
{
	free((void *)task$argnum.outputs);
	free((void *)task$argnum.inputs);
	free((void *)task$argnum.adopt);
}

/* vine_graph_executor_get_local_data() returns the bytes of a fetched output that the Manager holds in memory as a
 * Python bytes object, or None when it holds none. The bytes are copied before the call returns. */
%typemap(in, numinputs=0) (const char **data, int64_t *length) (const char *data_value = NULL, int64_t length_value = 0)
{
	$1 = ($1_ltype)&data_value;
	$2 = &length_value;
}
%typemap(argout) (const char **data, int64_t *length)
{
	Py_DECREF($result);
	if (*$1) {
		$result = PyBytes_FromStringAndSize(*$1, (Py_ssize_t)*$2);
	} else {
		Py_INCREF(Py_None);
		$result = Py_None;
	}
}

/* The vault is internal too, except for its counts. */
struct vine_graph_vault_stats {
	int64_t bytes;
	int64_t memory_bytes;
	int64_t reserved;
	int64_t entries;
	int64_t memory_entries;
	int64_t requests;
	int64_t admitted;
	int64_t stored;
	int64_t failed;
	int64_t removed;
};
/* The typemap of a task takes their place. */
%ignore vine_graph_input;
%ignore vine_graph_task;
%include "vine_graph_executor.h"

/* The dttools progress bar, which the frontend draws for a run of a graph in Workers and in local runs alike. */
%include "progress_bar.h"
