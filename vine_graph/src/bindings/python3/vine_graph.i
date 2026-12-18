/* SWIG interface for the vine_graph executor. */
%module vine_graph_capi

%{
#include "vine_graph_executor.h"
%}

%include "stdint.i"
%include "typemaps.i"

/* The module is built with -threads, which makes every wrapper release the GIL around its call. A thread that releases
 * the GIL must wait for it again afterwards, which takes up to the interpreter's switch interval (5 ms) while another
 * thread runs Python. So only the calls that can wait release it. Every other call works on memory. It may take the
 * lock of the executor with the GIL held, because no thread needs the GIL while it holds that lock. */
%nothread;
%thread vine_graph_executor_open;
%thread vine_graph_executor_run;
%thread vine_graph_executor_delete;
%thread vine_graph_executor_next_step;
%thread vine_graph_executor_drain;
%thread vine_graph_executor_submit_files;
%thread vine_graph_executor_read;
%thread vine_graph_executor_get_stats;
%thread vine_graph_data_save;
%thread vine_graph_watch_next;

/* A task is a tuple of its name, command, profile, flags, outputs, inputs, adopted files, error, and perhaps its digest,
 * step, print limit, and number of parts, as in struct vine_graph_task, with None for NULL. An input is a tuple of its node, output, path, data, and task path. The task points into the
 * objects of the tuple, which the caller holds until the call returns. */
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
		unsigned long long node;
		Py_ssize_t length = 0;
		if (!PyTuple_Check(item) || !PyArg_ParseTuple(item, "Kizz#z", &node, &inputs[i].output, &inputs[i].path, &inputs[i].data, &length, &inputs[i].task_path)) {
			if (!PyErr_Occurred()) {
				PyErr_SetString(PyExc_TypeError, "an input is a tuple");
			}
			free(inputs);
			return NULL;
		}
		inputs[i].node = node;
		inputs[i].length = (size_t)length;
	}
	return inputs;
}
%}

%typemap(in) const struct vine_graph_task *t (struct vine_graph_task task = {0})
{
	memset(&task, 0, sizeof(task));
	$1 = &task;
	PyObject *name, *command, *profile, *outputs, *inputs, *adopt, *error;
	void *requests = NULL;
	unsigned long long step = 0;
	if (!PyTuple_Check($input) || !PyArg_ParseTuple($input, "OOOiOOOO|zKni", &name, &command, &profile, &task.flags, &outputs, &inputs, &adopt, &error, &task.digest, &step, &task.print_limit, &task.parts)) {
		SWIG_fail;
	}
	task.step = step;
	if (!vine_graph_string_of(name, &task.name) || !vine_graph_string_of(command, &task.command) || !vine_graph_string_of(error, &task.error)) {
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

%apply const struct vine_graph_task *t { const struct vine_graph_task *library };

/* A submission may look at files, which releases the GIL only when the frontend says that it does. */
%inline %{
static int vine_graph_executor_submit_files(struct vine_graph_executor *e, uint64_t node, const struct vine_graph_task *t)
{
	return vine_graph_executor_submit(e, node, t);
}
%}

/* A read returns a tuple of its vine_graph_wait_t, the bytes or the path of the output or None, whether the owner may
 * execute it, and whether the path is lasting. */
%typemap(in, numinputs=0) struct vine_graph_data *d (struct vine_graph_data data)
{
	memset(&data, 0, sizeof(data));
	$1 = &data;
}
%typemap(argout) struct vine_graph_data *d
{
	PyObject *value = Py_None;
	if ($1->bytes) {
		value = PyBytes_FromStringAndSize($1->bytes, (Py_ssize_t)$1->length);
	} else if ($1->path) {
		value = PyUnicode_DecodeFSDefault($1->path);
	} else {
		Py_INCREF(value);
	}
	int executable = $1->executable, lasting = $1->lasting;
	vine_graph_data_free($1);
	$result = value ? Py_BuildValue("(NNii)", $result, value, executable, lasting) : NULL;
	if (!$result) {
		SWIG_fail;
	}
}
/* What a save takes is a tuple of the bytes, whether the owner may execute them, the path, and whether it is lasting. Its
 * name keeps the typemap of a read away, which matches whatever is const. */
%typemap(in) const struct vine_graph_data *saved (struct vine_graph_data data = {0})
{
	Py_ssize_t length = 0;
	if (!PyTuple_Check($input) || !PyArg_ParseTuple($input, "z#izi", &data.bytes, &length, &data.executable, &data.path, &data.lasting)) {
		SWIG_fail;
	}
	data.length = (size_t)length;
	$1 = &data;
}

/* A command text is made of a tuple of outputs. */
%typemap(in) (const char *const *outputs, int output_count) (const char **names = NULL)
{
	names = vine_graph_strings_of($input, &$2);
	if (!names) {
		SWIG_fail;
	}
	$1 = (char **)names;
}
%typemap(freearg) (const char *const *outputs, int output_count)
{
	free(names$argnum);
}
%newobject vine_graph_command_text;

/* Files are a list of tuples of a path and the given name or None. Their names in the sandbox come back as a list, and a
 * name that cannot be used raises ValueError. */
%typemap(in, numinputs=0) char **text (char *text = NULL)
{
	$1 = &text;
}
%typemap(freearg) char **text
{
	free(text$argnum);
}
%typemap(in) (struct vine_graph_input *inputs, int count)
{
	$2 = PyList_Check($input) ? (int)PyList_GET_SIZE($input) : 0;
	$1 = calloc($2 + 1, sizeof(*$1));
	for (int i = 0; $1 && i < $2; i++) {
		if (!PyArg_ParseTuple(PyList_GET_ITEM($input, i), "sz", &$1[i].path, &$1[i].task_path)) {
			SWIG_fail;
		}
	}
	if (!$1) {
		PyErr_NoMemory();
		SWIG_fail;
	}
}
%typemap(freearg) (struct vine_graph_input *inputs, int count)
{
	free($1);
}
%typemap(argout) (struct vine_graph_input *inputs, int count)
{
	if (result != 0) {
		PyErr_SetString(PyExc_ValueError, text5);
		SWIG_fail;
	}
	Py_XDECREF($result);
	$result = PyList_New(0);
	for (int i = 0; $result && i < $2; i++) {
		PyObject *name = PyUnicode_FromString($1[i].task_path);
		if (!name || PyList_Append($result, name) != 0) {
			Py_CLEAR($result);
		}
		Py_XDECREF(name);
	}
	if (!$result) {
		SWIG_fail;
	}
}
%apply int *OUTPUT { int *ended };
%typemap(in, numinputs=0) uint64_t *node (uint64_t node)
{
	$1 = &node;
}
%typemap(argout) uint64_t *node
{
	%append_output(PyLong_FromUnsignedLongLong(*$1));
}
%immutable vine_graph_failure::name;
%immutable vine_graph_failure::history;
%immutable vine_graph_failure::message;
%immutable vine_graph_failure::data;
/* SWIG copies what these members are set to, and one set of options is made for each run. */
%warnfilter(451) vine_graph_options;
%immutable vine_graph_options::error;
%ignore vine_graph_data;
%ignore vine_graph_data_free;

/* The typemap of a task takes their place. */
%ignore vine_graph_input;
%ignore vine_graph_task;
%include "vine_graph_executor.h"
