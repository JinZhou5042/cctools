# Copyright (C) 2025- The University of Notre Dame
# This software is distributed under the GNU General Public License.
# See the file COPYING for details.

"""Tasks and the data they pass to each other. A task is made by vg.Function, vg.Command, or vg.Expand, and the tasks
among its arguments are the tasks it reads: the graph is this structure of references, and no object holds it. A task
is a description until an Executor (executor.py) takes it (Executor.submit() or Executor.run()), and from then on it is
live."""

import dataclasses
import functools
import io
import itertools
import math
import operator
import os
import pickle
import re
import string
import threading
import types
import typing
import warnings

import cloudpickle


class _Symbol:
    """Base of the objects that stand for data a task reads: task results, selections from them, files, and shared
    objects. The arguments of a task may hold symbols anywhere that pickle reaches."""

    __slots__ = ()

    def _wire(self):
        """Return the tuple that stands for this symbol where its task runs, which starts with the kind of the data:
        ("result", key of the task, selection steps), ("each", the tuples of its results), ("output", key of the task,
        path), ("input", path, name), ("url", URL, name), or ("shared", name)."""
        raise NotImplementedError


class _Named(_Symbol):
    """A symbol that is equal to another one that names the same data."""

    __slots__ = ()

    def __eq__(self, other):
        return isinstance(other, _Named) and other._wire() == self._wire()

    def __hash__(self):
        return hash(self._wire())


# The lock that a local runner holds while a task changes the working directory of the process, which the executor
# module installs where a thread cannot have a working directory of its own, so that a relative path given in another
# thread meanwhile resolves against the caller's directory.
_working_directory_lock = None


def _absolute(path):
    """Return the absolute path of a path, resolved while no local task changed the working directory."""
    lock = _working_directory_lock
    if lock is None:
        return os.path.abspath(path)
    with lock:
        return os.path.abspath(path)


# Names that the runtime owns in a task sandbox: the library protocol (infile, outfile), the Worker (.taskvine.*), the
# resource monitor (cctools-monitor*), and vine_graph itself (vine-graph-*). An input never takes one of them.
RESERVED_NAMES = frozenset({"infile", "outfile", ".", ".."})
RESERVED_PREFIXES = (".taskvine.", "vine-graph-", "cctools-monitor")


def reserved_name(name):
    """Return whether a name in a task sandbox belongs to the runtime."""
    return name in RESERVED_NAMES or name.startswith(RESERVED_PREFIXES)


class _Input(_Named):
    """Base of the inputs that a task reads under a name of its own in its sandbox, File and URL."""

    __slots__ = ()

    def __repr__(self):
        _, location, name = self._wire()
        return f"{type(self).__name__}({location!r})" if name is None else \
            f"{type(self).__name__}({location!r}, name={name!r})"


class File(_Input):
    """A file or directory on the local filesystem that tasks read. A task receives the path of its copy in the task
    sandbox, named like the file when no other input of the task has that name, or name when given, as for a tool that
    reads a fixed name such as File("run7.yaml", name="config.yaml"). A File may be a directory, which the task receives
    with its tree. Never write to an input: a task gets a link to the copy that other tasks on its Worker share, or to
    the file itself in a local Executor."""

    __slots__ = ("path", "name")

    def __init__(self, path, name=None):
        path = os.fspath(path)
        if not isinstance(path, str):
            raise TypeError("a File path must be a string or path-like object")
        if "\0" in path:
            raise ValueError("a File path contains a null byte")
        if _SCHEME.match(path):
            raise ValueError(f"{path!r} is a URL; use vg.URL(...) for a remote input")
        self.path = _absolute(path)
        self.name = _input_name(name, "File")

    def _wire(self):
        return ("input", self.path, self.name)


# The start of a URL: a scheme followed by ://.
_SCHEME = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://")
# The schemes of remote inputs that Workers fetch: with curl, and with xrdcp for XRootD.
URL_SCHEMES = ("http", "https", "ftp", "file", "root")


def _input_name(name, what):
    """Return the name that an input is given in a task sandbox, checked, or None."""
    if name is None:
        return None
    name = os.fspath(name)
    if not isinstance(name, str):
        raise TypeError(f"a {what} name must be a string or path-like object")
    if "/" in name or _sandbox_name(name) != name:
        raise ValueError(f"a {what} name is one file name without a directory, not {name!r}")
    if reserved_name(name):
        raise ValueError(f"the name {name!r} is reserved for the runtime in a task sandbox; choose another")
    return name


class URL(_Input):
    """A remote file that tasks read, which each Worker fetches once from its origin: an http, https, ftp, or file URL,
    fetched with curl, or a root:// URL of XRootD, fetched with xrdcp and the X509 proxy that X509_USER_PROXY names. A
    task receives the path of its copy, named like the last part of the URL path when no other input of the task has
    that name, or name when given. A task whose URL keeps failing to be fetched fails with reason "input" and the error
    of its origin. A local Executor downloads it once. Never write to an input."""

    __slots__ = ("url", "name")

    def __init__(self, url, name=None):
        if not isinstance(url, str):
            raise TypeError("a URL is a string")
        if "\0" in url or any(c.isspace() for c in url):
            raise ValueError("a URL holds no spaces or null bytes")
        match = _SCHEME.match(url)
        scheme = match.group(0)[:-3].lower() if match else None
        if scheme not in URL_SCHEMES:
            raise ValueError(f"a URL starts with one of {', '.join(s + '://' for s in URL_SCHEMES)}, not {url!r}")
        self.url = url
        self.name = _input_name(name, "URL")

    def _wire(self):
        return ("url", self.url, self.name)


class Shared(_Named):
    """An object that the library on each Worker loads once, named by the shared argument of the Executor. A task that
    takes vg.Shared(name) as an argument receives that object. Every task gets its own copy, so changes a task makes
    to it stay within that task."""

    __slots__ = ("name",)

    def __init__(self, name):
        if not isinstance(name, str) or not name:
            raise TypeError("a shared object is named by a non-empty string")
        self.name = name

    def _wire(self):
        return ("shared", self.name)

    def __repr__(self):
        return f"Shared({self.name!r})"


@dataclasses.dataclass(frozen=True)
class _Attribute:
    """A selection step that reads an attribute, as opposed to an item."""

    name: str


class _NoSuchItem(LookupError):
    """An item selection, task[key], from a result that has no such item: the result has no items at all, and no
    attribute of that name either, which an item selects from an object without items. The task that reads the
    selection raises it, and the Executor names the two tasks in the message of its TaskError. task is the key of the
    task whose result was selected from, step the text of the key, kind the type of the value, and error
    the class of what the value raised for the key, such as KeyError, or None for a value without items."""

    def __init__(self, step, kind, error=None):
        super().__init__(step, kind, error)
        self.task = None
        self.step = step
        self.kind = kind
        self.error = error

    def __str__(self):
        return f"[{self.step}] selects from {_a(self.kind)}, which has no such item"


def _a(noun):
    """Return a noun with its indefinite article."""
    return f"{'an' if noun[:1].lower() in 'aeiou' else 'a'} {noun}"


class _Selectable(_Symbol):
    """A symbol for a task result, from which items and attributes can be selected."""

    __slots__ = ()

    # A result is not iterated here: without this, iter() would select task[0], task[1], and so on without end.
    __iter__ = None

    def __getitem__(self, item):
        """Stand for result[item]. Each [] adds one step, so task["a"]["b"] differs from task[("a", "b")]."""
        return self._then(item)

    def attr(self, name):
        """Stand for an attribute of the result."""
        if not isinstance(name, str):
            raise TypeError("an attribute name must be a string")
        return self._then(_Attribute(name))

    def _then(self, step):
        return _Selection(self, (step,))


class _Selection(_Selectable):
    """An item or attribute selected from a task result."""

    __slots__ = ("source", "steps")

    def __init__(self, source, steps):
        self.source = source
        self.steps = tuple(steps)

    def _then(self, step):
        return _Selection(self.source, self.steps + (step,))

    def _wire(self):
        return ("result", self.source.key, self.steps)

    def __repr__(self):
        return f"{self.source!r}{''.join(f'.attr({s.name!r})' if isinstance(s, _Attribute) else f'[{s!r}]' for s in self.steps)}"


class Each(_Symbol):
    """The results of several tasks, read one at a time: vg.Function(merge, vg.Each(*parts)). The task reads each of
    the tasks, or selections from them, as if they were given directly, and its function receives an iterable that
    yields their results in the given order. Each result is loaded only when the iteration reaches it, and the
    iterable keeps none of them, so a function that merges them one by one holds one result at a time besides what it
    keeps. The iterable has len() and may be iterated again, which loads the results again. Only a Function takes it."""

    __slots__ = ("tasks",)

    def __init__(self, *tasks):
        for task in tasks:
            if not isinstance(task, Task) and not (type(task) is _Selection and isinstance(task.source, Task)):
                raise TypeError(f"vg.Each takes tasks and selections from them, not {task!r}")
        self.tasks = tasks

    def _wire(self):
        return ("each", tuple(task._wire() for task in self.tasks))

    def __repr__(self):
        return f"vg.Each({', '.join(repr(task) for task in self.tasks)})"


# Types of arguments that hold no symbol.
_LEAF_TYPES = frozenset((str, bytes, bytearray, memoryview, int, float, bool, complex, type(None)))
# The keyword arguments, and the files read, of every task that has none.
_EMPTY = {}
# Types of selection steps that selection_key() tells apart by type and value.
_KEY_TYPES = (str, bytes, int, bool, type(None))


def selection_key(steps):
    """Return a hashable key of a chain of selection steps, equal only for chains that select alike, or None for a
    chain with a step of another type. Keys include each step's type, so task[1], task[True], and task["1"] differ."""
    keys = []
    for step in steps:
        kind = type(step)
        if kind is _Attribute:
            keys.append(step)
        elif kind in _KEY_TYPES:
            keys.append((kind, step))
        elif kind is tuple or kind is slice:
            parts = selection_key((step.start, step.stop, step.step) if kind is slice else step)
            if parts is None:
                return None
            keys.append((kind, parts))
        else:
            return None
    return tuple(keys)


def _symbol(wire):
    """Stands in a packed argument for what reads a symbol. _Packed.load() puts its own function in its place."""
    raise NotImplementedError


class _Packer(cloudpickle.Pickler):
    """Serializes arguments with found(symbol), a tuple, in place of every symbol inside, so pickle does the search.
    With share, the data of arrays is not copied but referred to by buffers."""

    def __init__(self, found, share=True):
        self.found = found
        self.holds_symbols = False
        self.pieces = []
        self.buffers = []
        super().__init__(types.SimpleNamespace(write=self.pieces.append), protocol=pickle.HIGHEST_PROTOCOL,
                         buffer_callback=self.buffers.append if share else None)

    def reducer_override(self, value):
        if isinstance(value, _Symbol):
            self.holds_symbols = True
            return _symbol, (self.found(value),)
        return super().reducer_override(value)

    def packed(self):
        """Return what was dumped."""
        return _Packed(b"".join(self.pieces), self.buffers)


class _Loader(pickle.Unpickler):
    """Loads a _Packed with read(tuple) in place of each symbol."""

    def __init__(self, packed, read):
        super().__init__(io.BytesIO(packed.data), buffers=packed.buffers)
        self._read = read

    def find_class(self, module, name):
        return self._read if name == "_symbol" and module == __name__ else super().find_class(module, name)


class _Packed:
    """An argument that holds symbols, serialized when its task was made."""

    __slots__ = ("data", "buffers")

    def __init__(self, data, buffers):
        self.data = data
        self.buffers = buffers

    def load(self, read):
        """Return a copy of the argument with read(tuple) in place of each symbol."""
        return _Loader(self, read).load()


def _pack(value, found, small=None):
    """Return an argument as a _Packed with found(symbol) in place of every symbol inside, or the argument itself when
    it holds none, and then add its id to small if it is."""
    packer = _Packer(found)
    try:
        packer.dump(value)
    except Exception:
        if packer.holds_symbols:
            raise
        # The submission of the task says why it cannot be serialized, and the builder of an Expand takes it as it is.
        return value
    if packer.holds_symbols:
        return packer.packed()
    if small is not None and sum(memoryview(piece).nbytes for piece in packer.pieces) <= _SMALL:
        small.add(id(value))
    return value


def _resolve(task, read):
    """Return the positional and the keyword arguments of a task with read(tuple) in place of each symbol. An object
    passed as several arguments stays one object."""
    loaded = {}  # id of a packed argument -> what it holds

    def resolve(value):
        if isinstance(value, _Symbol):
            return read(value._wire())
        if type(value) is not _Packed:
            return value
        if id(value) not in loaded:
            loaded[id(value)] = value.load(read)
        return loaded[id(value)]

    return tuple(map(resolve, task._args)), {name: resolve(value) for name, value in task._kwargs.items()}


def _references(task):
    """Return {key: Task} of the tasks a task reads, by the keys that stand for them in its arguments."""
    return {parent.key: parent for parent in task._parents}


# Task states, the values of vine_graph_state_t. C holds the state of a live task.
_NEW = 0  # not submitted
_RUNNING = 1  # live and not finished
_COMPLETED = 2
_FAILED = 3
_CANCELLED = 4

# The value of a Task whose result was not returned yet.
_UNREAD = object()

# Bytes of standard output that a command task keeps as its result.
COMMAND_RESULT_LIMIT = 1 << 20
# Bytes of a file that TaskFile.content reads at most.
CONTENT_LIMIT = 16 << 20


class CancelledError(RuntimeError):
    """Raised by result() of a task that was cancelled, and by reading its files."""


class TaskError(RuntimeError):
    """A task failed, or it could not run because a task it reads failed. task is the Task, and source the Task whose
    own failure explains it, which is task itself when it failed on its own.

    reason says why the source failed:

    - "function": its function raised an exception
    - "command": its command exited with an error status, or did not write a file it declared
    - "signal": its function was killed by a signal
    - "resources": it used more than it requested, as a command that requested memory and exited with status 137, the
      status of a shell whose command was killed by SIGKILL, as the kernel does to a process that runs out of memory
    - "workers": it has retries=k and lost its Worker in k + 1 tries, as when it exceeds their memory or
      crashes them
    - "input": a file it reads is missing or unreadable at the Manager, or a URL it reads could not be fetched from
      its origin
    - "timeout": it ran longer than its time_limit
    - "retries": more of its attempts failed for other reasons than the setting max-retries allows
    - "submit": it could not be submitted, as when an argument cannot be serialized
    - "result": it completed, but its result cannot be loaded in this process or sent by its Worker
    - "expand": the builder of its Expand raised, returned anything but a list of tasks, or returned a task that
      reads the Expand

    Reasons may grow: compare with these strings, and treat others as failures.

    exception is the exception that the function of the source raised, loaded in this process with the source's
    traceback as a note, or None. exit_code is the exit status of the source's command when it exited with an error
    status, and None otherwise, also when it failed as "resources"; the message then ends with the end of its standard
    error."""

    def __init__(self, message, task, source, reason=None, exception=None, exit_code=None):
        super().__init__(message)
        self.task = task
        self.source = source
        self.reason = reason
        self.exception = exception
        self.exit_code = exit_code


def _sandbox_name(name):
    """Return the normalized form of the name of a file that a task writes, a relative path in its sandbox."""
    name = os.fspath(name)
    if not isinstance(name, str):
        raise TypeError("a file name must be a string or path-like object")
    if "\0" in name:
        raise ValueError("a file name contains a null byte")
    normalized = os.path.normpath(name)
    if not name or normalized in ("", ".") or os.path.isabs(name) or normalized == ".." or normalized.startswith("../"):
        raise ValueError("a file name must be a non-empty relative path inside the task sandbox")
    return normalized


class _Settings(typing.NamedTuple):
    """What Task.set() gives a task, as its docstring explains it, checked. The time limit is in whole seconds, as
    Workers count, and retry_on is a tuple of classes."""

    cores: int = 1
    memory: int | None = None
    gpus: int = 0
    time_limit: int | None = None
    retries: int = 0
    retry_on: tuple = (Exception,)
    cache: bool = False
    name: str | None = None

    def retries_cover(self, error_class):
        """Return whether a failure seen as an exception of error_class is retried, as an except clause of retry_on
        would catch it."""
        return self.retries > 0 and issubclass(error_class, self.retry_on)


# The settings of a task that set() gave none.
_DEFAULT_SETTINGS = _Settings()


# What name= takes: a label of one word, as TaskVine categories are.
_LABEL = re.compile(r"[A-Za-z0-9_.+-]{1,64}")


def _checked(settings):
    """Return settings as tasks keep them, or raise for a value that they do not take."""
    cores, memory, gpus, time_limit, retries, retry_on, cache, name = settings
    if type(cores) is not int or cores < 1:
        raise ValueError("cores must be a positive integer")
    if memory is not None and (type(memory) is not int or memory < 1):
        raise ValueError("memory is in MB and must be a positive integer")
    if type(gpus) is not int or gpus < 0:
        raise ValueError("gpus must be a non-negative integer")
    if time_limit is not None:
        if type(time_limit) not in (int, float) or not time_limit > 0 or time_limit == float("inf"):
            raise ValueError("time_limit is in seconds and must be a positive number")
        time_limit = math.ceil(time_limit)
    if type(retries) is not int or not 0 <= retries <= 1000:
        raise ValueError("retries must be an integer from 0 to 1000")
    classes = retry_on if isinstance(retry_on, tuple) else (retry_on,)
    if not classes or not all(isinstance(c, type) and issubclass(c, BaseException) for c in classes):
        raise TypeError("retry_on takes an exception class or a tuple of them, as an except clause does")
    if type(cache) is not bool:
        raise TypeError("cache must be True or False")
    if name is not None and (not isinstance(name, str) or not _LABEL.fullmatch(name)):
        raise ValueError("name must be 1 to 64 letters, digits, or _.+-")
    return settings._replace(time_limit=time_limit, retry_on=tuple(dict.fromkeys(classes)))


def _fields_of(template, what):
    """Return the names of the placeholders of a template, each once, in order. A placeholder is a name in braces, and
    {{ and }} stand for braces."""
    fields = {}
    try:
        parsed = list(string.Formatter().parse(template))
    except ValueError as error:
        raise ValueError(f"invalid {what} {template!r}: {error}") from None
    for _, field, spec, conversion in parsed:
        if field is None:
            continue
        if not field.isidentifier() or spec or conversion:
            raise ValueError(f"a placeholder of {_a(what)} is a name in braces such as {{name}}, not {{{field}}}")
        fields[field] = None
    return tuple(fields)


def _output_names(outputs, kwargs):
    """Return the sandbox paths, each once, of the files that the outputs setting of a task names, with the
    placeholders of a name filled, unquoted, from the keyword arguments of the task."""
    if isinstance(outputs, (str, bytes, os.PathLike)):
        raise TypeError("outputs takes a list of file names, such as outputs=[\"out.txt\"]")
    names = {}
    for template in outputs:
        template = os.fspath(template)
        if not isinstance(template, str):
            raise TypeError("a file name must be a string or path-like object")
        values = {}
        for field in _fields_of(template, "file name"):
            if field not in kwargs:
                raise TypeError(f"no value for {field}, which outputs names; a placeholder of outputs takes the value "
                                f"of a keyword argument of the task")
            value = kwargs[field]
            if type(value) is bool or not isinstance(value, (str, int)):
                raise TypeError(f"{field} names a file in outputs, so its value must be a str or int")
            values[field] = value
        names[_sandbox_name(template.format_map(values))] = None
    return tuple(names)


class TaskFile(_Named):
    """A file that a task writes in its sandbox, which other tasks read when it is passed to them. Asking for a file
    of a task before the task is submitted declares it, as task.set(outputs=...) does, and the task fails when it does
    not write it. Once the task completed, path, content, text, and save() read the file, whether or not a task reads
    it. They read through the open Executor, and a path or content that was returned once stays readable after it
    closed."""

    __slots__ = ("task", "name", "output", "_path", "_content")

    def __init__(self, task, name):
        self.task = task
        self.name = name
        self.output = None  # which output of its node the file is, from when its task is submitted
        self._path = None  # the local path that path returned
        self._content = None  # the bytes that content returned

    def _wire(self):
        return ("output", self.task.key, self.name)

    @property
    def exists(self):
        """Whether the task wrote the file: it completed, and the file was declared before it ran."""
        return self.output is not None and self.task._state() == _COMPLETED

    @property
    def content(self):
        """The bytes of the file, fetched when asked for. A file above 16 MiB raises ValueError: pass it to a task, or
        read TaskFile.path."""
        content = self._content
        if content is None:
            content = self._content = self.task._live()._file(self, "content")
        return content

    @property
    def text(self):
        """The content of the file, decoded as UTF-8."""
        return self.content.decode("utf-8")

    @property
    def path(self):
        """A local path of the file, fetched to the output directory of the Executor when asked for. It stays there
        after the Executor closed. save() puts the file at a path of the caller's choice."""
        path = self._path
        # A with block that raised removed the paths it had returned.
        if path is None or not os.path.lexists(path):
            path = self._path = self.task._live()._file(self, "path")
        return path

    def save(self, path):
        """Put the file at path, a local path of the caller's choice, and return it as an absolute path. Directories
        on the way are made, and a file already there is replaced. The file is linked where the file system allows
        it and copied otherwise, so write a changed version to another path instead of changing it in place while the
        Executor is open. After the Executor closed, a file whose path or content was read before can still be
        saved."""
        path = os.fspath(path)
        if not isinstance(path, str) or not path:
            raise TypeError("save() takes a local path as a non-empty string or path-like object")
        destination = _absolute(path)
        task = self.task
        # What was read before the Executor closed is what is left of the file then.
        kept = self._path if self._path is not None and os.path.lexists(self._path) else self._content
        if kept is not None and task._executor._runner.closed:
            task._executor._runner.save(kept, destination)
        else:
            task._live()._file(self, "save", destination)
        return destination

    def __repr__(self):
        return f"{self.task!r}.file({self.name!r})"


class _Executable(bytes):
    """The bytes of an executable file."""


class _Lasting(str):
    """The path of a file that outlives the run, such as one of the store, which the program gets only copies of."""


# The keys of tasks, which tell the tasks of this process apart in the references that arguments and manifests hold.
# next() of a count is one step of the interpreter, so tasks made in several threads take distinct keys without a lock.
_keys = itertools.count(1)

# id -> [object, tasks that hold it]: large argument objects without symbols, each searched once while a task holds it. An
# object passed again is assumed unchanged. A small one is searched each time, since a program may add tasks to a list
# between two tasks that read it. A task that registered one (_PLAIN) gives it back when it is collected, so the table
# holds only arguments of tasks that exist.
_plain = {}
# Bytes up to which a serialized argument counts as small.
_SMALL = 4096

# Bits of Task._flags.
_READ = 1  # never warn that the task was not submitted: a task reads it, or it was made where no caller submits it
_PLAIN = 2  # the task registered arguments in _plain
_LIVE = 4  # the task was submitted
_CACHED = 8  # the store takes the task, so it takes tasks of cache=True that read it

# on is True in a thread while it runs the builder of an Expand. A task made there never warns that it was not
# submitted, since the Expand submits the tasks that its builder returns.
_building = threading.local()


def _setting(name, meaning):
    return property(operator.attrgetter(f"_settings.{name}"), doc=meaning)


class Task(_Selectable):
    """A unit of work with its arguments: a call of a function (vg.Function), a run of a shell command (vg.Command), or
    tasks decided from results (vg.Expand). Making one of the three makes the task. A task or a selection from one
    (task[key], task.attr(name)), or a file a task writes (task.file(name)), passed as an argument of another task is
    the dependency between the two, and arguments are fixed when the task is made. set() gives the task its settings.

    A task describes work until an Executor takes it (Executor.submit(task) or Executor.run(task)), with every task it
    reads that is not live yet, and is live from then on: result() waits for its result, done(), failed(), and
    cancelled() tell how far it is, and cancel() cancels it.

    A live Task is named Task(n, f), where n is its number among the tasks of its Executor, and a Task not submitted yet
    Task(key, f, not submitted), with its key among the tasks of this process. A Task keeps the Tasks it reads, which
    args and kwargs return, and the result that result() returned, which stays readable after the Executor closed. The
    Executor lets go of a task once its Task is collected. A Task that is collected without ever being submitted or
    read by another task warns once (RuntimeWarning), as a coroutine that was never awaited does."""

    __slots__ = ("key", "_func", "_args", "_kwargs", "_parents", "_results", "_reads", "_shared", "_selections",
                 "_outputs", "_settings", "_given", "_flags", "_executor", "_node", "_held", "_chains", "_children",
                 "_value", "__weakref__")

    def __init__(self, *args, **kwargs):
        raise TypeError("a task is made with vg.Function(func, *args, **kwargs), vg.Command(template, **fields), or "
                        "vg.Expand(builder, *args, **kwargs)")

    def __del__(self):
        try:
            flags = self._flags
        except AttributeError:
            # Its construction raised.
            return
        if flags & _PLAIN:
            _release_plain(self)
        if self._node:
            self._executor._runner.let_go(self)
        if not flags & (_READ | _LIVE):
            try:
                warnings.warn(f"{_label(self)} was never submitted", RuntimeWarning, stacklevel=2)
            except Exception:
                # The interpreter is shutting down.
                pass

    def __reduce__(self):
        raise TypeError(f"{_label(self)} cannot be serialized; pass a task as an argument of the task that reads it "
                        f"instead of using it inside a function")

    def set(self, **settings):
        """Give the task settings and return it, as in vg.Function(train, data_task).set(cores=4, retries=2). Settings
        are fixed once the task is submitted, and every keyword argument of vg.Function, vg.Command, and vg.Expand
        goes to the function, the command line, or the builder, so this is the only way to give a setting.

        cores is the number of cores the task uses on a Worker. memory (MB) and gpus are requests, not limits: a task
        waits for a Worker that can grant them, and sees CORES, MEMORY, GPUS, and CUDA_VISIBLE_DEVICES for what it got.
        A Python task with gpus runs as a standard TaskVine task instead of a call of the library. A task that asks for
        more than the largest connected Worker has waits for a larger Worker, with a notice once for each size.

        outputs lists files that the task writes in its sandbox, as relative paths, with placeholders filled unquoted
        from the keyword arguments of a Function or the values of a Command. task.file(name) names them for other
        tasks and for reading, and a task that does not write one fails. Files add up: set(outputs=...) declares more
        files and takes none back.

        time_limit (seconds) stops a task that runs longer, which fails with reason "timeout". retries=k tries a task up
        to k more times after failures of the task itself that are instances of retry_on (Exception by default): the
        function's own exception, CalledProcessError for a command's exit status, TimeoutError for "timeout", and
        MemoryError for "resources". A task whose Worker is lost runs again on another Worker without limit by default.
        With retries=k it fails with reason "workers" when its Worker is lost again after k more tries, so a task that
        makes its Workers exit stops, and each attempt counts its lost Workers anew. cache=True keeps its results and
        files in the store of the Executor (Executor(store=path)) for later tasks of the same function, arguments, and
        input files. name labels the task in errors, notices, and repr.

        A task that an Expand expands into takes the settings of the Expand that it was not given itself."""
        if self._flags & _LIVE:
            raise RuntimeError(f"{self!r} was submitted, so its settings are fixed; call set() before the task is "
                               f"submitted")
        for name in settings:
            if name not in _Settings._fields and name != "outputs":
                raise TypeError(f"set() takes no setting named {name!r}; the settings of a task are outputs, "
                                f"{', '.join(_Settings._fields)}")
        given = {name: value for name, value in settings.items() if name != "outputs"}
        # Everything is checked before anything changes.
        checked = _checked(self._settings._replace(**given))
        if "outputs" in settings:
            self._declare(settings["outputs"])
        self._settings = checked
        self._given = tuple({*self._given, *given})
        return self

    def _declare(self, outputs):
        """Declare the files that the outputs setting names."""
        names = _output_names(outputs, self._kwargs)
        if self._reads:
            _check_input_names(self, names)
        files = self._outputs
        if files is None:
            files = self._outputs = {}
        for name in names:
            if name not in files:
                files[name] = TaskFile(self, name)

    cores = _setting("cores", "The cores the task uses.")
    memory = _setting("memory", "The MB of memory the task requests, or None.")
    gpus = _setting("gpus", "The GPUs the task requests.")
    time_limit = _setting("time_limit", "Seconds the task may run, or None.")
    retries = _setting("retries", "New attempts after failures of the task itself, and after lost Workers when it is not 0.")
    retry_on = _setting("retry_on", "The exception classes that failures must match to be retried.")
    cache = _setting("cache", "Whether the result is kept in the store of the Executor.")
    name = _setting("name", "The label of the task, or None.")

    @property
    def outputs(self):
        """The files the task declared, by set(outputs=...) or file(), as relative paths in its sandbox. A file asked
        for after the task was submitted is not among them."""
        live = self._flags & _LIVE
        return tuple(name for name, file in (self._outputs or {}).items() if not live or file.output is not None)

    @property
    def args(self):
        """The positional arguments, with the Tasks, selections, and files they hold."""
        return _resolve(self, functools.partial(self._symbol, _references(self)))[0]

    @property
    def kwargs(self):
        """The keyword arguments, with the Tasks, selections, and files they hold."""
        return _resolve(self, functools.partial(self._symbol, _references(self)))[1]

    def _symbol(self, parents, wire):
        """Return the symbol that a tuple in the arguments stands for. parents is _references() of the task."""
        kind, what, *steps = wire
        if kind == "each":
            return Each(*(self._symbol(parents, each) for each in what))
        if kind == "result":
            return _Selection(parents[what], *steps) if steps[0] else parents[what]
        return Shared(what) if kind == "shared" else self._reads[wire]

    def result(self, timeout=None):
        """Return the result of the task: what its function returned, the text its command wrote to standard output,
        or the list of the results of the tasks its Expand expanded into. A task that is still running is waited for,
        at most timeout seconds when one is given, after which TimeoutError is raised. A failed task raises its
        TaskError, a cancelled task CancelledError, and one that has not been submitted RuntimeError. A result that the
        Executor released meanwhile is computed again.

        Results are read through the open Executor. The Task keeps a result that was returned once and returns the
        same object again, also after the Executor closed. A result that was never read before the Executor closed is
        gone, and RuntimeError says so."""
        value = self._value
        if value is _UNREAD:
            value = self._live()._result(self, timeout)
        return value

    def done(self):
        """Return whether the task finished: it completed, failed, or was cancelled."""
        return self._state() >= _COMPLETED

    def failed(self):
        """Return whether the task failed, or could not run because a task it reads failed."""
        return self._state() == _FAILED

    def cancelled(self):
        """Return whether cancel() cancelled the task, or a task it reads."""
        return self._state() == _CANCELLED

    def cancel(self):
        """Cancel the task unless it finished, and the tasks that read it: those not started never run, and running
        ones are stopped. Return True when this call cancelled the task, and False when it had finished or has not been
        submitted: a completed task stays completed, a failed task failed, a cancelled task cancelled, and a task not
        submitted runs once it is submitted."""
        return bool(self._flags & _LIVE) and self._executor._cancel(self)

    def file(self, name):
        """Return the file this task writes at name, a relative path in its sandbox. Asking for the same name again
        returns the same file. A file is declared by asking for it before the task is submitted, or by
        set(outputs=...)."""
        normalized = _sandbox_name(name)
        outputs = self._outputs
        if outputs is None:
            outputs = self._outputs = {}
        file = outputs.get(normalized)
        if file is None:
            file = outputs[normalized] = TaskFile(self, normalized)
        return file

    def _state(self):
        """Return the state of the task at this moment."""
        return self._executor._state(self) if self._flags & _LIVE else _NEW

    def _live(self):
        """Return the Executor of a live task, or raise for a task not submitted yet."""
        if not self._flags & _LIVE:
            raise RuntimeError(f"{self!r} has not been submitted; give it to Executor.submit() or Executor.run()")
        return self._executor

    def _wire(self):
        return ("result", self.key, ())

    def __repr__(self):
        return _label(self)


def _release_plain(task):
    """Give back the arguments that a task registered in _plain, each once for every place the task holds it at."""
    plain = _plain
    for value in (*task._args, *task._kwargs.values()):
        entry = plain.get(id(value))
        if entry is not None and entry[0] is value:
            if entry[1] > 1:
                entry[1] -= 1
            else:
                plain.pop(id(value), None)


def _make(task, func, args, kwargs):
    """Fill a new task that runs func, a function, a builder, or a command line, with args and kwargs, which belong to
    the task from now on, and return its flags. The caller sets them last, so a task whose construction raised has
    none (Task.__del__())."""
    task.key = next(_keys)
    task._func = func
    task._settings = _DEFAULT_SETTINGS
    task._given = ()  # names of the settings that set() gave it, which a task of an Expand keeps
    task._outputs = None  # {sandbox path: TaskFile} of the files it declared, or None
    task._executor = None  # the Executor that took the task
    task._node = 0  # its node in the C executor, which numbers the tasks of an Executor, from shortly before it is live
    task._held = None  # what it passes that the runner shares between tasks (_Staged), or None
    # {selection key: (output of the node, steps, sandbox path)} of the selections of its result that it writes to files
    # of their own for the tasks submitted with it, or None
    task._chains = None
    task._children = None  # the Tasks that an Expand expanded into
    task._value = _UNREAD  # the result, once the Executor returned it
    task._args = args  # arguments, those that hold symbols inside as _Packed
    task._kwargs = kwargs or _EMPTY
    flags = _READ if getattr(_building, "on", False) else 0
    parents = {}  # Task -> None, as an ordered set
    for value in (*args, *kwargs.values()):
        if type(value) in _LEAF_TYPES:
            continue
        if not isinstance(value, Task):
            return flags | _read_arguments(task)
        parents[value] = None
        value._flags |= _READ
    # Values and whole results of tasks, the common case of a task in a graph, need no search.
    task._parents = task._results = tuple(parents)  # Tasks it reads, and those whose results it reads, in first-use order
    task._reads = _EMPTY  # {tuple: symbol} of the Files, URLs, and TaskFiles it reads
    task._shared = ()  # names of shared objects it reads
    # {key: (selection_key(steps), steps)} of each task result it reads at exactly one place, through a selection, or
    # None. Such a task needs only the selected value, which its producer may write to a file.
    task._selections = None
    return flags


class _Reads:
    """What the arguments of a task read."""

    def __init__(self, task):
        self.task = task
        self.parents = {}  # Tasks -> None, as an ordered set
        self.symbols = {}  # tuple -> symbol of the Files, URLs, and TaskFiles
        self.shared = {}  # names of shared objects -> None, as an ordered set
        self.places = {}  # Task of each result read -> steps of the last place it is read at
        self.repeated = set()  # Tasks whose result is read at more than one place

    def found(self, symbol):
        """Note a symbol in the arguments, and return the tuple that stands for it."""
        if isinstance(symbol, Each):
            if not isinstance(self.task, Function):
                raise TypeError(f"only a Function reads vg.Each, which {type(self.task).__name__} does not take")
            return ("each", tuple(map(self.found, symbol.tasks)))
        wire = symbol._wire()
        if wire[0] == "shared":
            self.shared[symbol.name] = None
            return wire
        if wire[0] == "result":
            parent = symbol.source if isinstance(symbol, _Selection) else symbol
            if parent in self.places:
                self.repeated.add(parent)
            self.places[parent] = wire[2]
        else:
            self.symbols[wire] = symbol
            if wire[0] != "output":
                return wire
            parent = symbol.task
            if parent._flags & _LIVE and symbol.output is None:
                raise ValueError(_undeclared(parent, symbol.name))
        self.parents[parent] = None
        parent._flags |= _READ
        return wire


def _read_arguments(task):
    """Find what the arguments of a task read, and pack those that hold symbols inside. Return _PLAIN when the task
    registered an argument in _plain, and 0 otherwise."""
    reads = _Reads(task)
    packed = {}  # id of an argument -> how the task stores it
    small = set()  # ids of the arguments that later tasks search again

    def store(value):
        if type(value) in _LEAF_TYPES or id(value) in _plain:
            return value
        if isinstance(value, _Symbol):
            reads.found(value)
            return value
        if id(value) not in packed:
            packed[id(value)] = _pack(value, reads.found, small)
        return packed[id(value)]

    task._args = tuple(map(store, task._args))
    if task._kwargs:
        task._kwargs = {name: store(value) for name, value in task._kwargs.items()}
    task._parents = tuple(reads.parents)
    # Most tasks read the result of every task they read, and keep one tuple for both.
    task._results = task._parents if len(reads.places) == len(reads.parents) else tuple(reads.places)
    task._reads = reads.symbols or _EMPTY
    task._shared = tuple(reads.shared)
    task._selections = {parent.key: (selection_key(steps), steps) for parent, steps in reads.places.items()
                        if steps and parent not in reads.repeated} or None
    _check_input_names(task, ())
    flags = 0
    # Later tasks that pass the same object skip the search.
    for value in (*task._args, *task._kwargs.values()):
        if type(value) not in _LEAF_TYPES and not isinstance(value, (_Symbol, _Packed)) and id(value) not in small:
            _plain.setdefault(id(value), [value, 0])[1] += 1
            flags = _PLAIN
    return flags


class Function(Task):
    """A task that calls a Python function with its arguments: vg.Function(train, data_task, 1, lr=0.1). Tasks, their
    selections and files, and Files and URLs may appear anywhere inside the arguments, in lists, tuples, sets,
    dictionary values, and dataclasses, and the function receives their values and paths. Every keyword argument goes
    to func, and settings go to set(): vg.Function(train, data_task).set(cores=4, retries=2)."""

    __slots__ = ()

    def __init__(self, func, /, *args, **kwargs):
        if not callable(func) or isinstance(func, _Symbol):
            raise TypeError("a Function takes a function and its arguments, such as vg.Function(train, data_task, "
                            "lr=0.1)")
        self._flags = _make(self, func, args, kwargs)

    @property
    def func(self):
        """The function the task calls."""
        return self._func


class Command(Task):
    """A task that runs a shell command line in its sandbox:
    vg.Command("sort {f} > {out}", f=vg.File("a.txt"), out="b.txt").set(outputs=["b.txt"]).

    Placeholders such as {name} take the values given by name, shell-quoted: a File, or a file a task writes
    (task.file(name)), becomes its path in the sandbox, a Task becomes str() of its result without trailing newlines,
    a selection such as task["mean"] or task.attr("x") str() of the selected value, and any other value str() of the
    value. A list or tuple renders each element, separated by spaces, and an empty one adds nothing. For a repeated
    flag, pass [w for v in vcfs for w in ("-I", v)]. Every placeholder needs a value, and every value a placeholder.
    Write {{ and }} for braces. The text a command writes to standard output, at most 1 MiB, is its result, and an exit
    status other than zero fails it, with the end of its standard error in its TaskError. Never write to an input
    file. Settings go to set(), whose outputs may name placeholders, filled unquoted from these values."""

    __slots__ = ()

    def __init__(self, template, /, **fields):
        if not isinstance(template, str) or not template.strip():
            raise TypeError("a Command takes a command line as a non-empty string")
        if "\0" in template:
            raise ValueError("a command line contains a null byte")
        placeholders = _fields_of(template, "command line")
        if len(placeholders) != len(fields) or not all(name in fields for name in placeholders):
            problems = []
            missing = [name for name in placeholders if name not in fields]
            extra = [name for name in fields if name not in placeholders]
            if missing:
                problems.append(f"no value for {', '.join(missing)}")
            if extra:
                problems.append(f"no placeholder for {', '.join(extra)}")
            raise TypeError(f"Command({template!r}): {'; '.join(problems)}")
        for name, value in fields.items():
            kind = type(value)
            if kind in _LEAF_TYPES:
                continue
            if isinstance(value, (set, frozenset)):
                raise TypeError(f"the value of {{{name}}} is a set, which has no order; pass sorted(...)")
            if kind is list or kind is tuple:
                for element in value:
                    if isinstance(element, (list, tuple, set, frozenset, dict)):
                        raise TypeError(f"the value of {{{name}}} is a list that holds a container; a list "
                                        f"renders each of its elements, which are single values")
                    _check_command_value(name, element)
            else:
                _check_command_value(name, value)
        self._flags = _make(self, template, (), fields)

    @property
    def template(self):
        """The command line, with its placeholders."""
        return self._func

    @property
    def fields(self):
        """The values of the placeholders, with the Tasks, selections, and files they hold."""
        return self.kwargs


class Expand(Task):
    """A task whose work is decided from results: once every task that its arguments hold finished,
    builder(*args, **kwargs) runs once, in this process, with their values, and returns a list of tasks, made as
    anywhere else. They run with the tasks they read that are not live yet, and the Expand's result is the list of
    their results, in order, a nested list for a nested Expand. The Executor does this by itself, with no call of
    result() or a wait in between: submitting the Expand is enough.

    Arguments are those of a Function. A task that the expansion makes live takes the settings of the Expand that it
    was not given itself, and an Expand writes no files of its own. A builder that raises, or returns anything but a
    list of tasks, fails the Expand with reason "expand", and so does a task it returns that reads the Expand or a
    task that went live after it. The builder never runs again, also when results are computed again."""

    __slots__ = ()

    def __init__(self, builder, /, *args, **kwargs):
        if not callable(builder) or isinstance(builder, _Symbol):
            raise TypeError("an Expand takes a builder function and its arguments, such as vg.Expand(per_file, "
                            "files_task)")
        flags = _make(self, builder, args, kwargs)
        self._flags = flags | _READ
        if self._shared:
            raise TypeError("the builder of an Expand runs in this process, where vg.Shared objects are not loaded")
        self._flags = flags

    @property
    def builder(self):
        """The function that returns the tasks the Expand expands into."""
        return self._func

    def _declare(self, outputs):
        raise TypeError("an Expand writes no files of its own, so it takes no outputs; give the tasks that its builder "
                        "returns their files")

    def file(self, name):
        raise TypeError("an Expand writes no files of its own; ask the tasks that its builder returns for their files")


def _inherit(task, expand):
    """Give a task that an Expand expands into the settings of the Expand that set() did not give it."""
    own = task._settings
    task._settings = expand._settings._replace(**{name: getattr(own, name) for name in task._given})


def _undeclared(task, name):
    """Return the message for a file of a task that was not declared before the task was submitted."""
    return (f"the file {name!r} of {task!r} was asked for after the task was submitted, so it was not kept; ask for "
            f"the files of a task before it is submitted, or list the files that the task writes in "
            f"task.set(outputs=...)")


def _label(task):
    """Return how messages name a task: its number, or its key as long as it has none, and its name, or that of its
    function, or the first word of its command."""
    func, name = task._func, task._settings.name
    if name is None:
        name = func.split()[0] if type(func) is str else getattr(func, "__name__", None) or type(func).__name__
    return f"Task({task._node}, {name})" if task._node else f"Task({task.key}, {name}, not submitted)"


def _check_command_value(name, value):
    """Raise for a value of a placeholder that a command cannot read."""
    if type(value) in _LEAF_TYPES:
        return
    if isinstance(value, Shared):
        raise TypeError(f"the value of {{{name}}} is a shared object, which only Python tasks take")
    if isinstance(value, Each):
        raise TypeError(f"the value of {{{name}}} is a vg.Each, which only a Function takes; pass the tasks")
    if not isinstance(value, _Symbol) and _pack(value, lambda symbol: ()) is not value:
        raise TypeError(f"the value of {{{name}}} holds tasks or files inside, which a command cannot read; pass each "
                        f"as a value of its own")


def _check_input_names(task, outputs):
    """Raise ValueError for a File that a task reads under a name that the task also gives another File it reads, or
    a file it writes."""
    named = {}
    for symbol in task._reads.values():
        name = symbol.name
        if name is None or isinstance(symbol, TaskFile):
            continue
        other = named.setdefault(name, symbol)
        if other is not symbol:
            raise ValueError(f"{_label(task)} reads two files named {name!r}: {other!r} and {symbol!r}")
        if any(output == name or output.startswith(name + "/") for output in outputs):
            raise ValueError(f"{_label(task)} reads {symbol!r} under the name of a file it writes")
