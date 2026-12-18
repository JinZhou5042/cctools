# Copyright (C) 2025- The University of Notre Dame
# This software is distributed under the GNU General Public License.
# See the file COPYING for details.

"""The runner of an Executor on TaskVine Workers (_Workers). It owns a Manager, and gives the C executor the library that
runs Python tasks on Workers. What is left to do here is to turn tasks into command lines and files, to share the
serialized objects that several tasks pass, and to run builders of Expands and write entries of the store."""

import collections
import functools
import os
import re
import shutil
import sys
import tempfile
import time
import types

import cloudpickle

from ndcctools.taskvine.manager import Manager

from . import install, library, store as _store_module
from .graph import (
    _LEAF_TYPE_SET, Command, Expand, File, Function, Shared, TaskError, URL, _COMPLETED, _EachRef, _FileRef, _READ,
    _RUNNING, _Ref, _Executable, _kind, _label, _link_or_copy, _place, _plain,
)
from .runner import (
    COMMAND_ERROR_TAIL, EDATA_CACHE, _capi, _check_task, _load_result, _Lock, _NO_CONTEXT, _open_lock, _open_runners,
    _references, _Runner, _written_size, capi, cvine,
)

# The shell command line of a Python task that runs as a standard task, as a task of a Function with GPUs does
# (library.run_standalone()). The shell does not exec Python, so a Python killed by signal N exits with 128 + N, which C
# tells apart from an exit status.
_STANDALONE_LINE = "python -c 'from ndcctools.taskvine.vine_graph import library; library.run_standalone()'; exit $?"

# The name of the log of a library instance that the Manager keeps under watch-library-logfiles, with its task id.
LIBRARY_LOG_NAME = re.compile(r"library-task-(\d+)\.log")

# Bytes up to which a serialized function or argument travels inside the manifest of its task. Larger objects become
# staged files, which every task that passes the same object shares. A file takes at least one 4 KiB page on disk, so a
# smaller object is never cheaper as a file.
INLINE_LIMIT = 4096

# Small objects whose serialization tasks share by identity, like staged files: functions and classes. Every other small
# object is serialized for each task, so a mutable argument changed between runs reaches later tasks.
_SHARED_INLINE_TYPES = (types.FunctionType, type)

# Arguments that stand for data the task reads, which the manifest holds as they are. A reference to a whole result, the
# most common argument, is held as a tuple of the key of its task, which the pickler writes without a reducer.
_REFERENCE_TYPES = (_Ref, _EachRef, _FileRef, File, URL, Shared)

# Immutable values that the manifest holds as they are: numbers, None, and strings. Bytes are serialized, so the library
# tells an object it loads from a value it takes as it is.
_LITERAL_TYPES = frozenset((int, float, bool, complex, type(None), str))


class _Serialized:
    """A pickle target that keeps the first limit bytes in memory and moves everything to a file at path only when the
    pickle grows past them."""

    def __init__(self, path, limit):
        self.path = path
        self.limit = limit
        self.buffer = bytearray()
        self.stream = None

    def write(self, data):
        if self.stream is None:
            size = _written_size(data)
            if len(self.buffer) + size <= self.limit:
                self.buffer += data
                return size
            self.stream = open(self.path, "wb")
            self.stream.write(self.buffer)
            self.buffer = None
        return self.stream.write(data)

    def close(self):
        if self.stream is not None:
            self.stream.close()

    def discard(self):
        if self.stream is not None:
            self.stream.close()
            os.unlink(self.path)


class _Staged:
    """A serialized object that tasks share by its identity. It holds the object, which keeps the id from being used
    again."""

    __slots__ = ("value", "name", "path", "file", "data", "holders", "node", "idle")

    def __init__(self, value, name, path, file, data):
        self.value = value
        self.name = name  # its name in sandboxes, or None when it travels in manifests
        self.path = path  # its local file, or None
        self.file = file  # the C id of that file, or 0, as for an object that the library loads
        self.data = data  # its bytes when it travels in manifests, or None
        self.holders = 0  # how often Tasks that exist pass it
        self.node = 0  # the latest node that passed it, of the Tasks that are gone
        self.idle = False  # it is in the queue of those that no Task held


class _StoreWrite:
    """The step that writes the entry of a task of cache=True, once its outputs are at the Manager."""

    __slots__ = ("key", "label", "node", "names")

    def __init__(self, task):
        self.key = task._store[0]
        self.label = _label(task)
        self.node = task._node
        self.names = _store_names(task)


class _Workers(_Runner):
    """The runner of an Executor on TaskVine Workers that connect to port, or to the Manager named name through the
    catalog. The library on each Worker imports library_modules, loads shared and, with edata-cache in params, the
    smallest function and argument objects of the first submission when it starts. Command tasks run as standard
    TaskVine tasks. The other arguments are those of the Executor."""

    def __init__(self, port=cvine.VINE_DEFAULT_PORT, name=None, *, output_dir="./outputs", library_modules=(),
                 library_files=None, shared=None, params=None, ssl=None, staging_path=None,
                 run_info_path="vine-run-info", run_info_template=None, store=None):
        super().__init__(output_dir, shared, store)
        self._manager = None
        self._claimed = False  # it is the one runner on Workers of the process, until it is closed
        self._work_dir = None  # what the runner writes for itself, in the Manager's staging directory
        params = dict(params or {})
        # Until the first submission decides the cached edata, the library waits to be installed.
        self._edata_cache = params.pop(EDATA_CACHE, 0)
        self._edata_path = None  # the file of the cached edata
        # What the library and a Python task that runs as a standard task load: modules, {local path: sandbox name}
        self._modules = [install.module_name(module) for module in library_modules]
        self._files = dict(library_files or {})
        for local in self._files:
            if not os.path.exists(local):
                raise FileNotFoundError(f"Local file {local} not found")
        self._standalone = None  # how C mounts what such a standard task loads, declared for the first of them
        self._staged = {}  # id of an object -> _Staged
        self._idle = collections.deque()  # _Staged that no Task held
        # (node, _Staged that it passed) of Tasks that were collected, whichever thread did
        self._dropped = collections.deque()
        self._staging = _Lock()  # of the holders of staged objects, and of the queue of idle ones
        self._capacity = None  # (time, what capacity() returned)
        try:
            self._close_executor_on(port)
            self._claim_slot()
            self._start(port, name, ssl, staging_path, run_info_path, run_info_template)
            for setting, value in params.items():
                capi.vine_graph_executor_tune(self._executor, setting, str(value))
            if not self._edata_cache:
                self._install_library()
            self._run()
        except BaseException:
            self._close(True)
            raise

    def _close_executor_on(self, port):
        """Close the Executor that is open on a port which a new one takes, as rerunning a notebook cell makes, and go on
        with every close that an interrupt stopped."""
        with _open_lock:
            others = [other for other in _open_runners if other is not self and other._process == self._process]
        for other in others:
            if not other._closed and other.port is not None and other.port == port:
                print(f"vine_graph: closing the open Executor on port {port}", file=sys.stderr)
                other._closed_for_port = port
            if other._closed or other._closed_for_port is not None:
                other.close()

    def _claim_slot(self):
        """Make this runner the one open runner on Workers of the process, or raise RuntimeError naming the open one."""
        with _open_lock:
            for other in _open_runners:
                # An Executor that a fork brought here belongs to the parent.
                if isinstance(other, _Workers) and other is not self and other._claimed and \
                        other._process == self._process:
                    where = "starting" if other.port is None else f"port {other.port}"
                    raise RuntimeError(f"Another Executor ({where}) is still open in this process; close it first. "
                                       "One Executor runs any number of tasks at once.")
            self._claimed = True

    def _start(self, port, name, ssl, staging_path, run_info_path, run_info_template):
        if run_info_path and run_info_template:
            _remove_files(os.path.join(run_info_path, run_info_template))
        # The vault listens in the range of the Manager's port, or in that of the environment, which the Manager clears.
        # A single port leaves it none, so it takes any.
        limits = {name: os.environ[name] for name in ("TCP_LOW_PORT", "TCP_HIGH_PORT") if name in os.environ}
        low, high = port if isinstance(port, (list, tuple)) else (0, 0)
        self._manager = Manager(port=port, name=name, ssl=ssl, staging_path=staging_path, run_info_path=run_info_path,
                                run_info_template=run_info_template)
        os.environ.update(limits)
        self._work_dir = tempfile.mkdtemp(prefix="vine-graph-work-", dir=self._manager.staging_directory)
        if self._shared:
            path = os.path.join(self._work_dir, library.SHARED)
            install.save_objects(path, self._shared)
            self._files[path] = library.SHARED
            # Workers load the shared objects from the library's file, so this process keeps only their names.
            self._shared = dict.fromkeys(self._shared)
        vault = os.path.join(self._work_dir, "vault")
        os.mkdir(vault)
        self._executor = _capi.vine_graph_executor_create(self._manager._taskvine, vault, low, high)
        if not self._executor:
            raise MemoryError("could not create the graph executor")

    def _install_library(self):
        """Give C the library, which loads the cached edata, if any, when it starts on a Worker."""
        files = self._files
        if self._edata_path:
            files[self._edata_path] = library.EDATA_CACHE
        library_name = install.unique_name()
        generated = install.generate(self._work_dir, library_name, self._context())
        inputs = [self._mount(path, name) for path, name in (*generated.items(), *files.items())]
        if _capi.vine_graph_executor_set_library(self._executor, library.run_node.__name__, (
                library_name, install.COMMAND, None, 0, (), inputs, None, None)) != 0:
            raise RuntimeError("could not install the library that runs Python tasks")

    def _context(self):
        """Return the arguments of library.prepare()."""
        return [self._modules, library.SHARED if self._shared else None,
                library.EDATA_CACHE if self._edata_path else None, library.runtime_identity()]

    def _mount(self, path, name, flags=0):
        """Return how C mounts a local file, or a URL, under a sandbox name."""
        return (0, 0, _capi.vine_graph_executor_add_file(self._executor, path, flags), None, name)

    def _take_down(self):
        return functools.partial(_free_manager, self._manager, self._work_dir)

    def _release(self):
        self._staged.clear()
        self._idle.clear()
        self._dropped.clear()
        self._manager = None
        self._claimed = False

    @property
    def port(self):
        """The port Workers connect to."""
        return None if self._manager is None else self._manager.port

    @property
    def name(self):
        """The name of the Manager in the catalog, or None."""
        return None if self._manager is None else self._manager.name

    # Submission.

    def submit(self, owner, order, readers):
        if not self._edata_cache or not order:
            super().submit(owner, order, readers)
            return
        # The objects of the first submission decide what the library loads, so all of it is staged first.
        plans = [(task, self._plan_or_fail(task, readers[task])) for task in order
                 if self._take(owner, task, readers[task])]
        cached = self._cache_edata()
        self._install_library()
        self._edata_cache = 0
        # The library holds the cached objects, so tasks neither mount nor fetch their files.
        self._send_all([(task, (command, flags, [mount for mount in inputs or () if mount[4] not in cached], adopt, error))
                        for task, (command, flags, inputs, adopt, error) in plans], True)

    def _cache_edata(self):
        """Write the smallest staged objects that fit in edata-cache bytes to the file the library loads, and return their
        sandbox names."""
        chosen = {}
        total = 0
        # Equal sizes keep the order of staging.
        for staged in sorted((staged for staged in self._staged.values() if staged.file),
                             key=lambda staged: os.path.getsize(staged.path)):
            total += os.path.getsize(staged.path)
            if total > self._edata_cache:
                break
            with open(staged.path, "rb") as stream:
                chosen[staged.name] = stream.read()
            # Only the library's file holds the object from now on.
            _capi.vine_graph_executor_drop_file(self._executor, staged.file)
            staged.file = 0
        if chosen:
            self._edata_path = os.path.join(self._work_dir, library.EDATA_CACHE)
            install.save_objects(self._edata_path, chosen)
        return chosen

    def _chains(self, task, readers):
        """Return the distinct selections of a task's result that readers, the tasks submitted with it that read it, read
        at exactly one place. The task writes each to a file of its own, which those readers mount instead of the whole
        result. A reader submitted later mounts such a file when it reads the same selection, and the whole result
        otherwise."""
        if not readers or _kind(task) is not Function:
            return None
        chains = {}
        for reader in readers:
            entry = (reader._selections or {}).get(task.key)
            if entry is not None and entry[0] is not None and entry[0] not in chains:
                number = len(chains) + 1
                chains[entry[0]] = (number, entry[1], f"vine-graph-selection-output-{number}")
        return chains or None

    def _plan(self, task, readers):
        _check_task(task, self._shared)
        kind = _kind(task)
        if kind is Expand:
            # Its builder runs here once C brought what it reads.
            return None, capi.VINE_GRAPH_TASK_CLIENT, self._result_inputs(task), None, None
        self._look_up(task)
        flags = 0
        if kind is Command:
            command, results, files = self._command_line(task, "python3", selection_files=True)
            inputs = [(parent._node, parent._chains[chain][0] if chain is not None else 0, 0, None, path)
                      for path, parent, chain in results]
            inputs.extend(map(self._file_input, files))
        else:
            command = None
            inputs = self._stage_call(task, task)
            if task._options.gpus:
                # A Python task with GPUs runs as a standard task, which loads what the library loads when it starts, from
                # files of the same names.
                command = _STANDALONE_LINE
                flags |= capi.VINE_GRAPH_TASK_RUNNER
                inputs.extend(self._standalone_inputs())
        adopt = None
        if task._store is not None and task._store[1] is not None:
            adopt = tuple(os.path.join(task._store[1], name) for name in _store_names(task))
        # Only the program can ask for a file that no task reads, so the outputs of its task are kept. C keeps a task that
        # no task read yet, and leaves the rest to the release rule.
        if task._outputs and _writes_unread_file(task, readers):
            flags |= capi.VINE_GRAPH_TASK_WANTED
        return command, flags, inputs, adopt, None

    def _send(self, task, plan):
        super()._send(task, plan)
        if task._store is not None and task._store[1] is None and plan[4] is None:
            self._write_later(task)

    def _write_later(self, task):
        """Submit the step that writes the results of a task that missed the store there."""
        step = _StoreWrite(task)
        node = _capi.vine_graph_executor_new_node(self._executor)
        self._expect(node, step)
        self._submit_node(node, (None, None, None, capi.VINE_GRAPH_TASK_CLIENT | capi.VINE_GRAPH_TASK_HIDDEN, (),
                                 [(task._node, output, 0, None, str(output)) for output in range(len(step.names))],
                                 None, None))
        _capi.vine_graph_executor_drop(self._executor, node)

    def _result_inputs(self, task):
        """Return what the step of an Expand reads: the whole results and the files of other tasks."""
        inputs = [(parent._node, 0, 0, None, f"r{parent._node}") for parent in task._results or ()]
        parents = _references(task)
        for ref in task._reads or ():
            if type(ref) is _FileRef:
                parent = parents[ref.key]
                output = parent._outputs[ref.path].output
                inputs.append((parent._node, output, 0, None, f"f{parent._node}-{output}"))
        return inputs

    def _stage_call(self, task, holder):
        """Stage the function, arguments, and manifest of a call, which the Task holder keeps, and return what it mounts."""
        func, args, kwargs = task._func, task._args, task._kwargs
        held = holder._held = []
        files = {}
        mounts = []
        if task._reads:
            parents = _references(task)
            identities = {library.file_identity(ref): ref for ref in task._reads}
            sandbox_names = self._file_task_paths(task, identities)
            for identity, ref in identities.items():
                files[identity] = path = sandbox_names[identity]
                source = parents[ref.key] if type(ref) is _FileRef else None
                mounts.append(self._file_input((identity, path, source)))
        inline = []
        entries = {}  # id of an object -> its manifest entry
        stage = self._manifest_entry
        # A reference to a whole result, the most common argument, is held without a call of _manifest_entry().
        manifest_args = [(value.key,) if type(value) is _Ref and not value.steps
                         else stage(value, entries, held, inline, mounts) for value in args]
        manifest_kwargs = {argument: stage(value, entries, held, inline, mounts) for argument, value in kwargs.items()}
        # The library replaces the references in arguments that may hold them: references, and the copies the task
        # stored of containers that held symbols. An argument stored as it was passed holds none (graph._plain).
        plain = _plain

        def holds_references(value):
            kind = type(value)
            if kind in _LEAF_TYPE_SET:
                return False
            if kind in _REFERENCE_TYPES:
                return True
            entry = plain.get(id(value))
            return entry is None or entry[0] is not value

        scan = (tuple(index for index, value in enumerate(args) if holds_references(value)),
                tuple(argument for argument, value in kwargs.items() if holds_references(value)))
        # A result that the task reads at exactly one place, through a selection, is selected, and the task mounts the
        # producer's file of that selection when the producer writes one, instead of the whole result.
        selected = {}
        read_once = task._selections
        texts = []  # keys of the Command tasks whose results the task reads, which are text
        inputs = {}
        for parent in task._results or ():
            ref = parent.key
            if _kind(parent) is Command:
                texts.append(ref)
            if read_once and ref in read_once:
                chain = read_once[ref][0]
                if chain is not None and parent._chains and chain in parent._chains:
                    selected[ref] = f"vine-graph-selection-{parent._node}"
                    mounts.append((parent._node, parent._chains[chain][0], 0, None, selected[ref]))
                    continue
                selected[ref] = None
            inputs[ref] = path = f"vine-graph-result-{parent._node}"
            mounts.append((parent._node, 0, 0, None, path))
        chains = task._chains
        manifest = {
            "objects": inline,
            "callable": stage(func, entries, held, inline, mounts),
            "args": manifest_args,
            "kwargs": manifest_kwargs,
            "scan": scan,
            "inputs": inputs,
            "selected": selected,
            "selections": [(steps, path) for _, steps, path in chains.values()] if chains else [],
            "files": files,
            "texts": texts,
            # The files that the function writes, which the library checks for after the call.
            "outputs": tuple(task._outputs or ()),
        }
        options = task._options
        if options.retries:
            # The exceptions after which the library tells C that the task may be tried again.
            manifest["retry_on"] = options.retry_on
        mounts.append((0, 0, 0, self._pickler.dumps(manifest), library.MANIFEST))
        return mounts

    def _file_input(self, file):
        """Return how C mounts a file that a task reads, given by its identity, sandbox path, and the Task that writes it,
        or None."""
        identity, path, source = file
        if source is not None:
            return (source._node, source._outputs[identity[2]].output, 0, None, path)
        return self._mount(identity[1], path, capi.VINE_GRAPH_FILE_URL if identity[0] == "url" else 0)

    def _standalone_inputs(self):
        """Return how C mounts the files that a Python task that runs as a standard task loads at start: what
        library.run_standalone() prepares from, the shared objects, the cached edata, and the library files under their
        library names."""
        if self._standalone is None:
            context = os.path.join(self._work_dir, library.STANDALONE)
            with open(context, "wb") as stream:
                cloudpickle.dump(self._context(), stream)
            self._standalone = [self._mount(path, name)
                                for path, name in ((context, library.STANDALONE), *self._files.items())]
        return self._standalone

    def _manifest_entry(self, value, entries, held, inline, mounts):
        """Return how the manifest of a task refers to its function or an argument value. entries maps the id of each
        object the task passes to its entry, so an object passed as several arguments is staged once."""
        kind = type(value)
        if kind is _Ref and not value.steps:
            return (value.key,)
        if kind in _REFERENCE_TYPES:
            return value
        if kind in _LITERAL_TYPES and (kind is not str or len(value) <= INLINE_LIMIT):
            inline.append(value)
            return len(inline) - 1
        entry = entries.get(id(value))
        if entry is None:
            entry = entries[id(value)] = self._stage_argument(value, held, inline, mounts)
        return entry

    def _stage_argument(self, value, held, inline, mounts):
        """Return how the manifest refers to the function or an argument of a task: the index of its bytes in inline
        when it is small, or else the sandbox name of its staged file, which is added to mounts. What an earlier task that
        may still run staged of the same object is used again, and is added to held."""
        gone = []
        with self._staging:
            staged = self._find_staged(value, held, gone)
        gone.clear()
        if staged is None:
            with self._lock:
                self._last_number += 1
                name = f"vine-graph-edata-{self._last_number}"
            target = _Serialized(os.path.join(self._work_dir, name), INLINE_LIMIT)
            try:
                self._pickler.dump(value, target)
                target.close()
            except BaseException:
                target.discard()
                raise
            if target.stream is not None:
                file = _capi.vine_graph_executor_add_file(self._executor, target.path, capi.VINE_GRAPH_FILE_OWNED)
                staged = _Staged(value, name, target.path, file, None)
            elif isinstance(value, _SHARED_INLINE_TYPES):
                staged = _Staged(value, None, None, 0, bytes(target.buffer))
            else:
                inline.append(bytes(target.buffer))
                return len(inline) - 1
            with self._staging:
                staged.holders = 1
                self._staged[id(value)] = staged
                held.append(staged)
        if staged.name is None:
            inline.append(staged.data)
            return len(inline) - 1
        if staged.file:
            mounts.append((0, 0, staged.file, None, staged.name))
        return staged.name

    def _find_staged(self, value, held, gone):
        """Return what was staged of an object and is still in use, and count held as one more that holds it."""
        self._sweep(gone)
        staged = self._staged.get(id(value))
        if staged is None or (not staged.holders and self._forget_idle(staged, gone)):
            return None
        staged.holders += 1
        held.append(staged)
        return staged

    def _forget(self, node, held):
        if held:
            self._dropped.append((node, held))
            gone = []
            # The collection that ends here may have begun in a call that has the lock, which then sweeps itself.
            with self._staging:
                if self._staging._recursion_count() == 1:
                    self._sweep(gone)

    def _sweep(self, gone):
        """Take in which Tasks were collected, and forget some of the objects that no task needs anymore. Those go to gone,
        which the caller frees after it gave the lock back, since freeing an object may run code of the program. Called
        with the lock of the staged objects held, as _find_staged() and _forget_idle()."""
        dropped, idle = self._dropped, self._idle
        while dropped:
            node, held = dropped.popleft()
            for staged in held:
                staged.holders -= 1
                staged.node = max(staged.node, node)
                if not staged.holders and not staged.idle:
                    staged.idle = True
                    idle.append(staged)
        for _ in range(min(len(idle), 4)):
            staged = idle.popleft()
            staged.idle = False
            if not staged.holders and not self._forget_idle(staged, gone):
                staged.idle = True
                idle.append(staged)

    def _forget_idle(self, staged, gone):
        """Forget an object that no Task holds, unless the last task that passed it still runs, as tasks do that a program
        submits in a loop without keeping their Tasks. Return whether it is forgotten. C deletes its file once no task can
        run again that reads it."""
        if _capi.vine_graph_executor_get_state(self._executor, staged.node) == _RUNNING:
            return False
        if self._staged.get(id(staged.value)) is staged:
            del self._staged[id(staged.value)]
            if staged.file:
                _capi.vine_graph_executor_drop_file(self._executor, staged.file)
        gone.append(staged)
        return True

    # Steps.

    def _do(self, node, step):
        if type(step) is _StoreWrite:
            self._write_entry(step)
            self._end_step(node)
            return
        sources = _references(step)

        def load_task_result(key):
            return _load_result(sources[key], self._read_input(sources[key]._node, 0))

        def file_path(identity):
            if identity[0] != "output":
                return identity[1]
            source = sources[identity[1]]
            fetched = self._read_input(source._node, source._outputs[identity[2]].output)
            if not isinstance(fetched, bytes):
                return fetched
            path = os.path.join(self._work_dir, f"expand-{source._node}-{os.path.basename(identity[2])}")
            _place(fetched, path)
            return path

        self._expand(step, load_task_result, file_path, _NO_CONTEXT)

    def _plan_gather(self, task, tasks):
        gather = Function(library.gather, *tasks)
        gather._flags |= _READ
        return 0, self._stage_call(gather, task)

    def _read_input(self, node, output):
        """Return an output that the step of a node reads, which C brought before it handed the step out."""
        while True:
            fetched, status = self._read(node, output, 0, 1000)
            if status == capi.VINE_GRAPH_READ_DONE:
                return fetched
            if status != capi.VINE_GRAPH_READ_WAITING:
                self.check_running()
                raise RuntimeError("a result that it reads was lost")

    def _write_entry(self, step):
        try:
            self._store.write(step.key, [(name, self._read_input(step.node, output))
                                         for output, name in enumerate(step.names)])
        except Exception as error:
            if self._closed:
                return
            print(f"vine_graph: the store could not keep the result of {step.label}: {error}", file=sys.stderr,
                  flush=True)

    # Results.

    def _read(self, node, output, keep, timeout):
        """Return an output as its bytes, when it is small, or a local path, and the vine_graph_read_t of the call."""
        status, fetched, executable = _capi.vine_graph_executor_read(self._executor, node, output, keep, timeout)
        return _Executable(fetched) if executable and isinstance(fetched, bytes) else fetched, status

    def fetch(self, task, output, timeout):
        """Return an output of a task as bytes or a local path, or None when it did not come within timeout milliseconds,
        or when the task turns out not to have completed."""
        fetched, status = self._read(task._node, output, 1, timeout)
        if status == capi.VINE_GRAPH_READ_DONE:
            return fetched
        if status == capi.VINE_GRAPH_READ_STOPPED:
            self.check_running()
        if status == capi.VINE_GRAPH_READ_WAITING or self.state(task) != _COMPLETED:
            return None
        if status == capi.VINE_GRAPH_READ_FAILED:
            raise task._executor._lost_error(task)
        what = "result" if output == 0 else f"output file {task.outputs[output - len(task._outputs)]!r}"
        raise TaskError(f"task {_label(task)} completed, but its Worker cannot send its {what}, which is or holds a "
                        f"file that the Worker cannot read, a dangling link, or a FIFO, socket, or device", task, task,
                        "result")

    def keep_file(self, task, name, fetched):
        """Return a local path that stays after close of a file that a task wrote, linked or copied out of the vault."""
        # The node tells the file apart from those of the other tasks that the Executor runs.
        local = os.path.join(self._output_directory(),
                             self._file_task_path(("fetched", task._node, name), os.path.basename(name)))
        if not os.path.lexists(local):
            if isinstance(fetched, bytes):
                _place(fetched, local)
            elif os.path.isdir(fetched):
                shutil.copytree(fetched, local, symlinks=True, copy_function=_link_or_copy)
            else:
                _link_or_copy(fetched, local)
        local = os.path.abspath(local)
        self._keep_paths.add(local)
        return local

    # The run.

    def _stats(self):
        """Return the vine_graph_stats of the run, which the thread that runs it reads when it comes around."""
        stats = capi.vine_graph_stats()
        while capi.vine_graph_executor_get_stats(self._executor, 500, stats) != 0:
            self.check_running()
        return stats

    def capacity(self):
        """Return (Workers, cores, MB of memory, GPUs) connected, read about once a second."""
        now = time.monotonic()
        known = self._capacity
        if known is None or now - known[0] >= 1:
            # The capacity lies in the structure that holds it.
            stats = self._stats()
            capacity = stats.capacity
            known = self._capacity = (now, (capacity.workers, capacity.cores, capacity.memory, capacity.gpus))
        return known[1]

    def stats(self):
        """Return the makespan in seconds, the number of recovery tasks, how far durability lags behind
        completions (struct vine_graph_durability), and what the vault holds."""
        self.check_open()
        stats = self._stats()
        return {"makespan": stats.makespan_us / 1e6, "recovery_tasks": stats.recovery_tasks,
                "durability": _fields(stats.durability, "exposed", "pending", "output_rate", "lag", "large_rate",
                                      "large_capacity", "cut"),
                "vault": _fields(stats.vault, "bytes", "memory_bytes", "reserved", "entries", "memory_entries",
                                 "requests", "admitted", "stored", "failed", "removed")}

    def _explain(self, error):
        """Return why the run stopped as a whole, with what Python tasks need on Workers, and the end of the log of the
        last instance of a library that kept dying, when the Manager keeps library logs (watch-library-logfiles)."""
        if "library" not in error and "runner" not in error:
            return error
        error = (f"{error.rstrip()}\nWorkers need the Python environment of this program, and reach its local modules and "
                 f"files only through library_files.")
        try:
            directory = os.path.join(self._manager.runtime_directory, "library-logs")
            names = [name for name in os.listdir(directory) if LIBRARY_LOG_NAME.fullmatch(name)]
            path = os.path.join(directory, max(names, key=lambda name: int(LIBRARY_LOG_NAME.fullmatch(name)[1])))
            with open(path, "rb") as stream:
                stream.seek(0, os.SEEK_END)
                stream.seek(max(stream.tell() - COMMAND_ERROR_TAIL, 0))
                log = stream.read().decode("utf-8", "replace").strip()
        except (OSError, ValueError, AttributeError):
            return error
        return f"{error}\nThe log of its last instance ({path}) ends with:\n{log}"


def _free_manager(manager, work_dir):
    """Free the Manager of a run that ended, and remove what its runner wrote for itself."""
    if work_dir is not None:
        shutil.rmtree(work_dir, ignore_errors=True)
    if manager is not None:
        manager._free()


def _fields(structure, *names):
    """Return fields of a C structure as a dictionary."""
    return {name: getattr(structure, name) for name in names}


def _store_names(task):
    """Return the names in a store entry of the outputs of a task of cache=True, in their order: its result, the
    selections that its readers mount, and its declared files."""
    return (_store_module.RESULT, *map(_store_module.Store.selection_name, task._chains or ()),
            *(os.path.join(_store_module.FILES, path) for path in task._outputs or ()))


def _writes_unread_file(task, readers):
    """Return whether a task declared a file that none of readers, the tasks submitted with it that read it, reads."""
    read = {ref.path for reader in readers or () for ref in reader._reads or ()
            if type(ref) is _FileRef and ref.key == task.key}
    return len(read) < len(task._outputs)


def _remove_files(root):
    """Remove the files under a run-info template directory, keeping its directories."""
    for directory, _, files in os.walk(root):
        for name in files:
            try:
                os.remove(os.path.join(directory, name))
            except FileNotFoundError:
                pass
