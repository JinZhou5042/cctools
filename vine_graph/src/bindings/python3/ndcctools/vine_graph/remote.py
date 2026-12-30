# Copyright (C) 2025- The University of Notre Dame
# This software is distributed under the GNU General Public License.
# See the file COPYING for details.

"""The runner of an Executor on TaskVine Workers (_Remote). It owns a Manager, and gives the C executor the library that
runs Python tasks on Workers. What is left to do here is to turn tasks into command lines and files, to share the
serialized objects that several tasks pass, and to run builders of Expands."""

import collections
import contextlib
import hashlib
import itertools
import os
import shutil
import subprocess
import sys
import time
import types
import uuid

import cloudpickle

from . import digest as _digest_module, library
from .task import Command, Expand, Function, TaskError, _COMPLETED, _Executable, _Lasting, _READ, _RUNNING, _Symbol, _label
from .runner import _capi, _check_task, _load_result, _Lock, _open_lock, _open_runners, _Runner, capi

# The shell command line of a Python task that runs as a standard task, as a task of a Function with GPUs does
# (library.run_standalone()). The shell does not exec Python, so a Python killed by signal N exits with 128 + N, which C
# tells apart from an exit status.
_STANDALONE_LINE = "python -c 'from ndcctools.vine_graph import library; library.run_standalone()'"

# Bytes up to which a serialized function or argument travels inside the manifest of its task. Larger objects become
# staged files, which every task that passes the same object shares. A file takes at least one 4 KiB page on disk, so a
# smaller object is never cheaper as a file.
INLINE_LIMIT = 4096

# Small objects whose serialization tasks share by identity, like staged files: functions and classes. Every other small
# object is serialized for each task, so a mutable argument changed between runs reaches later tasks.
_SHARED_INLINE_TYPES = (types.FunctionType, type)

# Immutable values that the manifest holds as they are: numbers, None, and strings. Bytes are serialized, so the library
# tells an object it loads from a value it takes as it is.
_LITERAL_TYPES = frozenset((int, float, bool, complex, type(None), str))

# The most cores that the Worker which an Executor starts on this computer gets.
LOCAL_CORES = 8

# A Worker on this computer that ended sooner than this many seconds after its start cannot run here.
_WORKER_START = 5


def _local_cores():
    """Return how many cores the Worker on this computer gets: all that this process may use, and at most LOCAL_CORES."""
    return min(LOCAL_CORES, len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1)


class _LocalWorker:
    """The Worker on this computer that an Executor starts when it was told no port and no name. It ends with the
    connection to the Manager and with this process, so none is left behind, whatever stops the program."""

    def __init__(self, port, ssl, log):
        self._log = log  # the file that gets what the Worker prints
        self._lock = _Lock()  # of the members below, so that no Worker starts after close()
        self._closed = False
        self._process = None
        self._start_time = None
        # Tasks need the Python of this program, whose directory the PATH of a notebook may lack.
        path = os.pathsep.join((os.path.dirname(sys.executable), os.environ.get("PATH", os.defpath)))
        program = shutil.which("vine_worker", path=path)
        if program is None:
            raise FileNotFoundError("the Executor found no vine_worker to start on this computer, neither beside this "
                                    "Python nor in PATH")
        self._environment = {**os.environ, "PATH": path}
        # However long the program has no task for it, the Worker stays, since it holds results.
        self._command = [program, "localhost", str(port), "--cores", str(_local_cores()), "--single-shot",
                         "--parent-death", "--timeout", str(10 * 365 * 86400), *(["--ssl"] if ssl else [])]
        self._start()

    def _start(self):
        # In a session of its own it gets no interrupt of the terminal, which stops a wait and leaves the tasks running.
        with open(self._log, "wb") as log:
            self._start_time = time.monotonic()
            self._process = subprocess.Popen(self._command, stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                             env=self._environment, start_new_session=True)

    def check(self):
        """Start another Worker when this one ended, as when the system killed it, or raise when it cannot run here."""
        with self._lock:
            if self._closed or self._process.poll() is None:
                return
            if time.monotonic() - self._start_time < _WORKER_START:
                with open(self._log, errors="replace") as log:
                    raise RuntimeError(f"the Worker on this computer ended with status {self._process.returncode}: "
                                       f"{log.read()[-1000:].strip()}")
            self._start()

    def close(self):
        """Stop the Worker with the tasks that it still runs, and wait until it is gone."""
        with self._lock:
            self._closed = True
            self._process.terminate()
            try:
                self._process.wait(10)
            except subprocess.TimeoutExpired:
                self._process.kill()
                self._process.wait()


class _Staged:
    """A serialized object that tasks share by its identity. It holds the object, which keeps the id from being used
    again."""

    __slots__ = ("value", "name", "path", "data", "holders", "node", "idle", "digest")

    def __init__(self, value, name, path, data):
        self.value = value
        self.name = name  # its name in sandboxes, or None when it travels in manifests
        self.path = path  # its local file, or None
        self.data = data  # its bytes when it travels in manifests, or None
        self.holders = 0  # how often Tasks that exist pass it
        self.node = 0  # the latest node that passed it, of the Tasks that are gone
        self.idle = False  # it is in the queue of those that no Task held
        self.digest = None  # its digest for a later run, or the NotCacheable that it raised, once a task needed it


class _Remote(_Runner):
    """The runner of an Executor on TaskVine Workers that connect to port, or to the Manager named name through the
    catalog, or, without both, on one Worker that it starts on this computer. The library on each Worker imports
    library_modules and loads shared when it starts. Command tasks run as standard TaskVine tasks. The other arguments
    are those of the Executor."""

    def __init__(self, port=None, name=None, *, output_dir="./outputs", library_modules=(), library_files=None,
                 shared=None, params=None, ssl=None, staging_path=None,
                 run_info_path="vine-run-info", run_info_template=None, store=None, resume=None):
        super().__init__(output_dir, shared, store)
        if store is not None or resume is not None:
            self._digests = _digest_module.Digests(library_files, self._staged_copy, resume is not None)
        self.name = name  # the name of the Manager in the catalog, or None
        self._numbers = itertools.count(1)  # of staged objects, which names them in sandboxes
        self._worker = None  # _LocalWorker, or None
        self._claimed = False  # it is the one runner on Workers of the process, until it is closed
        self._work_dir = None  # what the runner writes for itself, which goes with the run
        # What the library and a Python task that runs as a standard task load: modules, {local path: sandbox name}
        self._modules = [_module_name(module) for module in library_modules]
        self._files = {os.path.abspath(path): name for path, name in (library_files or {}).items()}
        self._standalone = None  # how C mounts what such a standard task loads, declared for the first of them
        self._staged = {}  # id of an object -> _Staged
        self._idle = collections.deque()  # _Staged that no Task held
        # (node, _Staged that it passed) of Tasks that were collected, whichever thread did
        self._dropped = collections.deque()
        self._staging = _Lock()  # of the holders of staged objects, and of the queue of idle ones
        self._capacity = None  # (time, what capacity() returned)
        own = port is None and name is None
        try:
            for local in self._files:
                if not os.path.exists(local):
                    raise FileNotFoundError(f"Local file {local} not found")
            if port is None:
                port = 0 if own else capi.VINE_GRAPH_DEFAULT_PORT
            self._close_executor_on(port, own)
            self._claim_slot()
            if run_info_path and run_info_template:
                _remove_files(os.path.join(run_info_path, run_info_template))
            self._open(_options_of(port, name, ssl, staging_path, run_info_path, run_info_template, resume))
            self._work_dir = capi.vine_graph_executor_get_directory(self._executor)
            for setting, value in (params or {}).items():
                capi.vine_graph_executor_tune(self._executor, setting, str(value))
            self._install_library()
            if own:
                self._worker = _LocalWorker(self.port, ssl, os.path.join(self._work_dir, "worker.log"))
        except BaseException:
            self.close(True)
            raise

    def _close_executor_on(self, port, own):
        """Close the Executor that is open on a port which a new one takes, or that has a Worker of its own when the new
        one gets its own too, as rerunning a notebook cell makes, and go on with every close that an interrupt stopped."""
        with _open_lock:
            others = [other for other in _open_runners if other is not self and other._process == self._process]
        for other in others:
            if not other.closed and other.port is not None and (
                    getattr(other, "_worker", None) is not None if own else other.port == port):
                print(f"vine_graph: closing the open Executor on port {other.port}", file=sys.stderr)
                other._closed_for_port = other.port
            if other.closed or other._closed_for_port is not None:
                other.close()

    def _claim_slot(self):
        """Make this runner the one open runner on Workers of the process, or raise RuntimeError naming the open one."""
        with _open_lock:
            for other in _open_runners:
                # An Executor that a fork brought here belongs to the parent.
                if isinstance(other, _Remote) and other is not self and other._claimed and \
                        other._process == self._process:
                    where = "starting" if other.port is None else f"port {other.port}"
                    raise RuntimeError(f"Another Executor ({where}) is still open in this process; close it first. "
                                       "One Executor runs any number of tasks at once.")
            self._claimed = True

    def _install_library(self):
        """Give C the library, which calls library.prepare() when it starts on a Worker and library.run_node() for each
        task."""
        if self._shared:
            path = os.path.join(self._work_dir, library.SHARED)
            with open(path, "wb") as stream:
                cloudpickle.dump(self._shared, stream)
            self._files[path] = library.SHARED
            # Workers load the shared objects from the library's file, so this process keeps only their names.
            self._shared = dict.fromkeys(self._shared)
        # Loading poncho takes time, which a program without an Executor on Workers does not need.
        from ndcctools.poncho import package_serverize

        # An Executor never reaches a library of an earlier one that Workers have not removed yet.
        name = f"vine-graph-{uuid.uuid4().hex}"
        code, info = (os.path.join(self._work_dir, file) for file in ("library_code.py", "library_info.clpk"))
        package_serverize.generate_library(
            library_cache_path=self._work_dir, library_code_path=code, library_env_path=None, library_info_path=info,
            functions=[library.run_node], library_name=name, need_pack=False, exec_mode="fork",
            library_context_info=[library.prepare, self._context(), {}])
        files = {code: "library_code.py", info: "library_info.clpk", **self._files}
        if _capi.vine_graph_executor_set_library(self._executor, library.run_node.__name__, (
                name, "python library_code.py", None, 0, (), _mounts(files), None,
                None)) != 0:
            raise RuntimeError("could not install the library that runs Python tasks")

    def _context(self):
        """Return the arguments of library.prepare()."""
        return [self._modules, library.SHARED if self._shared else None, library.runtime_identity()]

    def nothing_ended(self):
        if self._worker is not None:
            self._worker.check()

    def _release(self):
        if self._worker is not None:
            self._worker.close()
        self._staged.clear()
        self._idle.clear()
        self._dropped.clear()
        self._claimed = False

    @property
    def port(self):
        """The port Workers connect to."""
        return capi.vine_graph_executor_get_port(self._executor) or None

    # Submission.

    def _chains(self, task, readers):
        """Return the distinct selections of a task's result that readers, the tasks submitted with it that read it, read
        at exactly one place. The task writes each to a file of its own, which those readers mount instead of the whole
        result. A reader submitted later mounts such a file when it reads the same selection, and the whole result
        otherwise."""
        if not readers or not isinstance(task, Function):
            return None
        chains = {}
        for reader in readers:
            entry = (reader._selections or {}).get(task.key)
            if entry is not None and entry[0] is not None and entry[0] not in chains:
                number = len(chains) + 1
                name = hashlib.sha256(repr(entry[0]).encode()).hexdigest()[:32]
                chains[entry[0]] = (number, entry[1], f"vine-graph-selection-output-{name}")
        return chains or None

    def _plan(self, task, readers):
        _check_task(task, self._shared)
        if isinstance(task, Expand):
            # Its builder runs here once C brought what it reads, and finds local files where they are.
            reads = [(parent._node, 0) for parent in task._results]
            reads.extend((file.task._node, file.output) for wire, file in task._reads.items() if wire[0] == "output")
            inputs = _step_inputs(reads)
            inputs.extend((0, 0, wire[1], None, None) for wire in task._reads if wire[0] == "input")
            return None, capi.VINE_GRAPH_TASK_CLIENT, inputs, None
        names = self._file_names(task)
        inputs = [(file.task._node, file.output, None, None, names[wire]) if wire[0] == "output" else
                  (0, 0, wire[1], None, names[wire]) for wire, file in task._reads.items()]
        flags = 0
        if isinstance(task, Command):
            command, results = self._command_line(task, "python3", names)
            # In the order of the tasks it reads, so a local runner knows the task by the same entry of the store.
            places = {parent: place for place, parent in enumerate(task._results)}
            inputs.extend((source._node, output, None, None, path) for path, (source, output) in
                          sorted(results.items(), key=lambda item: places[item[1][0]]))
        else:
            command = None
            inputs.extend(self._stage_call(task, task, names))
            if task.gpus:
                # A Python task with GPUs runs as a standard task, which loads what the library loads when it starts, from
                # files of the same names.
                command = _STANDALONE_LINE
                flags |= capi.VINE_GRAPH_TASK_RUNNER
                inputs.extend(self._standalone_inputs())
        # Only the program can ask for a file that no task reads, so the outputs of its task are kept. C keeps a task that
        # no task read yet, and leaves the rest to the release rule.
        if task._outputs and _writes_unread_file(task, readers):
            flags |= capi.VINE_GRAPH_TASK_WANTED
        return command, flags, inputs, None

    def _add_parts(self, task, specification):
        """Add to the entry that the store has for a task the selections of its result that its readers mount and the
        entry lacks, as when another program read others. Every program writes the same bytes, and renames them."""
        entry = _capi.vine_graph_executor_look_up(self._executor, specification)
        if entry is None:
            return
        result = None
        for _, steps, name in task._chains.values():
            path = os.path.join(entry, name)
            if os.path.exists(path):
                continue
            temporary = f"{path}-{uuid.uuid4().hex}"
            try:
                if result is None:
                    result = library.load_result(os.path.join(entry, "0"))
                library.save_selection(temporary, result, steps)
                os.rename(temporary, path)
            except Exception:
                with contextlib.suppress(OSError):
                    os.unlink(temporary)
                return  # the task runs, as without an entry

    def _stage_call(self, task, holder, names):
        """Stage the function, arguments, and manifest of a call, which the Task holder keeps, and return what it mounts
        besides its files, which names names (_file_names())."""
        held = holder._held = []
        digested = self._digests is not None and self._digests.needed(task)
        mounts = []
        objects = []
        entries = {}  # id of an object -> its entry in the manifest, so one passed as several arguments is staged once

        def entry(value):
            """Return how the manifest refers to the function or an argument (library._call())."""
            if isinstance(value, _Symbol):
                return value._wire()
            known = entries.get(id(value))
            if known is not None:
                return known
            data = value
            if type(value) not in _LITERAL_TYPES or (type(value) is str and len(value) > INLINE_LIMIT):
                staged = self._stage(value, held, digested)
                data = staged.data
                if data is None:
                    mounts.append((0, 0, staged.path, None, staged.name))
                    entries[id(value)] = staged.name
                    return staged.name
            objects.append(data)
            entries[id(value)] = len(objects) - 1
            return len(objects) - 1

        args = [entry(value) for value in task._args]
        kwargs = {name: entry(value) for name, value in task._kwargs.items()}
        # A result that the task reads at exactly one place, through a selection, is selected, and the task mounts the
        # producer's file of that selection when the producer writes one, instead of the whole result.
        selected = dict.fromkeys(task._selections or ())
        inputs = {}
        for parent in task._results:
            output = self._selected_output(task, parent)
            path = f"vine-graph-{'result' if output is None else 'selection'}-{parent._node}"
            mounts.append((parent._node, output or 0, None, None, path))
            (inputs if output is None else selected)[parent.key] = path
        manifest = {
            "objects": objects,
            "callable": entry(task._func),
            "args": args,
            "kwargs": kwargs,
            "inputs": inputs,
            "selected": selected,
            "selections": [(steps, path) for _, steps, path in (task._chains or {}).values()],
            "files": names,
            # The tasks whose results are text.
            "texts": [parent.key for parent in task._results if isinstance(parent, Command)],
            # The files that the function writes, which the library checks for after the call.
            "outputs": tuple(task._outputs or ()),
        }
        if task._settings.retries:
            # The exceptions after which the library tells C that the task may be tried again.
            manifest["retry_on"] = task._settings.retry_on
        mounts.append((0, 0, None, cloudpickle.dumps(manifest), library.MANIFEST))
        return mounts

    def _standalone_inputs(self):
        """Return how C mounts the files that a Python task that runs as a standard task loads at start: what
        library.run_standalone() prepares from, the shared objects, and the library files under their library names."""
        if self._standalone is None:
            context = os.path.join(self._work_dir, library.STANDALONE)
            with open(context, "wb") as stream:
                cloudpickle.dump(self._context(), stream)
            self._standalone = _mounts({context: library.STANDALONE, **self._files})
        return self._standalone

    def _stage(self, value, held, digested=False):
        """Return the _Staged of the function or an argument of a task, which is added to held when tasks share it. What
        an earlier task that may still run staged of the same object is used again. With digested set, it is staged anew
        when no digest was made of it then, since the object may have changed and a digest must tell what runs."""
        gone = []
        with self._staging:
            staged = self._find_staged(value, held, gone, digested)
        gone.clear()
        if staged is not None:
            return staged
        # The data of a large array is a piece of its own, which is not copied.
        pieces = []
        cloudpickle.dump(value, types.SimpleNamespace(write=pieces.append))
        if sum(memoryview(piece).nbytes for piece in pieces) <= INLINE_LIMIT:
            staged = _Staged(value, None, None, b"".join(pieces))
            if not isinstance(value, _SHARED_INLINE_TYPES):
                return staged
        else:
            name = f"vine-graph-edata-{next(self._numbers)}"
            path = os.path.join(self._work_dir, name)
            try:
                with open(path, "wb") as stream:
                    stream.writelines(pieces)
            except BaseException:
                _unlink(path)
                raise
            staged = _Staged(value, name, path, None)
        with self._staging:
            staged.holders = 1
            self._staged[id(value)] = staged
            held.append(staged)
        return staged

    def _staged_copy(self, value):
        """Return the _Staged of an object that tasks share, or None."""
        with self._staging:
            return self._staged.get(id(value))

    def _find_staged(self, value, held, gone, digested):
        """Return what was staged of an object and is still in use, and count held as one more that holds it."""
        self._sweep(gone)
        staged = self._staged.get(id(value))
        if staged is None or (digested and staged.digest is None) or \
                (not staged.holders and self._forget_idle(staged, gone)):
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
        if staged.path:
            _capi.vine_graph_executor_drop_file(self._executor, staged.path)
            staged.path = None
        gone.append(staged)
        return True

    # Steps.

    def _do(self, node, task):
        self._expand(task)

    def _load(self, task):
        return _load_result(task, self._read_input(task._node, 0))

    def _output_path(self, file):
        fetched = self._read_input(file.task._node, file.output)
        if not isinstance(fetched, bytes):
            return fetched
        path = os.path.join(self._work_dir, f"expand-{file.task._node}-{os.path.basename(file.name)}")
        self.save(fetched, path)
        return path

    def _plan_gather(self, task, tasks):
        # A task that the library runs takes the place of the Expand, which has no further step.
        gather = Function(library.gather, *tasks)
        gather._flags |= _READ
        mounts, digest = self._stage_call(gather, task, {}), self._digest(gather)
        del self._steps[task._node]
        return 0, mounts, digest

    def _read_input(self, node, output):
        """Return an output that the step of a node reads, which C brought before it handed the step out."""
        while True:
            fetched, status = self._read(node, output, 0, 1000)
            if status == capi.VINE_GRAPH_WAIT_DONE:
                return fetched
            if status != capi.VINE_GRAPH_WAIT_TIMEOUT:
                self.check_running()
                raise RuntimeError("a result that it reads was lost")

    # Results.

    def _read(self, node, output, keep, timeout):
        """Return an output as its bytes, when it is small, or a local path, and the vine_graph_wait_t of the call."""
        status, fetched, executable, lasting = _capi.vine_graph_executor_read(self._executor, node, output, keep, timeout)
        if executable:
            fetched = _Executable(fetched)
        elif lasting:
            fetched = _Lasting(fetched)
        return fetched, status

    def fetch(self, task, output, timeout):
        """Return an output of a task as bytes or a local path, or None when it did not come within timeout milliseconds,
        or when the task turns out not to have completed."""
        fetched, status = self._read(task._node, output, 1, timeout)
        if status == capi.VINE_GRAPH_WAIT_DONE:
            return fetched
        if status == capi.VINE_GRAPH_WAIT_STOPPED:
            self.check_running()
        if status != capi.VINE_GRAPH_WAIT_FAILED or self.state(task) != _COMPLETED:
            return None
        failure = self.failure(task)
        if failure is None or failure.kind != capi.VINE_GRAPH_FAILURE_OUTPUT:
            raise task._executor._lost_error(task)
        what = "result" if output == 0 else f"output file {self._outputs(task)[output]!r}"
        raise TaskError(f"task {_label(task)} completed, but its Worker cannot send its {what}, which is or holds a "
                        f"file that the Worker cannot read, a dangling link, or a FIFO, socket, or device", task, task,
                        "result")

    # The run.

    def _stats(self):
        """Return the vine_graph_stats of the run, which the thread that runs it reads when it comes around."""
        stats = capi.vine_graph_stats()
        while capi.vine_graph_executor_get_stats(self._executor, 500, stats) != capi.VINE_GRAPH_WAIT_DONE:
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
                "durability": _fields(stats.durability), "vault": _fields(stats.vault)}

    def _explain(self, error):
        """Return why the run stopped as a whole, with what Python tasks need on Workers when they could not start."""
        if "could not start" not in error and "failed to start" not in error:
            return error
        return (f"{error.rstrip()}\nWorkers need the Python environment of this program, and reach its local modules and "
                f"files only through library_files.")


def _options_of(port, name, ssl, staging_path, run_info_path, run_info_template, resume):
    """Return the vine_graph_options of an Executor."""
    if isinstance(port, int):
        low, high = port, port
    else:
        try:
            low, high = port
        except (TypeError, ValueError):
            raise ValueError("port takes a port, or a pair of the lowest and the highest one") from None
    options = capi.vine_graph_options()
    options.low_port, options.high_port = low, high
    options.name = name
    options.ssl = bool(ssl)
    if ssl and ssl is not True:
        options.ssl_key, options.ssl_cert = map(os.fspath, ssl)
    # Files are named there, which the working directory of the program must not change.
    options.staging_path = None if staging_path is None else os.path.abspath(staging_path)
    options.run_info_path = None if run_info_path is None else os.fspath(run_info_path)
    options.run_info_template = run_info_template
    options.resume_path = None if resume is None else os.path.abspath(os.path.expanduser(os.fspath(resume)))
    return options


def _fields(structure):
    """Return the fields of a C structure as a dictionary."""
    return {name: getattr(structure, name) for name, member in vars(type(structure)).items()
            if isinstance(member, property) and name != "thisown"}


def _mounts(files):
    """Return how C mounts local files, given as {path: sandbox name}."""
    return [(0, 0, path, None, name) for path, name in files.items()]


def _step_inputs(reads):
    """Return the inputs of a client node that reads outputs, given as (node, output)."""
    return [(node, output, None, None, f"vine-graph-input-{number}") for number, (node, output) in enumerate(reads)]


def _module_name(module):
    """Return the name of a module given as a module object or a name."""
    if isinstance(module, types.ModuleType):
        return module.__name__
    if isinstance(module, str) and module:
        return module
    raise TypeError(f"library_modules takes modules or module names, not {module!r}")


def _writes_unread_file(task, readers):
    """Return whether a task declared a file that none of readers, the tasks submitted with it that read it, reads."""
    return any(not any(file._wire() in reader._reads for reader in readers) for file in task._outputs.values())


def _unlink(path):
    try:
        os.remove(path)
    except FileNotFoundError:
        pass


def _remove_files(root):
    """Remove the files under a run-info template directory, keeping its directories."""
    for directory, _, files in os.walk(root):
        for name in files:
            _unlink(os.path.join(directory, name))
