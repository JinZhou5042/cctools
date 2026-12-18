# Copyright (C) 2025- The University of Notre Dame
# This software is distributed under the GNU General Public License.
# See the file COPYING for details.

"""What both runners of an Executor share: the C bindings, the submission of tasks to the C executor, which owns
everything that is true about a task afterwards, the steps that this process does for it, serialization, and how sandboxes
name files and commands. _Workers (workers.py) runs tasks on TaskVine Workers and _Local (local.py) in this process."""

import atexit
import base64
import contextlib
import ctypes
import errno
import importlib.util
import io
import math
import os
import queue
import shlex
import shutil
import _signal
import signal
import _thread
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import weakref
from pathlib import Path

import cloudpickle

# The binding of the C executor has no TaskVine of its own and takes that of _cvine, the binding of the TaskVine Python
# API, whose symbols are made global here. The library is found by its path, without importing that API, and a program
# that imports it too gets the same library.
_taskvine = next(os.path.join(directory, "taskvine", "_cvine.so")
                 for directory in importlib.util.find_spec("ndcctools").submodule_search_locations
                 if os.path.exists(os.path.join(directory, "taskvine", "_cvine.so")))
ctypes.CDLL(_taskvine, mode=os.RTLD_NOW | os.RTLD_GLOBAL)

from . import vine_graph_capi as capi  # noqa: E402
from . import graph as _graph_module, library, store as _store_module  # noqa: E402
from .graph import (  # noqa: E402
    COMMAND_RESULT_LIMIT, URL, Command, File, Task, TaskError, _CACHE, _DEFAULT_OPTIONS, _FileRef,
    _LIVE, _NEW, _RUNNING, _Ref, _builder_runs, _clashes_with_output, _inherit, _kind, _label, _live_label,
    reserved_name, selection_key,
)

# The C functions themselves, without the generated Python wrappers, for the calls of every task.
_capi = capi._vine_graph_capi

# The setting of the Executor itself: a budget in bytes of function and argument objects of the first submission that
# the library on each Worker loads when it starts, so tasks do not fetch their files. Zero, the default, caches none.
EDATA_CACHE = "edata-cache"

# Milliseconds that one wait in C takes at most. A signal ends the wait at once when it reaches the thread that waits,
# and otherwise the thread sees it after this time.
WAIT_SLICE = 500


# Characters of standard error that the TaskError of a failed command keeps, from its end.
COMMAND_ERROR_TAIL = 4096


# Bytes of the longest file name, without its directory, that Linux file systems take (NAME_MAX).
_NAME_MAX = 255

# The Python code that the shell of a command task runs to read str() of a Python task's result, which the result file
# holds serialized. Workers run it with the python3 of their environment, and local runs with this interpreter.
_STR_RESULT = 'import sys, cloudpickle; sys.stdout.write(str(cloudpickle.load(open(sys.argv[1], "rb"))["Result"]))'
# The Python code that reads str() of a selection that its producer wrote to a file (library.save_selection()), and
# the code that selects from a whole result, that of a Python task or the text of a command, by the selection steps,
# serialized and encoded in base64. A selection that the result lacks raises in the command, as in a Python task.
_STR_SELECTION = ("import sys; from ndcctools.taskvine.vine_graph import library; "
                  "sys.stdout.write(str(library.load_selection(sys.argv[1])))")
_STR_SELECTED = ("import base64, sys, cloudpickle; from ndcctools.taskvine.vine_graph import library; "
                 "value = (library.load_text_result if sys.argv[2] == 'text' else library.load_result)(sys.argv[1]); "
                 "sys.stdout.write(str(library._select(value, cloudpickle.loads(base64.b64decode(sys.argv[3])))))")


class _Lock(_thread.RLock):
    """The reentrant lock of an Executor's shared state, which a KeyboardInterrupt never leaves held.

    Python raises an interrupt in the main thread after a built-in call returns, so with the built-in lock an interrupt
    right after a with statement took the lock, or right after Condition.wait() released it, leaves it held for good,
    and close() waits for the background thread forever. This lock gives the lock back when an interrupt stops the call
    that took it, and takes it back when one stops the release for a wait. Use it in with statements, not through the
    Condition, whose own __enter__ and __exit__ an interrupt may stop before they reach the lock."""

    __slots__ = ()

    def __enter__(self):
        count = self._recursion_count()
        try:
            self.acquire()
        except BaseException:
            # Another interrupt may stop this handler too, after any call in it, so it gives the lock back until no
            # interrupt stopped it.
            while True:
                try:
                    if self._recursion_count() > count:
                        self.release()
                    break
                except KeyboardInterrupt:
                    continue
            raise
        return True

    def _release_save(self):
        count = self._recursion_count()
        try:
            return _thread.RLock._release_save(self)
        except BaseException:
            # Condition.wait() releases the lock before its block that takes it back, and the with block around the
            # wait releases it again.
            if not self._is_owned():
                for _ in range(count):
                    self.acquire()
            raise


def _written_size(data):
    """Return the bytes of a piece that a pickler writes: bytes, or, for a large buffer such as the data of a NumPy
    array or a bytearray, a pickle.PickleBuffer, which has no len()."""
    if isinstance(data, bytes):
        return len(data)
    with memoryview(data) as view:
        return view.nbytes


class _Pickler:
    """The cloudpickle Picklers of the thread that creates them, reused for every object that thread serializes,
    because constructing one costs more than pickling a small object such as a manifest. dump() writes to a target,
    and dumps() returns bytes. Each dump starts and ends with an empty memo, so a Pickler keeps no object alive. Other
    threads, and a dump nested in another, use a Pickler of their own.

    A memo table keeps the capacity of its largest dump, and clearing it touches every slot, so a Pickler whose dump
    wrote more than LARGE_DUMP bytes, about 1,000 memo entries at most, is replaced by a new one."""

    LARGE_DUMP = 1 << 12

    def __init__(self):
        self._thread = threading.get_ident()
        self._target = None
        self._busy = False
        self._written = 0
        self._stream_pickler = cloudpickle.Pickler(self, protocol=cloudpickle.DEFAULT_PROTOCOL)
        self._buffer = io.BytesIO()
        self._bytes_pickler = cloudpickle.Pickler(self._buffer, protocol=cloudpickle.DEFAULT_PROTOCOL)

    def write(self, data):
        self._written += _written_size(data)
        return self._target.write(data)

    def dump(self, value, target):
        if self._busy or threading.get_ident() != self._thread:
            cloudpickle.dump(value, target, protocol=cloudpickle.DEFAULT_PROTOCOL)
            return
        self._target = target
        self._written = 0
        try:
            self._run(self._stream_pickler, value)
        finally:
            self._target = None
            if self._written > self.LARGE_DUMP:
                self._stream_pickler = cloudpickle.Pickler(self, protocol=cloudpickle.DEFAULT_PROTOCOL)

    def dumps(self, value):
        if self._busy or threading.get_ident() != self._thread:
            return cloudpickle.dumps(value, protocol=cloudpickle.DEFAULT_PROTOCOL)
        buffer = self._buffer
        # An interrupt may have ended an earlier dump between its own clean-up steps, so the buffer is emptied first:
        # leftover bytes would otherwise come first in the result, and the reader would load an earlier manifest.
        buffer.seek(0)
        buffer.truncate()
        try:
            self._run(self._bytes_pickler, value)
            return buffer.getvalue()
        finally:
            large = buffer.tell() > self.LARGE_DUMP
            buffer.seek(0)
            buffer.truncate()
            if large:
                self._buffer = io.BytesIO()
                self._bytes_pickler = cloudpickle.Pickler(self._buffer, protocol=cloudpickle.DEFAULT_PROTOCOL)

    def _run(self, pickler, value):
        self._busy = True
        # The memo is cleared before each dump too: an interrupt between the clean-up steps of an earlier dump may have
        # left it filled, and a dump that refers to memo entries of another pickle loads wrong objects or fails.
        pickler.clear_memo()
        pickler.globals_ref = {}
        try:
            pickler.dump(value)
        finally:
            self._busy = False
            pickler.clear_memo()
            # cloudpickle shares the globals of functions it pickles by value within one pickle.
            pickler.globals_ref = {}


# Held while a runner makes its run directory, which threads that ask for file paths may do at once, or removes an empty
# output directory, in which another one may be about to make its own.
_OUTPUT_DIRECTORIES = threading.Lock()


def _check_owner(task, executor):
    """Raise unless a live task is one of executor, whose tasks may read it."""
    owner = task._executor
    if owner is executor:
        return
    if owner._runner.closed:
        raise RuntimeError(f"{task!r} ran on an Executor that was closed, so its result is gone; make the task again "
                           f"to run it on this Executor")
    raise ValueError(f"{task!r} is live on another Executor, which holds its result; a task runs on the Executor of "
                     f"the tasks it reads")


# Marks a task that _collect() did not reach yet.
_UNSEEN = object()


def _collect(targets, executor):
    """Return (order, readers) for tasks that executor is to make live: order lists the tasks among targets, and
    among the tasks they read, directly or through others, that are not live, each once and after the tasks it reads,
    and readers maps each of them to the list of the tasks of order that read it, or to None. A live task ends the
    walk, since the tasks it reads are live, and one of another Executor raises. The walk keeps its own stack, so a
    chain of any depth is walked, and it visits each new task and each of its arguments once."""
    order = []
    readers = {}
    for target in targets:
        if target._flags & _LIVE:
            _check_owner(target, executor)
            continue
        if target in readers:
            continue
        readers[target] = None
        stack = [(target, iter(target._parents))]
        while stack:
            task, parents = stack[-1]
            for parent in parents:
                if parent._flags & _LIVE:
                    _check_owner(parent, executor)
                    continue
                known = readers.get(parent, _UNSEEN)
                if known is _UNSEEN:
                    readers[parent] = [task]
                    stack.append((parent, iter(parent._parents)))
                    break
                if known is None:
                    readers[parent] = [task]
                else:
                    known.append(task)
            else:
                stack.pop()
                order.append(task)
    return order, readers


def _no_shared(name):
    raise TypeError("the builder of an Expand runs in this process, where vg.Shared objects are not loaded")


def _references(task):
    """Return {key: Task} of the tasks a task reads, by the keys that the references in its arguments hold."""
    return {parent.key: parent for parent in task._parents}


class _Watch:
    """Tasks of which a thread waits for the next one that ends."""

    _watch = None

    def __init__(self, runner, flags=0):
        self._runner = runner
        self._watch = _capi.vine_graph_executor_watch(runner._executor, flags)
        if self._watch is None:
            raise MemoryError("could not wait for tasks")

    def __del__(self):
        self.close()

    def close(self):
        """End the watch, which ends its progress bar."""
        watch, self._watch = self._watch, None
        # The C executor goes with its runner.
        if watch is not None and self._runner._executor is not None:
            _capi.vine_graph_watch_delete(watch)

    def add(self, task):
        if _capi.vine_graph_watch_add(self._watch, task._node) != 0:
            raise RuntimeError(f"could not wait for {task!r}")

    def next(self, deadline, longest=WAIT_SLICE):
        """Return the node of the next task that ended, or 0 when none did in one slice of waiting. A run that ended raises
        instead of waiting for what never comes."""
        with self._runner.waiting():
            node = _capi.vine_graph_watch_next(self._watch, _milliseconds(deadline, longest))
        if not node:
            self._runner.check_running()
        return node


def _milliseconds(deadline, longest=WAIT_SLICE):
    """Return how long one wait in C may take."""
    if deadline is None:
        return longest
    return min(max(math.ceil((deadline - time.monotonic()) * 1000), 0), longest)


# Runners whose close did not end, changed only under _open_lock. They are closed before the interpreter ends its threads,
# which they wait for.
_open_runners = weakref.WeakSet()
_open_lock = _Lock()


@atexit.register
def _close_open_runners():
    for runner in list(_open_runners):
        try:
            runner.close()
        except Exception:
            pass


class _Runner:
    """What both runners share: the C executor, the submission of tasks, the steps that this process does for the run,
    the run directory, and how sandboxes name files. A subclass says what a task runs (_plan()), and what a step is
    (_do())."""

    port = None
    name = None
    # The port that another Executor took, which closed this runner, or None.
    _closed_for_port = None
    # The name of the thread that does the steps, and what it does first.
    _step_role = "vine-graph-steps"
    _set_up_steps = None
    _executor = None  # opaque C executor, until the runner is collected
    _released = True  # nothing is left to close

    def __init__(self, output_dir, shared, store):
        self._closed = False  # takes no more calls
        self._closing = _Lock()  # of the thread that closes the runner
        self._process = os.getpid()
        self._opening = None  # the C executor while it is opened
        self._driver = None  # job of the thread that runs the C executor
        self._stepper = None  # job of the thread that does the steps, started for the first
        # C node id -> what to do once C hands its step out: the Task, or a _StoreWrite
        self._steps = {}
        self._store = store
        self._shared = _serialize_shared(shared)  # name -> serialized shared object
        self._profiles = {_DEFAULT_OPTIONS: None}  # _Options -> its vine_graph_profile, one per distinct value
        self._last_number = 0  # the number of the latest file or staged object, which names it in sandboxes
        self._file_numbers = {}  # file identity -> number that names the file in sandboxes
        self._lock = _Lock()  # of the two above
        self._keep_paths = set()  # local paths that TaskFile.path returned, which stay after close
        self._pickler = _Pickler()  # of the thread that creates the runner, which serializes submitted tasks
        # The output directory and the run directory in it, which holds the file paths that TaskFile.path returns, are
        # made when the first path is asked for (_output_directory()).
        self._output_root = _graph_module._absolute(output_dir)
        self._created_output_root = False
        self._run_dir = None
        self._released = False
        with _open_lock:
            _open_runners.add(self)

    def __del__(self, delete=_capi.vine_graph_executor_delete):
        # An interrupt may have stopped the close of a runner whose construction raised.
        if not self._released:
            self._close(True)
        # Tasks and waits may ask a closed runner how tasks ended, so the C executor goes when nothing has it anymore.
        executor = self._executor
        if executor is not None and self._released:
            self._executor = None
            delete(executor)

    def _open(self, options=None):
        """Start the thread that opens the C executor, with a Manager of its own when options are given, and runs it until
        the runner closes. No interrupt reaches that thread, so none can lose what it opens."""
        self._opening = _Opening(options)
        self._driver = _Job(_drive, self._opening)
        _start_thread("vine-graph-executor", self._driver)
        self._executor = self._opening.wait()
        if self._executor is None:
            raise RuntimeError("the graph executor did not start" if options is None else options.error)

    @property
    def closed(self):
        return self._closed

    def close(self):
        """Cancel unfinished tasks and release every task result. File paths that TaskFile.path returned stay in
        output_dir. Closing a closed runner does nothing."""
        self._close(False)

    def discard(self):
        """Close, and remove the run directory with the file paths that TaskFile.path returned."""
        self._close(True)

    def _close(self, remove_all):
        # The child of a fork has none of the threads, and what it would remove belongs to its parent.
        if os.getpid() != self._process:
            return
        if any(job is not None and job.ident == threading.get_ident() for job in (self._stepper, self._driver)):
            # A thread of the runner collected the Executor. Another thread that closes the runner waits for this one.
            if self._closing.acquire(blocking=False):
                try:
                    self._close_once(remove_all)
                finally:
                    self._closing.release()
            return
        with self._closing:
            self._close_once(remove_all)

    def _close_once(self, remove_all):
        """Close the runner, or go on with a close that an interrupt stopped."""
        if self._released:
            return
        self._closed = True
        if self._driver is not None:
            # An interrupt may have stopped the start of a thread.
            if not self._driver.started:
                _start_thread("vine-graph-executor", self._driver)
            self._executor = self._opening.wait()
            if self._executor is not None:
                _capi.vine_graph_executor_stop(self._executor)
        if self._stepper is not None:
            self._run_steps()
        with self.waiting():
            for job in (self._stepper, self._driver):
                if job is not None:
                    job.join()
        self._steps.clear()
        try:
            self._release()
        except Exception:
            remove_all = True
            raise
        finally:
            self._remove_run_dir(remove_all)
        self._released = True
        with _open_lock:
            _open_runners.discard(self)
        if self._store is not None:
            print(self._store.summary(), file=sys.stderr, flush=True)

    def _release(self):
        """Release what a subclass holds, after its threads ended. An interrupt may stop it, and it is then called again."""

    def check_open(self):
        if self._closed:
            raise RuntimeError(f"the Executor is closed{self.closed_because()}")

    def check_running(self):
        """Raise when the runner closed, or when the run stopped as a whole."""
        self.check_open()
        error = _capi.vine_graph_executor_get_error(self._executor)
        if error is not None:
            raise RuntimeError(f"vine_graph execution stopped: {self._explain(error)}")

    def _explain(self, error):
        """Return why the run stopped as a whole, for people."""
        return error

    def _remove_run_dir(self, remove_all):
        """Remove the run directory at close, keeping the paths that TaskFile.path returned unless remove_all is set,
        and the output directory when this runner made it and it is empty."""
        if self._run_dir is None:
            return
        _remove_run_data(self._run_dir, self._keep_paths, remove_all or not self._keep_paths)
        self._run_dir = None
        if self._created_output_root:
            # Removes it only when empty, and it may be gone already.
            with _OUTPUT_DIRECTORIES:
                try:
                    os.rmdir(self._output_root)
                except OSError:
                    pass

    # How far tasks are, which any thread may ask.

    def state(self, task):
        return _capi.vine_graph_executor_get_state(self._executor, task._node)

    def failure(self, task):
        """Return the vine_graph_failure of a task that did not complete, or whose outputs are lost, or None."""
        failure = capi.vine_graph_failure()
        return failure if capi.vine_graph_executor_get_failure(self._executor, task._node, failure) == 0 else None

    def cancel(self, task):
        """Cancel a task and those that read it, and return whether it had not ended yet."""
        return _capi.vine_graph_executor_cancel(self._executor, task._node) == 1

    def waiting(self):
        """Return the context in which a thread waits for tasks."""
        return _NO_CONTEXT

    def drain(self):
        """Wait until every task that was submitted finished, and the store has the results that it keeps."""
        while True:
            with self.waiting():
                left = _capi.vine_graph_executor_drain(self._executor, WAIT_SLICE)
            if not left:
                return
            self.check_running()

    # Submission, under the lock of the Executor.

    def submit(self, owner, order, readers):
        """Make the tasks of order live for the Executor owner, each after the tasks it reads. readers maps each to the
        tasks of order that read it, or to None. A task that cannot be submitted, such as when an argument cannot be
        serialized, fails, and its readers fail with it. An interrupt leaves out the tasks that follow."""
        self._send_all(((task, self._plan_or_fail(task, readers[task])) for task in order
                        if self._take(owner, task, readers[task])), len(order) > 1)

    def _send_all(self, plans, several):
        """Submit tasks, given with what _plan() returned for each. Several tasks read each other and run while the rest is
        submitted, so a result whose readers so far are all done is released only after the last of them was
        submitted."""
        try:
            if several:
                _capi.vine_graph_executor_hold_releases(self._executor)
            for task, plan in plans:
                self._send(task, plan)
        finally:
            if several:
                _capi.vine_graph_executor_resume_releases(self._executor)

    def _take(self, owner, task, readers):
        """Give a task its node, and number its outputs: the result, the selections that its readers read, and the files
        that it declares. Return False for a task that is live already, as when an interrupt came right after it was
        submitted."""
        if task._flags & _LIVE:
            return False
        if task._node:
            if task._executor is owner and self.state(task) != _NEW:
                task._flags |= _LIVE
                return False
            self._steps.pop(task._node, None)
            task._executor._runner.let_go(task)
        node = _capi.vine_graph_executor_new_node(self._executor)
        if not node:
            self.check_open()
            raise MemoryError("could not add a task")
        task._executor = owner
        task._node = node
        chains = task._chains = self._chains(task, readers)
        if task._outputs:
            for output, file in enumerate(task._outputs.values(), 1 + len(chains or ())):
                file.output = output
        return True

    def _chains(self, task, readers):
        """Return the selections of its result that a task writes to files of their own (Task._chains)."""
        return None

    def _outputs(self, task):
        """Return the sandbox paths of the outputs of a task's node, in their order."""
        return (library.RESULT, *(path for _, _, path in (task._chains or {}).values()), *(task._outputs or ()))

    def _plan_or_fail(self, task, readers):
        try:
            return self._plan(task, readers)
        except KeyboardInterrupt:
            raise
        except Exception as error:
            message = "".join(traceback.format_exception_only(error)).strip()
            return None, 0, [], None, f"it could not be submitted: {message}"

    def _plan(self, task, readers):
        """Check and stage a task that has its node, and return what its node runs: its command line or None, its flags,
        its inputs, the local files that are its outputs already or None, and None for no error."""
        raise NotImplementedError

    def _send(self, task, plan):
        """Submit the node of a task, which makes the task live."""
        command, flags, inputs, adopt, error = plan
        if flags & capi.VINE_GRAPH_TASK_CLIENT:
            self._expect(task._node, task)
        self._submit_node(task._node, (_live_label(task), command, self._profile(task._options), flags,
                                       self._outputs(task), inputs, adopt, error))
        task._flags |= _LIVE

    def _submit_node(self, node, specification):
        if _capi.vine_graph_executor_submit(self._executor, node, specification) != 0:
            self.check_open()
            raise RuntimeError("could not submit a task")

    def _profile(self, options):
        """Return what options request as C takes it, one object for each distinct value."""
        profile = self._profiles.get(options, False)
        if profile is False:
            profile = capi.vine_graph_profile()
            profile.cores = options.cores
            profile.memory = options.memory or 0
            profile.gpus = options.gpus
            profile.time_limit = options.time_limit or 0
            profile.retries = options.retries
            profile.retry = _retry_bits(options)
            self._profiles[options] = profile
        return profile

    def let_go(self, task):
        """Let go of the node of a task that nothing can ask for anymore, or that was not submitted after all. A task that
        did not finish still runs. Any thread may collect a Task, at any point of what it does."""
        node, held = task._node, task._held
        task._node = 0
        task._held = None
        if not self._closed and _capi.vine_graph_executor_drop(self._executor, node) == 0:
            self._forget(node, held)

    def _forget(self, node, held):
        """Forget what a subclass keeps for a task that was let go of. held is its Task._held."""

    # Steps, which this process does for the run in a thread of its own: builders of Expands, entries of the store, and
    # in a local run every task.

    def _run_steps(self):
        if self._stepper is None or not self._stepper.started:
            self._stepper = self._stepper or _Job(_serve_steps, weakref.ref(self), self._executor, self._set_up_steps)
            _start_thread(self._step_role, self._stepper)

    def _expect(self, node, step):
        """Note what to do when C hands out the step of a node, before the node is submitted."""
        self._steps[node] = step
        self._run_steps()

    def _step(self, node, ended):
        """Do the step of a node, or forget a node that ended. The thread of the steps calls this."""
        if ended:
            self._steps.pop(node, None)
            return
        step = self._steps[node]
        try:
            self._do(node, step)
        except BaseException as error:
            self._end_step(node, capi.VINE_GRAPH_FAILURE_STEP, library.failure_report(error))

    def _between_steps(self):
        """Called by the thread of the steps after each wait for one."""

    def _do(self, node, step):
        raise NotImplementedError

    def _end_step(self, node, failure=capi.VINE_GRAPH_FAILURE_NONE, message=None, exit_code=0):
        _capi.vine_graph_executor_end_step(self._executor, node, failure, exit_code, message)

    def _expand(self, task, load_task_result, file_path, builder_lock):
        """Run the builder of an Expand once, submit the tasks that it returned, and then the node of the Expand again,
        which gathers their results. A failure fails the Expand, and then none of the tasks is submitted."""
        _builder_runs(1)
        try:
            with builder_lock:
                tasks = library.run_task(task._func, task._args, task._kwargs, load_task_result, file_path, _no_shared)
        except BaseException as error:
            self._end_step(task._node, capi.VINE_GRAPH_FAILURE_STEP,
                           library.failure_report(error, __file__, library.__file__))
            return
        finally:
            _builder_runs(-1)
        with task._executor._lock:
            problem = self._expand_into(task, tasks)
        if problem is not None:
            self._end_step(task._node, capi.VINE_GRAPH_FAILURE_STEP, problem)
        elif self.state(task) != _RUNNING:
            # It was cancelled meanwhile, and what it expanded into is cancelled with it.
            for child in task._children:
                child.cancel()

    def _expand_into(self, task, tasks):
        """Submit the tasks that the builder of an Expand returned, with those that they read. Return None, or why they
        cannot be submitted. Called with the lock of the Executor held, as submit()."""
        if type(tasks) is not list or not all(isinstance(child, Task) for child in tasks):
            kind = type(tasks).__name__ if type(tasks) is not list else \
                f"a list that holds {next(type(child).__name__ for child in tasks if not isinstance(child, Task))}"
            return (f"its builder returned {kind}; a builder returns a list of tasks, each a vg.Function, vg.Command, "
                    f"or vg.Expand, which the Expand runs")
        owner = task._executor
        try:
            order, readers = _collect(tasks, owner)
        except (ValueError, RuntimeError) as error:
            return f"a task that its builder returned cannot be submitted: {error}"
        # Only tasks that went live before the Expand cannot read it, directly or through others.
        late = next((child for child in tasks if child._flags & _LIVE and child._node >= task._node), None)
        if late is not None:
            return (f"its builder returned {late!r}, which went live with or after {task!r} and may read it; a "
                    f"builder returns new tasks and tasks that went live before the Expand")
        late = next((parent for child in order for parent in child._parents
                     if parent._flags & _LIVE and parent._node >= task._node), None)
        if late is not None:
            return (f"a task that its builder returned reads {late!r}, which went live after {task!r} and "
                    f"may read it; a task the builder returns reads only tasks that went live before the Expand")
        # Everything is staged before anything is submitted, so that nothing runs of an expansion that fails.
        plans = []
        try:
            for child in order:
                _inherit(child, task._options, task._name, bool(task._flags & _CACHE))
                if self._take(owner, child, readers[child]):
                    plans.append((child, self._plan(child, readers[child])))
            gathering = self._plan_gather(task, tasks)
        except Exception as error:
            for child in order:
                if child._node:
                    self.let_go(child)
            message = "".join(traceback.format_exception_only(error)).strip()
            return f"a task that its builder returned could not be submitted: {message}"
        flags, inputs = gathering
        _capi.vine_graph_executor_hold_releases(self._executor)
        try:
            for child, plan in plans:
                self._send(child, plan)
            task._children = order
            self._submit_node(task._node, (None, None, None, flags, (), inputs, None, None))
        finally:
            _capi.vine_graph_executor_resume_releases(self._executor)
        if not flags & capi.VINE_GRAPH_TASK_CLIENT:
            del self._steps[task._node]
        return None

    def _plan_gather(self, task, tasks):
        """Return the flags and the inputs of the second submission of the node of an Expand, which gathers the results of
        the tasks that its builder returned."""
        raise NotImplementedError

    def closed_because(self):
        """Return the end of a message about this closed runner: why it closed, when another Executor closed it."""
        if self._closed_for_port is None:
            return ""
        return f", because another Executor was created on port {self._closed_for_port}"

    def _output_directory(self):
        """Return the run directory of this runner in the output directory, which is made, with the output directory,
        when something is first written there. An output directory that this runner made is removed again when it
        holds nothing at close."""
        with _OUTPUT_DIRECTORIES:
            if self._run_dir is None:
                self.check_open()
                if not os.path.isdir(self._output_root):
                    os.makedirs(self._output_root, exist_ok=True)
                    self._created_output_root = True
                self._run_dir = tempfile.mkdtemp(prefix="vine-graph-run-", dir=self._output_root)
            return self._run_dir

    def _look_up(self, task):
        """Give a task of cache=True its key in the store and its entry there, if any (Task._store). A task without a key
        runs as usual, and the store says why once per function."""
        task._store = None
        store = self._store
        if not task._flags & _CACHE:
            return
        try:
            key = store.key(task)
        except _store_module.NotCacheable as error:
            store.notice(task, str(error))
            return
        entry = store.lookup(key, task.outputs)
        if entry is not None and task._chains:
            store.add_selections(entry, task._chains)
        task._store = (key, entry)

    def _file_task_path(self, identity, name):
        """Return a numbered name of a file: a number of its own followed by the end of its name, which holds its
        extension, as much of it as fits in the longest file name a file system takes."""
        if identity not in self._file_numbers:
            # The thread of an expansion names files too.
            with self._lock:
                self._last_number += 1
                self._file_numbers[identity] = self._last_number
        prefix = f"vine-graph-file-{self._file_numbers[identity]}-"
        excess = len(os.fsencode(prefix + name)) - _NAME_MAX
        start = 0
        while excess > 0:
            excess -= len(os.fsencode(name[start]))
            start += 1
        return prefix + name[start:]

    def _file_task_paths(self, task, identities):
        """Return {file identity: sandbox name} of the files a task reads, given by identity. A File with a name takes
        it. Any other file takes its own name, its basename, when no other input of the task has that name and the name
        is not reserved for the runtime, not a file the task writes, and does not start with "-", so a tool that looks
        for an index file next to its data, such as x.bam.bai next to x.bam, finds it. Every other file, every member of
        a group of files with one name included, takes a numbered name, so the outcome does not depend on the order of
        the arguments. A name that a File was given and that the task writes raises ValueError."""
        outputs = task._outputs or ()
        chosen = []
        counts = {}
        for identity in identities:
            if identity[0] == "input" or identity[0] == "url":
                explicit = identity[2] is not None
                if explicit:
                    name = identity[2]
                else:
                    name = os.path.basename(identity[1]) if identity[0] == "input" else URL(identity[1]).basename
            else:
                explicit = False
                name = os.path.basename(identity[2])
            chosen.append((identity, name, explicit))
            counts[name] = counts.get(name, 0) + 1
        names = {}
        for identity, name, explicit in chosen:
            if explicit:
                if counts[name] > 1 and any(other[2] and other[1] == name and other[0] != identity for other in chosen):
                    raise ValueError(f"{task!r} reads two files named {name!r}")
                if _clashes_with_output(name, outputs):
                    raise ValueError(f"{task!r} reads the file {identity[1]} under the name {name!r} of a file it "
                                     f"writes")
                names[identity] = name
            elif not name or counts[name] > 1 or name.startswith("-") or reserved_name(name) or \
                    (outputs and _clashes_with_output(name, outputs)):
                names[identity] = self._file_task_path(identity, name)
            else:
                names[identity] = name
        return names

    def _command_line(self, task, python, selection_files=False):
        """Return the shell command line of a Command task and what it mounts: (sandbox path of each result it reads,
        Task, selection key of the producer's selection file or None for its whole result), and (file identity, sandbox path,
        Task that writes it or None) of each file.
        Placeholders take the shell-quoted path of a file in the sandbox, the text of a task result, which the shell
        reads into a variable first, without its trailing newlines, str() of a value selected from a result, as a
        Python task selects it, and str() of any other value. With selection_files, a selection that the producer writes
        to a file of its own is read from that file. A list or tuple
        renders each element so, separated by spaces. The command's standard output goes to the result file, which
        keeps at most COMMAND_RESULT_LIMIT bytes, and a command that exits with status zero fails when it did not write
        a file it declared."""
        kwargs = task._kwargs
        fields = kwargs  # every placeholder has a value, and every value a placeholder
        parents = _references(task) if task._parents else None
        # The names of the files depend on all the files of the task, so they are found first.
        identities = {}
        for name in fields:
            value = kwargs[name]
            for element in (value if type(value) is list or type(value) is tuple else (value,)):
                kind = type(element)
                if kind is File or kind is _FileRef or kind is URL:
                    identities.setdefault(library.file_identity(element), None)
        names = self._file_task_paths(task, identities) if identities else None
        prelude = []
        # (node of a task whose result the task reads, selection key or () for the whole result) -> the shell
        # variable of its text
        variables = {}
        # sandbox path of a result or selection file the task reads -> (its Task, selection key of a selection file
        # of the producer, or None for the whole result)
        results = {}
        files = {}  # identity -> (identity, sandbox path, Task that writes it or None)

        read_once = task._selections

        def render(value):
            kind = type(value)
            if kind is _Ref:
                ref = value.key
                source = parents[ref]
                steps = value.steps
                chain = selection_key(steps) if steps else ()
                # A chain that has no key, such as a step of another type, is told apart by the place it is read at.
                slot = (source._node, chain if chain is not None else id(value))
                variable = variables.get(slot)
                if variable is None:
                    variable = variables[slot] = f"vine_graph_value_{len(prelude) + 1}"
                    if not steps:
                        path = f"vine-graph-result-{source._node}"
                        read = f"cat {path}" if _kind(source) is Command else \
                            f"{python} -c {shlex.quote(_STR_RESULT)} {path}"
                        results[path] = (source, None)
                    elif selection_files and read_once and ref in read_once and chain is not None and \
                            source._chains and chain in source._chains:
                        # The producer writes the selection to a file of its own, which the task mounts instead of the
                        # whole result, as a Python task that reads the same selection does.
                        path = f"vine-graph-selection-{source._node}"
                        read = f"{python} -c {shlex.quote(_STR_SELECTION)} {path}"
                        results[path] = (source, chain)
                    else:
                        path = f"vine-graph-result-{source._node}"
                        encoded = base64.b64encode(cloudpickle.dumps(steps)).decode()
                        read = (f"{python} -c {shlex.quote(_STR_SELECTED)} {path} "
                                f"{'text' if _kind(source) is Command else 'pickle'} {encoded}")
                        results[path] = (source, None)
                    prelude.append(f"{variable}=$({read}) || {{ echo {shlex.quote(f'vine_graph: could not read the result of task {_label(source)}')} >&2; exit 1; }}")
                return f'"${variable}"'
            if kind is File or kind is _FileRef or kind is URL:
                identity = library.file_identity(value)
                path = names[identity]
                if identity not in files:
                    source = parents[value.key] if kind is _FileRef else None
                    files[identity] = (identity, path, source)
                return shlex.quote(path)
            return shlex.quote(str(value))

        values = {}
        for name in fields:
            value = kwargs[name]
            if type(value) is list or type(value) is tuple:
                values[name] = " ".join(render(element) for element in value)
            else:
                values[name] = render(value)
        results = [(path, source, chain) for path, (source, chain) in results.items()]
        files = list(files.values())
        checks = "".join(f'if [ ! -e {shlex.quote(path)} ]; then echo {shlex.quote(f"vine_graph: the command did not write its output {path}")} >&2; vine_graph_status=1; fi\n'
                         for path in (task._outputs or ()))
        line = "\n".join(prelude + [
            "(",
            task._func.format_map(values),
            f") > {library.RESULT}",
            "vine_graph_status=$?",
            f"truncate -s '<{COMMAND_RESULT_LIMIT}' {library.RESULT} 2>/dev/null",
            f"if [ $vine_graph_status -eq 0 ]; then\n{checks}:\nfi",
            "exit $vine_graph_status",
        ])
        return line, results, files


def _load_result(task, fetched):
    """Load a task result: the text of a command's standard output, or the object a Python task returned, from its
    bytes, which the Manager held in memory, or from a path."""
    if _kind(task) is Command:
        if isinstance(fetched, bytes):
            return fetched[:COMMAND_RESULT_LIMIT].decode("utf-8", "replace")
        return library.load_text_result(fetched)
    try:
        if isinstance(fetched, bytes):
            return cloudpickle.loads(fetched)["Result"]
        return library.load_result(fetched)
    except Exception as error:
        # A result that cannot be loaded in this process, such as an object of a module this process cannot import,
        # raises an error that names the task instead of the error of pickle.
        raise TaskError(f"task {_label(task)} completed, but its result cannot be loaded: {type(error).__name__}: "
                        f"{error}", task, task, "result") from error


def _read_file(local, path, limit):
    """Return the bytes of a local file that a task wrote at path, or raise ValueError above limit bytes."""
    if os.path.isdir(local):
        raise IsADirectoryError(errno.EISDIR, "the task wrote a directory, which has no content", path)
    if os.path.getsize(local) > limit:
        raise ValueError(_too_large(path, limit))
    with open(local, "rb") as stream:
        return stream.read()


def _too_large(path, limit):
    return (f"the file {path!r} holds more than {limit >> 20} MiB, more than TaskFile.content reads; pass the file to a "
            f"task instead, or use TaskFile.path")


def _remove_run_data(run_dir, keep_paths, remove_all):
    """Remove a run directory, keeping the paths that TaskFile.path returned unless remove_all is set."""
    if remove_all:
        shutil.rmtree(run_dir, ignore_errors=True)
        return

    def kept(path):
        while path != run_dir:
            if path in keep_paths:
                return True
            path = os.path.dirname(path)
        return False

    for directory, dirs, files in os.walk(run_dir, topdown=False):
        if kept(directory):
            continue
        for name in files:
            path = os.path.join(directory, name)
            if path not in keep_paths:
                os.unlink(path)
        for name in dirs:
            path = Path(directory) / name
            if path.is_symlink():
                if str(path) not in keep_paths:
                    path.unlink()
            elif str(path) not in keep_paths and not any(path.iterdir()):
                path.rmdir()


def _check_task(task, shared):
    """Raise the error that keeps a task from running, such as a shared object that its Executor does not hold."""
    for name in task._shared or ():
        if name not in shared:
            raise KeyError(f"no shared object named {name!r}; give it to the Executor as shared={{...}}")
    for ref in task._reads or ():
        if isinstance(ref, File):
            _check_input_file(ref.path)


def _check_params(params):
    """Raise ValueError for a setting that an Executor would refuse."""
    for setting, value in params.items():
        if setting != EDATA_CACHE:
            problem = capi.vine_graph_executor_check_setting(str(setting), str(value))
        elif type(value) is not int or value < 0:
            problem = "it takes a number of bytes, zero or more"
        else:
            problem = None
        if problem:
            raise ValueError(f"invalid value {value!r} for {setting}: {problem}")


def _check_input_file(path):
    """Raise an error that says why a File cannot be read by tasks: it does not exist."""
    if not os.path.exists(path):
        raise FileNotFoundError(errno.ENOENT, "a File must name an existing file or directory", path)


def _serialize_shared(shared):
    """Serialize each shared object on its own and return {name: bytes}, so an unpicklable object or a bad name fails
    the Executor before it starts."""
    if shared is None:
        return {}
    if not isinstance(shared, dict):
        raise TypeError("shared takes a dictionary from names to objects")
    serialized = {}
    for name, value in shared.items():
        if not isinstance(name, str) or not name:
            raise TypeError("a shared object is named by a non-empty string")
        serialized[name] = cloudpickle.dumps(value)
    return serialized


def _retry_bits(options):
    """Return the VINE_GRAPH_RETRY_* bits of the failures that the retries of options cover, each seen as the exception
    that stands for it."""
    bits = 0
    if options.retries_cover(TimeoutError):
        bits |= capi.VINE_GRAPH_RETRY_TIMEOUT
    if options.retries_cover(MemoryError):
        bits |= capi.VINE_GRAPH_RETRY_RESOURCES
    if options.retries_cover(subprocess.CalledProcessError):
        bits |= capi.VINE_GRAPH_RETRY_COMMAND
    return bits


_INTERRUPT = (signal.SIGINT,)
_NO_CONTEXT = contextlib.nullcontext()


# Role -> jobs of the thread of that role that finished its job for a closed runner and waits for the next one
# (_start_thread()), at most one per role.
_parked = {}
_parked_lock = _Lock()


class _Job:
    """What a thread of _start_thread() runs for one runner: a target and its arguments. An interrupt may stop the start at
    any moment, which is then made again, so two threads may be given a job, and the first runs it."""

    __slots__ = ("target", "args", "started", "ident", "_owner", "_done")

    def __init__(self, target, *args):
        self.target = target
        self.args = args
        self.started = False  # _start_thread() returned
        self.ident = None  # of the thread that runs it
        self._owner = {}
        self._done = threading.Event()

    def run(self):
        ident = threading.get_ident()
        # This is one step of the interpreter.
        if self._owner.setdefault("ident", ident) != ident:
            return
        self.ident = ident
        try:
            self.target(*self.args)
        finally:
            self.ident = None
            self._done.set()

    def join(self):
        """Wait until the target returned, unless the target itself calls this, as when it collects its runner."""
        if self.ident != threading.get_ident():
            self._done.wait()


def _start_thread(role, job):
    """Run a job on a daemon thread of this role. The thread of a closed runner that waits for its next job takes it, and
    only without one a new thread starts. glibc gives each thread a memory arena and hands the arena of an exited thread
    to whichever thread asks next, often a Manager thread, so a new thread per runner would put the next runner's tasks
    in a fresh arena and leave the memory the last runner freed unused. A thread kept for its role allocates where its
    earlier runner freed."""
    with _parked_lock:
        jobs = _parked.pop(role, None)
    if jobs is None:
        jobs = queue.SimpleQueue()
        threading.Thread(target=_serve, args=(role, jobs), name=role, daemon=True).start()
    jobs.put(job)
    job.started = True


def _serve(role, jobs):
    """Run the jobs of a thread of _start_thread(), and wait for the next one after each, unless another thread of the
    role already waits. The thread blocks SIGINT, and so do the threads that the Manager starts from it, so an interrupt
    reaches the main thread, where it ends a wait in C at once."""
    _signal.pthread_sigmask(_signal.SIG_BLOCK, _INTERRUPT)
    while True:
        job = jobs.get()
        job.run()
        del job
        with _parked_lock:
            if _parked.setdefault(role, jobs) is not jobs:
                return


class _Opening:
    """A C executor that another thread opens."""

    __slots__ = ("options", "executor", "_ready")

    def __init__(self, options):
        self.options = options
        self.executor = None
        self._ready = threading.Event()

    def open(self):
        try:
            if self.options is None:
                self.executor = _capi.vine_graph_executor_create(None, None, 0, 0)
            else:
                self.executor = capi.vine_graph_executor_open(self.options)
        finally:
            self._ready.set()
        return self.executor

    def wait(self):
        """Return the C executor, or None when it could not be opened."""
        self._ready.wait()
        return self.executor


def _drive(opening):
    """Open a C executor and run it until it is stopped, which also ends its Manager. The thread holds no runner, so one
    that nothing else refers to is collected, which closes it."""
    executor = opening.open()
    if executor is not None:
        _capi.vine_graph_executor_run(executor)


def _serve_steps(runner_reference, executor, set_up):
    """Do the steps of a runner until it closes. The thread holds the runner only while it does a step, so a runner that
    nothing else refers to is collected, which closes it and ends the wait here before the C executor goes."""
    if set_up is not None:
        set_up()
    while True:
        node, ended = _capi.vine_graph_executor_next_step(executor, 1000)
        runner = runner_reference()
        if runner is None or runner._closed:
            return
        if node:
            runner._step(node, ended)
        # Letting go of the step may have collected the Executor, which closed the runner without waiting for this thread.
        if runner._closed:
            return
        runner._between_steps()
        del runner
        if runner_reference() is None:
            return
