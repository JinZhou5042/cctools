# Copyright (C) 2025- The University of Notre Dame
# This software is distributed under the GNU General Public License.
# See the file COPYING for details.

"""What both runners of an Executor share: the C bindings, the submission of tasks to the C executor, which owns
everything that is true about a task afterwards, the steps that this process does for it, serialization, and how sandboxes
name files and commands. _Remote (remote.py) runs tasks on TaskVine Workers and _Local (local.py) in this process."""

import atexit
import base64
import contextlib
import ctypes
import errno
import importlib.util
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

import cloudpickle

# The binding of the C executor has no TaskVine of its own and takes that of _cvine, the binding of the TaskVine Python
# API, whose symbols are made global here. The library is found by its path, without importing that API, and a program
# that imports it too gets the same library.
_taskvine = next(os.path.join(directory, "taskvine", "_cvine.so")
                 for directory in importlib.util.find_spec("ndcctools").submodule_search_locations
                 if os.path.exists(os.path.join(directory, "taskvine", "_cvine.so")))
ctypes.CDLL(_taskvine, mode=os.RTLD_NOW | os.RTLD_GLOBAL)

from . import vine_graph_capi as capi  # noqa: E402
from . import library, task as _task_module  # noqa: E402
from .task import (  # noqa: E402
    COMMAND_RESULT_LIMIT, Command, Expand, Task, TaskError, _CANCELLED, _DEFAULT_SETTINGS, _Executable, _Lasting, _LIVE,
    _NEW, _Selection, _Symbol, _building, _inherit, _label, _references, _resolve, selection_key,
)

# The C functions themselves, without the generated Python wrappers, for the calls of every task.
_capi = capi._vine_graph_capi

# Milliseconds that one wait in C takes at most. A signal ends the wait at once when it reaches the thread that waits,
# and otherwise the thread sees it after this time.
WAIT_SLICE = 500

# Characters of standard error that the TaskError of a failed command keeps, from its end.
COMMAND_ERROR_TAIL = 4096

# The directory in the run directory for what goes at close in any case, which a local runner has.
_WORK = ".tasks"

# The Python code that the shell of a command task runs to read str() of the whole result of a Python task, which loads
# only cloudpickle, and of anything else (library.print_value()). Workers run it with the python3 of their environment,
# and local runs with this interpreter.
_PRINT_RESULT = 'import sys, cloudpickle; sys.stdout.write(str(cloudpickle.load(open(sys.argv[1], "rb"))["Result"]))'
_PRINT_VALUE = "from ndcctools.vine_graph import library; library.print_value()"


class _Lock(_thread.RLock):
    """The reentrant lock of an Executor's shared state, which a KeyboardInterrupt never leaves held.

    Python raises an interrupt in the main thread after a built-in call returns, so with the built-in lock an interrupt
    right after a with statement took the lock leaves it held for good, and close() waits for the background thread
    forever. This lock gives the lock back when an interrupt stops the call that took it."""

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


def _collect(targets, executor):
    """Return (order, readers) for tasks that executor is to make live: order lists the tasks among targets, and among
    the tasks they read, directly or through others, that are not live, each once and after the tasks it reads, and
    readers maps each of them to the list of the tasks of order that read it. A live task ends the walk, since the tasks
    it reads are live, and one of another Executor raises. The walk keeps its own stack, so a chain of any depth is
    walked, and it visits each new task and each of its arguments once."""
    order = []
    readers = {}
    stack = [(None, iter(targets))]
    while stack:
        task, parents = stack[-1]
        for parent in parents:
            if parent._flags & _LIVE:
                _check_owner(parent, executor)
                continue
            known = readers.get(parent)
            if known is None:
                readers[parent] = [] if task is None else [task]
                stack.append((parent, iter(parent._parents)))
                break
            if task is not None:
                known.append(task)
        else:
            stack.pop()
            if task is not None:
                order.append(task)
    return order, readers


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
            status, node = _capi.vine_graph_watch_next(self._watch, _milliseconds(deadline, longest))
        if status == capi.VINE_GRAPH_WAIT_STOPPED:
            self._runner.check_running()
        elif not node:
            self._runner.nothing_ended()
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


_NO_CONTEXT = contextlib.nullcontext()


class _Runner:
    """What both runners share: the C executor, the submission of tasks, the steps that this process does for the run,
    the run directory, and how sandboxes name files. A subclass says what a task runs (_plan()), and what a step is
    (_do())."""

    port = None
    name = None
    # The port that another Executor took, which closed this runner, or None.
    _closed_for_port = None
    _forked = False  # this process is a fork of the one that has the runner
    # The name of the thread that does the steps, and what it does first.
    _step_role = "vine-graph-steps"
    _set_up_steps = None
    _task_lock = _NO_CONTEXT  # held while a function of the program runs in this process
    _digests = None  # makes what a later run knows tasks by (vine_graph_task.digest), or None
    _executor = None  # opaque C executor, until the runner is collected
    _released = True  # nothing is left to close

    def __init__(self, output_dir, shared, store):
        self.closed = False  # takes no more calls
        self._closing = _Lock()  # of the thread that closes the runner
        self._process = os.getpid()
        self._driver = None  # _Driver, the job of the thread that runs the C executor
        self._stepper = None  # job of the thread that does the steps, started for the first
        # C node id -> what its step works for: the Task whose node it is, or, for the second
        # step of a local Expand, the list of the tasks whose results it gathers
        self._steps = {}
        self._store = None if store is None else os.path.abspath(os.path.expanduser(os.fspath(store)))
        self._shared = _serialize_shared(shared)  # name -> serialized shared object
        # what tasks request, the settings but for cache and name -> its vine_graph_profile, one per distinct value
        self._profiles = {_DEFAULT_SETTINGS[:-2]: None}
        self._kept = False  # TaskFile.path returned a path in the run directory, which stays after close
        # The output directory and the run directory in it, which holds the file paths that TaskFile.path returns, are
        # made when the first path is asked for (_output_directory()).
        self._output_root = _task_module._absolute(output_dir)
        self._created_output_root = False
        self._run_dir = None
        self._released = False
        with _open_lock:
            _open_runners.add(self)

    def __del__(self, delete=_capi.vine_graph_executor_delete):
        # An interrupt may have stopped the close of a runner that its Executor dropped, or whose construction raised.
        # Python drops an interrupt that is raised here, and nothing else can close this runner anymore, so its Manager
        # would keep the port. The close goes on, except for a local runner, which may wait long for the task that runs.
        while not self._released:
            try:
                self.close()
                break
            except KeyboardInterrupt:
                if self._driver is not None and self._driver.options is None:
                    raise
        # Tasks and waits may ask a closed runner how tasks ended, so the C executor goes when nothing has it anymore.
        executor = self._executor
        if executor is not None and self._released:
            self._executor = None
            delete(executor)

    def _open(self, options=None):
        """Start the thread that opens the C executor, with a Manager of its own when options are given, and runs it until
        the runner closes. No interrupt reaches that thread, so none can lose what it opens."""
        self._driver = _Driver(options)
        _start_thread("vine-graph-executor", self._driver)
        self._executor = self._driver.opened()
        if self._executor is None:
            raise RuntimeError("the graph executor did not start" if options is None else options.error)
        if self._store is not None:
            error = _capi.vine_graph_executor_set_store(self._executor, self._store)
            if error:
                path, self._store = self._store, None
                self.close(True)
                raise OSError(error, os.strerror(error), path)

    def finish(self):
        """The program ended as it should, so no later run goes on from this one. Called before close()."""
        _capi.vine_graph_executor_finish(self._executor)

    def close(self, remove_all=False):
        """Cancel unfinished tasks and release every task result. File paths that TaskFile.path returned stay in
        output_dir unless remove_all is set. Closing a closed runner does nothing."""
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
        self.closed = True
        if self._driver is not None:
            # An interrupt may have stopped the start of a thread.
            if not self._driver.started:
                _start_thread("vine-graph-executor", self._driver)
            self._executor = self._driver.opened()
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
        if self._store is not None and self._executor is not None:
            stats = capi.vine_graph_executor_get_store_stats(self._executor)
            print(f"vine_graph: store {self._store}: {stats.hits} hits, {stats.stored} stored, {stats.uncached} not "
                  "cacheable", file=sys.stderr, flush=True)

    def _release(self):
        """Release what a subclass holds, after its threads ended. An interrupt may stop it, and it is then called again."""

    def check_open(self):
        if self.closed:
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
        path = self._run_dir if remove_all or not self._kept else os.path.join(self._run_dir, _WORK)
        shutil.rmtree(path, ignore_errors=True)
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

    def nothing_ended(self):
        """Called by a thread that waited for tasks of which none ended. It raises when none ever will."""

    def drain(self):
        """Wait until every task that was submitted finished, and the store has the results that it keeps."""
        while True:
            with self.waiting():
                status = _capi.vine_graph_executor_drain(self._executor, WAIT_SLICE)
            if status == capi.VINE_GRAPH_WAIT_DONE:
                return
            if status == capi.VINE_GRAPH_WAIT_STOPPED:
                self.check_running()
            else:
                self.nothing_ended()

    # Submission, under the lock of the Executor.

    def submit(self, owner, targets):
        """Make tasks live for the Executor owner, with the tasks they read that are not, each after the tasks it reads.
        A task that cannot be submitted, such as when an argument cannot be serialized, fails, and its readers fail with
        it. An interrupt leaves out the tasks that follow."""
        self.check_open()
        order, readers = _collect(targets, owner)
        for task in order:
            self._check_store(task)
        # Several tasks read each other and run while the rest is submitted, so a result whose readers so far are all
        # done is released only after the last of them was submitted.
        several = len(order) > 1
        try:
            if several:
                _capi.vine_graph_executor_hold_releases(self._executor)
            for task in order:
                if self._take(owner, task, readers[task]):
                    self._send(task, self._plan_or_fail(task, readers[task]))
        finally:
            if several:
                _capi.vine_graph_executor_resume_releases(self._executor)

    def _check_store(self, task):
        """Raise for a task that wants the store of an Executor that has none."""
        if task._settings.cache and self._store is None:
            raise ValueError(f"{task!r} has cache=True, which needs a store: vg.Executor(store=path)")

    def _take(self, owner, task, readers):
        """Give a task its node, and number its outputs: the result, the selections that its readers read, and the files
        that it declares. Return False for a task that is live already, as when an interrupt came right after it was
        submitted."""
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
            return None, 0, [], f"it could not be submitted: {message}"

    def _plan(self, task, readers):
        """Check and stage a task that has its node, and return what its node runs: its command line or None, its flags,
        its inputs, and None for no error."""
        raise NotImplementedError

    def _digest(self, task):
        return self._digests.of(task) if self._digests is not None and self._digests.needed(task) else None

    def _send(self, task, plan, step=0):
        """Submit the node of a task, which makes the task live. step is the node of the Expand that returned it."""
        command, flags, inputs, error = plan
        if flags & capi.VINE_GRAPH_TASK_CLIENT:
            self._expect(task._node, task)
        cached = error is None and task._settings.cache and not isinstance(task, Expand)
        if cached:
            flags |= capi.VINE_GRAPH_TASK_CACHE
        specification = (_label(task), command, self._profile(task._settings), flags, self._outputs(task), inputs, error,
                         self._digest(task) if error is None else None, step, COMMAND_RESULT_LIMIT, len(task._chains or ()))
        if cached and task._chains:
            self._add_parts(task, specification)
        self._submit_node(task._node, specification)
        task._flags |= _LIVE

    def _submit_node(self, node, specification):
        # A submission with a digest looks at files.
        submit = _capi.vine_graph_executor_submit_files if self._digests else _capi.vine_graph_executor_submit
        if submit(self._executor, node, specification) != 0:
            self.check_open()
            raise RuntimeError("could not submit a task")

    def _profile(self, settings):
        """Return what settings request as C takes it, one object for each distinct value."""
        requests = settings[:-2]
        profile = self._profiles.get(requests, False)
        if profile is False:
            profile = self._profiles[requests] = capi.vine_graph_profile()
            profile.cores = settings.cores
            profile.memory = settings.memory or 0
            profile.gpus = settings.gpus
            profile.time_limit = settings.time_limit or 0
            profile.retries = settings.retries
            # Each failure counts as the exception that stands for it. The library matches the errors of functions.
            profile.retry = capi.VINE_GRAPH_RETRY_FUNCTION
            for error_class, bit in ((TimeoutError, capi.VINE_GRAPH_RETRY_TIMEOUT),
                                     (MemoryError, capi.VINE_GRAPH_RETRY_RESOURCES),
                                     (subprocess.CalledProcessError, capi.VINE_GRAPH_RETRY_COMMAND)):
                if settings.retries_cover(error_class):
                    profile.retry |= bit
        return profile

    def let_go(self, task):
        """Let go of the node of a task that nothing can ask for anymore, or that was not submitted after all. A task that
        did not finish still runs. Any thread may collect a Task, at any point of what it does."""
        node, held = task._node, task._held
        task._node = 0
        task._held = None
        if not self.closed and _capi.vine_graph_executor_drop(self._executor, node) == 0:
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

    def _load(self, task):
        """Return the result of a task that the step at hand reads."""
        raise NotImplementedError

    def _output_path(self, file):
        """Return a local path of a TaskFile that the step at hand reads."""
        raise NotImplementedError

    def _expand(self, task):
        """Run the builder of an Expand once, submit the tasks that it returned, and then the node of the Expand again,
        which gathers their results. A failure fails the Expand, and then none of the tasks is submitted."""
        parents = _references(task)
        read = library.reader(
            lambda key: self._load(parents[key]),
            lambda wire: self._output_path(task._reads[wire]) if wire[0] == "output" else wire[1], None, {})
        _building.on = True
        try:
            with self._task_lock:
                args, kwargs = _resolve(task, read)
                tasks = task._func(*args, **kwargs)
        except BaseException as error:
            self._end_step(task._node, capi.VINE_GRAPH_FAILURE_STEP, library.failure_report(error))
            return
        finally:
            _building.on = False
        with task._executor._lock:
            problem = self._expand_into(task, tasks)
        if problem is not None:
            self._end_step(task._node, capi.VINE_GRAPH_FAILURE_STEP, problem)
        elif self.state(task) == _CANCELLED:
            # It was cancelled meanwhile, and what it expanded into is cancelled with it. In a resumed run it may also have
            # completed, since an earlier run did, while some of these tasks still run.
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
                _inherit(child, task)
                self._check_store(child)
                if self._take(owner, child, readers[child]):
                    plans.append((child, self._plan(child, readers[child])))
            flags, inputs, digest = self._plan_gather(task, tasks)
        except Exception as error:
            for child in order:
                if child._node:
                    self.let_go(child)
            message = "".join(traceback.format_exception_only(error)).strip()
            return f"a task that its builder returned could not be submitted: {message}"
        _capi.vine_graph_executor_hold_releases(self._executor)
        try:
            for child, plan in plans:
                self._send(child, plan, task._node)
            task._children = order
            self._submit_node(task._node, (None, None, None, flags, (), inputs, None, digest))
        finally:
            _capi.vine_graph_executor_resume_releases(self._executor)
        return None

    def _plan_gather(self, task, tasks):
        """Return the flags, the inputs, and the digest of the second submission of the node of an Expand, which gathers
        the results of the tasks that its builder returned, and note what its step works for then, if it has one."""
        raise NotImplementedError

    def closed_because(self):
        """Return the end of a message about this closed runner: why it closed, when another Executor closed it."""
        if self._forked:
            return " in this process, because it belongs to the process that this one was forked from"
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

    def save(self, fetched, path):
        """Put an output that fetch() returned at a local path, replacing a file there."""
        if isinstance(fetched, bytes):
            data = (fetched, isinstance(fetched, _Executable), None, False)
        else:
            data = (None, False, fetched, isinstance(fetched, _Lasting))
        error = _capi.vine_graph_data_save(data, path)
        if error:
            raise OSError(error, os.strerror(error), path)

    def keep_file(self, task, output, name, fetched):
        """Return a local path that stays after close of an output of a task, linked or copied into the run directory."""
        path = os.path.join(self._output_directory(), f"task-{task._node}-{output}", os.path.basename(name))
        self._kept = True
        if not os.path.lexists(path):
            try:
                self.save(fetched, path)
            except FileExistsError:
                pass  # another thread put it there
        return path

    @staticmethod
    def _file_names(task):
        """Return {tuple: sandbox name} of the files a task reads, by the tuples that stand for them in its
        arguments."""
        if not task._reads:
            return {}
        files = [(wire[2], None) if wire[0] == "output" else wire[1:] for wire in task._reads]
        try:
            names = _capi.vine_graph_name_files(files, tuple(task._outputs or ()))
        except ValueError as error:
            raise ValueError(f"{task!r} {error}") from None
        return dict(zip(task._reads, names))

    @staticmethod
    def _selected_output(task, parent):
        """Return which output of parent holds all that a task reads of its result, a selection that parent writes to a
        file of its own, or None when the task needs the whole result."""
        selection = (task._selections or {}).get(parent.key)
        if selection is None or not parent._chains or selection[0] not in parent._chains:
            return None
        return parent._chains[selection[0]][0]

    def _command_line(self, task, python, names):
        """Return the shell script of a Command task, and {sandbox path: (Task, output)} of the results it reads.
        Placeholders take the shell-quoted name of a file, given by names (_file_names()), the text of a task result,
        which the shell reads into a variable first, without its trailing newlines, str() of a value selected from a
        result, as a Python task selects it, and str() of any other value. A list or tuple renders each element so,
        separated by spaces."""
        prelude = []
        # (Task whose result the task reads, selection key or () for the whole result) -> the shell variable of its text
        variables = {}
        results = {}

        def read(value):
            """Return the shell variable that holds the text of a result or of a selection from it."""
            source, steps = (value.source, value.steps) if isinstance(value, _Selection) else (value, ())
            # A chain that has no key, such as a step of another type, is told apart by the place it is read at.
            chain = selection_key(steps)
            slot = (source, id(value) if chain is None else chain)
            if slot in variables:
                return variables[slot]
            variable = variables[slot] = f"vine_graph_value_{len(prelude) + 1}"
            output = self._selected_output(task, source) if steps else None
            if output is not None:
                kind, path, steps = "selection", f"vine-graph-selection-{source._node}", ()
            else:
                kind, path = "text" if isinstance(source, Command) else "result", f"vine-graph-result-{source._node}"
            results[path] = (source, output or 0)
            if kind == "text" and not steps:
                reading = f"cat {path}"
            elif kind == "result" and not steps:
                reading = f"{python} -c {shlex.quote(_PRINT_RESULT)} {path}"
            else:
                encoded = base64.b64encode(cloudpickle.dumps(steps)).decode()
                reading = f"{python} -c {shlex.quote(_PRINT_VALUE)} {path} {kind} {encoded}"
            problem = shlex.quote(f"vine_graph: could not read the result of task {_label(source)}")
            prelude.append(f"{variable}=$({reading}) || {{ echo {problem} >&2; exit 1; }}")
            return variable

        def render(value):
            if isinstance(value, (Task, _Selection)):
                return f'"${read(value)}"'
            return shlex.quote(names[value._wire()] if isinstance(value, _Symbol) else str(value))

        command = task._func.format_map({
            name: " ".join(map(render, value)) if type(value) in (list, tuple) else render(value)
            for name, value in task.kwargs.items()})
        return "\n".join([*prelude, command]), results


def _load_result(task, fetched):
    """Load a task result: the text of a command's standard output, or the object a Python task returned, from its
    bytes, which the Manager held in memory, or from a path."""
    if isinstance(task, Command):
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
        raise ValueError(f"the file {path!r} holds more than {limit >> 20} MiB, more than TaskFile.content reads; pass "
                         f"the file to a task instead, or use TaskFile.path")
    with open(local, "rb") as stream:
        return stream.read()


def _check_task(task, shared):
    """Raise the error that keeps a task from running, such as a shared object that its Executor does not hold."""
    for name in task._shared:
        if name not in shared:
            raise KeyError(f"no shared object named {name!r}; give it to the Executor as shared={{...}}")
    for wire in task._reads:
        if wire[0] == "input" and not os.path.exists(wire[1]):
            raise FileNotFoundError(errno.ENOENT, "a File must name an existing file or directory", wire[1])


def _check_params(params):
    """Raise ValueError for a setting that an Executor would refuse."""
    for setting, value in params.items():
        problem = capi.vine_graph_executor_tune(None, str(setting), str(value))
        if problem:
            raise ValueError(f"invalid value {value!r} for {setting}: {problem}")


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


_INTERRUPT = (signal.SIGINT,)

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

    def work(self):
        self.target(*self.args)

    def run(self):
        ident = threading.get_ident()
        # This is one step of the interpreter.
        if self._owner.setdefault("ident", ident) != ident:
            return
        self.ident = ident
        try:
            self.work()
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


def _forget_threads():
    """Make the child of a fork, which has none of the threads, start its own for an Executor of its own, and close the
    Executors that it inherited, which run in its parent."""
    _parked.clear()
    for lock in (_parked_lock, _open_lock, _OUTPUT_DIRECTORIES):
        lock._at_fork_reinit()
    for runner in list(_open_runners):
        runner.closed = runner._forked = True


os.register_at_fork(after_in_child=_forget_threads)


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


class _Driver(_Job):
    """Opens a C executor, with a Manager of its own when options are given, and runs it until it is stopped, which also
    ends that Manager. It holds no runner, so one that nothing else refers to is collected, which closes it."""

    __slots__ = ("options", "_executor", "_opened")

    def __init__(self, options):
        super().__init__(None)
        self.options = options
        self._executor = None
        self._opened = threading.Event()

    def work(self):
        try:
            if self.options is None:
                self._executor = _capi.vine_graph_executor_create(None, None, 0, 0)
            else:
                self._executor = capi.vine_graph_executor_open(self.options)
        finally:
            self._opened.set()
        if self._executor is not None:
            _capi.vine_graph_executor_run(self._executor)

    def opened(self):
        """Wait for the C executor, and return it, or None when it could not be opened."""
        self._opened.wait()
        return self._executor


def _serve_steps(runner_reference, executor, set_up):
    """Do the steps of a runner until it closes. The thread holds the runner only while it does a step, so a runner that
    nothing else refers to is collected, which closes it and ends the wait here before the C executor goes."""
    if set_up is not None:
        set_up()
    while True:
        status, node, ended = _capi.vine_graph_executor_next_step(executor, 1000)
        runner = runner_reference()
        if runner is None or runner.closed or status == capi.VINE_GRAPH_WAIT_STOPPED:
            return
        if node:
            runner._step(node, ended)
        # Letting go of the step may have collected the Executor, which closed the runner without waiting for this thread.
        if runner.closed:
            return
        runner._between_steps()
        del runner
        if runner_reference() is None:
            return
