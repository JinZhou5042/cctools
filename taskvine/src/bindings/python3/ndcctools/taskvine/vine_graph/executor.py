# Copyright (C) 2025- The University of Notre Dame
# This software is distributed under the GNU General Public License.
# See the file COPYING for details.

"""The public Executor, which makes the tasks it takes live (submit(tasks), run(tasks)) and tells how they ended. It works
through one runner, _Workers (workers.py) on TaskVine Workers or _Local (local.py) in this process, whose C executor knows
how far every task is."""

import collections
import ctypes
import dataclasses
import os
import re
import sys
import time
import weakref

from . import library, store as _store_module
from .graph import (
    CONTENT_LIMIT, CancelledError, Each, Task, TaskError, _CACHE, _CANCELLED, _FAILED, _LIVE, _NoSuchItem,
    _RUNNING, _Selection, _Symbol, TaskFile, _a, _label, _place, _undeclared,
)
from .local import _Local
from .runner import (
    COMMAND_ERROR_TAIL, _Lock, _Watch, _check_params, _collect, _load_result, _milliseconds, _read_file, _references,
    capi, cvine,
)
from .workers import _Workers

# What TaskError.reason says for each kind of failure that C tells apart.
_REASONS = {
    capi.VINE_GRAPH_FAILURE_FUNCTION: "function", capi.VINE_GRAPH_FAILURE_COMMAND: "command",
    capi.VINE_GRAPH_FAILURE_SIGNAL: "signal", capi.VINE_GRAPH_FAILURE_WORKERS: "workers",
    capi.VINE_GRAPH_FAILURE_INPUT: "input", capi.VINE_GRAPH_FAILURE_RETRIES: "retries",
    capi.VINE_GRAPH_FAILURE_CANCELLED: "cancelled", capi.VINE_GRAPH_FAILURE_SUBMIT: "submit",
    capi.VINE_GRAPH_FAILURE_RESOURCES: "resources", capi.VINE_GRAPH_FAILURE_TIMEOUT: "timeout",
    capi.VINE_GRAPH_FAILURE_STEP: "expand",
}

# A line that the library runtime logs to a function call's standard output (stdout_timed_message()): its progress,
# which a failure message leaves out, or an error, of which it keeps the text after the prefix.
LIBRARY_LOG_LINE = re.compile(r"^\d\d/\d\d/\d\d \d\d:\d\d:\d\d\.\d+ (?:TASK \d+ (?=error:)|.*\n?)", re.MULTILINE)


# The C library, whose standard output the progress bar writes to.
_libc = ctypes.CDLL(None)


class _ProgressBar:
    """The progress bar that Executor.run() draws over the tasks that did not finish when it started and those made
    live since, while standard output, which the C library writes it to, is a terminal."""

    def __init__(self, total, done):
        self.bar = capi.progress_bar_init("Executing Tasks")
        capi.progress_bar_set_update_interval(self.bar, 0.1)
        self.total = total
        self.done = 0
        self.part = capi.progress_bar_create_part("Tasks", total)
        capi.progress_bar_bind_part(self.bar, self.part)
        self.show(total, done)

    def show(self, total, done):
        if total != self.total:
            self.total = total
            capi.progress_bar_set_part_total(self.bar, self.part, total)
        if done > self.done:
            capi.progress_bar_update_part(self.bar, self.part, done - self.done)
            self.done = done

    def finish(self):
        sys.stdout.flush()
        capi.progress_bar_finish(self.bar)
        capi.progress_bar_delete(self.bar)
        # The bar writes to the C library's standard output, which Python's own buffer does not flush.
        _libc.fflush(None)


@dataclasses.dataclass(frozen=True, slots=True)
class Capacity:
    """The Workers connected to an Executor and their resources: Workers, cores, MB of memory, and GPUs, the last two
    None for a local Executor. Fields may be added; read them by name."""

    workers: int
    cores: int
    memory: int
    gpus: int


@dataclasses.dataclass(frozen=True, slots=True)
class Progress:
    """How many tasks this Executor made live and how they ended. Fields may be added; read them by name."""

    total: int
    completed: int
    failed: int
    cancelled: int
    waiting: int


class _AsCompleted:
    """The iterator that Executor.as_completed() returns. It yields each of its tasks once as it finishes, and add()
    gives it another task. The iteration ends when no task is left, and an iteration that ended continues after a later
    add(). The timeout of as_completed() covers the whole iteration."""

    __slots__ = ("_executor", "_watch", "_members", "_deadline")

    def __init__(self, executor, deadline):
        self._executor = executor
        self._watch = _Watch(executor._runner)
        self._members = {}  # node -> Task that was not yielded yet
        self._deadline = deadline

    def __iter__(self):
        return self

    def __len__(self):
        """Return the number of tasks not yielded yet."""
        return len(self._members)

    def add(self, task):
        """Add a live task of this Executor, which is yielded once it finished, or next when it finished already. A task
        the iterator holds and did not yield yet is ignored. Safe to call from another thread than the iteration."""
        self._executor._check_task(task)
        if self._members.setdefault(task._node, task) is task:
            # A task that was added before is handed out twice, and the second time is ignored.
            self._watch.add(task)

    def update(self, tasks):
        """Add each of tasks, as add() does."""
        for task in tasks:
            self.add(task)

    def __next__(self):
        members = self._members
        task = None
        try:
            while members:
                node = self._watch.next(self._deadline)
                task = members.get(node)
                if task is not None:
                    del members[node]
                    return task
                if not node and self._deadline is not None and time.monotonic() >= self._deadline:
                    raise TimeoutError(f"{len(members)} tasks did not finish in time")
        except KeyboardInterrupt:
            # It may have come after the watch handed out a task, which a new watch does again.
            if task is not None:
                members[task._node] = task
            self._watch = _Watch(self._executor._runner)
            for task in list(members.values()):
                self._watch.add(task)
            raise
        raise StopIteration


def _targets(tasks, method):
    """Return (whether one Task was given, the list of the Tasks given) for the argument of Executor.submit() or
    Executor.run(), or raise TypeError for anything but a Task or an iterable of Tasks."""
    if isinstance(tasks, Task):
        return True, [tasks]
    takes = f"Executor.{method}() takes a task or an iterable of tasks, such as vg.Function(f, x) or [a_task, b_task]"
    if isinstance(tasks, _Symbol):
        raise TypeError(f"{takes}, not {tasks!r}; {_give_task(tasks)}")
    if isinstance(tasks, collections.abc.Mapping):
        raise TypeError(f"{takes}, not a dictionary; give it the tasks, such as list(tasks.values())")
    if callable(tasks) and getattr(tasks, "__name__", None):
        raise TypeError(f"{takes}; wrap {tasks.__name__} as vg.Function({tasks.__name__})")
    if isinstance(tasks, (str, bytes)):
        raise TypeError(f"{takes}, not {tasks!r}")
    try:
        targets = list(tasks)
    except TypeError:
        raise TypeError(f"{takes}, not {tasks!r}") from None
    for task in targets:
        if not isinstance(task, Task):
            hint = f"; {_give_task(task)}" if isinstance(task, _Symbol) else ""
            raise TypeError(f"{takes}, not an iterable that holds {task!r}{hint}")
    return False, targets


def _give_task(symbol):
    """Return what to do instead of giving Executor.submit() or Executor.run() a selection or a file of a task."""
    if isinstance(symbol, TaskFile):
        return "give it the task itself, and read the file from task.file(name)"
    if isinstance(symbol, _Selection):
        return "give it the task itself, and select from task.result()"
    if isinstance(symbol, Each):
        return "give it the tasks themselves"
    return "give it a task"


class Executor:
    """Where tasks run: TaskVine Workers that connect to port, or to the Manager named name through the catalog, or,
    with local=True, this process, one task at a time in the order they were submitted, for debugging without Workers.

    A task is made by vg.Function, vg.Command, or vg.Expand, and the tasks among its arguments are the tasks it reads.
    submit(tasks) makes tasks live with every task they read and returns them at once, and run(tasks) does the same
    and waits until they finished. A Task is a future: given to another task, that task receives its result, and its
    result() gives the program its result, waiting for it. cancel() cancels it. A
    task that reads a Task starts once its input exists, so work whose dependencies are known is made up front, and a
    decision that depends on a result is ordinary control flow around result(): make more tasks and submit them, or
    make a vg.Expand, whose builder returns the tasks to run once its inputs exist, with no wait of the caller.
    as_completed() yields tasks as they finish, for reacting to whichever of several running tasks finishes first.
    One Executor runs any number of tasks on its Workers, and a task belongs to the first Executor that takes it. Use
    it in a with statement, or close() it, and read results before it closes:

        with vg.Executor(port=9123) as executor:
            load_task = vg.Function(load, "more.root")
            if executor.run(load_task).result() > 0:
                fit_task = vg.Function(fit, load_task).set(cores=4)
                print(executor.run(fit_task).result())

    Python tasks run in a TaskVine library on the Workers, and commands as standard TaskVine tasks. The library imports
    library_modules when it starts and loads shared, a dictionary from names to objects that tasks take as
    vg.Shared(name). library_files maps local paths to names in the library sandbox, where the library and its tasks
    import them as modules. progress_bar draws a progress bar while run() waits, when standard output is a terminal.
    output_dir holds the directory of the file paths that TaskFile.path returns, which stay after the Executor closed,
    and is made when the first is asked for. params is the escape hatch to TaskVine tuning: settings by name, applied
    once, whose names follow TaskVine and may change with it. They are those of the graph executor (vine_graph_executor.h),
    edata-cache, a budget in bytes of function and argument objects of the first submission that the library loads
    when it starts, and every other name as TaskVine Manager tuning. ssl, staging_path, run_info_path and
    run_info_template are passed to the TaskVine Manager. Every other Manager setting is a TaskVine tuning name in
    params. All arguments are keyword-only.

    Results. The result of a task that can still be asked for without a new task is kept: a task that no task read
    when it was submitted, until a task that reads it is submitted, a task with a declared file that no task reads,
    and every result or file that was read here. Other results are released once the tasks that read them are safe,
    and one of them that is asked for after all, by result(), by a file, or by a task submitted later, is computed
    again, which the caller does not see. A task is let go when its Task is collected, and a Task keeps the Tasks it
    reads."""

    def __init__(self, *, port=cvine.VINE_DEFAULT_PORT, name=None, local=False, progress_bar=True, shared=None,
                 params=None, library_modules=(), library_files=None, output_dir="./outputs", ssl=None,
                 staging_path=None, run_info_path="vine-run-info", run_info_template=None, store=None):
        self._runner = None
        params = dict(params or {})
        # A bad setting raises before a Manager starts for it.
        _check_params(params)
        self._progress_bar = bool(progress_bar)
        self._local = bool(local)
        self._lock = _Lock()  # held while tasks go live
        # node of a task whose failure an error named -> its Task, while it exists (_source_of())
        self._known = weakref.WeakValueDictionary()
        store = None if store is None else _store_module.Store(store)
        if local:
            # A local runner has no Manager, so it takes only what it uses.
            self._runner = _Local(output_dir=output_dir, shared=shared, store=store)
        else:
            self._runner = _Workers(port, name, output_dir=output_dir, library_modules=library_modules,
                                    library_files=library_files, shared=shared, params=params, ssl=ssl,
                                    staging_path=staging_path, run_info_path=run_info_path,
                                    run_info_template=run_info_template, store=store)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        runner = self._runner
        if exc_type is not None:
            # A block that raised discards its results.
            runner.discard()
            return
        try:
            # Tasks that still run finish first.
            if not runner.closed:
                try:
                    runner.drain()
                except RuntimeError:
                    pass
        finally:
            runner.close()

    # A call with a positional argument or an unknown keyword raises before __init__ sets it.
    _runner = None

    def __del__(self):
        runner = self._runner
        if runner is not None:
            try:
                runner.close()
            except Exception:
                pass

    def __repr__(self):
        runner = self._runner
        if runner.closed:
            return "Executor(closed)"
        return "Executor(local)" if self._local else f"Executor(port={runner.port})"

    def close(self):
        """Cancel the tasks that did not finish and release the Workers and every task result. File paths that
        TaskFile.path returned stay in output_dir. Leaving a with block without an exception first waits for the tasks
        that still run, and leaving it with one discards those file paths too. A local Executor finishes the task that
        runs. Closing a closed Executor does nothing."""
        self._runner.close()

    @property
    def port(self):
        """The port Workers connect to, or None for a local or closed Executor."""
        return self._runner.port

    @property
    def name(self):
        """The name of the Manager in the catalog, or None."""
        return self._runner.name

    def capacity(self):
        """Return the Workers connected and their resources as a Capacity with the fields workers, cores, memory (MB),
        and gpus, read about once a second. A local Executor has one Worker of one core, and None for memory and
        gpus."""
        self._runner.check_open()
        return Capacity(*self._runner.capacity())

    def progress(self):
        """Return how far the tasks are that this Executor made live, as a Progress with the fields total, completed,
        failed, cancelled, and waiting, the tasks that did not finish yet."""
        # The tasks that Expands expanded into count as they go live.
        progress = capi.vine_graph_executor_get_progress(self._runner._executor)
        return Progress(progress.total, progress.completed, progress.failed, progress.cancelled, progress.running)

    # Submission.

    def submit(self, tasks):
        """Make a task, or each of an iterable of tasks, live, with every task it reads, directly or through others,
        that is not live yet, each after the tasks it reads, and return at once what was given: the Task, or the list
        of the Tasks. A task that is live already stays as it is. A task belongs to the first Executor that takes it,
        and reads only tasks of that Executor."""
        single, targets = _targets(tasks, "submit")
        self._submit(targets)
        return targets[0] if single else targets

    def run(self, tasks):
        """Submit a task, or each of an iterable of tasks, as submit(tasks) does, wait until they finished, and return
        what was given, as submit(tasks) does: the Task, or the list of the Tasks, so run(task).result() is the result
        of one task. When one of them failed, it raises the TaskError of the task whose own failure explains it
        instead, and when one was cancelled, CancelledError. An interrupt leaves the tasks running, and a later run
        waits for them again."""
        single, targets = _targets(tasks, "run")
        self._submit(targets)
        self._wait_all(targets)
        cancelled = None
        for task in targets:
            state = self._state(task)
            if state == _FAILED:
                source = self._source_of(task, self._runner.failure(task))
                # A source that completed, and whose output could not be recomputed, did not fail itself.
                raise task_error(source if self._state(source) == _FAILED else task)
            if state == _CANCELLED and cancelled is None:
                cancelled = task
        if cancelled is not None:
            raise CancelledError(f"{cancelled!r} was cancelled, so it has no result")
        return targets[0] if single else targets

    def _submit(self, targets):
        """Make tasks live with the tasks they read that are not, each after the tasks it reads."""
        self._runner.check_open()
        # A with block holds only calls: Python may raise an interrupt at the backward jump of a loop, which the
        # block's clean-up does not cover when the jump follows a branch, and the lock would stay held.
        with self._lock:
            self._submit_locked(targets)

    def _submit_locked(self, targets):
        order, readers = _collect(targets, self)
        if not order:
            return
        if self._runner._store is None:
            for task in order:
                if task._flags & _CACHE:
                    raise ValueError(f"{task!r} has cache=True, which needs a store: vg.Executor(store=path)")
        self._runner.submit(self, order, readers)

    # What finished.

    def _state(self, task):
        return self._runner.state(task)

    def _wait_all(self, tasks):
        """Wait until every one of live tasks finished, with a progress bar over the tasks of the Executor that did not
        finish when the wait started and those made live since."""
        waiting = [task for task in dict.fromkeys(tasks) if self._state(task) == _RUNNING]
        if not waiting:
            return
        watch = _Watch(self._runner)
        for task in waiting:
            watch.add(task)
        bar = None
        progress = self.progress()
        before = progress.total - progress.waiting
        try:
            if self._progress_bar and _stdout_is_terminal():
                bar = _ProgressBar(progress.waiting, 0)
            left = len(waiting)
            while left:
                if watch.next(None):
                    left -= 1
                if bar is not None:
                    progress = self.progress()
                    bar.show(progress.total - before, progress.total - progress.waiting - before)
        finally:
            if bar is not None:
                bar.finish()

    def as_completed(self, tasks, timeout=None):
        """Return an iterator over live tasks of this Executor that yields each as it finishes, whatever its outcome,
        and at once those that finished already, as concurrent.futures.as_completed() does. It is for reacting to
        whichever of several running tasks finishes first. A task that failed or was cancelled is yielded like one that
        completed, and its result() tells. With a timeout in seconds, the iteration raises TimeoutError when tasks are
        still unfinished that long after this call. The iterator's add(task) gives it another live task, for a
        controller whose next tasks depend on its own state (see _AsCompleted)."""
        deadline = None if timeout is None else time.monotonic() + timeout
        tasks = list(dict.fromkeys(tasks))
        for task in tasks:
            self._check_task(task)
        iterator = _AsCompleted(self, deadline)
        iterator.update(tasks)
        return iterator

    def _check_task(self, task):
        """Raise unless task is a live task of this Executor."""
        if not isinstance(task, Task):
            raise TypeError("as_completed() takes Tasks")
        if not task._flags & _LIVE:
            raise ValueError(f"{task!r} has not been submitted; submit it first")
        if task._executor is not self:
            raise ValueError(f"{task!r} belongs to another Executor")

    def _cancel(self, task):
        """Cancel a live task that did not finish, and return whether it was cancelled. C cancels the tasks that read it
        with it, and a task that reads it is cancelled when it is submitted."""
        cancelled = self._runner.cancel(task)
        if cancelled:
            # Nothing but the Expand asks for the tasks that it expanded into.
            children = list(task._children or ())
            while children:
                child = children.pop()
                if self._runner.cancel(child):
                    children.extend(child._children or ())
        return cancelled

    # Results.

    def _read(self, task, output, timeout, what, use):
        """Return use(fetched) of an output of a live task, as its bytes or a local path, once the task completed and the
        output came, within timeout seconds when one is given. Raise why the task has no such output otherwise."""
        runner = self._runner
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            state = self._state(task)
            if state == _FAILED:
                raise task_error(task)
            if state == _CANCELLED:
                raise CancelledError(f"{task!r} was cancelled, so it has no result")
            if runner.closed:
                raise RuntimeError(f"The Executor that ran {task!r} is closed{runner.closed_because()}, so its {what} is "
                                   f"gone. Read results before close() or the end of the with block.")
            slice_ = _milliseconds(deadline)
            with runner.waiting():
                fetched = runner.fetch(task, output, slice_)
            if fetched is not None:
                try:
                    return use(fetched)
                except FileNotFoundError:
                    # A path goes when another thread closes the Executor, which the next round reports.
                    if not runner.closed:
                        raise
            elif deadline is not None and slice_ == 0:
                raise TimeoutError(f"{task!r} did not finish in time" if state == _RUNNING else
                                   f"the {what} of {task!r} did not arrive in time")

    def _result(self, task, timeout):
        # The Task keeps the result it returned, so it stays readable after the Executor closed.
        value = task._value = self._read(task, 0, timeout, "result", lambda fetched: _load_result(task, fetched))
        return value

    def _file(self, file, what, destination=None):
        task, name = file.task, file.name
        if file.output is None:
            raise ValueError(_undeclared(task, name))

        def use(fetched):
            if what == "path":
                return self._runner.keep_file(task, name, fetched)
            if what == "save":
                return _place(fetched, destination)
            if not isinstance(fetched, bytes):
                return _read_file(fetched, name, CONTENT_LIMIT)
            return bytes(fetched)

        return self._read(task, file.output, None, f"file {name!r}", use)

    def _lost_error(self, task):
        """Return the TaskError of a completed task whose output was lost and cannot be made again."""
        failure = self._runner.failure(task)
        source = task if failure is None else self._source_of(task, failure)
        because = "" if source is task and failure is None else \
            f" because {'it' if source is task else f'task {_label(source)}'} failed: {failure.message}"
        return TaskError(f"task {_label(task)} completed, but its output was lost, and it cannot be recreated{because}",
                         task, source, "result")

    def _source_of(self, task, failure):
        """Return the Task whose own failure explains that of a task. C names its node. A Task holds the Tasks it reads
        and those it expanded into, and each task on the way from the task to the source failed for the same source, so the
        way is found from the task, once for each source, O(tasks on the way and their arguments)."""
        node = failure.node
        source = self._known.get(node)
        if source is not None:
            return source
        current = task
        while current._node != node:
            for other in (*current._parents, *(current._children or ())):
                found = self._runner.failure(other)
                if found is not None and found.node == node:
                    current = other
                    break
            else:
                return task
        return self._known.setdefault(node, current)


def task_error(task):
    """Return the TaskError of a failed task, which names the task whose own failure explains it."""
    executor = task._executor
    failure = executor._runner.failure(task)
    source = executor._source_of(task, failure)
    message, reason = failure.message or "it failed", _REASONS.get(failure.kind)
    exception = library.load_exception(failure.data)
    exit_code = failure.exit_code if failure.exit_code >= 0 else None
    task_label, source_label = _label(task), _label(source)
    if isinstance(exception, _NoSuchItem):
        # The message names the two tasks, which the Worker that raised it cannot, and needs no traceback, because
        # the selection is in the arguments of the task and not in its function.
        parent = _references(source).get(exception.task) if source._parents else None
        message = (f"{source_label} selects [{exception.step}] from the result of "
                   f"{'a task' if parent is None else _label(parent)}, {_a(exception.kind)}, which has no such item")
        # A value with items keeps the class of what it raised, such as KeyError, and a value without items raises
        # LookupError.
        error_class = exception.error if isinstance(exception.error, type) and issubclass(exception.error, Exception) \
            else LookupError
        try:
            exception = error_class(message)
        except Exception:
            exception = LookupError(message)
        message = f" {message}"
    else:
        message = _failure_text(message, exception, exit_code, source_label)
        if failure.history:
            # A task that was tried again says how its attempts failed before the error of its last one.
            message = f" it failed {failure.attempts} times: {failure.history}, {reason}; the last time:{message}"
    if source is task:
        return TaskError(f"task {task_label} failed:{message}", task, source, reason, exception, exit_code)
    return TaskError(f"task {task_label} did not run because task {source_label} failed:{message}", task, source,
                     reason, exception, exit_code)


def _failure_text(message, exception, exit_code, source_label):
    """Return the part of a TaskError's message that tells how its source failed. A function failure ends with its
    traceback. Lines the library writes before it are not about the function, and neither are its timestamped log
    lines in a message without a traceback. A command's message is its standard error, of which the end tells what went
    wrong."""
    start = message.find("Traceback (most recent call last):")
    if start >= 0:
        message = f"\n{message[start:]}"
        if exception is not None:
            exception.add_note(f"raised by task {source_label}:{message.rstrip()}")
    elif exit_code is not None:
        head, _, error = message.partition("\n")
        if len(error) > COMMAND_ERROR_TAIL:
            error = "...\n" + error[-COMMAND_ERROR_TAIL:]
        message = f" {head}\n{error}" if error else f" {head}"
    else:
        message = f" {LIBRARY_LOG_LINE.sub('', message)}"
    note = _missing_module_note(exception)
    if note:
        message = f"{message.rstrip()}\n{note}"
        exception.add_note(note)
    return message


def _missing_module_note(exception):
    """Return advice for a task that failed because its Worker cannot import a module that this process imports from
    a file of its own, outside the installed packages, or None for any other failure."""
    if not isinstance(exception, ModuleNotFoundError) or not exception.name:
        return None
    name = exception.name.partition(".")[0]
    origin = _store_module.own_module_file(name)
    if not origin:
        return None
    if os.path.basename(origin) == "__init__.py":
        origin = os.path.dirname(origin)
    return (f"The module {name!r} is a local file of this program ({origin}), which Workers do not have. Give it to the "
            f"Executor with library_files={{{origin!r}: {os.path.basename(origin)!r}}} and "
            f"library_modules=[{name!r}], or install it in the environment of the Workers.")


def _stdout_is_terminal():
    """Return whether the standard output of the process, which the C library writes the progress bar to, is a
    terminal."""
    try:
        return os.isatty(1)
    except OSError:
        return False
