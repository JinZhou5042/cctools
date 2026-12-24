# Copyright (C) 2025- The University of Notre Dame
# This software is distributed under the GNU General Public License.
# See the file COPYING for details.

"""The runner of an Executor in this process (_Local), for debugging without TaskVine. Every task is a step that the C
executor hands out once what it reads completed, and one thread does them one at a time."""

import collections
import contextlib
import ctypes
import os
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time

import cloudpickle

from . import digest as _digest_module, library, task as _task_module
from .task import COMMAND_RESULT_LIMIT, Command, Expand, _CACHED, _COMPLETED, _Lasting, _Packer, _RUNNING, _SMALL, _label, _references
from .runner import _Lock, _WORK, _Runner, _Watch, _capi, _check_task, capi

# Held while a local runner executes a task, so the local tasks of every Executor run one at a time. A local task
# changes the working directory of its thread, which has a working directory of its own (_own_working_directory()).
# Where a thread cannot have one, the task changes that of the process, and the lock is also held while a relative path
# is resolved (task._working_directory_lock).
_LOCAL_TASKS = _Lock()
os.register_at_fork(after_in_child=_LOCAL_TASKS._at_fork_reinit)


@contextlib.contextmanager
def _local_tasks_released():
    """Let other local tasks run while a local task waits for a local runner, as a task that runs tasks on a local
    Executor of its own does, whose thread needs _LOCAL_TASKS to run the tasks it waits for. The waiting task runs no
    code meanwhile, so local tasks still run one at a time, and each restores the working directory it changed."""
    if not _LOCAL_TASKS._is_owned():
        yield
        return
    state = _LOCAL_TASKS._release_save()
    try:
        yield
    finally:
        _LOCAL_TASKS._acquire_restore(state)


class _InputUnavailable(Exception):
    """A local Executor could not fetch an input of a task, which fails the task with reason "input"."""


class _Local(_Runner):
    """The runner of an Executor in this process, for debugging without TaskVine. A thread of its own runs the submitted
    tasks one at a time, in the order they were submitted as far as what they read completed, while the program goes
    on, as with Workers. Each task runs in a sandbox directory of its own, and its function and arguments are
    serialized as on Workers, so it gets copies of them. Commands run with /bin/sh in the sandbox, which holds links to
    the files and results they read. The local tasks of every Executor run one at a time (_LOCAL_TASKS)."""

    _step_role = "vine-graph-local"
    _task_lock = _LOCAL_TASKS

    def __init__(self, *, output_dir="./outputs", library_files=None, shared=None, store=None):
        super().__init__(output_dir, shared, store)
        if store is not None:
            self._digests = _digest_module.Digests(library_files, lambda value: None, False)
        # node of a task that completed and whose Task exists -> the local paths of its outputs, its result first
        self._written = {}
        self._dropped = collections.deque()  # nodes of Tasks that were collected, whose files are removed
        self._downloads = {}  # URL -> local path of its copy in the run directory
        self._seconds = 0.0
        self._open()

    @staticmethod
    def _set_up_steps():
        _own_working_directory()

    def waiting(self):
        return _local_tasks_released()

    def nothing_ended(self):
        if self._stepper is not None and self._stepper.ident == threading.get_ident():
            raise RuntimeError("a builder waits for a task, which a local Executor runs only after the builder; return a "
                               "vg.Expand that reads the task instead")

    # Submission. C hands out a node once the tasks it reads completed, and reads none of its outputs or files.

    def _plan(self, task, readers):
        _check_task(task, self._shared)
        # What a runner on Workers cannot serialize or name fails here too. The builder of an Expand runs in this
        # process in both.
        if not isinstance(task, Expand):
            if not isinstance(task, Command):
                cloudpickle.dumps(task._func)
                packed = _serialized(task)
                # A later change of a small argument does not reach the task, as on Workers. Large ones would take memory.
                task._held = packed if len(packed.data) <= _SMALL else None
        self._file_names(task)
        # In the order of a runner on Workers, so both know a task by the same entry of the store.
        inputs = [(file.task._node, file.output, None, None, None) if wire[0] == "output" else
                  (0, 0, wire[1], None, None) for wire, file in task._reads.items()]
        return None, capi.VINE_GRAPH_TASK_CLIENT, [*inputs, *self._after(task._results)], None

    def _after(self, tasks):
        """Return the inputs of a node that waits for tasks."""
        return [(task._node, 0, None, None, None) for task in tasks]

    def _plan_gather(self, task, tasks):
        self._steps[task._node] = list(tasks)
        return capi.VINE_GRAPH_TASK_CLIENT, self._after(tasks), None

    # Steps.

    def _between_steps(self):
        """Remove what the tasks wrote whose Tasks were collected."""
        while self._dropped:
            node = self._dropped.popleft()
            paths = self._written.pop(node, None)
            # The store keeps what it gave, which lies elsewhere.
            if paths is not None and not isinstance(paths[0], _Lasting):
                shutil.rmtree(self._task_directory(node), ignore_errors=True)

    def _forget(self, node, held):
        self._dropped.append(node)

    def _do(self, node, step):
        if type(step) is list:
            directory = self._task_directory(node)
            os.makedirs(directory)
            self._written[node] = [self._save_result(directory, [self._load(task) for task in step])]
        elif isinstance(step, Expand):
            self._expand(step)
            return
        else:
            entry = _capi.vine_graph_executor_get_entry(self._executor, node) if step._flags & _CACHED else None
            if entry is None:
                self._run_task(node, step)
                return
            self._written[node] = [_Lasting(os.path.join(entry, str(output))) for output in range(len(self._outputs(step)))]
        self._end_step(node)

    @staticmethod
    def _save_result(directory, value):
        """Write the result of a task to its directory, under a name that no file of the task has, and return its
        path."""
        path = os.path.join(directory, "vine-graph-result")
        library.save_result(path, value)
        return path

    def _load(self, task):
        path = self._written[task._node][0]
        return library.load_text_result(path) if isinstance(task, Command) else library.load_result(path)

    def _output_path(self, file):
        return self._written[file.task._node][file.output]

    def _work_directory(self):
        """Return the directory for what the tasks write, which goes when the runner closes."""
        directory = os.path.join(self._output_directory(), _WORK)
        os.makedirs(directory, exist_ok=True)
        return directory

    def _task_directory(self, node):
        return os.path.join(self._work_directory(), f"task-{node}")

    def _run_task(self, node, task):
        """Run one attempt of a task in a new sandbox, and tell C how it ended, which decides whether another follows."""
        directory = self._task_directory(node)
        if os.path.lexists(directory):
            # Moved aside first, since a process that the earlier attempt left may still write to it.
            aside = tempfile.mkdtemp(dir=os.path.dirname(directory))
            os.rename(directory, aside)
            shutil.rmtree(aside, ignore_errors=True)
        os.makedirs(directory)
        started = time.time()
        try:
            run = self._run_command if isinstance(task, Command) else self._run_function
            result, failure = run(task, directory)
        except _InputUnavailable as error:
            failure = (capi.VINE_GRAPH_FAILURE_INPUT, str(error))
        finally:
            self._seconds += time.time() - started
        if failure is None:
            paths = self._written[node] = [result, *(os.path.join(directory, path) for path in task._outputs or ())]
            if task._flags & _CACHED:
                error = _capi.vine_graph_executor_store(self._executor, node, tuple(paths))
                if error and not self.closed:
                    print(f"vine_graph: the store could not keep the result of {_label(task)}: {os.strerror(error)}",
                          file=sys.stderr, flush=True)
        self._end_step(node, *failure or ())

    def _run_function(self, task, directory):
        """Run a function in directory, and return the path of its result and None, or None and the arguments of
        _end_step() that tell how it failed."""
        # The process runs one call at a time, so a Function's cores change nothing here.
        serialized = task._held or _serialized(task)
        parents = _references(task)

        def file_path(wire):
            kind, where, name = wire
            if kind == "output":
                return self._output_path(task._reads[wire])
            local = where if kind == "input" else self._download(where)
            if name is None:
                return local
            # A File with a name is reached under that name, as in a Worker's sandbox.
            link = os.path.join(directory, name)
            if not os.path.lexists(link):
                os.symlink(local, link)
            return link

        read = library.reader(lambda key: self._load(parents[key]), file_path,
                              lambda name: cloudpickle.loads(self._shared[name]), dict.fromkeys(task._selections or ()))
        with _LOCAL_TASKS:
            previous_cwd = os.getcwd()
            os.chdir(directory)
            try:
                args, kwargs = serialized.load(read)
                output = task._func(*args, **kwargs)
                for path in task._outputs or ():
                    if not os.path.lexists(os.path.join(directory, path)):
                        raise FileNotFoundError(f"the function did not write its output {path!r}")
                return self._save_result(directory, output), None
            except _InputUnavailable:
                raise
            except BaseException as error:
                # As on a Worker, anything the function raises, including an exit, fails the task.
                return None, (capi.VINE_GRAPH_FAILURE_FUNCTION, library.failure_report(error),
                              capi.VINE_GRAPH_RETRY_STATUS if task._settings.retries_cover(type(error)) else 1)
            finally:
                os.chdir(previous_cwd)

    def _run_command(self, task, directory):
        """Run a command in directory, and return as _run_function() does."""
        names = self._file_names(task)
        script, results = self._command_line(task, shlex.quote(sys.executable), names)
        line = capi.vine_graph_command_text(script, (library.RESULT, *(task._outputs or ())), COMMAND_RESULT_LIMIT)
        links = {path: self._written[source._node][0] for path, (source, _) in results.items()}
        for wire, path in names.items():
            links[path] = self._output_path(task._reads[wire]) if wire[0] == "output" else \
                wire[1] if wire[0] == "input" else self._download(wire[1])
        for path, local in links.items():
            os.symlink(local, os.path.join(directory, path))
        # A Worker tells a command the cores and memory it requested in CORES and MEMORY, and a command that requested
        # no GPUs sees none.
        settings = task._settings
        env = dict(os.environ, CORES=str(settings.cores))
        if settings.memory is not None:
            env["MEMORY"] = str(settings.memory)
        if not settings.gpus:
            env["CUDA_VISIBLE_DEVICES"] = ""
        # The command runs in a session of its own, so a time limit stops every process it started, as on a Worker.
        process = subprocess.Popen(["/bin/sh", "-c", line], cwd=directory, stdin=subprocess.DEVNULL,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, env=env, start_new_session=True)
        try:
            _, stderr = process.communicate(timeout=settings.time_limit)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
            return None, (capi.VINE_GRAPH_FAILURE_TIMEOUT, f"it ran longer than its time limit of {settings.time_limit} s")
        if process.returncode != 0:
            # A shell that a signal killed counts as the shell counts such a command.
            status = process.returncode if process.returncode > 0 else 128 - process.returncode
            error = stderr.decode("utf-8", "replace").replace("\0", "\N{REPLACEMENT CHARACTER}")
            return None, (capi.VINE_GRAPH_FAILURE_COMMAND, f"its command exited with status {status}:\n{error}", status)
        return os.path.join(directory, library.RESULT), None

    def _download(self, url):
        """Return the local path of a URL, downloaded once into the run directory, as a Worker fetches it once. A URL
        that cannot be fetched raises, which fails the task."""
        path = self._downloads.get(url)
        if path is None:
            directory = os.path.join(self._work_directory(), "urls")
            os.makedirs(directory, exist_ok=True)
            path = os.path.join(directory, str(len(self._downloads) + 1))
            try:
                if url.startswith("root://"):
                    subprocess.run(["xrdcp", "--nopbar", "--force", url, path], check=True,
                                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                else:
                    import urllib.request
                    with urllib.request.urlopen(url, timeout=60) as response, open(path + ".part", "wb") as stream:
                        shutil.copyfileobj(response, stream)
                    os.rename(path + ".part", path)
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                raise _InputUnavailable(f"its input {url} could not be fetched: {error}") from None
            self._downloads[url] = path
        return path

    # Results.

    def fetch(self, task, output, timeout):
        """Return the local path of an output of a task, or None when the task did not complete within timeout
        milliseconds."""
        if self.state(task) == _RUNNING:
            watch = _Watch(self)
            watch.add(task)
            watch.next(None, timeout)
        if self.state(task) != _COMPLETED:
            return None
        return self._written[task._node][output]

    def capacity(self):
        return (1, 1, None, None)

    def stats(self):
        return {"makespan": self._seconds, "recovery_tasks": 0, "durability": None, "vault": None}


def _serialized(task):
    """Return the arguments of a task serialized as one _Packed, without any data of this process."""
    packer = _Packer(lambda symbol: symbol._wire(), share=False)
    packer.dump((task.args, task.kwargs))
    return packer.packed()


# The flag of unshare(2) that gives the calling thread a working directory of its own.
_CLONE_FS = 0x200


def _own_working_directory():
    """Give the calling thread a working directory of its own, so the local tasks it runs change the working directory
    of no other thread. Where the system does not allow it, local tasks change that of the process, and the lock of
    local tasks guards relative paths that the program's threads resolve meanwhile."""
    try:
        if ctypes.CDLL(None, use_errno=True).unshare(_CLONE_FS) == 0:
            return
    except (OSError, AttributeError):
        pass
    _task_module._working_directory_lock = _LOCAL_TASKS
