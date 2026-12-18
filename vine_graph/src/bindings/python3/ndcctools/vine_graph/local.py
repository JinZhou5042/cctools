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
import time

import cloudpickle

from . import digest as _digest_module, library, task as _task_module
from .task import COMMAND_RESULT_LIMIT, Command, Expand, _COMPLETED, _Lasting, _RUNNING, _kind, _label
from .runner import _Lock, _WORK, _Pickler, _Runner, _Watch, _check_task, _references, capi

# Held while a local runner executes a task, so the local tasks of every Executor run one at a time. A local task
# changes the working directory of its thread, which has a working directory of its own (_own_working_directory()).
# Where a thread cannot have one, the task changes that of the process, and the lock is also held while a relative path
# is resolved (task._working_directory_lock).
_LOCAL_TASKS = _Lock()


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


class _Written:
    """What a task wrote: the local path of its result, those of its files by their sandbox paths, and whether the store
    keeps them."""

    __slots__ = ("result", "files", "stored")

    def __init__(self, result, files, stored=False):
        self.result = result
        self.files = files
        self.stored = stored


class _Gather:
    """The second step of an Expand, which gathers the results of the tasks that its builder returned."""

    __slots__ = ("node", "tasks")

    def __init__(self, node, tasks):
        self.node = node
        self.tasks = tasks


class _Local(_Runner):
    """The runner of an Executor in this process, for debugging without TaskVine. A thread of its own runs the submitted
    tasks one at a time, in the order they were submitted as far as what they read completed, while the program goes
    on, as with Workers. Each task runs in a sandbox directory of its own, and its function and arguments are
    serialized as on Workers, so it gets copies of them. Commands run with /bin/sh in the sandbox, which holds links to
    the files and results they read. The local tasks of every Executor run one at a time (_LOCAL_TASKS)."""

    _step_role = "vine-graph-local"

    def __init__(self, *, output_dir="./outputs", shared=None, store=None):
        super().__init__(output_dir, shared, store)
        self._written = {}  # node -> _Written of a task that completed and whose Task exists
        self._dropped = collections.deque()  # nodes of Tasks that were collected, whose files are removed
        self._downloads = {}  # URL -> local path of its copy in the run directory
        self._seconds = 0.0
        self._task_pickler = None  # of the thread of the steps, which serializes the arguments of the tasks it runs
        self._open()

    @staticmethod
    def _set_up_steps():
        _own_working_directory()

    def waiting(self):
        return _local_tasks_released()

    # Submission. A node writes nothing that C knows, and only waits for the tasks it reads.

    def _outputs(self, task):
        return ()

    def _plan(self, task, readers):
        _check_task(task, self._shared)
        # The function and its arguments are serialized as a runner on Workers serializes them, so one that cannot be
        # serialized fails alike. The builder of an Expand runs here and is not serialized.
        kind = _kind(task)
        if kind is not Expand:
            if kind is not Command:
                self._pickler.dumps(task._func)
                self._pickler.dumps((task._args, task._kwargs))
            self._look_up(task)
        # The names of its files are checked as a runner on Workers checks them.
        if task._reads:
            self._file_names(task, {library.file_identity(ref): None for ref in task._reads})
        return None, capi.VINE_GRAPH_TASK_CLIENT, self._after(task._parents), None, None

    def _after(self, tasks):
        """Return the inputs of a node that waits for tasks."""
        return [(task._node, 0, None, None, None) for task in tasks]

    def _plan_gather(self, task, tasks):
        self._steps[task._node] = _Gather(task._node, tasks)
        return capi.VINE_GRAPH_TASK_CLIENT, self._after(tasks), None

    # Steps.

    def _between_steps(self):
        """Remove what the tasks wrote whose Tasks were collected."""
        while self._dropped:
            node = self._dropped.popleft()
            written = self._written.pop(node, None)
            if written is None or written.stored:
                continue
            try:
                os.unlink(written.result)
            except OSError:
                pass
            shutil.rmtree(self._task_directory(node), ignore_errors=True)

    def _forget(self, node, held):
        self._dropped.append(node)

    def _do(self, node, step):
        if type(step) is _Gather:
            path = os.path.join(self._work_directory(), f"result-{node}")
            library.save_result(path, [self._load(task) for task in step.tasks])
            self._written[node] = _Written(path, {})
            self._end_step(node)
        elif _kind(step) is Expand:
            sources = _references(step)
            self._expand(step, lambda key: self._load(sources[key]),
                         lambda identity: self._written[sources[identity[1]]._node].files[identity[2]]
                         if identity[0] == "output" else identity[1], _LOCAL_TASKS)
        elif step._store is not None and step._store[1] is not None:
            entry = step._store[1]
            self._written[node] = _Written(os.path.join(entry, _digest_module.RESULT), {
                path: os.path.join(entry, _digest_module.FILES, path) for path in step._outputs or ()}, True)
            self._end_step(node)
        else:
            self._run_task(node, step)

    def _load(self, task):
        """Load the result of a completed task for a task that reads it: a command's text or a Python task's object."""
        path = self._written[task._node].result
        return library.load_text_result(path) if _kind(task) is Command else library.load_result(path)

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
            result, failure = self._run_command(task, directory) if _kind(task) is Command else \
                self._run_function(task, directory)
        except _InputUnavailable as error:
            failure = (capi.VINE_GRAPH_FAILURE_INPUT, str(error))
        finally:
            self._seconds += time.time() - started
        if failure is not None:
            self._end_step(node, *failure)
            return
        written = self._written[node] = _Written(result, {
            path: os.path.abspath(os.path.join(directory, path)) for path in task._outputs or ()})
        if task._store is not None:
            items = [(_digest_module.RESULT, result)]
            items.extend((os.path.join(_digest_module.FILES, path), local) for path, local in written.files.items())
            try:
                self._store.write(task._store[0], items)
            except Exception as error:
                print(f"vine_graph: the store could not keep the result of {_label(task)}: {error}", file=sys.stderr,
                      flush=True)
        self._end_step(node)

    def _run_function(self, task, directory):
        """Run a function in directory, and return the path of its result and None, or None and the arguments of
        _end_step() that tell how it failed."""
        # The process runs one call at a time, so a Function's cores change nothing here.
        if self._task_pickler is None:
            self._task_pickler = _Pickler()
        serialized = self._task_pickler.dumps((task._args, task._kwargs))
        sources = _references(task)

        def file_path(identity):
            if identity[0] == "output":
                return self._written[sources[identity[1]]._node].files[identity[2]]
            local = identity[1] if identity[0] == "input" else self._download(identity[1])
            if identity[2] is None:
                return local
            # A File with a name is reached under that name, as in a Worker's sandbox.
            link = os.path.join(directory, identity[2])
            if not os.path.lexists(link):
                os.symlink(local, link)
            return link

        with _LOCAL_TASKS:
            previous_cwd = os.getcwd()
            os.chdir(directory)
            try:
                args, kwargs = cloudpickle.loads(serialized)
                output = library.run_task(task._func, args, kwargs, lambda key: self._load(sources[key]), file_path,
                                          lambda name: cloudpickle.loads(self._shared[name]), task._selections or ())
                for path in task._outputs or ():
                    if not os.path.lexists(os.path.join(directory, path)):
                        raise FileNotFoundError(f"the function did not write its output {path!r}")
                result = os.path.join(self._work_directory(), f"result-{task._node}")
                library.save_result(result, output)
                return result, None
            except _InputUnavailable:
                raise
            except BaseException as error:
                # As on a Worker, anything the function raises, including an exit, fails the task.
                report = library.failure_report(error, __file__, library.__file__)
                return None, (capi.VINE_GRAPH_FAILURE_FUNCTION, report,
                              capi.VINE_GRAPH_RETRY_STATUS if task._options.retries_cover(type(error)) else 1)
            finally:
                os.chdir(previous_cwd)

    def _run_command(self, task, directory):
        """Run a command in directory, and return as _run_function() does."""
        script, results, files = self._command_line(task, shlex.quote(sys.executable))
        line = capi.vine_graph_command_text(script, (library.RESULT, *(task._outputs or ())), COMMAND_RESULT_LIMIT)
        for path, source, _ in results:
            os.symlink(self._written[source._node].result, os.path.join(directory, path))
        for identity, path, source in files:
            if identity[0] == "url":
                local = self._download(identity[1])
            else:
                local = identity[1] if source is None else self._written[source._node].files[identity[2]]
            os.symlink(local, os.path.join(directory, path))
        # A Worker tells a command the cores and memory it requested in CORES and MEMORY, and a command that requested
        # no GPUs sees none.
        options = task._options
        env = dict(os.environ, CORES=str(options.cores))
        if options.memory is not None:
            env["MEMORY"] = str(options.memory)
        if not options.gpus:
            env["CUDA_VISIBLE_DEVICES"] = ""
        # The command runs in a session of its own, so a time limit stops every process it started, as on a Worker.
        process = subprocess.Popen(["/bin/sh", "-c", line], cwd=directory, stdin=subprocess.DEVNULL,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, env=env, start_new_session=True)
        try:
            _, stderr = process.communicate(timeout=options.time_limit)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
            return None, (capi.VINE_GRAPH_FAILURE_TIMEOUT, f"it ran longer than its time limit of {options.time_limit} s")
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
        written = self._written[task._node]
        path = written.result if output == 0 else written.files[task.outputs[output - 1]]
        return _Lasting(path) if written.stored else path

    def capacity(self):
        return (1, 1, None, None)

    def stats(self):
        return {"makespan": self._seconds, "recovery_tasks": 0, "durability": None, "vault": None}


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
