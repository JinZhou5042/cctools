# Vine Graph

Vine Graph runs Python functions and shell commands as tasks on TaskVine.
Tasks read each other's results, and the graph they form may grow while it
runs.

## Install

Vine Graph is on the `vine-graph` branch of
`https://github.com/JinZhou5042/cctools`. It needs a C compiler, `make`,
`swig`, and Python 3 with its development headers, `cloudpickle`, and
`threadpoolctl`. Build it in an activated conda environment that has them.

```sh
unset PYTHONPATH
git clone -b vine-graph https://github.com/JinZhou5042/cctools.git cctools-src
cd cctools-src
./configure --prefix $CONDA_PREFIX --with-base-dir $CONDA_PREFIX
make -j8
make install
```

This installs into the conda environment, replacing any `ndcctools` it had, so
every terminal with the environment activated can run programs and workers.
Check the installation with the example, which ends by printing `vine_graph example: OK`.

```sh
python3 vine_graph/src/examples/vine_example_graph.py --local       # in this process
python3 vine_graph/src/examples/vine_example_graph.py --port 9200   # as a manager, and
vine_worker localhost 9200                                           # in a second terminal
```

## Quick start

```python
import ndcctools.vine_graph as vg

def square(value):
    return value * value

def per_value(count):
    return [vg.Function(square, value) for value in range(int(count))]

count_task = vg.Command("echo {n}", n=4)          # a shell command, whose result is "4\n"
squares_task = vg.Expand(per_value, count_task)  # four Functions, decided from that result
total_task = vg.Function(sum, squares_task)      # reads their results [0, 1, 4, 9]

with vg.Executor() as ex:
    print(ex.run(total_task).result())  # 14
```

Three rules cover the interface.

1. **Make tasks** with `vg.Function(func, *args, **kwargs)`, which calls
   `func`, `vg.Command(template, **fields)`, which runs a shell command, or
   `vg.Expand(builder, *args, **kwargs)`, which makes more tasks from results.
2. **A task is a future.** Give it to another task and that task receives its
   result. Call `task.result()` and the program receives it. The arguments
   are the graph, and a task starts as soon as the tasks it reads finished.
3. **Run tasks with an Executor.** `ex.submit(tasks)` starts a task or a list
   of tasks, with every task they read, and returns them. `ex.run(tasks)` does
   the same and waits. So `ex.run(task).result()` runs a task and reads it.

`vg.Executor()` runs tasks on up to 8 cores of this computer.
[Running on workers](#running-on-workers) shows how to use more. The example
`vine_example_graph.py` uses every part of the interface in 100 lines.

## Tasks

### Functions

`vg.Function` takes any callable that `cloudpickle` can serialize, such as a function,
a lambda, a builtin such as `sum`, a `functools.partial`, a bound method, a
class, or an object with `__call__`. A task can receive a whole result, an item of one (`task["key"]`, or
`task.attr("name")` for an attribute), or tasks inside lists, dictionaries,
and dataclasses. In the program, read an item as `task.result()["key"]`.

```python
stats_task = vg.Function(stats, data_task)
plot_task = vg.Function(plot, stats_task["mean"], [model_task, other_task])
```

Do not change a list or another object after you passed it to a task, because
the task may see it before or after the change. Pass a copy such as `list(items)`
instead. Arguments and results are pickled, so a task neither takes nor returns a
generator, an open file, or a lock. Make a list of what a generator yields. A task
cannot be used inside a function, so pass it as an argument.

Every task on a worker gets copies of its function and arguments, so a change of
a global variable or an object stays within the task. With `local=True` it gets
copies of its arguments only. That includes random generators. A
`numpy.random.default_rng()` made in the program gives every task the same
numbers, and so does a function imported by name, as in `from numpy.random
import rand`. Make the generator inside the function, from a seed that you pass,
or call `numpy.random.rand()` through the module.

### Reading many results one at a time

A function that is given many tasks receives all their results at once, so a
merge holds every input in memory before it starts. Wrap the tasks in
`vg.Each(*tasks)`, with the star for a list, and the function receives an
iterable that loads each result only when the loop reaches it, in the given
order. The merge then holds one input at a time besides what it keeps.

```python
def merge(histograms):
    total = None
    for histogram in histograms:
        total = histogram if total is None else total + histogram
    return total

fill_tasks = [vg.Function(fill, chunk) for chunk in chunks]
merge_task = vg.Function(merge, vg.Each(*fill_tasks))
```

`vg.Each` holds tasks and their items, such as `task["counts"]`, and reads
them as direct arguments would. The iterable has `len()`, can be looped over again,
and takes an index (`histograms[3]`). Every pass and every index loads the
result again, so keep one that is used twice in a variable. Only `vg.Function` takes it.

### Commands

`vg.Command(template, **fields)` runs a command line in its own directory and
returns its standard output (at most 1 MiB). Each `{field}` is filled
shell-quoted. A file becomes its path, a task `str()` of its result, and a list
each of its elements.

```python
import ndcctools.vine_graph as vg
from pathlib import Path

Path("words.txt").write_text("pear\napple\nfig\n")

sort_task = vg.Command("sort {source} > sorted.txt", source=vg.File("words.txt")).set(outputs=["sorted.txt"])
first_task = vg.Command("head -n 1 {source}", source=sort_task.file("sorted.txt"))

with vg.Executor(local=True) as ex:
    assert ex.run(first_task).result() == "apple\n"
```

A non-zero exit fails the task. Write `{{` and `}}` for literal braces.

### Files

- `vg.File(path)` is a local file or directory a task reads. A Function
  receives its path, under the same base name.
- `vg.URL(url)` is a remote file (`http`, `https`, `ftp`, `root://`) that each
  worker downloads once.
- `task.file(name)` is a file that the task writes. Declare it before the task
  runs, with `task.file(name)` or `set(outputs=[name])`. Give it to other tasks,
  and once the task finished read it with `.text`, `.content` (bytes, up to 16
  MiB), or `.save(path)`.

```python
import ndcctools.vine_graph as vg
from pathlib import Path

def uppercase(path):
    Path("result.txt").write_text(Path(path).read_text().upper())

Path("input.txt").write_text("vine graph\n")
result_file = vg.Function(uppercase, vg.File("input.txt")).file("result.txt")

with vg.Executor(local=True) as ex:
    length_task = ex.run(vg.Function(lambda path: len(Path(path).read_text()), result_file))
    assert length_task.result() == 11
    assert result_file.text == "VINE GRAPH\n"
    result_file.save("kept/result.txt")
```

Never write to an input, since it may be a shared copy.

### Settings

`task.set(**settings)` sets any of these before the task runs and returns the
task. A dictionary such as `big = dict(cores=4, retries=2)` gives many tasks the
same settings with `.set(**big)`.

| Setting | Default | Meaning |
| --- | --- | --- |
| `cores` | `1` | Cores the task uses. It also limits OpenMP and BLAS threads. |
| `memory` | `None` | Memory in MB that the task waits for on a worker. It is a request and not a limit. |
| `gpus` | `0` | GPUs the task uses. |
| `outputs` | `()` | Files the task writes, such as `["{n}.jpg"]`, with placeholders filled from its arguments. A missing one fails the task. |
| `time_limit` | `None` | Seconds after which the task is stopped. With `local=True` only a command is stopped. |
| `retries` | `0` | Further attempts after a failure whose exception is an instance of `retry_on`. When set, it also limits how often the task runs again after a lost worker, which is otherwise unlimited. |
| `retry_on` | `Exception` | Exception classes worth a retry. A failed command counts as `subprocess.CalledProcessError`, a time limit as `TimeoutError`. |
| `cache` | `False` | Reuse the result across runs, given an Executor `store`. See [Caching](#caching-results-across-runs). |
| `name` | `None` | A name for the task in messages and errors, of up to 64 letters, digits, and `_.+-`, without spaces. |

Tasks see their resources as `CORES`, `MEMORY`, `GPUS`, and
`CUDA_VISIBLE_DEVICES`. A task that needs more than any connected worker has
waits for a larger worker, with one notice.

## Running tasks

Tasks run in the background once submitted. `task.result(timeout=None)` waits
for one, and `task.done()` tells whether it finished. Decide what to run next
with plain Python around results.

```python
import ndcctools.vine_graph as vg

def improve(guess, target):
    return (guess + target / guess) / 2

guess_task = vg.Function(float, 1)
with vg.Executor(local=True) as ex:
    while abs(ex.run(guess_task).result() ** 2 - 2) > 1e-9:
        guess_task = vg.Function(improve, guess_task, 2)
    assert round(guess_task.result(), 6) == 1.414214
```

`ex.as_completed(tasks, timeout=None)` yields submitted tasks as they finish, as
`concurrent.futures.as_completed()` does, so submit them first. `task.cancel()`
stops a task and the tasks that read it.

```python
import ndcctools.vine_graph as vg

trial_tasks = [vg.Function(lambda s: s * 37 % 101, seed) for seed in range(50)]
with vg.Executor(local=True) as ex:
    for task in ex.as_completed(ex.submit(trial_tasks)):
        if task.result() > 90:
            break
    for other in trial_tasks:
        other.cancel()
```

Read results before the Executor closes. Leaving the `with` block waits for
the tasks still running. It does not raise when one of them failed, so call
`result()` or `ex.run()` for every task whose failure matters.

### Expanding

When the tasks to run depend on a result, such as one task per file of a
listing, use `vg.Expand(builder, *args)`. Once its inputs finished,
`builder(*values)` runs once in the program and returns a list of tasks. The
Expand's result is the list of their results, so other tasks can read it.

```python
import ndcctools.vine_graph as vg

def list_files(dataset):
    return [f"{dataset}/file{index}.root" for index in range(4)]

def process(path):
    return len(path)

def per_file(paths):
    return [vg.Function(process, path) for path in paths]

files_task = vg.Function(list_files, "/data/run7")
counts_task = vg.Expand(per_file, files_task).set(cores=2)
total_task = vg.Function(sum, counts_task)

with vg.Executor(local=True) as ex:
    assert ex.run(total_task).result() == 4 * len("/data/run7/file0.root")
```

The tasks a builder returns take the Expand's settings, and may be Expands
themselves. A builder never waits for a task with `result()` or `ex.run()`. Return
an Expand that reads the task instead.

## Failures

A task fails when its function raises, its command exits non-zero, or it runs
out of retries. The tasks that read it fail too, and the others keep running.
A lost worker is not a failure, and its tasks run again elsewhere, as often as
needed. A task that itself makes workers exit, for example by using all their
memory, would do so without end. Give it `retries=k`, and it fails with reason
`"workers"` when it loses its worker again after `k` more tries.

`ex.run()` and `task.result()` raise a `vg.TaskError`.

```python
import ndcctools.vine_graph as vg

number_tasks = [vg.Function(int, text) for text in ("1", "2.", "3")]
total_task = vg.Function(sum, number_tasks)

with vg.Executor(local=True) as ex:
    try:
        ex.run(total_task)
    except vg.TaskError as error:
        assert error.source is number_tasks[1]
        assert error.reason == "function"
        assert isinstance(error.exception, ValueError)
```

| Field | Meaning |
| --- | --- |
| `task` | The task that has no result. |
| `source` | The task whose own failure caused it, possibly `task` itself. |
| `reason` | Such as `"function"`, `"command"`, `"timeout"`, `"resources"`, `"input"`, or `"expand"`. |
| `exception` | The exception the function raised, or `None`. |
| `exit_code` | The exit status of the command, or `None`. |

A failed task stays failed. Fix the cause and make a new task.

## Running on workers

Tasks run on TaskVine workers. Without `port` and `name` the Executor starts
one worker on this computer, with the cores that the program may use and at most
8, and stops it at close. A program that opens another such Executor closes the
one before it.

With a port, the Executor waits for workers that you start, on this computer or
on others, with any number of cores.

```python
with vg.Executor(port=9123) as ex:
    print(ex.run(total_task).result())
```

Start workers with `vine_worker localhost 9123`, or many with
`vine_submit_workers` or `vine_factory` (see the [TaskVine manual](index.md)).

- **Workers need the program's Python environment**, meaning the same Python,
  `cloudpickle`, `ndcctools`, and the packages tasks import. Start them from
  the same environment, or give the factory a Poncho package of it
  (`poncho_package_create "$CONDA_PREFIX" env.tar.gz`, then
  `vine_factory --poncho-env env.tar.gz`).
- **Local modules travel explicitly.** A function defined in the main program
  travels with its task. One from a local file such as `helpers.py` needs
  `library_files={"helpers.py": "helpers.py"}` and `library_modules=["helpers"]`.
- **Large shared objects load once per worker.** `shared={"model": model}`
  loads them when the worker starts, and `vg.Shared("model")` as an argument
  stands for one.
- **Ports.** Workers also copy results to and from a second port of the
  manager, so behind a firewall give a range such as `port=(9123, 9124)`.
  Workers open these connections, so the manager never needs to reach them.
  They are plain http, also with `ssl`. Workers need `curl`.

With `local=True`, tasks run one at a time in the process of the program, so a
debugger stops in them. A function then sees no `CORES` or `MEMORY`, and `cores`
changes nothing for it.

On workers, `print` in a Python task is not shown. Return what you want to see.
`ex.progress()` counts the tasks, and `ex.capacity()` the connected workers.

## More

### Caching results across runs

With `vg.Executor(store="~/.cache/my-project")`, a task set to `cache=True`
whose function, arguments, and input files are unchanged takes its earlier
result instead of running. Delete the directory to forget the results.

The settings of an Expand reach the tasks that its builder returns, `cache` too.

The function counts with everything it can reach, which is the code of the main
program that it uses and the files of your own modules that it imports, directly
or through others. A module that changed while the Executor was open is not
trusted, so its tasks run. Tasks whose code imports modules by a computed name
are never cached. An input file counts as unchanged while its path, size, and
modification time are.

A task can be cached only if every task that it reads is cached too, and if it
reads no URL and no `vg.Shared` object. A message says why a task is not. The
program reads a cached directory from the store, but a task on a worker that
reads it makes the task that wrote it run again.

Several programs may use one directory at once. The Executor waits at its end
until all results are stored.

### Going on after a crash

With `vg.Executor(resume="/scratch/my-run")`, the directory keeps what the same
program needs to go on if the manager dies, such as when its host runs out of
memory or its batch job reaches its time limit. Start the program again with the
same directory. Tasks whose results are safe there do not run again, and neither
do earlier tasks that nothing needs anymore. Only tasks that had not finished
run, with the few whose results had not reached the directory yet.

```python
with vg.Executor(port=9123, resume="/scratch/my-run") as ex:
    print(ex.run(total_task).result())
```

- A run that ends well empties the directory. It stays when a task failed, when
  an exception ended the program, or when the program never closed the Executor.
  So you can repair a function that failed and start again, and the results it
  reads are still there.
- Tasks are known by their code, arguments, and input files, as with `store`. A
  changed task runs again with everything that reads it. Results that it reads
  and that were freed already are computed again.
- A URL counts as unchanged while its address is the same. If the content behind
  it changed, delete the directory.
- Results of tasks that are gone from the program stay until a run ends well or
  you delete the directory, and they count against `vault-disk-limit`. So do
  results that the program read.
- Some tasks run in every run. They are tasks that read a `vg.Shared` object or
  whose code imports modules by a computed name, with everything that reads them,
  and a message names them. A task that writes a directory runs again while its
  result is needed, and so does the builder of a `vg.Expand`, but not the tasks
  it returned.
- The directory must be empty or come from an earlier run, and one Executor can
  use it at a time. `resume` cannot be combined with `local=True`. With `store`
  too, cached results come from either directory.
- If the host itself crashes, the last seconds may be lost, and those tasks run
  again.

### How long results are kept

Results that were read, and those of tasks nothing reads, are kept while the
program holds their tasks. Other intermediate results are freed once the tasks
that read them finished, and computed again if asked for later.

The manager copies intermediate results in the background, so a lost worker
costs little. Output directories are not copied. They stay on workers until
`task.file(name)` reads them, and are computed again if their worker is lost.
The copies take at most 1536 GB of the manager's disk, which
`params={"vault-disk-limit": 100}` changes to 100 GB, and up to 1 GB of memory
for small results (`vault-memory-limit`).

### Notebooks

Create the Executor in one cell, use it in later ones, and call `ex.close()` in
the last. Interrupting a cell stops the wait but not the tasks. A process holds
one open Executor with Workers at a time, and creating a second one while the
first is open raises an error, since one Executor runs any number of tasks at
once. A process that `os.fork()` or `multiprocessing` makes cannot use the
Executor of its parent. Rerunning the cell that creates an Executor on a fixed
port, or with a worker of its own, closes the old one first.

### Dask graphs

`from_dask()` turns a Dask graph into a dictionary of tasks by Dask key. It
needs Dask 2024.12 or later, also on the workers. Dask dataframes that shuffle
need `dask.config.set({"dataframe.shuffle.method": "tasks"})`, since Dask's
other methods pass data outside the graph.

```python
import ndcctools.vine_graph as vg
from ndcctools.vine_graph.adaptors import from_dask

def multiply(left, right):
    return left * right

key_tasks = from_dask({"incremented": (abs, -2), "answer": (multiply, "incremented", 10)})
with vg.Executor(local=True) as ex:
    assert ex.run(key_tasks["answer"]).result() == 20
```

## Executor arguments

| Argument | Default | Meaning |
| --- | --- | --- |
| `port` | `None` | Port, or `(low, high)` range, workers connect to. `0` picks one, reported by `ex.port`. Without `port` and `name`, the Executor starts a worker on this computer. |
| `name` | `None` | Name workers can find the manager by (`vine_worker -M name`), which then takes port 9123 unless `port` is given. |
| `local` | `False` | Run tasks in this process, without workers. |
| `progress_bar` | `True` | Show progress while `run()` waits in a terminal. |
| `library_modules` | `()` | Modules workers import once. |
| `library_files` | `None` | Local files sent to workers, as `{local_path: name}`. |
| `shared` | `None` | Objects loaded once per worker, as `{name: object}`. |
| `store` | `None` | Directory for results of `cache=True` tasks. |
| `resume` | `None` | Directory that lets the program go on after the manager died. See [Going on after a crash](#going-on-after-a-crash). |
| `output_dir` | `./outputs` | Where `task.file(name).path` places files. |
| `params` | `None` | TaskVine tuning, such as `{"max-retries": 5}`, the failed attempts allowed per task for reasons outside the task. |
| `ssl`, `staging_path`, `run_info_path`, `run_info_template` | | TLS key and certificate, staging directory, and log location of the manager. |
