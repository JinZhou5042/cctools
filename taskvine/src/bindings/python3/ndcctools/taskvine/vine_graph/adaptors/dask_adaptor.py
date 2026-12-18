"""Tasks from Dask graphs. Dask's own task specification says what each node reads and runs it."""

import graphlib

from ..graph import _READ, Function


def _run(node, values):
    """Run a Dask node that is not a plain call, such as one that holds calls or lists of results."""
    return node(values)


def from_dask(dsk):
    """Convert a Dask graph, a dictionary of Dask collections or of tasks by key, into tasks, and return {Dask key:
    Task}, each after the tasks it reads. Give the tasks to run, such as list(tasks.values()), to an Executor."""
    import dask
    from packaging.version import Version

    if Version(dask.__version__) < Version("2024.12.0"):
        raise ImportError(f"from_dask() needs Dask 2024.12.0 or later, and this is Dask {dask.__version__}")

    from dask import _task_spec as spec
    from dask.base import is_dask_collection
    from dask.highlevelgraph import HighLevelGraph

    if any(is_dask_collection(value) for value in dsk.values()):
        dsk = HighLevelGraph.merge(*(value.dask for value in dsk.values())).to_dict()
    nodes = spec.convert_legacy_graph(dsk)
    tasks = {}

    def argument(value):
        if isinstance(value, spec.TaskRef):
            return tasks[value.key]
        return tasks[value.target] if type(value) is spec.Alias else value

    def is_plain_call(node):
        return type(node) is spec.Task and not any(isinstance(value, spec.GraphNode) and type(value) is not spec.Alias
                                                   for value in (*node.args, *node.kwargs.values()))

    for key in graphlib.TopologicalSorter({key: node.dependencies for key, node in nodes.items()}).static_order():
        if key not in nodes:
            raise ValueError(f"the Dask graph reads {key!r}, which is not in it")
        node = nodes[key]
        if is_plain_call(node):
            # The task keeps the function, which names it in messages, and reads its parents directly.
            task = Function(node.func, *map(argument, node.args), **{k: argument(v) for k, v in node.kwargs.items()})
        else:
            task = Function(_run, node, {parent: tasks[parent] for parent in node.dependencies})
        # The caller picks the tasks to run among them, so one that it leaves out never warns.
        task._flags |= _READ
        tasks[key] = task
    return tasks
