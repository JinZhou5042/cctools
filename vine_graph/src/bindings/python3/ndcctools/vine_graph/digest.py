# Copyright (C) 2025- The University of Notre Dame
# This software is distributed under the GNU General Public License.
# See the file COPYING for details.

"""The digests by which C knows a task again in a later run and in the store (vine_graph_task.digest).

A digest is a SHA-256 of what the task itself is: its function or command, its arguments serialized, the names of the
files it writes, and where it uses which of the tasks and files that it reads. C adds what those are, so a digest reads
no File. A function that the program defines is serialized by value, so its code, the values it captures, and the globals
it reaches are in the digest. Of the modules that serialization names only, and all that they import, the digest takes the
path, size, and modification time of the file (_Modules). A task that reads a shared object has no digest. When it is not
certain that the same code runs, the digest differs or there is none.
"""

import collections
import dis
import functools
import hashlib
import importlib.machinery
import importlib.util
import io
import os
import sys
import sysconfig
import time
import types

import cloudpickle

from .task import Command, _CACHED, _Packed, _Symbol, _references
from . import library
from .runner import capi

# The format of what a digest covers.
KEY_FORMAT = 5

_PATHS = sysconfig.get_paths()
# The directories of the installed packages, outside which the program's own modules are.
_INSTALLED = tuple(os.path.abspath(_PATHS[kind]) for kind in ("stdlib", "platstdlib", "purelib", "platlib")
                   if kind in _PATHS)


def own_module_file(module_name):
    """Return the file of a module of the program itself, outside the installed packages, or None."""
    module = sys.modules.get(module_name)
    path = getattr(module, "__file__", None)
    if not path or module_name == "__main__":
        return None
    path = os.path.abspath(path)
    if any(os.path.commonpath((path, root)) == root for root in _INSTALLED):
        return None
    return path


def _stat(path):
    info = os.stat(path)
    return (path, info.st_size, info.st_mtime_ns)


class _NoDigest(Exception):
    """A task has no digest, for the reason the message gives, and runs in every run."""


class _Modules:
    """The files of the modules that tasks run code of. A module of the program counts with every module that it imports
    anywhere in its code, and an installed package counts by the file of its top level, which an upgrade replaces."""

    def __init__(self):
        self._started = time.time_ns()
        self._reached = {}  # name of a module -> {name: (path, size, modification time)} of it and what it imports

    def files(self, names):
        """Return what the key takes of the modules with these names."""
        found = {}
        for name in names:
            if name not in self._reached:
                self._reached[name] = self._reach(name)
            found.update(self._reached[name])
        return sorted(found.items())

    def _reach(self, first):
        found = {}
        seen = set()
        names = [(first, True)]
        while names:
            name, certain = names.pop()
            top, _, rest = name.partition(".")
            # Every function that is serialized by value names cloudpickle, whose version is in every digest anyway.
            if name in seen or top in sys.stdlib_module_names or top in ("__main__", "ndcctools", "cloudpickle", ""):
                continue
            seen.add(name)
            if rest:
                # An import runs the packages around a module too.
                names.append((name.rpartition(".")[0], True))
            spec = _find_module(name)
            if spec is None:
                if certain:
                    found[name] = None
                continue
            if not spec.has_location:
                continue
            path = os.path.abspath(spec.origin)
            installed = any(os.path.commonpath((path, root)) == root for root in _INSTALLED)
            if installed and rest and _find_module(top).has_location:
                continue
            found[name] = _stat(path)
            if found[name][2] > self._started:
                raise _NoDigest(f"its module {name} changed while the Executor was open")
            if not installed:
                try:
                    code = spec.loader.get_code(name)
                except Exception as error:
                    raise _NoDigest(f"its module {name} cannot be read: {error}") from None
                if code is not None:
                    names.extend(_imports(code, name if spec.submodule_search_locations else name.rpartition(".")[0]))
        return found


def _find_module(name):
    """Return the spec of a module, which is not imported for that, or None."""
    spec = None
    prefix = ""
    for part in name.split("."):
        prefix = f"{prefix}.{part}" if prefix else part
        loaded = getattr(sys.modules.get(prefix), "__spec__", None)
        try:
            if loaded is not None:
                spec = loaded
            elif spec is None:
                spec = importlib.util.find_spec(prefix)
            else:
                spec = importlib.machinery.PathFinder.find_spec(prefix, spec.submodule_search_locations or [])
        except (ImportError, ValueError):
            return None
        if spec is None:
            return None
    return spec


def _imports(code, package):
    """Yield (name, whether it must be a module) for the imports anywhere in code. Code that may import any module by a
    computed name raises _NoDigest."""
    codes = [code]
    while codes:
        code = codes.pop()
        codes.extend(const for const in code.co_consts if isinstance(const, types.CodeType))
        if "import_module" in code.co_names or "__import__" in code.co_names:
            raise _NoDigest("its code imports modules by a computed name")
        if not any(dis.opname[op] == "IMPORT_NAME" for op in code.co_code[::2]):
            continue
        instructions = [each for each in dis.get_instructions(code) if each.opname != "EXTENDED_ARG"]
        for index, instruction in enumerate(instructions):
            if instruction.opname != "IMPORT_NAME":
                continue
            # The level of a relative import and the names after "from" are loaded right before.
            level, names = (before.argval for before in instructions[index - 2:index])
            name = instruction.argval
            if level:
                try:
                    name = importlib.util.resolve_name("." * level + name, package)
                except ImportError:
                    raise _NoDigest(f"it imports {'.' * level + name} outside of a package") from None
            yield name, True
            for item in names or ():
                yield f"{name}.{item}", False


class _KeyPickler(cloudpickle.Pickler):
    """Serializes a value for a key, never to be loaded: what is equal in two processes gives equal bytes. It leaves out
    where in a file code stands, and puts the names of modules that the value needs in modules."""

    # What a code object does, without its file and lines.
    _CODE = ("co_argcount", "co_posonlyargcount", "co_kwonlyargcount", "co_flags", "co_code", "co_consts", "co_names",
             "co_varnames", "co_freevars", "co_cellvars", "co_name", "co_exceptiontable")
    # Entries of a class that Python makes from its code, its lines, or when it is used.
    _CLASS = ("__firstlineno__", "__static_attributes__", "__annotations_cache__")

    def __init__(self, stream, modules):
        super().__init__(stream, protocol=cloudpickle.DEFAULT_PROTOCOL)
        self._modules = modules

    def persistent_id(self, value):
        # The order of a set changes from process to process.
        if type(value) is set or type(value) is frozenset:
            return (type(value).__name__, sorted(_key_bytes(item, self._modules) for item in value))
        return None

    def reducer_override(self, value):
        if isinstance(value, types.CodeType):
            self._modules.update(name for name, certain in _imports(value, getattr(sys.modules["__main__"], "__package__", None))
                                 if certain or _find_module(name))
            return tuple, (tuple(getattr(value, name, None) for name in self._CODE),)
        reduced = super().reducer_override(value)
        if isinstance(value, types.ModuleType):
            self._modules.add(value.__name__)
        elif isinstance(value, (type, types.FunctionType, types.BuiltinFunctionType)):
            if isinstance(value, types.FunctionType) and type(reduced) is tuple:
                # The file of the program is there for imports only. A function that uses it has it among its globals too.
                reduced[1][1].pop("__file__", None)
            self._modules.add(value.__module__ if isinstance(value.__module__, str) else "")
            if isinstance(value, type) and type(reduced) is tuple and len(reduced) > 2:
                # A class that is serialized by value has a random id among its arguments.
                tracker = cloudpickle.cloudpickle._get_or_create_tracker_id(value)
                state = {name: item for name, item in reduced[2][0].items() if name not in self._CLASS}
                reduced = (reduced[0], tuple(None if item is tracker else item for item in reduced[1]),
                           (state, *reduced[2][1:]), *reduced[3:])
        return reduced


def _key_bytes(value, modules):
    stream = io.BytesIO()
    _KeyPickler(stream, modules).dump(value)
    return stream.getvalue()


# What a task reads in place of a symbol in its arguments.
_Read = collections.namedtuple("_Read", ("kind", "place", "detail"))
# Values whose repr() tells all.
_LITERALS = frozenset((int, float, bool, complex, type(None), str, bytes))


class Digests:
    """Makes the digests of the tasks of one Executor, which sends library_files to its Workers. staged(value) returns the
    _Staged copy of a function or argument that tasks share, which keeps its digest, or None. With resumed set, a later
    run goes on from this one, so every task needs a digest."""

    def __init__(self, library_files, staged, resumed):
        self._modules = _Modules()
        self._noticed = set()
        self._staged = staged
        self._resumed = resumed
        self._cached = False  # the task at hand is of cache=True
        self._private = None  # why the store does not take it, or None
        files = []
        for path, name in (library_files or {}).items():
            # Tasks may read such a file without naming it, unless it is a module, which counts where it is imported.
            path = os.path.abspath(path)
            spec = _find_module(name[:-3]) if name.endswith(".py") and "/" not in name else None
            if spec is None or not spec.has_location or os.path.abspath(spec.origin) != path:
                files.append((path, name, capi.vine_graph_stamp_file(path)))
        self._base = repr((KEY_FORMAT, sys.version, sorted(library.runtime_identity().items()), files))

    def needed(self, task):
        return self._resumed or task._settings.cache

    def of(self, task):
        """Return the digest of a task, or None for one that has none. Say once for each function or command line why its
        tasks run again in every run, or why the store does not take them. C finds the same from the digest and what
        the task reads, but cannot tell why."""
        self._cached = task._settings.cache
        self._private = None
        task._flags &= ~_CACHED
        try:
            digest = self._digest(task)
        except (_NoDigest, OSError) as error:
            digest = None
            self._private = error
            if self._resumed:
                self._notice(task, "run again in a later run", error)
        if self._cached:
            if self._private is None:
                task._flags |= _CACHED
            else:
                self._notice(task, "are not cached", self._private)
        return digest

    def _notice(self, task, what, reason):
        func = task._func
        name = func if type(func) is str else getattr(func, "__name__", None)
        if (name, what) not in self._noticed:
            self._noticed.add((name, what))
            print(f"vine_graph: tasks of {name} {what}: {reason}", file=sys.stderr, flush=True)

    def _digest(self, task):
        read = functools.partial(self._read, _references(task), {parent: place for place, parent in enumerate(task._parents)})
        command = isinstance(task, Command)
        values = [None if command else task._func, *task._args, *task._kwargs.values()]
        parts = [self._base, type(task).__name__, task._func if command else None, tuple(task._outputs or ()),
                 len(task._args), tuple(task._kwargs)]
        first = {}  # id of a value -> its place among the values, since the function may change one that it gets twice
        problem = None
        for place, value in enumerate(values):
            if type(value) in _LITERALS:
                parts.append((type(value).__name__, repr(value)))
            elif first.setdefault(id(value), place) != place:
                parts.append(("again", first[id(value)]))
            else:
                try:
                    parts.append(self._value_digest(value, read))
                except _NoDigest as error:
                    problem = problem or error
        if problem is not None:
            raise problem
        return hashlib.sha256(repr(parts).encode("utf-8", "surrogatepass")).hexdigest()

    def _read(self, parents, places, wire):
        """Return what stands in for a symbol in the arguments of a task: which of the tasks it reads, and what of it. C
        adds what that task is, and what files hold."""
        kind, what, *rest = wire
        if kind == "result" or kind == "output":
            parent = parents[what]
            if self._cached and not parent._flags & _CACHED:
                self._private = self._private or f"it reads {parent!r}, whose function is not cache=True"
            return _Read(kind, places[parent], *rest)
        if kind == "each":
            return _Read(kind, None, tuple(self._read(parents, places, each) for each in what))
        if kind == "url":
            self._private = self._private or "it reads a URL, whose content may change"
        elif kind != "input":
            raise _NoDigest("it reads a shared object")
        return _Read(kind, None, (what, *rest))

    def _value_digest(self, value, read):
        if isinstance(value, _Symbol):
            return self._bytes_digest(read(value._wire()))
        if type(value) is _Packed:
            return self._bytes_digest(value.load(read))
        # Tasks run the staged copy, so a later change of the object does not matter.
        staged = self._staged(value)
        if staged is None:
            return self._bytes_digest(value)
        if staged.digest is None:
            try:
                staged.digest = self._bytes_digest(value)
            except _NoDigest as error:
                staged.digest = error
        if isinstance(staged.digest, _NoDigest):
            raise staged.digest
        return staged.digest

    def _bytes_digest(self, value):
        """Return the digest of a value and of the modules that it needs."""
        modules = set()
        try:
            data = _key_bytes(value, modules)
        except _NoDigest:
            raise
        except Exception as error:
            raise _NoDigest(f"it cannot be serialized: {error}") from None
        return hashlib.sha256(data + repr(self._modules.files(modules)).encode()).hexdigest()
