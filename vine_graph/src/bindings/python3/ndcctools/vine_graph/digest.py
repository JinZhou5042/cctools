# Copyright (C) 2025- The University of Notre Dame
# This software is distributed under the GNU General Public License.
# See the file COPYING for details.

"""The store of an Executor: results and files of tasks of cache=True kept in a directory across runs.

A task is known by a key, a SHA-256 digest of what decides its result: its function or command, its arguments
serialized, the keys of the tasks it reads with the selection or file it reads of each, and the path, size, and
modification time of each File it reads, a directory by a walk of its tree. A function that the program defines is
serialized by value, so its code, the values it captures, and the globals it reaches are in the key. Of the modules
that serialization names only, and all that they import, the key takes the path, size, and modification time of the
file (_Modules). A task that reads a task without a key, a URL, or a shared object has no key and runs as usual. When
it is not certain that the same code runs, the key differs or there is none.

An entry is a directory <store>/<key[:2]>/<key> that holds the result (RESULT), the declared files under files/, and
the selections of the result that readers mount (sel-<digest>). It is written in a directory of its own and renamed
into place, so an entry is complete or absent, and it never changes, except that a selection may be added to it. A
write that a crash interrupted leaves a directory named <key>.tmp-<pid>-<n>, which the next store of a host removes
when that process is gone.
"""

import collections
import dis
import functools
import hashlib
import importlib.machinery
import importlib.util
import io
import itertools
import os
import shutil
import sys
import sysconfig
import time
import types

import cloudpickle

from .task import Command, Expand, _Packed, _Symbol, _references
from . import library

# What the key covers besides the task: the format of the key, and the Python and cloudpickle that serialize it.
KEY_FORMAT = 2
# The file of an entry that holds the result of its task.
RESULT = "result"
# The directory of an entry that holds the declared files of its task.
FILES = "files"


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


def _file_key(path, name):
    """Return what the key takes of a File: its path and name, and the size and modification time of the file, or of
    every entry of a directory's tree."""
    info = os.stat(path)
    if not os.path.isdir(path):
        return ("file", path, name, info.st_size, info.st_mtime_ns)
    tree = []
    for directory, dirs, files in os.walk(path):
        dirs.sort()
        for entry in sorted(files):
            full = os.path.join(directory, entry)
            try:
                entry_info = os.stat(full)
            except OSError:
                continue
            tree.append((os.path.relpath(full, path), entry_info.st_size, entry_info.st_mtime_ns))
    return ("directory", path, name, tuple(tree))


class NotCacheable(Exception):
    """A task of cache=True has no key, for the reason the message gives, and runs as usual."""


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
            if name in seen or top in sys.stdlib_module_names or top in ("__main__", "ndcctools", ""):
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
                raise NotCacheable(f"its module {name} changed while the Executor was open")
            if not installed:
                try:
                    code = spec.loader.get_code(name)
                except Exception as error:
                    raise NotCacheable(f"its module {name} cannot be read: {error}") from None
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
    computed name raises NotCacheable."""
    codes = [code]
    while codes:
        code = codes.pop()
        codes.extend(const for const in code.co_consts if isinstance(const, types.CodeType))
        if "import_module" in code.co_names or "__import__" in code.co_names:
            raise NotCacheable("its code imports modules by a computed name")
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
                    raise NotCacheable(f"it imports {'.' * level + name} outside of a package") from None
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
_Read = collections.namedtuple("_Read", ("kind", "key", "detail"))


class Keys:
    """Makes the keys of the tasks of one Executor, which sends library_files to its Workers."""

    def __init__(self, library_files=None):
        self._modules = _Modules()
        self._noticed = set()
        files = []
        for path, name in (library_files or {}).items():
            # Tasks may read such a file without naming it, unless it is a module, which counts where it is imported.
            path = os.path.abspath(path)
            spec = _find_module(name[:-3]) if name.endswith(".py") and "/" not in name else None
            if spec is None or not spec.has_location or os.path.abspath(spec.origin) != path:
                files.append(_file_key(path, name))
        self._base = repr((KEY_FORMAT, sys.version, sorted(library.runtime_identity().items()), files))

    def digest(self, value):
        """Return the digest of a value and of the modules that it needs."""
        modules = set()
        try:
            data = _key_bytes(value, modules)
        except NotCacheable:
            raise
        except Exception as error:
            raise NotCacheable(f"it cannot be serialized: {error}") from None
        return hashlib.sha256(data + repr(self._modules.files(modules)).encode()).hexdigest()

    def notice(self, task, what, reason):
        """Say what happens to tasks of a function or command line, and why, once for each."""
        func = task._func
        name = func if type(func) is str else getattr(func, "__name__", None)
        if name not in self._noticed:
            self._noticed.add(name)
            print(f"vine_graph: tasks of {name} {what}: {reason}", file=sys.stderr, flush=True)

    def key(self, task, key_of):
        """Return the key of a task, or raise NotCacheable. key_of(parent) returns the key of a task that it reads, or
        raises NotCacheable."""
        read = functools.partial(self._read, task, _references(task), key_of)
        command = isinstance(task, Command)
        values = [None if command else task._func, *task._args, *task._kwargs.values()]
        parts = [self._base, task._func if command else None, tuple(task._outputs or ()), len(task._args), tuple(task._kwargs)]
        first = {}  # id of a value -> its place among the values, since the function may change one that it gets twice
        problem = None
        for place, value in enumerate(values):
            if type(value) in _LITERALS:
                parts.append((type(value).__name__, repr(value)))
            elif first.setdefault(id(value), place) != place:
                parts.append(("again", first[id(value)]))
            else:
                try:
                    parts.append(self.value_key(value, read))
                except NotCacheable as error:
                    problem = problem or str(error)
        if problem is not None:
            raise NotCacheable(problem)
        return hashlib.sha256(repr(parts).encode("utf-8", "surrogatepass")).hexdigest()

    def _read(self, task, parents, key_of, wire):
        """Return what stands in for a tuple in the arguments of a task."""
        kind, what, *rest = wire
        if kind == "result" or kind == "output":
            return _Read(kind, key_of(parents[what]), *rest)
        if kind == "each":
            return _Read(kind, None, tuple(self._read(task, parents, key_of, each) for each in what))
        if kind == "input":
            return _Read(kind, None, self.file_key(task, what, *rest))
        if kind == "url":
            return self.url_key(what, *rest)
        raise NotCacheable("it reads a shared object")

    def value_key(self, value, read):
        """Return what the key takes of an argument, for whose symbols read() gives what stands in."""
        if isinstance(value, _Symbol):
            value = read(value._wire())
        elif type(value) is _Packed:
            value = value.load(read)
        return self.digest(value)

    def file_key(self, task, path, name):
        return _file_key(path, name)

    def url_key(self, url, name):
        raise NotCacheable("it reads a URL, whose content may change")


class Digests(Keys):
    """Makes the digests by which C knows the nodes of a run again in a later one (vine_graph_task.digest). C adds what
    the files and the other tasks hold that a task reads, so a digest only says where each of them is used. staged(value)
    returns the _Staged copy of a function or argument that tasks share, which keeps its digest, or None."""

    def __init__(self, library_files, staged):
        super().__init__(library_files)
        self._staged = staged

    def of(self, task):
        """Return the digest of a task, or None for a task that runs again in every run, which is said once for each
        function or command line."""
        places = {parent: place for place, parent in enumerate(task._parents)}
        try:
            key = self.key(task, places.__getitem__)
        except (NotCacheable, OSError) as error:
            self.notice(task, "run again in a later run", error)
            return None
        return hashlib.sha256(repr((key, type(task).__name__, tuple(task._chains or ()))).encode()).hexdigest()

    def value_key(self, value, read):
        staged = None if isinstance(value, (_Symbol, _Packed)) else self._staged(value)
        if staged is None:
            return super().value_key(value, read)
        # Tasks run the staged copy, so a later change of the object does not matter.
        if staged.digest is None:
            try:
                staged.digest = self.digest(value)
            except NotCacheable as error:
                staged.digest = error
        if isinstance(staged.digest, NotCacheable):
            raise NotCacheable(str(staged.digest))
        return staged.digest

    def file_key(self, task, path, name):
        # A builder reads its files in this process, so C does not see them.
        return super().file_key(task, path, name) if isinstance(task, Expand) else (path, name)

    def url_key(self, url, name):
        return _Read("url", None, (url, name))


# Values whose repr() tells all.
_LITERALS = frozenset((int, float, bool, complex, type(None), str, bytes))


class Store:
    """A store directory, which one Executor reads and writes. Keys are made by the threads that submit, one at a time,
    and entries are written by the thread of the steps, so a miss costs the run nothing while its outputs are copied."""

    def __init__(self, path, library_files=None):
        self._keys = Keys(library_files)
        self.path = os.path.abspath(os.path.expanduser(os.fspath(path)))
        os.makedirs(self.path, exist_ok=True)
        self.hits = 0
        self.stored = 0
        self.not_cacheable = 0
        self._numbers = itertools.count(1)
        self._remove_interrupted()

    def _remove_interrupted(self):
        """Remove the directories of writes whose process is gone."""
        try:
            prefixes = os.listdir(self.path)
        except OSError:
            return
        for prefix in prefixes:
            directory = os.path.join(self.path, prefix)
            if len(prefix) != 2 or not os.path.isdir(directory):
                continue
            for name in os.listdir(directory):
                head, mark, tail = name.partition(".tmp-")
                if not mark:
                    continue
                try:
                    pid = int(tail.split("-", 1)[0])
                    os.kill(pid, 0)
                    continue
                except (ValueError, ProcessLookupError):
                    pass
                except PermissionError:
                    continue
                shutil.rmtree(os.path.join(directory, name), ignore_errors=True)

    def entry(self, key):
        return os.path.join(self.path, key[:2], key)

    # Keys.

    def key(self, task):
        """Return the key of a task, or raise NotCacheable."""
        def key_of(parent):
            if parent._store is None:
                raise NotCacheable(f"it reads {parent!r}, whose function is not cache=True")
            return parent._store[0]

        return self._keys.key(task, key_of)

    def notice(self, task, reason):
        """Count a task of cache=True without a key, and say why once per function or command line."""
        self.not_cacheable += 1
        self._keys.notice(task, "are not cached", reason)

    # Entries.

    def lookup(self, key, outputs):
        """Return the directory of the complete entry of a key that holds every declared file, or None."""
        directory = self.entry(key)
        if not os.path.exists(os.path.join(directory, RESULT)):
            return None
        for path in outputs:
            if not os.path.lexists(os.path.join(directory, FILES, path)):
                return None
        self.hits += 1
        return directory

    @staticmethod
    def selection_name(chain):
        """Return the name in an entry of the file of a selection of the result."""
        return "sel-" + hashlib.sha256(repr(chain).encode()).hexdigest()[:32]

    def add_selections(self, directory, selections):
        """Write the selections of a hit's result that its readers mount and the entry lacks, from the stored result.
        selections is that of the task (Task._chains). Another process that adds one first wins, since both
        write the same bytes."""
        result = None
        for chain, (_, steps, _) in selections.items():
            path = os.path.join(directory, self.selection_name(chain))
            if os.path.exists(path):
                continue
            if result is None:
                result = library.load_result(os.path.join(directory, RESULT))
            temporary = f"{path}.tmp-{os.getpid()}-{next(self._numbers)}"
            library.save_selection(temporary, result, steps)
            os.rename(temporary, path)

    def write(self, key, items):
        """Write an entry from items, (name in the entry, bytes or a local path), and rename it into place. An entry
        that another process wrote first is kept."""
        final = self.entry(key)
        os.makedirs(os.path.dirname(final), exist_ok=True)
        temporary = f"{final}.tmp-{os.getpid()}-{next(self._numbers)}"
        try:
            os.makedirs(temporary)
            for name, source in items:
                target = os.path.join(temporary, name)
                os.makedirs(os.path.dirname(target), exist_ok=True)
                if isinstance(source, (bytes, bytearray, memoryview)):
                    with open(target, "wb") as stream:
                        stream.write(source)
                elif os.path.isdir(source):
                    shutil.copytree(source, target, symlinks=False)
                else:
                    shutil.copyfile(source, target)
            try:
                os.rename(temporary, final)
            except OSError:
                # Another Executor stored the entry first, or the entry exists and gains files only as selections.
                shutil.rmtree(temporary, ignore_errors=True)
                return False
        except BaseException:
            shutil.rmtree(temporary, ignore_errors=True)
            raise
        self.stored += 1
        return True

    def summary(self):
        return f"vine_graph: store {self.path}: {self.hits} hits, {self.stored} stored, {self.not_cacheable} not cacheable"
