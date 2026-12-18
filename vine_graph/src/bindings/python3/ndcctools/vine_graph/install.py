# Copyright (C) 2025- The University of Notre Dame
# This software is distributed under the GNU General Public License.
# See the file COPYING for details.

"""Write the files of the library of an Executor, which library.py defines and C installs, in the process that runs the
Executor."""

import os
import types
import uuid

import cloudpickle

from .library import prepare, run_node

# The command that starts the library on a Worker, among the files that generate() wrote.
COMMAND = "python library_code.py"


def unique_name():
    """Return a new library name. An Executor never reaches a library instance of an earlier Executor that Workers
    have not removed yet."""
    return f"vine-graph-{uuid.uuid4().hex}"


def generate(directory, name, context):
    """Write the code of the library name into directory, which calls prepare(*context) when it starts and run_node() for
    each task, and return {local path: sandbox name} of its files."""
    # Loading poncho takes time, which a program without an Executor on Workers does not need.
    from ndcctools.poncho import package_serverize

    files = {os.path.join(directory, name): name for name in ("library_code.py", "library_info.clpk")}
    code, info = files
    package_serverize.generate_library(library_cache_path=directory, library_code_path=code, library_env_path=None,
                                       library_info_path=info, functions=[run_node], library_name=name,
                                       need_pack=False, exec_mode="fork", library_context_info=[prepare, context, {}])
    return files


def save_objects(path, blobs):
    """Write objects, given as {name: serialized object}, to a file the library loads when it starts."""
    with open(path, "wb") as stream:
        cloudpickle.dump(blobs, stream)


def module_name(module):
    """Return the name of a module given as a module object or a name."""
    if isinstance(module, types.ModuleType):
        return module.__name__
    if isinstance(module, str) and module:
        return module
    raise TypeError(f"library_modules takes modules or module names, not {module!r}")
