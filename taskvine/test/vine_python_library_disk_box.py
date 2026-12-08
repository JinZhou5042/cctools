#!/usr/bin/env python3

# A function call fits a worker when its inputs fit the worker's disk. The disk box of its library instance is not
# used by the library, so it stays available to the inputs. With a 1000 MB worker the library takes a box of 750 MB.
# Counting that box as well as the cache left 50 MB after the first call's 200 MB input arrived, and the second call,
# with another 200 MB input, waited forever although the disk was mostly free.

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker")
LIBRARY = "library-disk-box"
INPUT_MB = 200


def size_of(name):
    import os

    return os.path.getsize(name)


def main():
    scratch = tempfile.mkdtemp(prefix="vine-library-disk-box-")
    manager = vine.Manager(port=0)
    library = manager.create_library_from_functions(LIBRARY, size_of, add_env=False)
    manager.install_library(library)

    env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
    worker = subprocess.Popen([WORKER, "--cores=1", "--memory=1000", "--disk=1000", "--timeout=60", "--workdir", os.path.join(scratch, "worker"),
                               "localhost", str(manager.port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env=env)
    try:
        for i in range(2):
            path = os.path.join(scratch, f"input-{i}")
            with open(path, "wb") as f:
                f.write(os.urandom(1024))
                f.truncate(INPUT_MB * 1024 * 1024)
            call = vine.FunctionCall(LIBRARY, "size_of", "input")
            call.add_input(manager.declare_file(path, cache="worker"), "input")
            manager.submit(call)
            returned = None
            end = time.monotonic() + 60
            while time.monotonic() < end and not returned:
                returned = manager.wait(1)
            if not returned:
                sys.exit(f"FAIL: function call {i + 1} with a {INPUT_MB} MB input did not run within 60 s on a 1000 MB worker")
            if not call.successful() or call.output != INPUT_MB * 1024 * 1024:
                sys.exit(f"FAIL: function call {i + 1} returned {call.result!r} with output {call.output!r}")
            print(f"function call {i + 1} ran with a {INPUT_MB} MB input")
    finally:
        os.killpg(worker.pid, signal.SIGKILL)
        worker.wait()
        shutil.rmtree(scratch, ignore_errors=True)
    print("PASS: both function calls ran")


if __name__ == "__main__":
    main()
