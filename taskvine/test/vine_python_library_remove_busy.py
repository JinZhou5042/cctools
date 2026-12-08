#!/usr/bin/env python3

# Removing a library while one of its function calls runs lets that call complete instead of cancelling it.

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker")


def slow_double(marker, x):
    import time

    open(marker, "w").close()
    time.sleep(5)
    return 2 * x


def wait_for(manager, condition, seconds):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        task = manager.wait(1)
        if condition(task):
            return task
    return None


def main():
    scratch = tempfile.mkdtemp(prefix="vine-library-remove-busy-")
    marker = os.path.join(scratch, "started")
    manager = vine.Manager(port=0)
    library = manager.create_library_from_functions("library-remove-busy", slow_double, add_env=False)
    manager.install_library(library)
    call = vine.FunctionCall("library-remove-busy", "slow_double", marker, 21)
    manager.submit(call)

    env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
    worker = subprocess.Popen([WORKER, "--cores=2", "--timeout=60", "--workdir", os.path.join(scratch, "worker"), "localhost", str(manager.port)],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env=env)
    try:
        if not wait_for(manager, lambda task: os.path.exists(marker), 60) and not os.path.exists(marker):
            sys.exit("FAIL: the function call did not start within 60 s")
        manager.remove_library("library-remove-busy")
        print("removed the library while its function call runs")
        returned = wait_for(manager, lambda task: task is not None, 60)
    finally:
        os.killpg(worker.pid, signal.SIGKILL)
        worker.wait()
        shutil.rmtree(scratch, ignore_errors=True)

    if not returned:
        sys.exit("FAIL: the running function call did not return within 60 s")
    if not call.successful() or call.output != 42:
        sys.exit(f"FAIL: the running function call returned {call.result} with output {call.output!r}, not 42")
    print("PASS: the running function call completed with 42")


if __name__ == "__main__":
    main()
