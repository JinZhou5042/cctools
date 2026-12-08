#!/usr/bin/env python3

# max-library-retries counts library instances in a row that die before any of their function calls completed. An
# instance that ran a call and is killed later, as with a preempted worker, starts the count again. With
# max-library-retries 1, a library whose instances are killed three times after running a call each keeps running
# calls, where counting every death retired it.

import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker")
LIBRARY = "library-failure-reset"
KILLS = 3


def double(x):
    return 2 * x


def library_processes(worker_pid):
    """Return the pids of the library processes that are children of the worker."""
    pids = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/stat") as f:
                parent = int(f.read().rsplit(")", 1)[1].split()[1])
            with open(f"/proc/{entry}/cmdline", "rb") as f:
                cmdline = f.read()
        except (OSError, ValueError, IndexError):
            continue
        if parent == worker_pid and b"library_code.py" in cmdline:
            pids.append(int(entry))
    return pids


def run_call(manager, x):
    call = vine.FunctionCall(LIBRARY, "double", x)
    manager.submit(call)
    end = time.monotonic() + 60
    while time.monotonic() < end:
        if manager.wait(1):
            break
    else:
        sys.exit(f"FAIL: the function call of {x} did not return within 60 s")
    if not call.successful() or call.output != 2 * x:
        sys.exit(f"FAIL: the function call of {x} returned {call.result!r} with output {call.output!r}")
    return call


def main():
    scratch = tempfile.mkdtemp(prefix="vine-library-failure-reset-")
    manager = vine.Manager(port=0)
    manager.tune("max-library-retries", 1)
    manager.tune("transient-error-interval", 1)
    library = manager.create_library_from_functions(LIBRARY, double, add_env=False)
    manager.install_library(library)

    env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
    worker = subprocess.Popen([WORKER, "--cores=1", "--timeout=60", "--workdir", os.path.join(scratch, "worker"), "localhost", str(manager.port)],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env=env)
    try:
        run_call(manager, 0)
        for kill in range(1, KILLS + 1):
            pids = library_processes(worker.pid)
            if len(pids) != 1:
                sys.exit(f"FAIL: expected one library process under the worker, found {pids}")
            os.kill(pids[0], signal.SIGKILL)
            # Let the worker report the death before the next call, so the call does not run in the dead instance.
            end = time.monotonic() + 30
            while pids[0] in library_processes(worker.pid) or os.path.exists(f"/proc/{pids[0]}"):
                if time.monotonic() > end:
                    sys.exit(f"FAIL: the killed library process {pids[0]} was not reaped within 30 s")
                manager.wait(1)
            for _ in range(3):
                manager.wait(1)
            run_call(manager, kill)
            print(f"a call completed after library kill {kill}")
    finally:
        os.killpg(worker.pid, signal.SIGKILL)
        worker.wait()
        shutil.rmtree(scratch, ignore_errors=True)
    print(f"PASS: the library kept running calls after {KILLS} kills of instances that had run a call")


if __name__ == "__main__":
    main()
