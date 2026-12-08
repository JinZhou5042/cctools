#!/usr/bin/env python3

# A task whose input URL cannot be fetched from its origin is forsaken by the worker and, by default, dispatched again
# without end. With max-origin-failures 1 it fails with the result input missing after the second failed fetch. The
# URL names a local port that nobody listens on, so every fetch fails at once.

import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker")
BOUND = 60


def main():
    scratch = tempfile.mkdtemp(prefix="vine-url-origin-failures-")
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    url = f"http://127.0.0.1:{probe.getsockname()[1]}/missing"
    probe.close()

    manager = vine.Manager(port=0)
    if manager.tune("max-origin-failures", 1) != 0:
        print("this manager does not know max-origin-failures")
    task = vine.Task("cat input")
    task.add_input(manager.declare_url(url), "input")
    manager.submit(task)

    env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
    worker = subprocess.Popen([WORKER, "--cores=1", "--timeout=60", "--workdir", os.path.join(scratch, "worker"), "localhost", str(manager.port)],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env=env)
    returned = None
    start = time.monotonic()
    try:
        while time.monotonic() - start < BOUND and not returned:
            returned = manager.wait(1)
    finally:
        os.killpg(worker.pid, signal.SIGKILL)
        worker.wait()
        shutil.rmtree(scratch, ignore_errors=True)

    if not returned:
        sys.exit(f"FAIL: the task whose input URL cannot be fetched did not return within {BOUND} s")
    if task.result != "input missing":
        sys.exit(f"FAIL: the task returned {task.result!r}, not 'input missing'")
    print(f"PASS: the task returned input missing after {time.monotonic() - start:.1f} s")


if __name__ == "__main__":
    main()
