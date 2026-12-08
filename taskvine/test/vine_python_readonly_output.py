#!/usr/bin/env python3

# A retrieved output keeps the mode it had on the worker. When that copy is read-only, a task that writes the same
# output again must replace it, not fail because the file cannot be opened for writing.

import ndcctools.taskvine as vine
import os
import signal
import stat
import subprocess
import sys
import tempfile

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker")


def run(m, path, text):
    t = vine.Task(f"echo {text} > out.txt && chmod a-w out.txt")
    t.add_output(m.declare_file(path, cache=False), "out.txt")
    m.submit(t)
    r = m.wait(60)
    if not r:
        sys.exit("FAIL: the task did not return")
    return r


def main():
    scratch = tempfile.mkdtemp(prefix="vine-readonly-output-")
    path = os.path.join(scratch, "out.txt")
    m = vine.Manager(port=0)
    env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
    worker = subprocess.Popen([WORKER, "--cores", "1", "--memory", "1000", "--disk", "2000", "localhost", str(m.port)], env=env, start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        r = run(m, path, "first")
        mode = stat.S_IMODE(os.stat(path).st_mode)
        print(f"first copy: result {r.result}, mode {mode:o}")
        if not r.successful() or mode & 0o222:
            sys.exit("FAIL: the first copy was not retrieved read-only")
        r = run(m, path, "second")
        print(f"second copy: result {r.result}")
        with open(path) as stream:
            content = stream.read().strip()
        if not r.successful() or content != "second":
            sys.exit(f"FAIL: the read-only copy was not replaced (result {r.result}, content {content!r})")
        print("PASS: a retrieved output replaced a read-only earlier copy")
    finally:
        os.killpg(worker.pid, signal.SIGKILL)
        worker.wait()
        if os.path.exists(path):
            os.unlink(path)
        os.rmdir(scratch)


if __name__ == "__main__":
    main()
