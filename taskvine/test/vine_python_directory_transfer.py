#! /usr/bin/env python

# Check how a Worker sends a directory that holds a link to an ancestor, a dangling link, and a FIFO:
# - peer: a temporary directory output is fetched by a task on another Worker.
# - manager: the same directory, as an output file, is fetched by the Manager.
# Both receive the regular file, the two links as links, and no FIFO. A directory with an unreadable file fails to
# reach the Manager. The script starts its own Workers.

import os
import shutil
import signal
import subprocess
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker")

MAKE_TREE = "mkdir -p out/sub && echo hello > out/data && ln -s .. out/sub/up && ln -s nowhere out/gone && mkfifo out/pipe"
CHECK_TREE = 'test "$(cat in/data)" = hello && test "$(readlink in/sub/up)" = .. && test "$(readlink in/gone)" = nowhere && ! test -e in/pipe'


def start_worker(port, workspace):
    # The Manager may set the port range in its own environment, which a Worker must not inherit.
    env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
    return subprocess.Popen([WORKER, "--single-shot", "--timeout=60", "--cores=1", "--workdir", workspace, "localhost", str(port)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env=env)


def stop_worker(worker):
    try:
        os.killpg(worker.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    worker.wait()


def wait_until(m, condition, seconds=60):
    deadline = time.time() + seconds
    while not condition() and time.time() < deadline:
        m.wait(1)
    assert condition(), "timed out"


def wait_task(m, seconds=60):
    deadline = time.time() + seconds
    while time.time() < deadline:
        t = m.wait(1)
        if t:
            return t
    raise AssertionError("no task returned")


def main():
    workspace = tempfile.mkdtemp(prefix="vine-directory-transfer-")
    workers = []
    try:
        m = vine.Manager(port=int(os.environ.get("VINE_TEST_PORT", "0")), run_info_path=os.path.join(workspace, "run-info"))
        workers.append(start_worker(m.port, os.path.join(workspace, "w1")))
        wait_until(m, lambda: m.stats.workers_connected == 1)

        # peer: the producer runs on the only Worker, which then stays busy, so the reader runs on a second Worker.
        tree = m.declare_temp()
        producer = vine.Task(MAKE_TREE)
        producer.add_output(tree, "out")
        m.submit(producer)
        t = wait_task(m)
        assert t.successful(), f"producer failed: {t.result} {t.std_output}"
        m.submit(vine.Task("sleep 20"))
        wait_until(m, lambda: m.stats.tasks_running == 1)
        workers.append(start_worker(m.port, os.path.join(workspace, "w2")))
        reader = vine.Task(CHECK_TREE)
        reader.add_input(tree, "in")
        m.submit(reader)
        t = wait_task(m)
        assert t.id == reader.id and t.successful() and t.exit_code == 0, f"peer copy is wrong: {t.result} {t.exit_code}"
        print("peer: PASS")

        # manager: the Manager fetches the same tree.
        local = os.path.join(workspace, "fetched")
        producer = vine.Task(MAKE_TREE)
        producer.add_output(m.declare_file(local), "out")
        m.submit(producer)
        t = wait_task(m)
        assert t.successful(), f"fetch failed: {t.result} {t.std_output}"
        assert open(os.path.join(local, "data")).read() == "hello\n"
        assert os.readlink(os.path.join(local, "sub", "up")) == ".."
        assert os.readlink(os.path.join(local, "gone")) == "nowhere"
        assert not os.path.lexists(os.path.join(local, "pipe"))
        print("manager: PASS")

        # unreadable: an entry that cannot be read fails the fetch.
        producer = vine.Task("mkdir out && echo secret > out/data && chmod 000 out/data")
        producer.add_output(m.declare_file(os.path.join(workspace, "unreadable")), "out")
        m.submit(producer)
        t = wait_task(m)
        if t.id != producer.id:
            t = wait_task(m)
        assert t.id == producer.id and not t.successful(), f"fetch of an unreadable entry succeeded: {t.result}"
        print(f"unreadable: PASS ({t.result})")
    finally:
        for w in workers:
            stop_worker(w)
        shutil.rmtree(workspace, ignore_errors=True)
    print("PASS")


if __name__ == "__main__":
    main()
