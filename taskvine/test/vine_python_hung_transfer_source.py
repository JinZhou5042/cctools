#! /usr/bin/env python

# Check how peer transfer failures are judged:
# - broken destination: a reader Worker whose transfer directory is read-only fails every receive. It is released,
#   the healthy source that it fetched from stays, and the readers then run on a healthy Worker.
# - hung source: the only Worker that holds a copy of an input file is stopped with SIGSTOP. A fetch from it fails
#   after the peer transfer timeout (60 s) instead of hanging, it is not chosen again, and the readers get the file
#   from the Manager while the stopped Worker is still connected.
# The script starts its own Workers.

import os
import shutil
import signal
import subprocess
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker")


def start_worker(port, workspace, feature):
    # The Manager may set the port range in its own environment, which a Worker must not inherit.
    env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
    args = [WORKER, "--single-shot", "--timeout=300", "--cores=1", "--workdir", workspace, f"--feature={feature}", "localhost", str(port)]
    return subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env=env)


def stop(worker):
    try:
        os.killpg(worker.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    worker.wait()


def manager(directory, name):
    m = vine.Manager(port=int(os.environ.get("VINE_TEST_PORT", "0")), run_info_path=os.path.join(directory, name))
    m.tune("transient-error-interval", 1)
    return m


def log_text(m):
    with open(os.path.join(m.logging_directory, "debug"), errors="replace") as stream:
        return stream.read()


def wait_workers(m, count, deadline):
    while m.stats.workers_connected < count:
        assert time.time() < deadline, "the Workers did not connect"
        m.wait(1)


def produce(m, feature):
    temp = m.declare_temp()
    producer = vine.Task("dd if=/dev/zero of=out bs=1M count=8 status=none")
    producer.add_output(temp, "out")
    producer.add_feature(feature)
    m.submit(producer)
    t = None
    while not t:
        t = m.wait(1)
    assert t.successful(), f"the producer failed: {t.result}"
    return temp


def readers(m, temp, feature, count):
    for _ in range(count):
        reader = vine.Task("test $(wc -c < in) -eq 8388608")
        reader.add_input(temp, "in")
        reader.add_feature(feature)
        m.submit(reader)


def wait_tasks(m, count, deadline):
    done = 0
    while done < count:
        assert time.time() < deadline, f"only {done} of {count} readers completed"
        t = m.wait(1)
        if t:
            assert t.successful() and t.exit_code == 0, f"a reader failed: {t.result} {t.exit_code}"
            done += 1


def broken_destination(directory):
    m = manager(directory, "broken-run-info")
    workers = []
    try:
        deadline = time.time() + 240
        workers.append(start_worker(m.port, os.path.join(directory, "source"), "source"))
        broken = os.path.join(directory, "broken")
        workers.append(start_worker(m.port, broken, "reader"))
        wait_workers(m, 2, deadline)
        while not os.path.isdir(os.path.join(broken, "transfer")):
            assert time.time() < deadline, "the reader made no transfer directory"
            time.sleep(0.1)
        os.chmod(os.path.join(broken, "transfer"), 0o500)

        temp = produce(m, "source")
        readers(m, temp, "reader", 6)
        while "Releasing worker destination" not in log_text(m):
            assert time.time() < deadline, "the broken reader was never released"
            m.wait(1)
        workers.append(start_worker(m.port, os.path.join(directory, "healthy"), "reader"))
        wait_tasks(m, 6, deadline)
        assert "Releasing worker source" not in log_text(m), "the healthy source was released"
        print("broken destination: PASS")
    finally:
        for worker in workers:
            stop(worker)
        os.chmod(os.path.join(directory, "broken", "transfer"), 0o700)


def hung_source(directory, count=4):
    m = manager(directory, "hung-run-info")
    workers = []
    try:
        deadline = time.time() + 300
        hung = start_worker(m.port, os.path.join(directory, "hung"), "source")
        workers.append(hung)
        wait_workers(m, 1, deadline)
        path = os.path.join(directory, "input.bin")
        with open(path, "wb") as stream:
            stream.truncate(8 << 20)
        f = m.declare_file(path, cache=True)
        readers(m, f, "source", 1)
        wait_tasks(m, 1, deadline)

        # The stopped Worker is the only peer that holds the file, so the first fetch goes to it.
        os.killpg(hung.pid, signal.SIGSTOP)
        workers.append(start_worker(m.port, os.path.join(directory, "reader"), "reader"))
        wait_workers(m, 2, deadline)
        start = time.time()
        readers(m, f, "reader", count)
        wait_tasks(m, count, deadline)
        elapsed = time.time() - start
        failures = log_text(m).count("Unable to transfer a READY replica")
        print(f"hung source: {count} readers completed in {elapsed:.0f} s after {failures} failed fetches")
        assert failures >= 1, "no fetch from the stopped Worker failed"
        assert elapsed < 150, "the readers waited too long for the stopped source"
        assert m.stats.workers_connected == 2, "a Worker was released"
        print("hung source: PASS")
    finally:
        for worker in workers:
            stop(worker)


def main():
    directory = tempfile.mkdtemp(prefix="vine-hung-transfer-source-")
    try:
        broken_destination(directory)
        hung_source(directory)
    finally:
        shutil.rmtree(directory, ignore_errors=True)
    print("PASS")


if __name__ == "__main__":
    main()
