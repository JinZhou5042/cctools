#! /usr/bin/env python

# Check the bounds on the copies that one source sends at once, with peer transfers on:
# - large: a local file larger than VINE_WORKER_SOURCE_MAX_BYTES, read by tasks on four Workers. The Manager sends it
#   to at most file-source-max-transfers (1) Workers at once, no Worker sends two copies at once, and the other
#   Workers get it from peers.
# - small: one task writes twelve small temporary files, read by tasks on the other Workers. The producer's Worker
#   sends several of them at once.
# The transfers in flight are reconstructed from the Manager's debug log. The script starts its own Workers.

import os
import re
import shutil
import signal
import subprocess
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker")
LARGE = 96 << 20
SMALL = 1 << 20
WORKERS = 4


def start_worker(port, workspace):
    # The Manager may set the port range in its own environment, which a Worker must not inherit.
    env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
    return subprocess.Popen([WORKER, "--single-shot", "--timeout=60", "--cores=2", "--workdir", workspace, "localhost", str(port)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env=env)


def stop_worker(worker):
    try:
        os.killpg(worker.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    worker.wait()


def run_tasks(m, count, seconds=300):
    returned = []
    deadline = time.time() + seconds
    while len(returned) < count and time.time() < deadline:
        t = m.wait(1)
        if t:
            returned.append(t)
    assert len(returned) == count, f"only {len(returned)} of {count} tasks returned"
    for t in returned:
        assert t.successful() and t.exit_code == 0, f"task {t.id} failed: {t.result} {t.exit_code}"


def start(workspace, name):
    m = vine.Manager(port=int(os.environ.get("VINE_TEST_PORT", "0")), run_info_path=os.path.join(workspace, name))
    workers = [start_worker(m.port, os.path.join(workspace, f"{name}{i}")) for i in range(WORKERS)]
    deadline = time.time() + 60
    while m.stats.workers_connected < WORKERS and time.time() < deadline:
        m.wait(1)
    assert m.stats.workers_connected == WORKERS, "the workers did not connect"
    return m, workers


def transfers(m):
    """Return the most copies of the files (the only ones each case moves) in flight at once from the Manager and from any one Worker, and the number
    of peer transfers."""
    with open(os.path.join(m.logging_directory, "debug"), errors="replace") as stream:
        log = stream.read()
    send = re.compile(r"tx to \S+ \(([^)]*)\): (?:file (\S+)|puturl workerip://([^/\s]+)/\S+ (\S+))")
    done = re.compile(r"rx from \S+ \(([^)]*)\): (?:cache-update|cache-invalid) (\S+)")
    flight = {}
    most = {}
    peers = 0
    for line in log.splitlines():
        match = send.search(line)
        if match:
            dest, sent, source, fetched = match.groups()
            name = sent or fetched
            source = source or "manager"
            peers += source != "manager"
            flight.setdefault(source, set()).add((dest, name))
            most[source] = max(most.get(source, 0), len(flight[source]))
            continue
        match = done.search(line)
        if match:
            for pending in flight.values():
                pending.discard(match.groups())
    manager = most.pop("manager", 0)
    return manager, max(most.values(), default=0), peers


def large(workspace):
    m, workers = start(workspace, "large")
    try:
        path = os.path.join(workspace, "input.bin")
        with open(path, "wb") as stream:
            stream.truncate(LARGE)
        f = m.declare_file(path, cache=True)
        for _ in range(WORKERS * 2):
            t = vine.Task(f"test $(wc -c < input) -eq {LARGE} && sleep 2")
            t.add_input(f, "input")
            t.set_cores(1)
            m.submit(t)
        run_tasks(m, WORKERS * 2)
        manager, worker, peers = transfers(m)
        print(f"large: at most {manager} sends from the manager and {worker} from a worker at once, {peers} peer transfers")
        assert manager == 1, f"the manager sent {manager} copies at once"
        assert worker <= 1, f"a worker sent {worker} copies of a large file at once"
        assert peers >= 1, "no worker got the file from a peer"
    finally:
        for w in workers:
            stop_worker(w)


def small(workspace, files=12):
    m, workers = start(workspace, "small")
    try:
        outputs = [m.declare_temp() for _ in range(files)]
        producer = vine.Task(" && ".join(f"head -c {SMALL} /dev/zero > out{i}" for i in range(files)))
        for i, f in enumerate(outputs):
            producer.add_output(f, f"out{i}")
        m.submit(producer)
        run_tasks(m, 1)
        for f in outputs:
            t = vine.Task(f"test $(wc -c < input) -eq {SMALL} && sleep 2")
            t.add_input(f, "input")
            t.set_cores(1)
            m.submit(t)
        run_tasks(m, files)
        _, worker, peers = transfers(m)
        print(f"small: at most {worker} copies from a worker at once, {peers} peer transfers")
        assert worker >= 2, "the producer's worker never sent two small files at once"
    finally:
        for w in workers:
            stop_worker(w)


def main():
    workspace = tempfile.mkdtemp(prefix="vine-source-bounds-")
    try:
        large(workspace)
        small(workspace)
    finally:
        shutil.rmtree(workspace, ignore_errors=True)
    print("PASS")


if __name__ == "__main__":
    main()
