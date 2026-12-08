#! /usr/bin/env python

# Check that a ready task whose input has no transfer source waits for an event, not for a pass or a periodic wake:
# one task writes three temporary files of 96 MB on one Worker, and tasks on the other Workers read them. The source
# sends one of them at a time (VINE_WORKER_SOURCE_MAX_BYTES), so the readers of the others are blocked. The end of a
# copy must wake them, so the next copy from the source starts at once, not at the Manager's wake once a second.
# The copies in flight are reconstructed from the Manager's debug log. The script starts its own Workers.

import os
import re
import shutil
import signal
import subprocess
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker")
SIZE = 96 << 20
WORKERS = 4
FILES = 3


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


def stamp(line):
    match = re.match(r"(\d+)/(\d+)/(\d+) (\d+):(\d+):(\d+\.\d+)", line)
    year, month, day, hour, minute, second = match.groups()
    return time.mktime((int(year), int(month), int(day), int(hour), int(minute), 0, 0, 0, -1)) + float(second)


def copies(log):
    """Return the most copies of files, which only this test moves between Workers, in flight at once from one source, and the seconds from the end of
    each source's copies to its next start."""
    tx = re.compile(r"tx to \S+ \(([^)]*)\): puturl workerip://([^/\s]+)/\S+ (\S+)")
    rx = re.compile(r"rx from \S+ \(([^)]*)\): (?:cache-update|cache-invalid) (\S+)")
    flight = {}
    ends = {}
    most = 0
    gaps = []
    for line in log.splitlines():
        match = tx.search(line)
        if match:
            dest, source, name = match.groups()
            if source in ends and not flight.get(source):
                gaps.append(stamp(line) - ends.pop(source))
            flight.setdefault(source, set()).add((dest, name))
            most = max(most, len(flight[source]))
            continue
        match = rx.search(line)
        if match:
            for source, pending in flight.items():
                if match.groups() in pending:
                    pending.discard(match.groups())
                    if not pending:
                        ends[source] = stamp(line)
    return most, gaps


def main():
    workspace = tempfile.mkdtemp(prefix="vine-blocked-wakes-")
    m = vine.Manager(port=int(os.environ.get("VINE_TEST_PORT", "0")), run_info_path=os.path.join(workspace, "run-info"))
    workers = [start_worker(m.port, os.path.join(workspace, f"w{i}")) for i in range(WORKERS)]
    try:
        deadline = time.time() + 60
        while m.stats.workers_connected < WORKERS and time.time() < deadline:
            m.wait(1)
        assert m.stats.workers_connected == WORKERS, "the workers did not connect"

        outputs = [m.declare_temp() for _ in range(FILES)]
        producer = vine.Task(" && ".join(f"head -c {SIZE} /dev/zero > out{i}" for i in range(FILES)))
        for i, f in enumerate(outputs):
            producer.add_output(f, f"out{i}")
        m.submit(producer)
        run_tasks(m, 1)
        for f in outputs:
            t = vine.Task(f"test $(wc -c < input) -eq {SIZE} && sleep 2")
            t.add_input(f, "input")
            m.submit(t)
        run_tasks(m, FILES)

        with open(os.path.join(m.logging_directory, "debug"), errors="replace") as stream:
            most, gaps = copies(stream.read())
        print(f"at most {most} copies at once from one source, next copy at most {max(gaps, default=0) * 1000:.0f} ms "
              f"(of {len(gaps)}) after the last ended")
        assert most <= 1, f"a source sent {most} files of {SIZE >> 20} MB at once"
        assert gaps, "no source sent two copies one after the other"
        assert max(gaps) < 0.5, f"a source started its next copy {max(gaps):.2f} s after its last ended"
    finally:
        for w in workers:
            stop_worker(w)
        # The Manager writes its logs into the workspace until it is deleted.
        del m
        shutil.rmtree(workspace, ignore_errors=True)
    print("PASS")


if __name__ == "__main__":
    main()
