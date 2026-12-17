#! /usr/bin/env python

"""Check checkpoints of temporary files in the manager's vault (vine_checkpoint_file()) with local workers.

- lost: a task writes a small temp (inline checkpoint over the control link) and a large one (checkpoint over a
  connection), both are checkpointed, and the worker that holds them is killed. Tasks on a new worker read both from
  the vault, the small one with the task and the large one from the data port (manager://), without running the
  producer again, and fetch_file() reads the small one. The case runs with the vault's memory and with
  vault-memory-limit 0, which writes every checkpoint to disk.
- removal: pruning a checkpointed temp removes its vault entry and the entry's data from the vault directory.
- failure: the worker that sends a large checkpoint is stopped and then killed in the middle of the receive. The
  checkpoint fails, nothing is published, and the manager goes on running tasks.

The manager takes its port and its data port from VINE_CHECKPOINT_PORTS (default 9300:9399).

Usage: vine_python_checkpoint.py [case ...] (default: every case).
"""

import glob
import hashlib
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.environ.get("VINE_WORKER", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker"))
PORTS = [int(p) for p in os.environ.get("VINE_CHECKPOINT_PORTS", "9300:9399").split(":")]

SMALL = 1000
LARGE = 4 * 1024 * 1024
HUGE = 1024 * 1024 * 1024


def content(size):
    """The bytes that "yes abc | head -c size" writes."""
    return (b"abc\n" * (size // 4 + 1))[:size]


def worker_environment():
    """Workers take their transfer port anywhere, whatever range the manager was given."""
    return {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}


def wait_for(m, condition, seconds, message):
    deadline = time.time() + seconds
    while not condition():
        assert time.time() < deadline, message
        m.wait(1)


def read(path):
    try:
        with open(path, errors="replace") as stream:
            return stream.read()
    except FileNotFoundError:
        return ""


class Run:
    """A manager in a temporary directory, and the workers started for it."""

    def __init__(self, name, tune=None):
        self.directory = tempfile.mkdtemp(prefix=f"vine-checkpoint-{name}-")
        self.m = vine.Manager(port=PORTS, run_info_path=self.directory)
        self.m.tune("transient-error-interval", 1)
        for key, value in (tune or {}).items():
            self.m.tune(key, value)
        self.workers = []
        self.counter = os.path.join(self.directory, "producer-runs")

    def worker(self):
        index = len(self.workers)
        workspace = os.path.join(self.directory, f"worker-{index}")
        log = os.path.join(self.directory, f"worker-{index}.log")
        args = [WORKER, "--timeout=120", "--cores=1", "--memory=2000", "--disk=8000", "--workdir", workspace, "-d", "all", "-o", log, "localhost", str(self.m.port)]
        worker = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env=worker_environment())
        self.workers.append(worker)
        wait_for(self.m, lambda: self.m.stats.workers_connected >= sum(1 for w in self.workers if w.poll() is None), 60, "a worker did not connect")
        return worker

    def kill(self, worker):
        for number in (signal.SIGCONT, signal.SIGKILL):
            try:
                os.killpg(worker.pid, number)
            except ProcessLookupError:
                pass
        worker.wait()

    def log(self):
        return read(os.path.join(self.m.logging_directory, "debug"))

    def run(self, task, seconds=120):
        self.m.submit(task)
        deadline = time.time() + seconds
        while time.time() < deadline:
            done = self.m.wait(1)
            if done:
                assert done.id == task.id
                assert done.successful(), f"task {task.id} failed: {done.result} {done.std_output}"
                return done.std_output
        raise AssertionError(f"task {task.id} did not complete")

    def produce(self, size):
        temp = self.m.declare_temp()
        t = vine.Task(f"echo run >> {self.counter} && yes abc | head -c {size} > out")
        t.add_output(temp, "out")
        self.run(t)
        return temp

    def consume(self, temp, size):
        t = vine.Task("md5sum < in | cut -d' ' -f1")
        t.add_input(temp, "in")
        output = self.run(t).strip()
        assert output == hashlib.md5(content(size)).hexdigest(), f"a reader got the wrong data: {output}"

    def producer_runs(self):
        return len(read(self.counter).splitlines())

    def checkpoint(self, temp):
        assert self.m.checkpoint_file(temp) == 1, "the checkpoint was not admitted"
        wait_for(self.m, lambda: self.m.file_has_checkpoint(temp), 60, "the checkpoint did not complete")

    def stats(self):
        """The manager's statistics now, not as of the last update of Manager.stats."""
        stats = vine.cvine.vine_stats()
        vine.cvine.vine_get_stats(self.m._taskvine, stats)
        return stats

    def vault_entries(self):
        return [p for p in glob.glob(os.path.join(self.m.staging_directory, "vault-*", "*")) if ".removed." not in p]

    def close(self):
        for worker in self.workers:
            self.kill(worker)
        self.m._free()
        shutil.rmtree(self.directory, ignore_errors=True)


def check_lost(memory_limit):
    run = Run("lost", {"vault-memory-limit": memory_limit})
    try:
        m = run.m
        first = run.worker()
        small = run.produce(SMALL)
        large = run.produce(LARGE)
        run.checkpoint(small)
        run.checkpoint(large)
        log = run.log()
        assert "inline=1" in log and "inline=0" in log, "the checkpoints did not take the inline and connection paths"
        assert run.stats().bytes_checkpointed == SMALL + LARGE, f"bytes_checkpointed is {run.stats().bytes_checkpointed}"
        assert run.stats().vault_bytes == SMALL + LARGE, f"vault_bytes is {run.stats().vault_bytes}"

        run.kill(first)
        wait_for(m, lambda: m.stats.workers_connected == 0, 60, "the killed worker was not removed")
        run.worker()
        run.consume(small, SMALL)
        run.consume(large, LARGE)
        assert run.producer_runs() == 2, f"the producers ran {run.producer_runs()} times"
        assert "vault hit" in run.log(), "the large temp did not come from the vault"
        assert m.fetch_file(small) == content(SMALL).decode(), "fetch_file() did not read the checkpoint"
        print(f"lost (vault-memory-limit {memory_limit}): readers on a new worker read both checkpoints")
    finally:
        run.close()


def check_removal():
    run = Run("removal", {"vault-memory-limit": 0})
    try:
        m = run.m
        run.worker()
        small = run.produce(SMALL)
        large = run.produce(LARGE)
        run.checkpoint(small)
        run.checkpoint(large)
        assert len(run.vault_entries()) == 2, f"the vault holds {run.vault_entries()}"
        m.prune_file(small)
        m.prune_file(large)
        assert not m.file_has_checkpoint(small) and not m.file_has_checkpoint(large), "pruning kept a checkpoint"
        assert run.stats().vault_bytes == 0, f"vault_bytes is {run.stats().vault_bytes} after pruning"
        wait_for(m, lambda: not run.vault_entries() and not glob.glob(os.path.join(m.staging_directory, "vault-*", "*")), 30, "the vault directory kept removed entries")
        print("removal: pruning removed both entries")
    finally:
        run.close()


def check_failure():
    run = Run("failure")
    try:
        m = run.m
        worker = run.worker()
        huge = run.produce(HUGE)
        assert m.checkpoint_file(huge) == 1, "the checkpoint was not admitted"
        os.killpg(worker.pid, signal.SIGSTOP)
        wait_for(m, lambda: "checkpoint started" in run.log(), 30, "the checkpoint did not start")
        time.sleep(2)
        run.kill(worker)
        wait_for(m, lambda: "checkpoint failed" in run.log() or "checkpoint cancelled" in run.log(), 120, "the receive did not end")
        assert not m.file_has_checkpoint(huge), "a failed receive was published"
        assert not run.vault_entries(), f"a failed receive left {run.vault_entries()}"
        assert run.stats().vault_bytes == 0, f"vault_bytes is {run.stats().vault_bytes} after the failure"
        wait_for(m, lambda: m.stats.workers_connected == 0, 60, "the killed worker was not removed")
        assert m.checkpoint_file(huge) == -1, "a checkpoint without a source was admitted"
        run.worker()
        run.run(vine.Task("echo still running"))
        ended = [line for line in run.log().splitlines() if "checkpoint failed" in line or "checkpoint cancelled" in line]
        print(f"failure: the receive from a killed worker ended ({ended[0].split(': ', 1)[-1]}) and the manager went on")
    finally:
        run.close()


CASES = {
    "lost": lambda: check_lost(1),
    "lost-disk": lambda: check_lost(0),
    "removal": check_removal,
    "failure": check_failure,
}

if __name__ == "__main__":
    for name in sys.argv[1:] or CASES:
        CASES[name]()
    print("all checkpoint cases passed")

# vim: set sts=4 sw=4 ts=4 expandtab ft=python:
