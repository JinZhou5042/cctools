#! /usr/bin/env python

# Workers lost under a task that makes every worker it lands on exit (a killer), counted by the manager's charging rule
# (cleanup_worker() and worker_loss_is_excused() in vine_manager.c). A pool keeps workers of one core connected and
# replaces each one that exits.
#
# - isolated: one killer and no other loss. It returns "max retries" after exactly max_retries + 1 lost workers.
# - seeded: a sleeper's worker is killed right before the killer starts, a loss that no task explains and that
#   excuses the killer's first losses. The killer still returns "max retries" after at most max_retries + 3 lost
#   workers, and the sleeper, which lost its worker once, completes.

import multiprocessing
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time

import ndcctools.taskvine as vine

worker_bin = sys.argv[1]
retries = 2

# The workers take no port range of the manager.
env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}


def pool(port, size, directory, stop, count):
    def start():
        workspace = tempfile.mkdtemp(prefix="worker-", dir=directory)
        return subprocess.Popen([worker_bin, "localhost", str(port), "--cores=1", "--memory=500", "--disk=1000", f"--workdir={workspace}", "--timeout=60"],
                                env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)

    workers = [start() for _ in range(size)]
    while not stop.wait(0.02):
        for index, worker in enumerate(workers):
            if worker.poll() is not None:
                # Its transfer server would keep the worker's connection open.
                try:
                    os.killpg(worker.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                with count.get_lock():
                    count.value += 1
                workers[index] = start()
    for worker in workers:
        try:
            os.killpg(worker.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        worker.wait()


def run_case(name, seed):
    directory = tempfile.mkdtemp(prefix=f"vine-worker-loss-{name}-", dir=os.getcwd())
    try:
        gate = os.path.join(directory, "gate")
        m = vine.Manager(port=0, run_info_path="vine-run-info")
        m.tune("keepalive-interval", 2)
        m.tune("keepalive-timeout", 10)
        context = multiprocessing.get_context("fork")
        stop = context.Event()
        count = context.Value("i", 0)
        process = context.Process(target=pool, args=(m.port, 4, directory, stop, count), daemon=True)
        process.start()
        try:
            sleeper = None
            if seed:
                sleeper = vine.Task(f"echo $PPID $$ > {directory}/sleeper; sleep 5")
                sleeper.set_retries(retries)
                m.submit(sleeper)
            killer = vine.Task(f"while [ ! -e {gate} ]; do sleep 0.05; done; group=$(ps -o pgid= -p $PPID); kill -9 -- -$((group))")
            killer.set_retries(retries)
            m.submit(killer)
            start = time.time()
            while seed and not os.path.exists(f"{directory}/sleeper"):
                m.wait(1)
                assert time.time() - start < 60, "the sleeper never started"
            settle = time.time()
            while time.time() - settle < 2:
                m.wait(1)
            if seed:
                with open(f"{directory}/sleeper") as stream:
                    worker, task = (int(pid) for pid in stream.read().split())
                os.killpg(worker, signal.SIGKILL)
                os.killpg(task, signal.SIGKILL)
                m.wait(1)
            open(gate, "w").close()
            pending = {killer.id} | ({sleeper.id} if sleeper else set())
            results = {}
            start = time.time()
            while pending and time.time() - start < 120 and count.value < 50:
                t = m.wait(1)
                if t:
                    pending.discard(t.id)
                    results[t.id] = t.result
        finally:
            stop.set()
            process.join()
        log = open(os.path.join(m.logging_directory, "debug")).read()
        del m
        losses = len(re.findall(rf"task {killer.id} lost worker", log))
        problems = []
        if results.get(killer.id) != "max retries":
            problems.append(f"the killer did not fail (result {results.get(killer.id)!r}, {losses} lost workers)")
        bound = retries + 3 if seed else retries + 1
        if (seed and losses > bound) or (not seed and losses != bound):
            problems.append(f"the killer lost {losses} workers, expected {'at most ' if seed else ''}{bound}")
        if sleeper and results.get(sleeper.id) != "success":
            problems.append(f"the sleeper did not complete: {results.get(sleeper.id)!r}")
        print(f"{name}: {'FAIL' if problems else 'PASS'}, the killer lost {losses} workers" + "".join(f"\n  {p}" for p in problems), flush=True)
        return not problems
    finally:
        shutil.rmtree(directory, ignore_errors=True)


ok = run_case("isolated", False)
ok = run_case("seeded", True) and ok
sys.exit(0 if ok else 1)
