#! /usr/bin/env python

# Simulated loss of a worker's state with Manager.lose_worker() (vine_lose_worker() in vine_manager.c). The worker stays
# connected: the manager forgets its tasks, replicas, and transfers at once and sends "lose <n>", and the worker wipes
# its state, answers "lost <n>", and takes tasks again. Three local workers each have a feature naming them, so tasks
# can be placed on one of them.
#
# - unknown: lose_worker() of an unknown id returns False.
# - requeue: losing a worker that holds a temporary file and runs tasks requeues its tasks, which complete, and forgets
#   its replica at once. The worker keeps its connection and no longer caches the file, and a reader of the file
#   completes through the file's recovery task.
# - race: short producers on the worker are lost at random moments around their completion. A stale completion or
#   cache-update never brings back a replica of a producer that did not run again.
# - twice: two losses in a row, the second while the worker still wipes its state, and the worker then runs tasks.

import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time

import ndcctools.taskvine as vine
import ndcctools.taskvine.cvine as cvine

worker_bin = sys.argv[1]

# The workers take no port range of the manager.
env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}


def cache_names(directory, prefix):
    found = set()
    for root, _, names in os.walk(directory):
        if os.path.basename(root) == "cache":
            found.update(n for n in names if n.startswith(prefix) and not n.endswith(".meta"))
    return found


def wait_for(m, tasks, timeout):
    pending = {t.id for t in tasks}
    start = time.time()
    while pending and time.time() - start < timeout:
        t = m.wait(1)
        if t:
            pending.discard(t.id)
    if pending:
        raise RuntimeError(f"tasks {sorted(pending)} did not finish in {timeout} s")


def run_task(m, t, timeout=60):
    m.submit(t)
    wait_for(m, [t], timeout)
    return t


def pinned(command, index):
    t = vine.Task(command)
    t.add_feature(f"w{index}")
    t.set_retries(50)
    t.set_cores(1)
    return t


def entry(m, worker_id):
    found = [w for w in m.status("workers") if w.get("workerid") == worker_id]
    return found[0] if found else None


def joined(m):
    stats = cvine.vine_stats()
    cvine.vine_get_stats(m._taskvine, stats)
    return stats.workers_joined


def replicas(m, temp):
    return cvine.vine_file_replica_count(m._taskvine, temp._file)


def wait_running(m, worker_id, count):
    start = time.time()
    while time.time() - start < 30:
        m.wait(1)
        current = entry(m, worker_id)
        if current and current.get("total_tasks_running", 0) == count:
            return True
    return False


def case_unknown(m, dirs, ids, problems):
    if m.lose_worker("worker-no-such-id"):
        problems.append("lose_worker() of an unknown id returned True")


def case_requeue(m, dirs, ids, problems):
    victim = 0
    temp = m.declare_temp()
    producer = pinned("echo payload > out", victim)
    producer.add_output(temp, "out")
    run_task(m, producer)
    if not producer.successful() or replicas(m, temp) != 1:
        problems.append(f"producer failed or left no replica: {producer.result}")
        return
    cached = cache_names(dirs[victim], "temp-rnd-")

    sleepers = [pinned("sleep 3", index) for index in range(3) for _ in range(2)]
    for t in sleepers:
        m.submit(t)
    if not wait_running(m, ids[victim], 2):
        problems.append("the sleepers never ran on the victim")
        return

    before = entry(m, ids[victim])
    joined_before = joined(m)
    if not m.lose_worker(ids[victim]):
        problems.append("lose_worker() of a connected worker returned False")
        return
    if replicas(m, temp) != 0:
        problems.append("the victim's replica is still known after the loss")
    if entry(m, ids[victim]).get("total_tasks_running", 0) != 0:
        problems.append("the victim still has running tasks")

    wait_for(m, sleepers, 90)
    for t in sleepers:
        if not t.successful():
            problems.append(f"sleeper {t.id} failed: {t.result}")
    after = entry(m, ids[victim])
    if not after or (after["start_time"], after["addrport"]) != (before["start_time"], before["addrport"]) or joined(m) != joined_before:
        problems.append("the victim's connection changed")
    if cache_names(dirs[victim], "temp-rnd-") & cached:
        problems.append("the victim still caches the temporary file")

    consumer = pinned("cat in", 1)
    consumer.add_input(temp, "in")
    run_task(m, consumer)
    if not consumer.successful() or consumer.std_output.strip() != "payload":
        problems.append(f"consumer failed: {consumer.result} {consumer.std_output!r}")


def case_race(m, dirs, ids, problems, rounds=10):
    victim = 1
    rng = random.Random(7)
    for number in range(rounds):
        producers = []
        temps = []
        for k in range(2):
            temp = m.declare_temp()
            producer = pinned(f"sleep 0.{rng.randint(2, 4)}; echo {number}-{k} > out", victim)
            producer.add_output(temp, "out")
            m.submit(producer)
            producers.append(producer)
            temps.append(temp)
        # A quick task on another worker returns from the wait that dispatches both, which then finish while nothing
        # reads the victim's messages: their completions and cache-updates are stale when the loss comes.
        run_task(m, pinned("true", 0), 30)
        time.sleep(rng.uniform(0.0, 0.6))
        if not m.lose_worker(ids[victim]):
            problems.append(f"round {number}: lose_worker() returned False")
            return
        returned = {t.id for t in producers if t.completed()}
        for t, temp in zip(producers, temps):
            if t.id not in returned and replicas(m, temp):
                problems.append(f"round {number}: a replica of task {t.id}'s output survived the loss")
        wait_for(m, [t for t in producers if t.id not in returned], 60)
        for t in producers:
            if not t.successful():
                problems.append(f"round {number}: producer {t.id} failed: {t.result}")


def case_twice(m, dirs, ids, problems):
    victim = 2
    before = entry(m, ids[victim])
    sleepers = [pinned("sleep 2", victim) for _ in range(2)]
    for t in sleepers:
        m.submit(t)
    wait_running(m, ids[victim], 2)
    if not (m.lose_worker(ids[victim]) and m.lose_worker(ids[victim])):
        problems.append("a loss during the wipe returned False")
    wait_for(m, sleepers, 60)
    if not m.lose_worker(ids[victim]):
        problems.append("a loss of the idle worker returned False")
    done = run_task(m, pinned("echo ok", victim))
    if not done.successful() or done.std_output.strip() != "ok":
        problems.append(f"the worker did not run a task after its losses: {done.result}")
    if entry(m, ids[victim])["start_time"] != before["start_time"]:
        problems.append("the worker reconnected")


directory = tempfile.mkdtemp(prefix="vine-lose-worker-", dir=os.getcwd())
failed = False
processes = []
try:
    m = vine.Manager(port=0, run_info_path="vine-run-info")
    dirs = []
    for index in range(3):
        workdir = os.path.join(directory, f"w{index}")
        os.makedirs(workdir)
        dirs.append(workdir)
        processes.append(subprocess.Popen([worker_bin, "localhost", str(m.port), "--cores=2", "--memory=1000", "--disk=2000", f"--feature=w{index}", f"--workdir={workdir}", "--timeout=120"],
                                          env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True))
    # Find each worker's id by the address of the worker that ran a task with its feature.
    ids = {}
    for index in range(3):
        t = run_task(m, pinned("true", index))
        for w in m.status("workers"):
            if w.get("addrport") == t.addrport:
                ids[index] = w["workerid"]
    if len(ids) != 3:
        raise RuntimeError(f"found the ids of {len(ids)} workers")
    for name, case in (("unknown", case_unknown), ("requeue", case_requeue), ("race", case_race), ("twice", case_twice)):
        problems = []
        try:
            case(m, dirs, ids, problems)
        except RuntimeError as error:
            problems.append(str(error))
        print(f"{name}: {'FAIL' if problems else 'PASS'}" + "".join(f"\n  {p}" for p in problems), flush=True)
        failed = failed or bool(problems)
    if joined(m) != 3:
        print(f"FAIL: {joined(m)} connections for 3 workers", flush=True)
        failed = True
finally:
    for process in processes:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
    shutil.rmtree(directory, ignore_errors=True)
sys.exit(1 if failed else 0)
