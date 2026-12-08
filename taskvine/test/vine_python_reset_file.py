#!/usr/bin/env python3

# A temporary file written again by another task after Manager.reset_file().

import os
import signal
import subprocess
import sys
import time

import ndcctools.taskvine as vine

port_file = sys.argv[1]
worker_exe = sys.argv[2]

m = vine.Manager(port=0)
with open(port_file, "w") as f:
    f.write(str(m.port))

env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
workers = []
for i in range(2):
    workers.append(subprocess.Popen([worker_exe, "localhost", str(m.port), "--cores", "2", "--timeout", "60", "--workdir", f"worker{i}"],
                                    start_new_session=True, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))

problems = []


def check(condition, message):
    if not condition:
        problems.append(message)
        print("problem:", message, flush=True)


def writer(f, command):
    t = vine.Task(f"{command} > out")
    t.add_output(f, "out")
    m.submit(t)
    return t


def reader(f):
    t = vine.Task("head -c 32 in")
    t.add_input(f, "in")
    m.submit(t)
    return t


def wait_for(t, timeout=120):
    stop = time.time() + timeout
    while time.time() < stop:
        if m.wait(1) is t:
            return True
    return False


def wait_absent(t, seconds):
    stop = time.time() + seconds
    while time.time() < stop:
        if m.wait(1) is t:
            return False
    return True


def debug_log():
    with open(os.path.join(m.logging_directory, "debug")) as f:
        return f.read()


try:
    # Refused while the writer runs, allowed after; the second writer's output is read.
    f = m.declare_temp()
    t1 = writer(f, "sleep 2; echo one")
    check(not m.reset_file(f), "reset while the first writer runs")
    check(wait_for(t1) and t1.successful(), "first writer")
    check(m.reset_file(f), "reset after the first writer")
    t2 = writer(f, "echo two")
    check(wait_for(t2) and t2.successful(), "second writer")
    r = reader(f)
    check(wait_for(r) and r.output.strip() == "two", f"reader after reset got {r.output!r}")

    # Recovery after a loss reruns the new writer.
    m.prune_file(f)
    r = reader(f)
    check(wait_for(r) and r.output.strip() == "two", f"reader after a loss got {r.output!r}")

    # A buffer cannot be reset.
    check(not m.reset_file(m.declare_buffer("x")), "reset of a buffer")

    # Fix 1: a reader waiting for the reset file runs once the new writer created it.
    r = reader(f)
    check(m.reset_file(f), "reset with a waiting reader")
    check(wait_absent(r, 3), "reader ran while the file was reset")
    t3 = writer(f, "echo three")
    check(wait_for(t3) and t3.successful(), "third writer")
    check(wait_for(r) and r.output.strip() == "three", f"waiting reader got {r.output!r}")

    # Fix 3: a writer that is neither the recovery task nor the latest producer still blocks a reset.
    g = m.declare_temp()
    slow = writer(g, "sleep 6; echo slow")
    fast = writer(g, "echo fast")
    check(wait_for(fast), "fast writer")
    check(not m.reset_file(g), "reset while an earlier writer of the file still runs")
    check(wait_for(slow), "slow writer")
    check(m.reset_file(g), "reset after both writers")

    # Fix 2: a replica being created when the file is reset must not make the file created when its late
    # cache-update arrives. The Workers stop while their transfer processes finish the copy, so the cache-update of
    # the old content reaches the Manager after the reset.
    m.tune("temp-replica-count", 2)
    h = m.declare_temp()
    big = writer(h, "head -c 200000000 /dev/zero")
    check(wait_for(big) and big.successful(), "large writer")
    stop = time.time() + 30
    # A wait of one second runs the Manager's replication step, which a wait of zero skips.
    while time.time() < stop and "puturl_now " not in debug_log():
        m.wait(1)
    for w in workers:
        os.kill(w.pid, signal.SIGSTOP)
    check("puturl_now " in debug_log(), "no replication of the large file started")
    m.tune("temp-replica-count", 1)
    time.sleep(4)
    check(m.reset_file(h), "reset while a replica is being created")
    for w in workers:
        os.kill(w.pid, signal.SIGCONT)
    r = reader(h)
    check(wait_absent(r, 8), "reader ran on the old replica after the reset")
    check(f"): task {r.id}\n" not in debug_log(), "reader was dispatched to the old replica after the reset")
    t4 = writer(h, "echo four")
    check(wait_for(t4) and t4.successful(), "writer after the replica reset")
    check(wait_for(r) and r.output.strip() == "four", f"reader after the replica reset got {r.output!r}")
finally:
    for w in workers:
        w.kill()
        w.wait()

print("FAIL" if problems else "PASS", problems)
sys.exit(1 if problems else 0)
