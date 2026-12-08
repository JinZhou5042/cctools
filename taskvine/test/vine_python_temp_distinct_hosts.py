#!/usr/bin/env python3

# Two Workers report host "hosta.local" and one reports "hostb.local" (each in its own UTS namespace).
# A temp file made on the first Worker of hosta gets a second replica (temp-replica-count 2).
# The other Worker of hosta has more free disk, so it takes the replica by default.
# With temp-replica-distinct-hosts 1 the replica goes to hostb instead.

import os
import shutil
import subprocess
import sys
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "../src/worker/vine_worker")


def start_worker(port, host, cores, disk, workdir):
    env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
    command = f'hostname {host} && exec {WORKER} --single-shot --timeout 60 --cores {cores} --memory 1000 --disk {disk} --workdir {workdir} localhost {port}'
    return subprocess.Popen(["unshare", "--user", "--map-root-user", "--uts", "sh", "-c", command], env=env, start_new_session=True)


def holders(workdirs):
    found = []
    for name, workdir in workdirs.items():
        for root, dirs, files in os.walk(workdir):
            if os.path.basename(root) == "cache" and any(f.startswith("temp-") and not f.endswith(".meta") for f in files):
                found.append(name)
                break
    return sorted(found)


def scenario(distinct):
    port = 0
    if "TCP_LOW_PORT" in os.environ and "TCP_HIGH_PORT" in os.environ:
        port = [int(os.environ["TCP_LOW_PORT"]), int(os.environ["TCP_HIGH_PORT"])]
    m = vine.Manager(port=port)
    m.tune("temp-replica-count", 2)
    if distinct:
        m.tune("temp-replica-distinct-hosts", 1)

    scratch = tempfile.mkdtemp(prefix="vine-distinct-")
    workdirs = {name: os.path.join(scratch, name) for name in ("a1", "a2", "b")}
    workers = [
        start_worker(m.port, "hosta.local", 2, 1000, workdirs["a1"]),
        start_worker(m.port, "hosta.local", 1, 4000, workdirs["a2"]),
        start_worker(m.port, "hostb.local", 1, 2000, workdirs["b"]),
    ]
    try:
        deadline = time.time() + 30
        while m.stats.workers_connected < 3 and time.time() < deadline:
            m.wait(1)

        # only the first Worker has two cores, so the producer runs there
        temp = m.declare_temp()
        t = vine.Task("echo data > out")
        t.add_output(temp, "out")
        t.set_cores(2)
        m.submit(t)
        while not m.empty():
            m.wait(1)
        assert t.successful(), t.result

        deadline = time.time() + 30
        found = holders(workdirs)
        while len(found) < 2 and time.time() < deadline:
            m.wait(1)
            found = holders(workdirs)
        return found
    finally:
        for w in workers:
            w.kill()
            w.wait()
        shutil.rmtree(scratch, ignore_errors=True)


def main():
    default = scenario(False)
    print("replicas without temp-replica-distinct-hosts:", default)
    distinct = scenario(True)
    print("replicas with temp-replica-distinct-hosts:", distinct)
    if default != ["a1", "a2"] or distinct != ["a1", "b"]:
        print("FAIL")
        return 1
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
