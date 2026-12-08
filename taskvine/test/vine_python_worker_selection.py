#! /usr/bin/env python

# Worker selection with the capacity index: four workers of 1, 2, 3, and 4 cores, and each worker selection algorithm.
# A pool kept busy by more tasks than cores runs every task, a task that fits only the largest worker runs there, the
# worst fit algorithm sends a task to the idle worker with the most cores, and the files algorithm sends a reader of a
# temporary file to the worker that holds it.

import os
import signal
import subprocess
import sys
import ndcctools.taskvine as vine

port_file = sys.argv[1]
worker_bin = sys.argv[2]

m = vine.Manager(port=0)
with open(port_file, "w") as f:
    f.write(str(m.port))

# The workers take no port range of the manager.
env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
workers = []
for cores in (1, 2, 3, 4):
    workers.append(subprocess.Popen([worker_bin, "localhost", str(m.port), "--single-shot", "--timeout", "60", "--cores", str(cores), "--memory", "1000", "--disk", "1000"], env=env, start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))


def run(tasks):
    ids = {m.submit(t): t for t in tasks}
    while ids:
        t = m.wait(10)
        if t:
            assert t.successful(), (t.id, t.result, t.std_output)
            ids.pop(t.id)


def task(command, cores=1):
    t = vine.Task(command)
    t.set_cores(cores)
    t.set_memory(100)
    t.set_disk(10)
    return t


try:
    # A task of four cores fits only the largest worker.
    large = task("true", cores=4)
    run([large])
    largest = large.addrport

    for algorithm in ("files", "time", "rand", "worst", "disk"):
        m.set_scheduler(algorithm)

        # More tasks than cores keep every worker busy, so dispatch waits for room again and again.
        run([task("sleep 0.1") for i in range(40)])

        # On an idle pool, the worst fit is the worker with the most free cores.
        if algorithm == "worst":
            t = task("true")
            run([t])
            assert t.addrport == largest, (t.addrport, largest)

        # The reader of a temporary file goes to the worker that holds it.
        if algorithm == "files":
            temp = m.declare_temp()
            producer = task("echo data > out")
            producer.add_output(temp, "out")
            run([producer])
            reader = task("cat in")
            reader.add_input(temp, "in")
            run([reader])
            assert reader.addrport == producer.addrport, (reader.addrport, producer.addrport)
            assert reader.std_output.strip() == "data"

        print(f"{algorithm}: passed", flush=True)
finally:
    for w in workers:
        if w.poll() is None:
            with open(f"/proc/{w.pid}/cmdline", "rb") as f:
                cmdline = f.read()
            if b"vine_worker" in cmdline:
                os.killpg(w.pid, signal.SIGKILL)
        w.wait()
