#!/usr/bin/env python3

# A library in pool mode reserves nothing, and each of its calls takes its cores and memory from the worker. One
# worker with 4 cores and 4000 MB checks that calls see and hold their cores and memory, that calls and a standard task
# share the cores without the idle library being killed, that memory bounds calls, and that a call past its wall time
# is stopped and returns what it held.

import ndcctools.taskvine as vine
import argparse
import sys
import time

SLEEP = 2.0

# Every task the manager returned, by id, so a wait for some tasks never loses another.
returned = {}


def span(seconds):
    import os
    import time
    start = time.time()
    time.sleep(seconds)
    return (start, time.time(), os.getppid(), os.environ.get("CORES"), os.environ.get("MEMORY"))


def busy(seconds):
    import time
    start = time.time()
    while time.time() - start < seconds:
        pass
    return (start, time.time())


def check(condition, message):
    if not condition:
        print(f"FAIL: {message}", flush=True)
        sys.exit(1)
    print(f"ok: {message}", flush=True)


def worker_cores_in_use(m):
    return sum(info.get("cores_inuse", 0) for info in m.status("workers") if info.get("hostname") != "MANAGER")


def submit_call(m, func, *args, cores=None, memory=None, wall_time=None):
    t = vine.FunctionCall("pool", func, *args)
    if cores is not None:
        t.set_cores(cores)
    if memory is not None:
        t.set_memory(memory)
    if wall_time is not None:
        t.set_time_max(wall_time)
    m.submit(t)
    return t


def collect(m, tasks, seconds=90, usage=None):
    """Wait for every task in tasks and return them by id. With usage, record the largest count of cores in use."""
    ids = [t.id for t in tasks]
    deadline = time.time() + seconds
    while any(i not in returned for i in ids) and time.time() < deadline:
        t = m.wait(1)
        if usage is not None:
            usage[0] = max(usage[0], worker_cores_in_use(m))
        if t is not None:
            returned[t.id] = t
    check(all(i in returned for i in ids), f"{len(tasks)} tasks returned within {seconds} s")
    return {i: returned.pop(i) for i in ids}


def peak(spans):
    """Return the largest sum of weights of spans (weight, start, end) open at one instant."""
    events = []
    for weight, start, end in spans:
        events.append((start, 1, weight))
        events.append((end, 0, -weight))
    in_use = 0
    top = 0
    for _, _, delta in sorted(events):
        in_use += delta
        top = max(top, in_use)
    return top


def run_calls(m, requests, extra=()):
    """Run one span call per (cores, memory) request and the extra tasks, return the calls' outputs and the largest
    count of cores in use."""
    tasks = [submit_call(m, "span", SLEEP, cores=c, memory=mem) for c, mem in requests]
    usage = [0]
    done = collect(m, tasks + list(extra), usage=usage)
    for t in tasks:
        check(done[t.id].successful(), f"call {t.id} succeeded ({done[t.id].result})")
    return [done[t.id].output for t in tasks], usage[0]


def main():
    parser = argparse.ArgumentParser("Test for libraries in pool mode.")
    parser.add_argument("port_file", help="File to write the port the manager is using.")
    args = parser.parse_args()

    m = vine.Manager(port=0)
    with open(args.port_file, "w") as f:
        f.write(str(m.port))

    library = m.create_library_from_functions("pool", span, busy, add_env=False, exec_mode="fork")
    library.set_library_pool(True)
    m.install_library(library)

    # 1-core calls run 4 at once on 4 cores, and the manager counts the cores they hold.
    outputs, top = run_calls(m, [(1, None)] * 8)
    check(peak([(1, o[0], o[1]) for o in outputs]) == 4, "1-core calls run 4 at once")
    check(top == 4, f"the manager counts 4 cores in use by them (largest {top})")
    check(all(o[3] == "1" and o[4] is None for o in outputs), "a 1-core call sees CORES=1 and no MEMORY")
    library_pid = outputs[0][2]

    # A 2-core standard task shares the cores with 1-core calls, and the idle library is not killed for it.
    standard = vine.Task("date +%s.%N; sleep 4; date +%s.%N")
    standard.set_cores(2)
    m.submit(standard)
    outputs, _ = run_calls(m, [(1, None)] * 6, extra=[standard])
    check(standard.successful(), f"the standard task succeeded ({standard.result})")
    begin, end = (float(x) for x in standard.output.split())
    spans = [(1, o[0], o[1]) for o in outputs] + [(2, begin, end)]
    check(peak(spans) <= 4, f"calls and the standard task never hold more than 4 cores (peak {peak(spans)})")
    check(all(o[2] == library_pid for o in outputs), "the pool library was not killed for the standard task")

    # Memory bounds calls: two 3000 MB calls of a 4000 MB worker never overlap.
    outputs, _ = run_calls(m, [(1, 3000)] * 2)
    check(peak([(1, o[0], o[1]) for o in outputs]) == 1, "3000 MB calls run one at a time")
    check(all(o[4] == "3000" for o in outputs), "a call with memory sees MEMORY=3000")

    # A call over its wall time is stopped by its library, reported as such, and returns what it held.
    started = time.time()
    slow = submit_call(m, "busy", 60, cores=4, memory=3000, wall_time=3)
    r = collect(m, [slow], seconds=40)[slow.id]
    check(r.result == "max wall time", f"a call over its 3 s wall time returns as max wall time ({r.result})")
    check(time.time() - started < 30, f"it returned after {time.time() - started:.1f} s, before its 60 s end")
    outputs, _ = run_calls(m, [(1, 900)] * 4)
    check(peak([(1, o[0], o[1]) for o in outputs]) == 4, "after it, four 900 MB calls run at once")

    # A call larger than every worker waits instead of failing.
    wide = submit_call(m, "span", SLEEP, cores=5)
    check(m.wait(5) is None, "a 5-core call of a pool library on a 4-core worker waits")
    m.cancel_by_task_id(wide.id)
    r = collect(m, [wide])[wide.id]
    check(r.result == "cancelled", "it can be cancelled")

    print("PASS", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
