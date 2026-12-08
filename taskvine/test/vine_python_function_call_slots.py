#!/usr/bin/env python3

# A function call that requests k cores occupies k slots of its library instance. One worker with 4 cores runs a
# library of 4 slots: 2-core calls run two at once, 4-core calls one at a time, a 5-core call fails at once because no
# instance can have 5 slots, and a 5-core call of a library sized by the worker waits for a larger worker.

import ndcctools.taskvine as vine
import argparse
import sys

SLEEP = 2.0


def span(seconds):
    import time
    start = time.time()
    time.sleep(seconds)
    return (start, time.time())


def check(condition, message):
    if not condition:
        print(f"FAIL: {message}")
        sys.exit(1)
    print(f"ok: {message}")


def run_calls(m, library, cores_list):
    """Submit one call per entry of cores_list, wait for all, and return their (slots, start, end)."""
    pending = {}
    for cores in cores_list:
        t = vine.FunctionCall(library, "span", SLEEP)
        t.set_cores(cores)
        m.submit(t)
        pending[t.id] = cores
    spans = []
    while pending:
        t = m.wait(60)
        check(t is not None, "a call returned within 60 s")
        check(t.successful(), f"call {t.id} succeeded ({t.result})")
        start, end = t.output
        spans.append((pending.pop(t.id), start, end))
    return spans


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


def main():
    parser = argparse.ArgumentParser("Test for function calls that occupy several library slots.")
    parser.add_argument("port_file", help="File to write the port the manager is using.")
    args = parser.parse_args()

    m = vine.Manager(port=0)
    m.tune("large-task-check-interval", 1000000)
    with open(args.port_file, "w") as f:
        f.write(str(m.port))

    fixed = m.create_library_from_functions("fixed-slots", span, add_env=False, exec_mode="fork")
    fixed.set_cores(4)
    fixed.set_function_slots(4)
    m.install_library(fixed)

    spans = run_calls(m, "fixed-slots", [2] * 4)
    check(peak([(1, s, e) for _, s, e in spans]) == 2, "2-core calls run 2 at once")

    spans = run_calls(m, "fixed-slots", [4] * 2)
    check(peak([(1, s, e) for _, s, e in spans]) == 1, "4-core calls run 1 at once")

    spans = run_calls(m, "fixed-slots", [4, 1, 2, 1, 2, 1, 1])
    check(peak(spans) <= 4, f"mixed calls never occupy more than 4 slots (peak {peak(spans)})")

    t = vine.FunctionCall("fixed-slots", "span", SLEEP)
    t.set_cores(5)
    m.submit(t)
    r = m.wait(30)
    check(r is not None and r.id == t.id, "a 5-core call for a library of 4 fixed slots returns")
    check(r.result == "missing library", f"its result is VINE_RESULT_MISSING_LIBRARY ({r.result})")
    m.remove_library("fixed-slots")

    # A library without a slot or core request has one slot per core of the worker, here 4.
    sized = m.create_library_from_functions("worker-slots", span, add_env=False, exec_mode="fork")
    m.install_library(sized)
    t = vine.FunctionCall("worker-slots", "span", SLEEP)
    t.set_cores(5)
    m.submit(t)
    r = m.wait(8)
    check(r is None, "a 5-core call for a library sized by a 4-core worker waits")
    m.cancel_by_task_id(t.id)
    r = m.wait(30)
    check(r is not None and r.id == t.id and r.result == "cancelled", "it can be cancelled")

    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
