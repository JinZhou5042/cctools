#!/usr/bin/env python3

# Function calls of a library in fork mode: each runs in its own process, mostly a spare forked before it arrived,
# modules that calls import are imported once by the library, and a call that ends its process with status 0
# without returning fails instead of looking successful.

import ndcctools.taskvine as vine
import argparse
import sys
import time


def call_info(x):
    import os
    import sys
    learned = "fractions" in sys.modules
    import fractions
    return {"x": int(fractions.Fraction(x, 1)), "pid": os.getpid(), "learned": learned}


def exit_zero(x):
    import os
    os._exit(0)


def main():
    parser = argparse.ArgumentParser("Test for library spare processes.")
    parser.add_argument("port_file", help="File to write the port the queue is using.")
    args = parser.parse_args()

    q = vine.Manager(port=0)
    with open(args.port_file, "w") as f:
        f.write(str(q.port))

    libtask = q.create_library_from_functions("spare_library", call_info, exit_zero, add_env=False, exec_mode="fork")
    libtask.set_cores(2)
    libtask.set_function_slots(2)
    q.install_library(libtask)

    calls = 100
    start = time.time()
    results = []
    # one call at a time, so each next call can find a spare.
    for i in range(calls):
        t = vine.FunctionCall("spare_library", "call_info", i)
        q.submit(t)
        while not q.empty():
            t = q.wait(5)
            if t:
                if not t.successful():
                    print(f"call {i} failed: {t.result} {t.output}")
                    sys.exit(1)
                results.append(t.output)
    elapsed = time.time() - start
    print(f"{calls} sequential calls took {elapsed:.3f} s")

    if sorted(r["x"] for r in results) != list(range(calls)):
        print("wrong results")
        sys.exit(1)
    if len(set(r["pid"] for r in results)) != calls:
        print("calls shared a process")
        sys.exit(1)
    if not results[-1]["learned"]:
        print("the library did not import the module that calls imported")
        sys.exit(1)

    t = vine.FunctionCall("spare_library", "exit_zero", 0)
    q.submit(t)
    while not q.empty():
        t = q.wait(5)
        if t:
            if t.successful():
                print("a call that exited with status 0 without returning succeeded")
                sys.exit(1)
    print("passed")


if __name__ == "__main__":
    main()
