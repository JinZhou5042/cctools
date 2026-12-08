#!/usr/bin/env python3

# A worker started in a workspace that an earlier worker left behind must not
# show the earlier task's files to a new task with the same task id.

import sys

import ndcctools.taskvine as vine


def main(port_file):
    m = vine.Manager(port=[9260, 9279])
    with open(port_file, "w") as f:
        f.write(str(m.port))

    t = vine.Task("ls -A")
    m.submit(t)

    for _ in range(12):
        if m.empty():
            break
        m.wait(5)

    if not t.completed():
        print(f"the task did not complete: result {t.result}")
        return 1
    if "stale-file" in t.output:
        print(f"task {t.id} found a file of an earlier worker in its sandbox:\n{t.output}")
        return 1
    print("the sandbox held no stale file")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
