#!/usr/bin/env python3

# A worker whose transfer port is taken must stay connected and run tasks.
# The test takes a port and starts the worker with --transfer-port set to it.

import socket
import sys

import ndcctools.taskvine as vine


def take_port(low, high):
    for port in range(low, high + 1):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            s.bind(("0.0.0.0", port))
            s.listen(1)
            return s, port
        except OSError:
            s.close()
    raise RuntimeError("no free port to take")


def main(port_file, blocked_file):
    blocker, blocked = take_port(9220, 9239)

    m = vine.Manager(port=[9200, 9219])
    with open(blocked_file, "w") as f:
        f.write(str(blocked))
    with open(port_file, "w") as f:
        f.write(str(m.port))

    t = vine.Task("echo hello")
    m.submit(t)

    for _ in range(12):
        if m.empty():
            break
        m.wait(5)

    blocker.close()
    if not t.completed() or t.output.strip() != "hello":
        print(f"the task did not complete: state {t.state}, result {t.result}")
        return 1
    print("the task completed on a worker without a transfer port")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1], sys.argv[2]))
