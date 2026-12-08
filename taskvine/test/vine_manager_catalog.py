#!/usr/bin/env python3

# A named manager reports to a catalog server, and a manager whose catalog server never answers neither waits for
# it in vine_wait() nor for longer than the short timeout when it is deleted. A worker that comes from a factory makes
# the manager query the catalog for its factory, which a silent server never answers.

import os
import socket
import subprocess
import sys
import time

import ndcctools.taskvine as vine

directory = os.path.abspath(sys.argv[1])
os.makedirs(directory, exist_ok=True)
os.chdir(directory)

source = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..")
catalog_server = os.path.join(source, "deltadb", "src", "catalog_server")
catalog_query = os.path.join(source, "dttools", "src", "catalog_query")
worker_path = os.path.join(source, "taskvine", "src", "worker", "vine_worker")

# Workers do not take the port range that the Python manager may set in this process.
env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
children = []


def start(args, **kwargs):
    p = subprocess.Popen(args, env=env, start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, **kwargs)
    children.append(p)
    return p


def start_worker(port):
    return start([worker_path, "localhost", str(port), "--from-factory", "vine-catalog-test-factory", "--timeout", "60", "--single-shot"])


def check(condition, message):
    if not condition:
        print("FAIL:", message)
        for p in children:
            p.kill()
        sys.exit(1)
    print("ok:", message)


name = f"vine-catalog-test-{os.getpid()}"

# Ports come from TCP_LOW_PORT and TCP_HIGH_PORT when they are set, and are chosen by the system otherwise.
low, high = int(os.environ.get("TCP_LOW_PORT", 0)), int(os.environ.get("TCP_HIGH_PORT", 0))
manager_port = [low, high] if low and high else 0


def bind_port(sock):
    for port in list(range(high, low - 1, -1)) + [0]:
        try:
            sock.bind(("127.0.0.1", port))
            return sock.getsockname()[1]
        except OSError:
            continue


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        return bind_port(sock)


def wait_for_worker(m):
    deadline = time.time() + 30
    while time.time() < deadline and m.stats.workers_connected < 1:
        m.wait(1)
    check(m.stats.workers_connected == 1, "a worker from a factory connected")

# A catalog server that answers.
start([catalog_server, "--port", str(free_port()), "--port-file", "catalog.port", "-o", "catalog.log"])
for i in range(100):
    if os.path.exists("catalog.port") and open("catalog.port").read().strip():
        break
    time.sleep(0.1)
catalog = f"localhost:{open('catalog.port').read().strip()}"

m = vine.Manager(port=manager_port, name=name, run_info_template="answering")
m.set_catalog_servers(catalog)
m.tune("update-interval", 1)
start_worker(m.port)
wait_for_worker(m)

seen = False
deadline = time.time() + 30
while time.time() < deadline and not seen:
    m.wait(1)
    out = subprocess.run([catalog_query, "--catalog", catalog, "--where", f'project=="{name}"'], env=env, capture_output=True, text=True).stdout
    seen = name in out
check(seen, "the catalog lists the manager")
m._free()

# A catalog server that accepts connections and never answers.
silent = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
bind_port(silent)
silent.listen(16)
silent_catalog = f"localhost:{silent.getsockname()[1]}"

m = vine.Manager(port=manager_port, name=name + "-silent", run_info_template="silent")
m.set_catalog_servers(silent_catalog)
m.tune("update-interval", 1)
start_worker(m.port)
wait_for_worker(m)

longest = 0
end = time.time() + 12
while time.time() < end:
    start_wait = time.time()
    m.wait(0)
    longest = max(longest, time.time() - start_wait)
    time.sleep(0.05)
check(longest < 2, f"vine_wait() never waits for a silent catalog server (longest step {longest:.2f} s)")

start_delete = time.time()
m._free()
took = time.time() - start_delete
check(took < 5 + 2, f"deleting the manager waits at most the short timeout for the catalog ({took:.2f} s)")

silent.close()
for p in children:
    p.kill()
    p.wait()
print("PASS")
