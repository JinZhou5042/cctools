#!/usr/bin/env python3

# URLs are fetched with curl on the manager (headers, for the cache name) and on the worker (the file). This checks
# that a server that never answers does not hold the declaration of a URL, that a URL with a $ in it is fetched as
# written, and that an HTTP error status fails the transfer instead of storing the error page as the file.

import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker")
DECLARE_BOUND = 40
FAILURES = []


def fail(message):
    print(message, flush=True)
    FAILURES.append(message)


def declare_only(url):
    # The manager fetches the headers of a URL cached at the worker to name it in the cache.
    manager = vine.Manager(port=0)
    manager.declare_url(url, cache="worker")


def check_silent_server():
    # The kernel completes connections to a listening socket that nobody accepts, and the request is never answered.
    silent = socket.socket()
    silent.bind(("127.0.0.1", 0))
    silent.listen(16)
    url = f"http://127.0.0.1:{silent.getsockname()[1]}/never"
    start = time.monotonic()
    child = subprocess.Popen([sys.executable, __file__, "--declare", url], start_new_session=True)
    try:
        child.wait(DECLARE_BOUND)
    except subprocess.TimeoutExpired:
        os.killpg(child.pid, signal.SIGKILL)
        child.wait()
        return fail(f"FAIL: declaring a URL whose server never answers took more than {DECLARE_BOUND} s")
    finally:
        silent.close()
    if child.returncode != 0:
        return fail(f"FAIL: declaring a URL whose server never answers exited with {child.returncode}")
    print(f"PASS: declaring a URL whose server never answers took {time.monotonic() - start:.1f} s")


def run_task(manager, url):
    task = vine.Task("cat input")
    task.add_input(manager.declare_url(url), "input")
    manager.submit(task)
    end = time.monotonic() + 20
    while time.monotonic() < end:
        if manager.wait(1):
            return task
    manager.cancel_by_task_id(task.id)
    return None


def main():
    check_silent_server()

    root = tempfile.mkdtemp(prefix="vine-url-curl-")
    with open(os.path.join(root, "a$b"), "w") as f:
        f.write("dollar\n")

    # The server runs in its own process, since manager.wait() holds the interpreter while it waits.
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    server = subprocess.Popen([sys.executable, "-m", "http.server", "--bind", "127.0.0.1", "--directory", root, str(port)],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    end = time.monotonic() + 30
    while True:
        try:
            socket.create_connection(("127.0.0.1", port)).close()
            break
        except OSError:
            if time.monotonic() > end:
                sys.exit("FAIL: the HTTP server did not start")
            time.sleep(0.1)
    base = f"http://127.0.0.1:{port}"

    manager = vine.Manager(port=0)
    env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
    worker = subprocess.Popen([WORKER, "--cores=1", "--timeout=60", "--workdir", os.path.join(root, "worker"), "localhost", str(manager.port)],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env=env)
    try:
        task = run_task(manager, base + "/a$b")
        if not task or not task.successful() or task.output != "dollar\n":
            fail(f"FAIL: a URL with a $ was not fetched as written: {task.output[:40] if task else 'no result'!r}")
        else:
            print("PASS: a URL with a $ was fetched as written")

        task = run_task(manager, base + "/missing")
        if task and task.successful():
            fail(f"FAIL: a URL that returned 404 was stored as a file: {task.output[:40]!r}")
        else:
            print("PASS: a URL that returned 404 did not become an input file")
    finally:
        os.killpg(worker.pid, signal.SIGKILL)
        worker.wait()
        os.killpg(server.pid, signal.SIGKILL)
        server.wait()
        shutil.rmtree(root, ignore_errors=True)
    if FAILURES:
        sys.exit(1)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--declare":
        declare_only(sys.argv[2])
    else:
        main()
