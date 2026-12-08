#! /usr/bin/env python

"""Check the timeout framework (a response time X, T = 2X, see "Timeouts" in vine_manager_probe.c) on local workers,
and that every timeout is as before without a response time.

- stopped: a worker whose session is stopped while it runs a task is removed within 1.5 T plus the once-a-second check,
  whether the worker declares X (--response-timeout, checked on its probe link) or the manager sets response-timeout
  (checked by keepalives on the control link). Without either, the worker stays connected (keepalives of 120 s and
  900 s).
- manager: a worker with X whose manager stops in the middle of a line disconnects within T; without X it waits.
- ssl: with response-timeout, a client that connects to an SSL manager and sends nothing or half a ClientHello holds
  no vine_wait() beyond the handshake deadline T plus one step.
- probe: a worker with X opens its probe link over TLS with a password, and its checks are answered there. Without X
  on the worker no probe link is opened, also when the manager sets response-timeout.
- manager-stopped: a manager in a process of its own is stopped: a worker that knows the manager's X_M
  (manager-response-timeout) leaves within 1.5 T_M plus a round; without X_M an idle worker stays.

Managers and fake managers listen on fixed ports from VINE_TIMEOUT_PORT (default 9200) upward.

Usage: vine_python_timeout_framework.py [case ...] (default: every case).
"""

import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.environ.get("VINE_WORKER", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker"))
X = 2
T = 2 * X
XM = 2
TM = 2 * XM

NEXT_PORT = [int(os.environ.get("VINE_TIMEOUT_PORT", "9200"))]


def fixed_port():
    NEXT_PORT[0] += 1
    return NEXT_PORT[0] - 1


def worker_environment():
    """Workers take their transfer port anywhere, whatever range the manager was given."""
    return {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}


def start_worker(port, workspace, extra=(), log=None):
    args = [WORKER, "--single-shot", "--timeout=120", "--cores=1", "--memory=2000", "--disk=20000", "--workdir", workspace]
    if log:
        args += ["-d", "all", "-o", log]
    args += [*extra, "localhost", str(port)]
    return subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env=worker_environment())


def signal_worker(worker, number):
    try:
        os.killpg(worker.pid, number)
    except ProcessLookupError:
        pass


def stop_worker(worker):
    signal_worker(worker, signal.SIGCONT)
    signal_worker(worker, signal.SIGKILL)
    worker.wait()


def wait_for(m, condition, seconds, message=None):
    deadline = time.time() + seconds
    while not condition():
        if time.time() >= deadline:
            assert message is None, message
            return False
        m.wait(1)
    return True


def read_log(path):
    try:
        with open(path, errors="replace") as stream:
            return stream.read()
    except FileNotFoundError:
        return ""


def stamp(line):
    match = re.match(r"(\d+)/(\d+)/(\d+) (\d+):(\d+):(\d+\.\d+)", line)
    if not match:
        return None
    year, month, day, hour, minute, second = match.groups()
    return time.mktime((int(year), int(month), int(day), int(hour), int(minute), 0, 0, 0, -1)) + float(second)


def first_time(text, pattern):
    for line in text.splitlines():
        if re.search(pattern, line):
            return stamp(line)
    return None


def run_task(m):
    m.submit(vine.Task("echo hello"))
    done = None
    deadline = time.time() + 60
    while not done and time.time() < deadline:
        done = m.wait(1)
    assert done and done.successful(), "the task did not complete"


class Run:
    """A manager on a fixed port in a temporary directory, and the workers started for it."""

    def __init__(self, name, tune=None, ssl=None):
        self.directory = tempfile.mkdtemp(prefix=f"vine-timeout-{name}-")
        self.m = vine.Manager(port=fixed_port(), run_info_path=self.directory, ssl=ssl)
        for key, value in (tune or {}).items():
            self.m.tune(key, value)
        self.workers = []

    def worker(self, extra=(), debug=False):
        index = len(self.workers)
        log = os.path.join(self.directory, f"worker-{index}.log") if debug else None
        self.workers.append(start_worker(self.m.port, os.path.join(self.directory, f"worker-{index}"), extra, log))
        return self.workers[-1]

    def worker_log(self, index):
        return read_log(os.path.join(self.directory, f"worker-{index}.log"))

    def log(self):
        return read_log(os.path.join(self.m.logging_directory, "debug"))

    def close(self):
        for worker in self.workers:
            stop_worker(worker)
        del self.m
        shutil.rmtree(self.directory, ignore_errors=True)


def run_stopped(mode):
    """mode is worker (the worker declares X), manager (response-timeout), or off."""
    run = Run(f"stopped-{mode}", {"response-timeout": X} if mode == "manager" else {})
    try:
        m = run.m
        worker = run.worker(extra=[f"--response-timeout={X}"] if mode == "worker" else [])
        wait_for(m, lambda: m.stats.workers_connected >= 1, 60, "the worker did not connect")
        m.submit(vine.Task("sleep 120"))
        wait_for(m, lambda: m.stats.tasks_running >= 1, 60, "the task did not start")
        time.sleep(1)
        signal_worker(worker, signal.SIGSTOP)
        stopped = time.time()
        if mode == "off":
            removed = wait_for(m, lambda: m.stats.workers_connected == 0, 20)
            assert not removed, "a stopped worker was removed within 20 s without a response time"
            print("stopped PASS (off): the stopped worker stays connected for 20 s", flush=True)
            return
        wait_for(m, lambda: m.stats.workers_connected == 0, 60, "the stopped worker was not removed")
        seconds = first_time(run.log(), "Removing worker") - stopped
        bound = 1.5 * T + 2
        assert seconds <= bound, f"the stopped worker was removed after {seconds:.1f} s, more than {bound} s"
        reason = "hasn't answered a check on its probe link" if mode == "worker" else "hasn't responded to keepalive check"
        assert reason in run.log(), f"not removed by its checks ({reason})"
        print(f"stopped PASS ({mode}): removed {seconds:.1f} s after it stopped (T = {T} s, bound {bound} s)", flush=True)
    finally:
        run.close()


def fake_manager_session(mode):
    """Accept a worker on a socket, read its greeting, send the start of a line, and stop. Return when the worker left
    the manager by its log, in seconds, or None if it waits for 20 s. Its socket closes only later, because the
    transfer server that the worker forked holds it until it stops."""
    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", fixed_port()))
    listener.listen(1)
    workspace = tempfile.mkdtemp(prefix=f"vine-timeout-manager-{mode}-")
    log = os.path.join(workspace, "worker.log")
    worker = start_worker(listener.getsockname()[1], os.path.join(workspace, "w"), [f"--response-timeout={X}"] if mode == "on" else [], log)
    try:
        listener.settimeout(60)
        connection, _ = listener.accept()
        connection.settimeout(1)
        received = b""
        deadline = time.time() + 30
        while b"info worker-end-time" not in received and time.time() < deadline:
            try:
                received += connection.recv(65536)
            except socket.timeout:
                pass
        assert b"taskvine" in received, "the worker did not introduce itself"
        if mode == "on":
            assert b"info response-timeout %d" % X in received, "the worker did not declare its response time"
        connection.sendall(b"che")
        sent = time.time()
        while time.time() < sent + 20:
            left = first_time(read_log(log), "disconnecting from manager")
            if left is not None:
                return left - sent
            time.sleep(0.2)
        return None
    finally:
        stop_worker(worker)
        listener.close()
        shutil.rmtree(workspace, ignore_errors=True)


def run_manager(mode):
    closed = fake_manager_session(mode)
    if mode == "on":
        assert closed is not None and closed <= T + 2, f"the worker did not disconnect within T + 2 s ({closed})"
        print(f"manager PASS (on): the worker left a manager stopped in a line after {closed:.1f} s", flush=True)
    else:
        assert closed is None, "the worker disconnected without a response time"
        print("manager PASS (off): the worker still waits for the rest of the line after 20 s", flush=True)


def make_certificate(directory):
    key, cert = os.path.join(directory, "key.pem"), os.path.join(directory, "cert.pem")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-keyout", key, "-out", cert, "-sha256", "-days", "1", "-nodes", "-subj",
                    "/CN=localhost"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return key, cert


def run_ssl_handshake(mode):
    """With the framework on, clients that connect to an SSL manager and send nothing, or half a ClientHello, hold no
    vine_wait() longer than the handshake deadline T plus one step, and a real SSL worker connects afterwards."""
    directory = tempfile.mkdtemp(prefix=f"vine-timeout-ssl-{mode}-")
    short = 5
    run = Run(f"ssl-{mode}", {"short-timeout": short, **({"response-timeout": X} if mode == "on" else {})}, ssl=make_certificate(directory))
    bound = (T if mode == "on" else short) + 2.5
    try:
        m = run.m
        hello = bytes.fromhex("16030100c8010000c40303") + os.urandom(16)
        for payload in (b"", hello):
            client = socket.create_connection(("127.0.0.1", m.port))
            if payload:
                client.sendall(payload)
            longest = 0
            end = time.time() + bound + 3
            while time.time() < end:
                start = time.time()
                m.wait(1)
                longest = max(longest, time.time() - start)
            client.close()
            what = "half a ClientHello" if payload else "nothing"
            assert longest <= bound, f"a client that sent {what} held vine_wait() {longest:.1f} s, more than {bound} s"
            print(f"ssl PASS ({mode}): a client that sent {what} held vine_wait() at most {longest:.1f} s (bound {bound} s)", flush=True)
        run.worker(extra=["--ssl"])
        run_task(m)
        print(f"ssl PASS ({mode}): an SSL worker ran a task afterwards", flush=True)
    finally:
        run.close()
        shutil.rmtree(directory, ignore_errors=True)


def run_probe_secure():
    """The probe link is set up as the control link is: over TLS with a password, a worker with X opens it, and its
    checks are answered there."""
    directory = tempfile.mkdtemp(prefix="vine-timeout-probe-secure-")
    password = os.path.join(directory, "password")
    with open(password, "w") as stream:
        stream.write("probe-secret\n")
    run = Run("probe-secure", ssl=make_certificate(directory))
    try:
        m = run.m
        m.set_password_file(password)
        run.worker(extra=["--ssl", f"--password={password}", f"--response-timeout={X}"])
        wait_for(m, lambda: "opened its probe link" in run.log(), 60, "the SSL worker with a password opened no probe link")
        run_task(m)
        wait_for(m, lambda: re.search(r"rx probe from .*: alive", run.log()), 2 * T, "no check was answered on the probe link")
        wait_for(m, lambda: m.stats.workers_connected == 1, 10, "the worker is not counted once")
        print("probe PASS (ssl and password): the probe link was opened and its checks answered", flush=True)
    finally:
        run.close()
        shutil.rmtree(directory, ignore_errors=True)


def run_probe_off(mode):
    """off: no X anywhere. manager: only the manager sets response-timeout, so the worker opens no probe link and its
    checks stay on the control link."""
    run = Run(f"probe-{mode}", {"response-timeout": X} if mode == "manager" else {})
    try:
        m = run.m
        run.worker(debug=True)
        wait_for(m, lambda: m.stats.workers_connected >= 1, 60, "the worker did not connect")
        run_task(m)
        end = time.time() + (T + 1 if mode == "manager" else 1)
        while time.time() < end:
            m.wait(1)
        pattern = re.compile(r"probe link|rx probe|tx probe|: probe ")
        assert not pattern.search(run.log()), "the manager log mentions a probe link"
        assert not pattern.search(run.worker_log(0)), "the worker log mentions a probe link"
        if mode == "manager":
            assert "Sent keepalive check" in run.log(), "no check on the control link"
        print(f"probe PASS ({mode}): no probe link", flush=True)
    finally:
        run.close()


def serve_manager(port, xm, ready, directory):
    """The harness of run_manager_stopped(): a manager in a process of its own, which the test stops."""
    m = vine.Manager(port=port, run_info_path=directory)
    if xm > 0:
        m.tune("manager-response-timeout", xm)
    open(ready, "w").close()
    while True:
        m.wait(1)


def run_manager_stopped(mode):
    """A manager in a process of its own is stopped (SIGSTOP) while a worker with X is connected. With X_M the worker
    leaves within 1.5 T_M plus a round. Without X_M an idle worker never judges the manager and stays for 20 s."""
    directory = tempfile.mkdtemp(prefix=f"vine-timeout-manager-stopped-{mode}-")
    port = fixed_port()
    ready = os.path.join(directory, "ready")
    harness = subprocess.Popen([sys.executable, os.path.abspath(__file__), "--manager", str(port), str(XM if mode == "probe" else 0), ready, directory],
                               start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    log = os.path.join(directory, "worker.log")
    worker = None
    try:
        deadline = time.time() + 60
        while not os.path.exists(ready):
            assert time.time() < deadline and harness.poll() is None, "the manager did not start"
            time.sleep(0.1)
        worker = start_worker(port, os.path.join(directory, "w"), [f"--response-timeout={X}"], log)
        deadline = time.time() + 60
        pattern = f"rx probe: response-timeout {XM} " if mode == "probe" else "rx probe: check"
        while pattern not in read_log(log):
            assert time.time() < deadline and worker.poll() is None, "the worker did not open its probe link"
            time.sleep(0.2)
        time.sleep(1)
        os.killpg(harness.pid, signal.SIGSTOP)
        stopped = time.time()
        if mode == "off":
            time.sleep(20)
            assert worker.poll() is None and "disconnecting" not in read_log(log), "the worker left without X_M"
            print("manager-stopped PASS (off): without X_M an idle worker stays with a stopped manager for 20 s", flush=True)
            return
        deadline = stopped + 30
        while worker.poll() is None and time.time() < deadline:
            time.sleep(0.2)
        left = first_time(read_log(log), "answered no check on the probe link")
        assert left is not None, "the worker did not leave the stopped manager by its probe link"
        seconds = left - stopped
        bound = 1.5 * TM + 2
        assert seconds <= bound, f"the worker left {seconds:.1f} s after the manager stopped, more than {bound} s"
        print(f"manager-stopped PASS (probe): the worker left {seconds:.1f} s after the manager stopped (T_M = {TM} s, bound {bound} s)", flush=True)
    finally:
        if worker:
            stop_worker(worker)
        os.killpg(harness.pid, signal.SIGCONT)
        os.killpg(harness.pid, signal.SIGKILL)
        harness.wait()
        shutil.rmtree(directory, ignore_errors=True)


CASES = {
    "stopped": lambda: [run_stopped("worker"), run_stopped("manager"), run_stopped("off")],
    "manager": lambda: [run_manager("on"), run_manager("off")],
    "ssl": lambda: run_ssl_handshake("on"),
    "probe": lambda: [run_probe_secure(), run_probe_off("off"), run_probe_off("manager")],
    "manager-stopped": lambda: [run_manager_stopped("probe"), run_manager_stopped("off")],
}

if __name__ == "__main__":
    if sys.argv[1:2] == ["--manager"]:
        serve_manager(int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], sys.argv[5])
    for name in sys.argv[1:] or list(CASES):
        CASES[name]()
    print("ALL PASSED", flush=True)
