#! /usr/bin/env python

"""A client that connects to an SSL manager and sends nothing, or half a ClientHello, holds no vine_wait() beyond the
handshake deadline (short-timeout) plus one step, and an SSL worker runs a task afterwards.

Usage: vine_python_tls_handshake.py [port] (default 9200, from VINE_TLS_PORT)."""

import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.environ.get("VINE_WORKER", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker"))
SHORT = 3


def main(port):
    directory = tempfile.mkdtemp(prefix="vine-tls-handshake-")
    key, cert = os.path.join(directory, "key.pem"), os.path.join(directory, "cert.pem")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-keyout", key, "-out", cert, "-sha256", "-days", "1", "-nodes", "-subj",
                    "/CN=localhost"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    m = vine.Manager(port=port, run_info_path=directory, ssl=(key, cert))
    m.tune("short-timeout", SHORT)
    bound = SHORT + 2.5
    worker = None
    try:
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
            print(f"PASS: a client that sent {what} held vine_wait() at most {longest:.1f} s (bound {bound} s)", flush=True)
        env = {k: v for k, v in os.environ.items() if k not in ("TCP_LOW_PORT", "TCP_HIGH_PORT")}
        worker = subprocess.Popen([WORKER, "--single-shot", "--timeout=60", "--cores=1", "--memory=1000", "--disk=1000", "--workdir",
                                   os.path.join(directory, "w"), "--ssl", "localhost", str(m.port)],
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True, env=env)
        m.submit(vine.Task("echo hello"))
        done = None
        deadline = time.time() + 60
        while not done and time.time() < deadline:
            done = m.wait(1)
        assert done and done.successful(), "an SSL worker did not run a task after the stalled clients"
        print("PASS: an SSL worker ran a task afterwards", flush=True)
    finally:
        if worker:
            os.killpg(worker.pid, signal.SIGKILL)
            worker.wait()
        shutil.rmtree(directory, ignore_errors=True)


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else int(os.environ.get("VINE_TLS_PORT", "9200")))
    print("ALL PASSED", flush=True)
