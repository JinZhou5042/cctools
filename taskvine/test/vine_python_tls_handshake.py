#! /usr/bin/env python

"""A client that connects to an SSL manager and sends nothing, or half a ClientHello, holds no vine_wait() beyond the
handshake deadline (short-timeout) plus one step, and an SSL worker runs a task afterwards."""

import os
import shutil
import signal
import socket
import subprocess
import tempfile
import time

import ndcctools.taskvine as vine

WORKER = os.environ.get("VINE_WORKER", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "worker", "vine_worker"))
SHORT = 3


def main():
    directory = tempfile.mkdtemp(prefix="vine-tls-handshake-")
    try:
        # ssl=True makes a temporary key and certificate in the run info directory. Leaving the with block deletes
        # the manager, which writes its last logs there, before the directory is removed.
        with vine.Manager(port=0, run_info_path=directory, ssl=True) as m:
            check(m, directory)
    finally:
        shutil.rmtree(directory, ignore_errors=True)


def check(m, directory):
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


if __name__ == "__main__":
    main()
    print("ALL PASSED", flush=True)
