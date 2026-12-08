#!/usr/bin/env python3

# vine_factory queries its manager directly over TLS. A manager that accepts the connection and never answers the
# handshake must not hold the factory: the handshake fails at the query's deadline (30 s), and a SIGTERM sent during
# the query ends the factory instead of being ignored until the manager answers.

import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

FACTORY = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "batch_job", "src", "vine_factory")
BOUND = 60


def main():
    scratch = tempfile.mkdtemp(prefix="vine-factory-ssl-deadline-")
    silent = socket.socket()
    silent.bind(("127.0.0.1", 0))
    silent.listen(16)
    port = silent.getsockname()[1]

    factory = subprocess.Popen([FACTORY, "-T", "local", "--ssl", "--scratch-dir", os.path.join(scratch, "factory"), "localhost", str(port)],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    try:
        # Accept the factory's connection and hold it without answering.
        silent.settimeout(30)
        connection, _ = silent.accept()
        time.sleep(1)
        start = time.monotonic()
        factory.send_signal(signal.SIGTERM)
        try:
            factory.wait(BOUND)
        except subprocess.TimeoutExpired:
            sys.exit(f"FAIL: the factory did not exit within {BOUND} s of SIGTERM while its manager does not answer")
        print(f"PASS: the factory exited {time.monotonic() - start:.1f} s after SIGTERM")
        connection.close()
    finally:
        if factory.poll() is None:
            os.killpg(factory.pid, signal.SIGKILL)
            factory.wait()
        silent.close()
        shutil.rmtree(scratch, ignore_errors=True)


if __name__ == "__main__":
    main()
