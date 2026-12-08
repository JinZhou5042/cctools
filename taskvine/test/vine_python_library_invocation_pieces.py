#!/usr/bin/env python

# The worker may write a function invocation to the library in several pieces. The library must read the whole
# invocation announced by its length, not only the first piece.

import os
import sys
import tempfile
import threading
import time

import cloudpickle
from ndcctools.poncho import library_network_code as library


def double(event):
    return {"Result": event["x"] * 2, "Success": True, "Reason": None}


def write_in_pieces(fd, message):
    # the length and the first half arrive at once, and the rest after the library started reading.
    half = len(message) // 2
    os.write(fd, f"{len(message)}\n".encode() + message[:half])
    time.sleep(0.5)
    os.write(fd, message[half:])
    os.close(fd)


def main():
    sandbox = tempfile.mkdtemp()
    with open(os.path.join(sandbox, "infile"), "wb") as f:
        cloudpickle.dump({"x": 21}, f)

    library.exec_method = "direct"
    library.double = double

    message = f"7 double {sandbox} stdout".encode()
    r, w = os.pipe()
    writer = threading.Thread(target=write_in_pieces, args=(w, message))
    writer.start()
    # The library reads the invocation with read_message() and starts the call from its text.
    pid, function_id = library.start_function(library.read_message(r))
    writer.join()
    os.close(r)

    with open(os.path.join(sandbox, "outfile"), "rb") as f:
        result = cloudpickle.load(f)
    for name in os.listdir(sandbox):
        os.unlink(os.path.join(sandbox, name))
    os.rmdir(sandbox)

    if function_id != 7 or result["Result"] != 42:
        print(f"wrong call: function id {function_id}, result {result}")
        sys.exit(1)
    print("invocation read in pieces")


if __name__ == "__main__":
    main()
