#! /usr/bin/env python3

# Test of task cancellation in Python.
# Submit 10 tasks that sleep for 10 seconds.
# After 3 seconds, cancel all of them.
# Wait for task return and verify that status was cancelled.
# Then cancel a function call that sleeps in a library in fork mode,
# check that its process is gone, and that a new call runs.

import os
import sys
import time
import ndcctools.taskvine as vine


def sleep_and_record(path):
    import os
    import time
    with open(path + ".tmp", "w") as f:
        f.write(str(os.getpid()))
    os.rename(path + ".tmp", path)
    time.sleep(60)
    return 0


def quick(x):
    return x + 1


def process_exists(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    # A process that exited but was not yet reaped by its parent is gone too.
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().split(")")[-1].split()[0] != "Z"
    except FileNotFoundError:
        return False


def check_cancel_function_call(q):
    pid_path = os.path.abspath("vine_python_cancel.pid")
    if os.path.exists(pid_path):
        os.unlink(pid_path)

    library = q.create_library_from_functions("cancel-library", sleep_and_record, quick, add_env=False, exec_mode="fork")
    library.set_function_slots(1)
    q.install_library(library)

    call = vine.FunctionCall("cancel-library", "sleep_and_record", pid_path)
    q.submit(call)

    print("Waiting for the function call to start...")
    start = time.time()
    while not os.path.exists(pid_path) and time.time() - start < 60:
        q.wait(1)
    if not os.path.exists(pid_path):
        print("Failure: the function call did not start")
        return False
    with open(pid_path) as f:
        pid = int(f.read())

    print("Cancelling function call {} running in process {}...".format(call.id, pid))
    q.cancel_by_task_id(call.id)
    t = q.wait(10)
    if not t or t.id != call.id or t.result != "cancelled":
        print("Failure: the function call was not returned as cancelled")
        return False

    start = time.time()
    while process_exists(pid) and time.time() - start < 10:
        time.sleep(0.1)
    if process_exists(pid):
        print("Failure: process {} of the cancelled function call is still running".format(pid))
        return False
    print("Process {} of the cancelled function call is gone".format(pid))

    call = vine.FunctionCall("cancel-library", "quick", 1)
    q.submit(call)
    t = q.wait(30)
    if not t or t.id != call.id or not t.successful() or t.output != 2:
        print("Failure: a new function call did not run")
        return False
    print("A new function call ran after the cancelled one")

    os.unlink(pid_path)
    return True


ntasks = 10
ntasks_cancelled = 0

port_file = None
try:
    port_file = sys.argv[1]
except IndexError:
    sys.stderr.write("Usage: {} PORTFILE\n".format(sys.argv[0]))
    raise

q = vine.Manager(port=0)

with open(port_file, "w") as f:
    print("Writing port {port} to file {file}".format(port=q.port, file=port_file))
    f.write(str(q.port))

print("Submitting {} tasks...".format(ntasks))
    
for i in range(0,ntasks):
    t = vine.Task("sleep 10")
    t.set_cores(1)
    q.submit(t)

print("Waiting for tasks to start...".format(ntasks))

t = q.wait(3)

print("Cancelling all tasks...")
q.cancel_all()

print("Collecting cancelled tasks...")
while not q.empty():
    t = q.wait(10)
    if t:
        print("Task {} completed with status {}".format(t.id,t.result))
        if t.result=="cancelled":
                ntasks_cancelled+=1

                
if ntasks_cancelled==ntasks:
    print("Success: {} of {} tasks cancelled\n".format(ntasks_cancelled,ntasks))
else:
    print("Failure: {} of {} tasks cancelled\n".format(ntasks_cancelled,ntasks))
    sys.exit(1)

if not check_cancel_function_call(q):
    sys.exit(1)

sys.exit(0)
    

              
