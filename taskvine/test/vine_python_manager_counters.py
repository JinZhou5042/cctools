#! /usr/bin/env python

# The manager keeps counters instead of passes over its tables: the number of standard tasks behind empty(), the
# transfers from each URL, and the last category. This checks that each counter follows the events it counts: tasks in
# several categories with temporary outputs read by other tasks, and tasks that fetch the same URL.

import os
import sys
import ndcctools.taskvine as vine

port_file = sys.argv[1]
url = "file://" + os.path.abspath(sys.argv[0])

m = vine.Manager(port=0)
with open(port_file, "w") as f:
    f.write(str(m.port))

assert m.empty()

producers = []
for i in range(40):
    t = vine.Task(f"echo {i} > out")
    t.set_category(f"category-{i % 3}")
    temp = m.declare_temp()
    t.add_output(temp, "out")
    producers.append((i, temp))
    m.submit(t)

readers = {}
for i, temp in producers:
    t = vine.Task("cat in")
    t.set_category(f"category-{i % 3}")
    t.add_input(temp, "in")
    readers[m.submit(t)] = str(i)

source = m.declare_url(url, cache="workflow")
for i in range(10):
    t = vine.Task("wc -c < script")
    t.add_input(source, "script")
    m.submit(t)

assert not m.empty()

done = 0
while not m.empty():
    t = m.wait(5)
    if not t:
        continue
    done += 1
    assert t.successful(), (t.id, t.result, t.std_output)
    if t.id in readers:
        assert t.std_output.strip() == readers[t.id], (t.id, t.std_output)

assert done == 40 + 40 + 10, done
assert m.empty()
print("all tasks returned and the manager is empty")
