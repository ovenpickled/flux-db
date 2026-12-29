#!/usr/bin/env python3
"""One command to see Raft work:  python3 tools/raft_demo.py

Starts 3 nodes, writes, kills the leader, shows that nothing acknowledged was lost,
then brings the old leader back. Exits non-zero if any of that fails."""
import shutil
import sys
import tempfile
import time

from raft_cluster import Cluster, build, call


def show(cluster, title):
    print("\n== %s" % title)
    for i in cluster.nodes:
        print("   node %d: %s" % (i, cluster.role(i)))


def check(ok, message):
    print("   %s %s" % ("ok  " if ok else "FAIL", message))
    if not ok:
        sys.exit(1)


def main():
    print("building the server...")
    build()
    data = tempfile.mkdtemp(prefix="fluxdemo.")
    try:
        with Cluster(data) as c:
            leader = c.wait_leader()
            show(c, "3 nodes started, node %d was elected" % leader)

            for n in range(100):
                check_value = call(c.port(leader), "set", "key%d" % n, "value%d" % n)
                if check_value is not None:
                    check(False, "write %d failed: %r" % (n, check_value))
            check(True, "100 writes acknowledged by the leader")

            follower = next(i for i in c.nodes if i != leader)
            reply = call(c.port(follower), "set", "x", "1")
            check(isinstance(reply, tuple) and reply[1] == 5,
                  "node %d refuses writes: %s" % (follower, reply[2]))

            old = leader
            start = time.time()
            c.nodes[old].kill9()
            leader = c.wait_leader()
            show(c, "kill -9 on node %d; node %d took over in %.1fs" % (old, leader, time.time() - start))
            lost = [n for n in range(100)
                    if call(c.port(leader), "get", "key%d" % n) != b"value%d" % n]
            check(not lost, "all 100 acknowledged writes are still there")
            check(call(c.port(leader), "set", "after", "failover") is None, "new writes work")

            c.nodes[old].start()
            deadline = time.time() + 10
            while time.time() < deadline and c.role(old) != "follower":
                time.sleep(0.1)
            show(c, "node %d restarted" % old)
            check(c.role(old) == "follower", "it rejoined as a follower")
            print("\ndemo passed")
    finally:
        shutil.rmtree(data, ignore_errors=True)


if __name__ == "__main__":
    main()
