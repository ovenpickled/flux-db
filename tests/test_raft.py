#!/usr/bin/env python3
"""Integration tests for Raft mode, on real server processes. Run from the repo
root: python3 tests/test_raft.py

Also holds regression tests for two server bugs found while adding it."""
import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import traceback
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from flux_client import Server, Flux, free_port, encode_request, read_wal  # noqa: E402

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


def is_err(v, code=None):
    return isinstance(v, tuple) and v[0] == "err" and (code is None or v[1] == code)


def wait_for(pred, what, timeout=15):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            v = pred()
            if v:
                return v
        except (OSError, ConnectionError) as e:
            last = e
        time.sleep(0.05)
    raise AssertionError("timed out waiting for %s (%s)" % (what, last))


class Cluster:
    def __init__(self, n=3, extra=()):
        self.dir = tempfile.mkdtemp(prefix="fluxraft.")
        ports = {i: free_port() for i in range(1, n + 1)}
        peers = ",".join("%d=127.0.0.1:%d" % (i, p) for i, p in ports.items())
        self.nodes = {}
        for i in ports:
            d = os.path.join(self.dir, str(i))
            os.mkdir(d)
            port = free_port()
            self.nodes[i] = Server(d, port=port, extra_args=[
                "--metrics-port", "0", "--raft-id", str(i), "--raft-peers", peers,
                "--advertise", "127.0.0.1:%d" % port, "--raft-tick-ms", "30", *extra])

    def __enter__(self):
        for s in self.nodes.values():
            s.start()
        return self

    def __exit__(self, kind, *exc):
        for i, s in self.nodes.items():
            if kind:
                print("---- node %d ----\n%s" % (i, s.log()[-2000:]))
            s.stop()
        shutil.rmtree(self.dir, ignore_errors=True)

    def running(self):
        return [i for i, s in self.nodes.items() if s.proc.poll() is None]

    def call(self, i, *args):
        c = self.nodes[i].client()
        try:
            return c.call(*args)
        finally:
            c.close()

    def leader(self):
        """The one node that says it leads and can serve a linearizable read."""
        def find():
            for i in self.running():
                if self.call(i, "role")[0] == b"leader" and not is_err(self.call(i, "get", "_probe")):
                    return i
        return wait_for(find, "a leader")

    def make_leader(self, want):
        """Kill leaders until `want` wins an election."""
        for _ in range(30):
            lead = self.leader()
            if lead == want:
                return
            self.nodes[lead].kill9()
            self.leader()
            self.nodes[lead].start()
        raise AssertionError("node %d never became leader" % want)

    def converge(self):
        def same():
            logs = [read_wal(self.nodes[i].wal_path) for i in self.running()]
            return all(l == logs[0] for l in logs)
        wait_for(same, "identical logs")


@test
def replicates_and_redirects():
    with Cluster() as c:
        lead = c.leader()
        assert c.call(lead, "set", "k", "v") is None
        assert c.call(lead, "get", "k") == b"v"
        other = next(i for i in c.nodes if i != lead)
        for cmd in (("set", "k", "x"), ("get", "k")):
            r = c.call(other, *cmd)
            assert is_err(r, 5) and r[2].endswith("127.0.0.1:%d" % c.nodes[lead].port), r
        assert is_err(c.call(lead, "replicaof", "no", "one"), 4)
        c.converge()


@test
def pipelined_replies_stay_in_order():
    with Cluster() as c:
        cl = c.nodes[c.leader()].client()
        cmds, want = [], []
        for i in range(300):
            cmds += [("append", "s", "x"), ("append", "s", "y"), ("get", "s"), ("zadd", "s", 1, "m"),
                     ("set", "n%d" % i, i), ("nonsense",)]
            want += [2 * i + 1, 2 * i + 2, b"xy" * (i + 1), 3, None, 1]
        got = cl.pipeline(cmds)
        got = [r[1] if is_err(r) else r for r in got]
        assert got == want, [p for p in zip(cmds, got, want) if p[1] != p[2]][:3]


@test
def failover_keeps_every_acknowledged_write():
    with Cluster() as c:
        old = c.leader()
        for i in range(200):
            assert c.call(old, "set", "k%d" % i, i) is None
        c.nodes[old].kill9()
        new = c.leader()
        assert new != old
        for i in range(200):
            assert c.call(new, "get", "k%d" % i) == str(i).encode()
        assert c.call(new, "set", "after", "1") is None
        c.nodes[old].start()
        c.converge()


@test
def minority_cannot_commit_or_serve_reads():
    with Cluster() as c:
        lead = c.leader()
        assert c.call(lead, "set", "k", "committed") is None
        others = [i for i in c.nodes if i != lead]
        for i in others:
            c.nodes[i].kill9()
        r = c.call(lead, "set", "k", "never")
        assert is_err(r, 7) or is_err(r, 5) or is_err(r, 6), r
        r = c.call(lead, "get", "k")
        assert is_err(r), "a leader without a majority answered a read: %r" % (r,)
        # the uncommitted entry may survive or be overwritten; kill its only holder
        c.nodes[lead].kill9()
        for i in others:
            c.nodes[i].start()
        new = c.leader()
        assert c.call(new, "get", "k") == b"committed"
        assert c.call(new, "set", "k", "next") is None
        c.nodes[lead].start()
        c.converge()                      # the stale suffix gets truncated
        assert not any(b"never" in r[3] for r in read_wal(c.nodes[lead].wal_path))


@test
def full_restart_recovers():
    with Cluster() as c:
        lead = c.leader()
        for i in range(50):
            c.call(lead, "zadd", "z", i, "m%d" % i)
        for i in c.nodes:
            c.nodes[i].kill9()
        for i in c.nodes:
            c.nodes[i].start()
        lead = c.leader()
        assert c.call(lead, "zscore", "z", "m49") == 49.0


@test
def expiry_goes_through_the_log():
    with Cluster() as c:
        lead = c.leader()
        c.call(lead, "set", "gone", "1")
        c.call(lead, "set", "kept", "1")
        assert c.call(lead, "pexpire", "gone", 300) == 1
        assert c.call(lead, "pexpire", "kept", 300) == 1
        assert c.call(lead, "pexpire", "kept", 60000) == 1
        assert 0 < c.call(lead, "pttl", "gone") <= 300
        wait_for(lambda: c.call(lead, "get", "gone") is None, "expiry")
        assert c.call(lead, "get", "kept") == b"1"
        c.converge()
        assert any(r[3][:2] == [b"!expire", b"gone"] for r in read_wal(c.nodes[lead].wal_path))
        assert is_err(c.call(lead, "!expire", "kept", "0"), 1)


@test
def metrics_show_exactly_one_leader():
    with Cluster() as c:
        ports = {}
        for i, s in c.nodes.items():
            s.stop()
            ports[i] = free_port()
            s.extra_args[1] = str(ports[i])
            s.start()
        c.leader()

        def one_leader():
            values = []
            for p in ports.values():
                body = urllib.request.urlopen("http://127.0.0.1:%d/metrics" % p, timeout=5).read().decode()
                assert "fluxdb_raft_term " in body
                values.append(int(body.split("\nfluxdb_repl_is_leader ")[1].split()[0]))
            return sum(values) == 1
        wait_for(one_leader, "one leader in the metrics")


SMALL = ("--raft-snapshot-entries", "100")


def fill(c, lead, prefix, n):
    cl = c.nodes[lead].client()
    for i in range(0, n, 50):
        got = cl.pipeline([("set", "%s%d" % (prefix, j % 40), "v%d" % j) for j in range(i, i + 50)])
        assert got == [None] * 50, got[:3]
    cl.close()


def expect_data(c, i):
    cl = c.nodes[i].client()
    try:
        assert cl.call("get", "bin") == b"a\x00b\r\n"
        assert cl.call("zscore", "z", "two") == 2.5
        assert cl.call("get", "a39") == b"v2999"
        assert 0 < cl.call("pttl", "bin") <= 600000
    finally:
        cl.close()


def seed_data(c, lead):
    assert c.call(lead, "set", "bin", b"a\x00b\r\n") is None
    c.call(lead, "pexpire", "bin", 600000)
    c.call(lead, "zadd", "z", 2.5, "two")
    fill(c, lead, "a", 3000)


@test
def log_stays_bounded():
    with Cluster(extra=SMALL) as c:
        lead = c.leader()
        sizes = []
        for _ in range(3):
            fill(c, lead, "a", 3000)
            time.sleep(0.3)
            sizes.append(max(os.path.getsize(s.wal_path) for s in c.nodes.values()))
        # 9000 writes are ~400 KiB; only about 100-150 entries should remain
        assert max(sizes) < 20000, sizes
        for s in c.nodes.values():
            assert os.path.exists(os.path.join(s.data_dir, "raft.snap"))


@test
def lagging_follower_catches_up_by_snapshot():
    with Cluster(extra=SMALL) as c:
        lead = c.leader()
        behind = next(i for i in c.nodes if i != lead)
        c.nodes[behind].kill9()
        seed_data(c, lead)
        c.nodes[behind].start()
        wait_for(lambda: "installed snapshot" in c.nodes[behind].log(), "snapshot install")
        c.make_leader(behind)          # now it has to answer from what it received
        expect_data(c, behind)


@test
def restart_recovers_from_snapshot():
    with Cluster(extra=SMALL) as c:
        seed_data(c, c.leader())
        for s in c.nodes.values():
            s.kill9()
        for s in c.nodes.values():
            s.start()
        lead = c.leader()
        expect_data(c, lead)
        assert c.call(lead, "set", "more", "1") is None


@test
def large_snapshot_is_sent_in_chunks():
    with Cluster(extra=SMALL) as c:
        lead = c.leader()
        behind = next(i for i in c.nodes if i != lead)
        c.nodes[behind].kill9()
        for i in range(24):
            assert c.call(lead, "set", "big%d" % i, bytes([65 + i]) * (1 << 20)) is None
        fill(c, lead, "a", 300)
        c.nodes[behind].start()
        wait_for(lambda: "installed snapshot" in c.nodes[behind].log(), "snapshot install", 30)
        c.make_leader(behind)
        assert c.call(behind, "get", "big23") == bytes([65 + 23]) * (1 << 20)


@test
def damaged_snapshot_is_refused():
    with Cluster(1, extra=SMALL) as c:
        fill(c, c.leader(), "a", 500)
        s = c.nodes[1]
        s.stop()
        path = os.path.join(s.data_dir, "raft.snap")
        with open(path, "r+b") as f:
            f.seek(40)
            byte = f.read(1)
            f.seek(40)
            f.write(bytes([byte[0] ^ 1]))
        try:
            s.start()
            raise AssertionError("started from a damaged snapshot")
        except RuntimeError:
            pass


@test
def raft_data_is_not_opened_in_standalone_mode():
    with Cluster(1) as c:
        c.call(c.leader(), "set", "k", "v")
        c.nodes[1].stop()
        s = Server(c.nodes[1].data_dir, extra_args=["--metrics-port", "0"])
        try:
            s.start()
            raise AssertionError("standalone server opened a Raft data directory")
        except RuntimeError:
            pass


@test
def empty_string_is_not_a_number():
    d = tempfile.mkdtemp()
    s = Server(d, extra_args=["--metrics-port", "0"]).start()
    try:
        c = s.client()
        c.call("set", "k", "v")
        assert is_err(c.call("pexpire", "k", ""), 4)
        assert is_err(c.call("zadd", "z", "", "m"), 4)
        assert c.call("get", "k") == b"v"
    finally:
        s.stop()
        shutil.rmtree(d, ignore_errors=True)


@test
def slow_follower_does_not_crash_the_leader():
    d = tempfile.mkdtemp()
    s = Server(d, extra_args=["--metrics-port", "0"], fsync="no").start()
    f = socket.socket()
    f.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
    f.connect(("127.0.0.1", s.port))
    f.sendall(encode_request("replicate", 1, "fake", 0))
    stop = threading.Event()

    def acks():
        while not stop.is_set():
            try:
                f.sendall(encode_request("ack", 1))
            except OSError:
                return

    def writes():
        c = s.client()
        while not stop.is_set():
            try:
                c.pipeline([("set", "k", "x" * 2000)] * 2000)
            except OSError:
                return

    threads = [threading.Thread(target=t, daemon=True) for t in (acks, writes)]
    try:
        for t in threads:
            t.start()
        f.settimeout(0.005)
        end = time.time() + 15
        while time.time() < end and s.proc.poll() is None:
            time.sleep(0.3)          # let the socket fill up
            try:
                while f.recv(1 << 20):
                    pass
            except OSError:
                pass
        assert s.proc.poll() is None, "leader died:\n" + s.log()[-500:]
    finally:
        stop.set()
        for t in threads:
            t.join(timeout=5)
        s.stop()
        f.close()
        shutil.rmtree(d, ignore_errors=True)


def main():
    failed = 0
    for t in TESTS:
        if len(sys.argv) > 1 and sys.argv[1] not in t.__name__:
            continue
        try:
            t()
            print("ok   " + t.__name__)
        except Exception:
            failed += 1
            print("FAIL " + t.__name__)
            traceback.print_exc()
    if not failed:
        print("\nall raft tests passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
