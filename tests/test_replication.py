#!/usr/bin/env python3
"""Integration tests for asynchronous leader-follower replication.
Each test spawns real servers, kills them with SIGKILL, restarts them and
compares on-disk logs. Run from the repo root: python3 tests/test_replication.py"""
import os
import shutil
import subprocess
import sys
import tempfile
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from flux_client import Server, Flux, free_port, read_wal, wal_cmds  # noqa: E402
from test_metrics import http_get, Parsed  # noqa: E402

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


class Cluster:
    def __enter__(self):
        self.root = tempfile.mkdtemp(prefix="fluxrepl.")
        self.servers = []
        self.n = 0
        return self

    def node(self, name=None, replicaof=None, fsync=None, metrics=True, port=None, data_dir=None):
        self.n += 1
        d = data_dir or os.path.join(self.root, "n%d" % self.n)
        os.makedirs(d, exist_ok=True)
        mport = free_port() if metrics else 0
        args = ["--metrics-port", str(mport), "--node-id", name or "n%d" % self.n]
        s = Server(d, port=port, fsync=fsync, extra_args=args)
        s.metrics_port = mport
        if replicaof:
            s.extra_args += ["--replicaof", "127.0.0.1:%d" % replicaof.port]
        self.servers.append(s)
        return s

    def __exit__(self, *exc):
        for s in self.servers:
            s.stop()
        shutil.rmtree(self.root, ignore_errors=True)


def role(s):
    c = Flux(s.port)
    try:
        r = c.call("role")
    finally:
        c.close()
    return {"role": r[0].decode(), "leader": r[1].decode(), "last": r[2], "n": r[3], "err": r[4].decode()}


def call(s, *args):
    c = Flux(s.port)
    try:
        return c.call(*args)
    finally:
        c.close()


def wait_for(cond, timeout=10, what="condition"):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = cond()
            if last:
                return last
        except (OSError, ConnectionError):
            pass
        time.sleep(0.05)
    raise AssertionError("timed out waiting for %s (last=%r)" % (what, last))


def synced(leader, follower):
    return lambda: role(follower)["last"] == role(leader)["last"] and role(follower)["n"] == 1


def same_log(a, b):
    return open(a.wal_path, "rb").read() == open(b.wal_path, "rb").read()


def metrics(s):
    st, body, _ = http_get(s.metrics_port)
    assert st == 200
    return Parsed(body)


@test
def follower_catches_up_and_logs_are_byte_identical():
    with Cluster() as cl:
        L = cl.node("leader").start()
        c = L.client()
        c.pipeline([("set", "k%d" % i, "v%d" % i) for i in range(1000)])
        c.call("pexpire", "k1", "60000"); c.call("zadd", "z", "1.5", "m"); c.call("append", "k2", "XYZ")
        c.call("set", "bin", b"a\x00b\n\"c"); c.call("del", "k3")
        F = cl.node("f1", replicaof=L).start()          # starts empty, LEADER already has data
        wait_for(synced(L, F), what="follower to converge")
        fc = F.client()
        assert fc.call("get", "k999") == b"v999" and fc.call("get", "k2") == b"v2XYZ"
        assert fc.call("get", "bin") == b"a\x00b\n\"c" and fc.call("get", "k3") is None
        assert fc.call("zscore", "z", "m") == 1.5
        assert 0 < fc.call("pttl", "k1") <= 60000      # absolute deadline carried across
        time.sleep(0.3)
        assert same_log(L, F), "follower log differs from leader log"
        assert role(L)["n"] == 1 and role(F)["role"] == "follower"


@test
def live_replication_and_followers_reject_writes():
    with Cluster() as cl:
        L = cl.node("leader").start()
        F = cl.node("f1", replicaof=L).start()
        wait_for(synced(L, F), what="link")
        lc, fc = L.client(), F.client()
        for i in range(50):
            lc.call("set", "live%d" % i, "x")
        wait_for(lambda: fc.call("get", "live49") == b"x", what="live write on follower")
        # every write command is refused, naming the leader
        for cmd in (("set", "a", "b"), ("del", "a"), ("pexpire", "a", "5"), ("pexpireat", "a", "5"),
                    ("zadd", "z", "1", "m"), ("zrem", "z", "m"), ("append", "a", "b")):
            r = fc.call(*cmd)
            assert r[0] == "err" and r[1] == 5 and ("127.0.0.1:%d" % L.port) in r[2], (cmd, r)
        # reads are fine
        assert fc.call("get", "live0") == b"x" and len(fc.call("keys")) == 50
        assert fc.call("pttl", "live0") == -1
        # a rejected write must not have changed anything or reached the log
        assert fc.call("get", "a") is None
        assert [c_[0] for c_ in wal_cmds(F.wal_path)] == ["set"] * 50


@test
def follower_restart_resumes_without_duplicates():
    with Cluster() as cl:
        L = cl.node("leader").start()
        F = cl.node("f1", replicaof=L).start()
        lc = L.client()
        lc.pipeline([("set", "a%d" % i, "v") for i in range(100)])
        wait_for(synced(L, F), what="initial sync")
        F.kill9()
        lc.pipeline([("set", "b%d" % i, "v") for i in range(200)])      # missed while down
        F.start()
        wait_for(synced(L, F), what="resync after restart")
        assert len(F.client().call("keys")) == 300
        time.sleep(0.3)
        assert same_log(L, F)
        assert [r[0] for r in read_wal(F.wal_path)] == list(range(1, 301))   # dense, no duplicates


@test
def follower_reconnects_after_leader_restart():
    with Cluster() as cl:
        L = cl.node("leader").start()
        F = cl.node("f1", replicaof=L).start()
        L.client().call("set", "before", "1")
        wait_for(synced(L, F), what="initial sync")
        L.restart_after_crash()                                     # same port, same data dir
        wait_for(lambda: role(F)["n"] == 1, timeout=10, what="link to come back")
        lc = L.client()
        lc.call("set", "after", "2")
        wait_for(lambda: F.client().call("get", "after") == b"2", what="post-restart write")
        assert F.client().call("get", "before") == b"1"
        assert metrics(F).get("fluxdb_repl_link_resets_total") >= 1
        time.sleep(0.3)
        assert same_log(L, F)


@test
def expiry_is_driven_by_the_leader_only():
    with Cluster() as cl:
        L = cl.node("leader").start()
        F = cl.node("f1", replicaof=L).start()
        lc, fc = L.client(), F.client()
        # normal case: leader expires the key, the `del` reaches the follower
        lc.call("set", "short", "v"); lc.call("pexpire", "short", "300")
        wait_for(lambda: fc.call("get", "short") == b"v" or fc.call("get", "short") is None, what="replicate")
        wait_for(lambda: fc.call("get", "short") is None, timeout=5, what="replicated expiry")
        time.sleep(0.3)
        assert [c_[0] for c_ in wal_cmds(F.wal_path)] == ["set", "pexpireat", "del"]
        assert same_log(L, F)
        # leader gone: the follower must NOT expire keys by itself ...
        lc.call("set", "k", "v"); lc.call("pexpire", "k", "1000")
        wait_for(synced(L, F), what="sync before kill")
        L.kill9()
        time.sleep(1.8)                                             # deadline long past
        assert fc.call("get", "k") == b"v", "follower expired a key without the leader"
        n_before = len(read_wal(F.wal_path))
        # ... until it is promoted, then it takes over expiry (and logs the del)
        assert fc.call("replicaof", "no", "one") == b"OK"
        wait_for(lambda: fc.call("get", "k") is None, timeout=3, what="expiry after promotion")
        time.sleep(0.2)
        recs = wal_cmds(F.wal_path)
        assert len(recs) == n_before + 1 and recs[-1] == ("del", "k")


@test
def promotion_and_demotion():
    with Cluster() as cl:
        A = cl.node("a").start()
        B = cl.node("b", replicaof=A).start()
        A.client().pipeline([("set", "k%d" % i, "v") for i in range(20)])
        wait_for(synced(A, B), what="sync")
        bc = B.client()
        assert bc.call("set", "x", "1")[0] == "err"
        assert bc.call("replicaof", "no", "one") == b"OK"
        assert role(B)["role"] == "leader"
        assert bc.call("set", "x", "1") is None and bc.call("get", "x") == b"1"
        # the old leader can be demoted into a follower of the new one (it is a prefix)
        A.stop()
        A2 = cl.node("a2", replicaof=B, data_dir=A.data_dir).start()
        wait_for(synced(B, A2), what="old leader to follow new leader")
        assert A2.client().call("get", "x") == b"1"
        # bad arguments
        assert bc.call("replicaof", "host", "notaport")[0] == "err"
        assert bc.call("replicaof", "host", "70000")[0] == "err"
        assert bc.call("replicaof", "", "5")[0] == "err"
        assert bc.call("role", "extra")[0] == "err"


@test
def divergent_logs_are_detected_not_papered_over():
    """The classic async-replication failure: the old leader accepted a write that
    never reached the follower; the follower was promoted and accepted a different
    one at the same log index. Silently 'catching up' would corrupt data."""
    with Cluster() as cl:
        A = cl.node("a").start()
        B = cl.node("b", replicaof=A).start()
        ac = A.client()
        for i in range(3):
            ac.call("set", "k%d" % i, "v")
        wait_for(synced(A, B), what="sync")
        B.kill9()                                    # B misses the next write ...
        ac.call("set", "a4", "only-on-A")            # ... which exists only on A (index 4)
        A.kill9()
        B2 = cl.node("b2", data_dir=B.data_dir).start()          # B comes back as leader
        assert B2.client().call("set", "b4", "only-on-B") is None  # a DIFFERENT index-4 record
        A2 = cl.node("a2", replicaof=B2, data_dir=A.data_dir).start()
        wait_for(lambda: "diverged at index 4" in role(A2)["err"], what="divergence report")
        assert role(A2)["n"] == 0 and role(B2)["n"] == 0            # no link, nothing streamed
        a2c = A2.client()
        assert a2c.call("get", "a4") == b"only-on-A" and a2c.call("get", "b4") is None
        assert len(read_wal(A2.wal_path)) == 4                      # untouched
        # a follower that is simply AHEAD of its leader is refused too
        assert a2c.call("replicaof", "no", "one") == b"OK"
        a2c.call("set", "a5", "x"); a2c.call("set", "a6", "x")
        assert a2c.call("replicaof", "127.0.0.1", str(B2.port)) == b"OK"
        wait_for(lambda: "ahead of this leader" in role(A2)["err"], what="ahead report")
        # and replicating a divergent leader onto a longer follower is refused as well
        assert metrics(A2).get("fluxdb_repl_link_up") == 0


@test
def a_follower_cannot_be_replicated_from():
    with Cluster() as cl:
        L = cl.node("leader").start()
        F = cl.node("f1", replicaof=L).start()
        wait_for(synced(L, F), what="sync")
        F2 = cl.node("f2", replicaof=F).start()
        wait_for(lambda: "follower and cannot serve replication" in role(F2)["err"], what="chain rejection")
        assert role(F)["n"] == 1                                    # F's own link is unaffected


@test
def idle_link_survives_via_heartbeats():
    with Cluster() as cl:
        L = cl.node("leader").start()
        F = cl.node("f1", replicaof=L).start()
        wait_for(synced(L, F), what="sync")
        time.sleep(7.5)                                             # longer than the 5s idle timeout
        assert role(F)["n"] == 1
        assert metrics(F).get("fluxdb_repl_link_resets_total") == 0
        L.client().call("set", "late", "write")
        wait_for(lambda: F.client().call("get", "late") == b"write", what="write after idle period")


@test
def replication_metrics():
    with Cluster() as cl:
        L = cl.node("leader").start()
        F = cl.node("follower-1", replicaof=L).start()
        lc = L.client()
        lc.pipeline([("set", "k%d" % i, "v") for i in range(500)])
        wait_for(synced(L, F), what="sync")
        time.sleep(1.3)                                             # one heartbeat + ack round trip
        lm, fm = metrics(L), metrics(F)
        assert lm.get("fluxdb_repl_is_leader") == 1 and fm.get("fluxdb_repl_is_leader") == 0
        assert lm.get("fluxdb_repl_followers_connected") == 1
        assert lm.get("fluxdb_repl_follower_ack_index", follower="follower-1") == 500
        assert lm.get("fluxdb_repl_follower_lag_records", follower="follower-1") == 0
        assert lm.get("fluxdb_repl_bytes_sent_total") > 0
        assert fm.get("fluxdb_repl_link_up") == 1 and fm.get("fluxdb_repl_applied_index") == 500
        assert fm.get("fluxdb_repl_leader_last_index") == 500 and fm.get("fluxdb_repl_lag_records") == 0
        assert fm.get("fluxdb_repl_records_applied_total") == 500
        assert fm.get("fluxdb_repl_apply_errors_total") == 0
        # lag becomes visible when the follower is gone
        F.kill9()
        lc.pipeline([("set", "n%d" % i, "v") for i in range(30)])
        wait_for(lambda: metrics(L).get("fluxdb_repl_followers_connected") == 0, timeout=8, what="detach")


@test
def large_backlog_streams_in_batches():
    with Cluster() as cl:
        L = cl.node("leader", fsync="no").start()
        c = L.client()
        val = "x" * 200
        for i in range(0, 30000, 1000):
            c.pipeline([("set", "key%06d" % j, val) for j in range(i, i + 1000)])
        assert os.path.getsize(L.wal_path) > 6_000_000
        F = cl.node("f1", replicaof=L, fsync="no").start()
        wait_for(synced(L, F), timeout=30, what="large catch-up")
        time.sleep(0.3)
        assert same_log(L, F)
        assert len(F.client().call("keys")) == 30000
        # the leader stayed responsive and still replicates live writes
        c.call("set", "after", "backlog")
        wait_for(lambda: F.client().call("get", "after") == b"backlog", what="live write after backlog")


@test
def bad_replicaof_flag_is_rejected_at_startup():
    with Cluster() as cl:
        d = os.path.join(cl.root, "bad")
        for bad in ("nohostport", ":1234", "host:0", "host:notaport"):
            r = subprocess.run(["./server", "--data-dir", d, "--metrics-port", "0", "--replicaof", bad],
                               stderr=subprocess.DEVNULL, timeout=5)
            assert r.returncode == 2, (bad, r.returncode)


def main():
    only = sys.argv[1:]
    failed = 0
    for fn in TESTS:
        if only and fn.__name__ not in only:
            continue
        t0 = time.time()
        try:
            fn()
            print("ok    %-62s %.1fs" % (fn.__name__, time.time() - t0))
        except Exception:
            failed += 1
            print("FAIL  %s" % fn.__name__)
            traceback.print_exc()
    print("\n%d test(s) failed" % failed if failed else "\nall replication tests passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
