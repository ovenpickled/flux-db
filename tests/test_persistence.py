#!/usr/bin/env python3
"""End-to-end durability tests. Each test spawns its own server(s) on a free
port with a private data dir, kills them with SIGKILL, and restarts them.

Run from the repo root:  python3 tests/test_persistence.py
"""
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from flux_client import Flux, Server, wal_cmds, read_wal, free_port  # noqa: E402

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


class Env:
    def __enter__(self):
        self.dir = tempfile.mkdtemp(prefix="fluxtest.")
        self.servers = []
        return self

    def server(self, **kw):
        s = Server(self.dir, **kw)
        self.servers.append(s)
        return s

    def __exit__(self, *exc):
        for s in self.servers:
            try:
                s.stop()
            except Exception:
                pass
        shutil.rmtree(self.dir, ignore_errors=True)


@test
def binary_safe_values_survive_crash():
    """The old text AOF corrupted values containing quotes/newlines/NULs."""
    values = {
        "plain": b"v",
        "has space": b"two words",
        'quote"inside': b'say "hi" and leave',
        "newline": b"line1\nline2\r\nline3",
        "nul": b"a\x00b\x00",
        "empty": b"",
        "unicode": "h\u00e9llo \u2713".encode(),
        "big": os.urandom(1 << 20),          # 1 MiB of random bytes
    }
    with Env() as e:
        s = e.server().start()
        c = s.client()
        for k, v in values.items():
            assert c.call("set", k, v) is None
        s.restart_after_crash()
        c = s.client()
        for k, v in values.items():
            assert c.call("get", k) == v, "value for %r changed across crash" % k


@test
def append_and_zset_survive_crash():
    with Env() as e:
        s = e.server().start()
        c = s.client()
        assert c.call("append", "log", "ab") == 2          # creates the key
        assert c.call("append", "log", "cde") == 5
        assert c.call("zadd", "z", "1.5", "m1") == 1
        assert c.call("zadd", "z", "2.5", "m2") == 1
        assert c.call("zadd", "z", "9", "m1") == 0         # update, not add
        assert c.call("zrem", "z", "m2") == 1
        assert c.call("set", "gone", "x") is None
        assert c.call("del", "gone") == 1
        s.restart_after_crash()
        c = s.client()
        assert c.call("get", "log") == b"abcde"
        assert c.call("zscore", "z", "m1") == 9.0
        assert c.call("zscore", "z", "m2") is None
        assert c.call("get", "gone") is None


@test
def append_type_errors():
    with Env() as e:
        s = e.server().start()
        c = s.client()
        c.call("zadd", "z", "1", "m")
        r = c.call("append", "z", "x")
        assert r[0] == "err" and r[1] == 3, r              # ERR_BAD_TYP
        assert c.call("append", "s", "") == 0              # empty append creates ""
        assert c.call("get", "s") == b""


@test
def errors_and_noops_are_not_logged():
    with Env() as e:
        s = e.server().start()
        c = s.client()
        assert c.call("set", "a", "1") is None
        c.call("zadd", "z", "1", "m")
        before = wal_cmds(s.wal_path)
        assert before == [("set", "a", "1"), ("zadd", "z", "1", "m")]

        assert c.call("del", "nope") == 0                  # no-op
        assert c.call("zrem", "nope", "m") == 0            # no-op
        assert c.call("zrem", "z", "nope") == 0            # no-op
        assert c.call("pexpire", "nope", "1000") == 0      # no-op
        assert c.call("set", "z", "x")[0] == "err"         # wrong type
        assert c.call("append", "z", "x")[0] == "err"      # wrong type
        assert c.call("zadd", "a", "1", "m")[0] == "err"   # wrong type
        assert c.call("pexpire", "a", "abc")[0] == "err"   # bad argument
        assert c.call("zadd", "z", "notanumber", "m")[0] == "err"
        assert c.call("frobnicate")[0] == "err"            # unknown command
        # reads never log
        c.call("get", "a"); c.call("keys"); c.call("pttl", "a"); c.call("zscore", "z", "m")

        assert wal_cmds(s.wal_path) == before, "failed/no-op/read commands leaked into the log"


@test
def pexpire_is_logged_as_absolute_time():
    with Env() as e:
        s = e.server().start()
        c = s.client()
        c.call("set", "k", "v")
        t0 = int(time.time() * 1000)
        assert c.call("pexpire", "k", "60000") == 1
        cmds = wal_cmds(s.wal_path)
        assert cmds[0] == ("set", "k", "v")
        name, key, at = cmds[1]
        assert name == "pexpireat" and key == "k", cmds[1]
        assert t0 + 59000 <= int(at) <= t0 + 61000, "not an absolute wall-clock deadline: %s" % at
        # pexpireat from a client works too, and a negative value clears the TTL
        assert c.call("pexpireat", "k", str(t0 + 120000)) == 1
        assert 100000 < c.call("pttl", "k") <= 120000
        assert c.call("pexpire", "k", "-1") == 1
        assert c.call("pttl", "k") == -1


@test
def ttl_deadline_does_not_restart_on_recovery():
    """Before M0, replay re-ran PEXPIRE with a fresh monotonic clock, so a 60s
    TTL became a new 60s TTL after every restart."""
    with Env() as e:
        s = e.server().start()
        c = s.client()
        c.call("set", "long", "v")
        c.call("pexpire", "long", "60000")
        time.sleep(1.2)
        s.restart_after_crash()
        c = s.client()
        left = c.call("pttl", "long")
        assert 0 < left <= 59000, "TTL restarted from scratch after recovery: %d ms left" % left


@test
def key_that_expired_while_down_is_not_resurrected():
    with Env() as e:
        s = e.server().start()
        c = s.client()
        c.call("set", "short", "v")
        c.call("pexpire", "short", "1000")
        assert c.call("get", "short") == b"v"
        s.kill9()
        time.sleep(1.4)                     # deadline passes while the server is down
        s.start()
        time.sleep(0.2)                     # let the first timer pass reap it
        c = s.client()
        assert c.call("get", "short") is None
        assert c.call("pttl", "short") == -2


@test
def expiry_is_written_to_the_log():
    """Before M0, expiry deleted the key without logging, so replay brought it back."""
    with Env() as e:
        s = e.server().start()
        c = s.client()
        c.call("set", "e", "v")
        c.call("pexpire", "e", "200")
        time.sleep(0.8)
        assert c.call("get", "e") is None
        names = [c_[0] for c_ in wal_cmds(s.wal_path)]
        assert names == ["set", "pexpireat", "del"], names
        s.restart_after_crash()
        assert s.client().call("get", "e") is None


@test
def torn_tail_is_dropped_and_log_stays_usable():
    with Env() as e:
        s = e.server().start()
        c = s.client()
        for i in range(3):
            c.call("set", "k%d" % i, "v%d" % i)
        s.kill9()
        good = os.path.getsize(s.wal_path)
        # simulate a crash mid-append: header promises 1000 bytes, only 10 arrive
        with open(s.wal_path, "ab") as f:
            f.write(struct.pack("<II", 1000, 0xDEADBEEF) + b"0123456789")
        s.start()
        assert os.path.getsize(s.wal_path) == good, "torn tail was not truncated"
        assert "dropping torn tail" in s.log()
        c = s.client()
        assert [c.call("get", "k%d" % i) for i in range(3)] == [b"v0", b"v1", b"v2"]
        c.call("set", "after", "recovery")
        s.restart_after_crash()
        c = s.client()
        assert c.call("get", "after") == b"recovery"
        assert c.call("get", "k2") == b"v2"
        assert len(read_wal(s.wal_path)) == 4           # parses cleanly end to end


@test
def corruption_in_the_middle_refuses_to_start():
    with Env() as e:
        s = e.server().start()
        c = s.client()
        for i in range(3):
            c.call("set", "k%d" % i, "v%d" % i)
        s.stop()
        data = bytearray(open(s.wal_path, "rb").read())
        data[8 + 8 + 5] ^= 0x01                         # inside the first record
        open(s.wal_path, "wb").write(data)
        s.start(wait=False)
        deadline = time.time() + 5
        while s.proc.poll() is None and time.time() < deadline:
            time.sleep(0.05)
        assert s.proc.poll() not in (None, 0), "server started on a corrupt log"
        assert "corrupt" in s.log()


@test
def legacy_text_aof_is_not_silently_misread():
    with Env() as e:
        s = e.server()
        open(s.wal_path, "w").write("set foo bar\nset a b\n")
        s.start(wait=False)
        deadline = time.time() + 5
        while s.proc.poll() is None and time.time() < deadline:
            time.sleep(0.05)
        assert s.proc.poll() not in (None, 0)
        assert "bad magic" in s.log()


@test
def fsync_always_mode_works():
    with Env() as e:
        s = e.server(fsync="always").start()
        c = s.client()
        for i in range(20):
            c.call("set", "k%d" % i, "v")
        s.restart_after_crash()
        assert len(s.client().call("keys")) == 20


@test
def pipelined_batch_is_one_group_commit_and_fully_logged():
    with Env() as e:
        s = e.server(fsync="always").start()
        c = s.client()
        cmds = [("set", "k%03d" % i, "v%d" % i) for i in range(200)]
        assert all(r is None for r in c.pipeline(cmds))
        assert wal_cmds(s.wal_path) == cmds           # in order, nothing missing
        s.restart_after_crash()
        c = s.client()
        assert c.call("get", "k199") == b"v199"
        assert len(c.call("keys")) == 200


@test
def log_indexes_continue_across_restarts():
    with Env() as e:
        s = e.server().start()
        s.client().call("set", "a", "1")
        s.restart_after_crash()
        s.client().call("set", "b", "2")
        s.restart_after_crash()
        s.client().call("set", "c", "3")
        recs = read_wal(s.wal_path)
        assert [r[0] for r in recs] == [1, 2, 3]
        assert all(r[1] == 0 for r in recs)               # term reserved for Raft


@test
def config_flags_and_env():
    with Env() as e:
        port = free_port()
        env = dict(os.environ, FLUX_PORT=str(port), FLUX_DATA_DIR=os.path.join(e.dir, "nested", "dir"))
        proc = subprocess.Popen(["./server"], env=env, stderr=subprocess.DEVNULL)
        try:
            deadline = time.time() + 5
            while True:
                try:
                    Flux(port).close()
                    break
                except OSError:
                    assert time.time() < deadline, "FLUX_PORT not honored"
                    time.sleep(0.05)
            c = Flux(port)
            c.call("set", "k", "v")
            assert os.path.exists(os.path.join(e.dir, "nested", "dir", "wal.log")), "FLUX_DATA_DIR not honored"
        finally:
            proc.kill()
            proc.wait()
        # flags override env, and bad values are rejected up front
        for bad in (["--port", "0"], ["--port", "abc"], ["--fsync", "sometimes"], ["--bogus"]):
            r = subprocess.run(["./server"] + bad, stderr=subprocess.DEVNULL, timeout=5)
            assert r.returncode == 2, (bad, r.returncode)


@test
def client_binary_honors_flux_port():
    with Env() as e:
        s = e.server().start()
        env = dict(os.environ, FLUX_PORT=str(s.port))
        out = subprocess.check_output(["./client", "set", "x", "y"], env=env).decode()
        assert out == "(nil)\n"
        out = subprocess.check_output(["./client", "get", "x"], env=env).decode()
        assert out == "(str) y\n"
        # values above the old 4 KiB client cap
        big = "z" * 100000
        subprocess.check_output(["./client", "set", "bigkey", big], env=env)
        out = subprocess.check_output(["./client", "get", "bigkey"], env=env).decode()
        assert out == "(str) %s\n" % big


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
    print("\n%d test(s) failed" % failed if failed else "\nall persistence tests passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
