#!/usr/bin/env python3
"""Integration tests for the metrics/health endpoint, signal handling and the
SIGPIPE regression. Run from the repo root: python3 tests/test_metrics.py"""
import http.client
import os
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import traceback

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from flux_client import Server, free_port, encode_request, read_wal  # noqa: E402

try:
    from prometheus_client.parser import text_string_to_metric_families
except ImportError:                      # optional: pip install prometheus_client
    text_string_to_metric_families = None

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


class Env:
    def __enter__(self):
        self.dir = tempfile.mkdtemp(prefix="fluxmetrics.")
        self.servers = []
        return self

    def server(self, **kw):
        mport = kw.pop("metrics_port", None) or free_port()
        s = Server(self.dir, extra_args=["--metrics-port", str(mport)] + list(kw.pop("extra_args", [])), **kw)
        s.metrics_port = mport
        self.servers.append(s)
        return s

    def __exit__(self, *exc):
        for s in self.servers:
            s.stop()
        shutil.rmtree(self.dir, ignore_errors=True)


def http_get(port, path="/metrics", method="GET"):
    h = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    h.request(method, path)
    r = h.getresponse()
    return r.status, r.read().decode(), r.getheader("Content-Type")


def scrape(s):
    status, body, ctype = http_get(s.metrics_port)
    assert status == 200 and ctype.startswith("text/plain; version=0.0.4"), (status, ctype)
    return Parsed(body)


class Parsed:
    """Tiny parser: {(name, frozenset(labels)): value}, plus strict line checks."""

    def __init__(self, body):
        self.body = body
        self.samples = {}
        types = {}
        for line in body.splitlines():
            if not line:
                continue
            if line.startswith("# TYPE "):
                _, _, name, typ = line.split(" ", 3)
                types[name] = typ
                continue
            if line.startswith("#"):
                assert line.startswith("# HELP "), line
                continue
            name_labels, value = line.rsplit(" ", 1)
            labels = {}
            if "{" in name_labels:
                name, rest = name_labels.split("{", 1)
                for part in rest.rstrip("}").split('",'):
                    k, v = part.split("=", 1)
                    labels[k] = v.strip('"')
            else:
                name = name_labels
            base = name
            for suf in ("_bucket", "_sum", "_count"):
                if name.endswith(suf) and name[: -len(suf)] in types:
                    base = name[: -len(suf)]
            assert base in types, "sample %r has no # TYPE line" % name
            self.samples[(name, frozenset(labels.items()))] = float(value)
        self.types = types
        assert body.endswith("\n")
        if text_string_to_metric_families:
            list(text_string_to_metric_families(body))      # official parser must accept it

    def get(self, name, **labels):
        return self.samples[(name, frozenset(labels.items()))]

    def histogram_ok(self, name):
        buckets = sorted(
            ((float(dict(k[1])["le"].replace("+Inf", "inf")), v)
             for k, v in self.samples.items() if k[0] == name + "_bucket"))
        assert buckets and buckets[-1][0] == float("inf")
        vals = [v for _, v in buckets]
        assert vals == sorted(vals), "buckets are not cumulative"
        assert self.get(name + "_count") == vals[-1], "_count != +Inf bucket"
        return self.get(name + "_count"), self.get(name + "_sum")


@test
def health_ready_and_routing():
    with Env() as e:
        s = e.server().start()
        assert http_get(s.metrics_port, "/healthz")[:2] == (200, "ok\n")
        assert http_get(s.metrics_port, "/readyz")[:2] == (200, "ready\n")
        assert http_get(s.metrics_port, "/metrics?x=1")[0] == 200       # query string ignored
        assert http_get(s.metrics_port, "/nope")[0] == 404
        assert http_get(s.metrics_port, "/metrics", "POST")[0] == 405


@test
def exposition_is_valid_and_complete():
    with Env() as e:
        s = e.server().start()
        m = scrape(s)
        for name in ("fluxdb_build_info", "fluxdb_ready", "fluxdb_commands_total",
                     "fluxdb_command_duration_seconds", "fluxdb_keys",
                     "fluxdb_wal_fsync_duration_seconds", "fluxdb_wal_size_bytes",
                     "process_start_time_seconds", "process_cpu_seconds_total",
                     "process_resident_memory_bytes"):
            assert name in m.types, name
        assert m.get("fluxdb_ready") == 1
        assert m.get("fluxdb_build_info", version="dev", fsync="everysec") == 1
        assert abs(m.get("process_start_time_seconds") - time.time()) < 30
        assert m.get("process_resident_memory_bytes") > 0
        m.histogram_ok("fluxdb_command_duration_seconds")
        m.histogram_ok("fluxdb_wal_fsync_duration_seconds")


@test
def counters_track_commands_and_errors():
    with Env() as e:
        s = e.server().start()
        c = s.client()
        before = scrape(s)
        c.call("set", "a", "1")
        c.call("set", "b", "2")
        c.call("get", "a")
        c.call("zadd", "a", "1", "m")           # error: wrong type
        c.call("frobnicate")                    # unknown command
        c.call()                                # empty command
        after = scrape(s)
        d = lambda n, **l: after.get(n, **l) - before.get(n, **l)  # noqa: E731
        assert d("fluxdb_commands_total", cmd="set") == 2
        assert d("fluxdb_commands_total", cmd="get") == 1
        assert d("fluxdb_commands_total", cmd="zadd") == 1
        assert d("fluxdb_command_errors_total", cmd="zadd") == 1
        assert d("fluxdb_commands_total", cmd="unknown") == 2
        assert d("fluxdb_command_errors_total", cmd="unknown") == 2
        assert d("fluxdb_command_errors_total", cmd="set") == 0
        assert after.get("fluxdb_keys") == 2
        n0, _ = before.histogram_ok("fluxdb_command_duration_seconds")
        n1, sum1 = after.histogram_ok("fluxdb_command_duration_seconds")
        assert n1 - n0 == 6 and sum1 > 0


@test
def scrapes_are_not_counted_as_clients():
    with Env() as e:
        s = e.server().start()
        # the harness's readiness probe is itself a (closed) client connection,
        # so measure relative to a baseline
        base = scrape(s).get("fluxdb_connections_accepted_total")
        c1 = s.client()
        c2 = s.client()
        c1.call("get", "x"); c2.call("get", "x")
        for _ in range(5):
            m = scrape(s)
        assert m.get("fluxdb_connected_clients") == 2
        assert m.get("fluxdb_connections_accepted_total") - base == 2
        c2.close()
        deadline = time.time() + 3
        while scrape(s).get("fluxdb_connected_clients") != 1:
            assert time.time() < deadline, "client gauge never dropped"
            time.sleep(0.05)


@test
def wal_metrics_match_the_file():
    with Env() as e:
        s = e.server(fsync="always").start()
        c = s.client()
        for i in range(10):
            c.call("set", "k%d" % i, "v")
        m = scrape(s)
        assert m.get("fluxdb_wal_size_bytes") == os.path.getsize(s.wal_path)
        assert m.get("fluxdb_wal_last_index") == len(read_wal(s.wal_path)) == 10
        assert m.get("fluxdb_wal_records_appended_total") == 10
        assert m.get("fluxdb_wal_fsyncs_total") >= 1
        n, total = m.histogram_ok("fluxdb_wal_fsync_duration_seconds")
        assert n == m.get("fluxdb_wal_fsyncs_total") and total > 0
        # recovery metrics
        s.restart_after_crash()
        m = scrape(s)
        assert m.get("fluxdb_wal_recovered_records") == 10
        assert m.get("fluxdb_wal_torn_tail_recovered") == 0
        assert m.get("fluxdb_keys") == 10


@test
def torn_tail_recovery_is_visible_in_metrics():
    with Env() as e:
        s = e.server().start()
        s.client().call("set", "a", "1")
        s.kill9()
        with open(s.wal_path, "ab") as f:
            f.write(struct.pack("<II", 500, 0) + b"xx")
        s.start()
        assert scrape(s).get("fluxdb_wal_torn_tail_recovered") == 1


@test
def expiry_counter():
    with Env() as e:
        s = e.server().start()
        c = s.client()
        for i in range(3):
            c.call("set", "t%d" % i, "v")
            c.call("pexpire", "t%d" % i, "100")
        time.sleep(0.6)
        assert scrape(s).get("fluxdb_expired_keys_total") == 3


@test
def idle_timeout_counter():
    with Env() as e:
        s = e.server().start()
        c = s.client()
        c.call("get", "x")
        time.sleep(6.2)                        # server drops idle clients after 5s
        m = scrape(s)
        assert m.get("fluxdb_idle_timeouts_total") == 1
        assert m.get("fluxdb_connected_clients") == 0


@test
def http_edge_cases():
    with Env() as e:
        s = e.server().start()
        # oversized header block -> 431, connection closed
        sk = socket.create_connection(("127.0.0.1", s.metrics_port), timeout=5)
        sk.sendall(b"GET /metrics HTTP/1.1\r\nX-Pad: " + b"a" * 20000)
        assert sk.recv(4096).startswith(b"HTTP/1.1 431")
        sk.close()
        # garbage that is not HTTP at all
        sk = socket.create_connection(("127.0.0.1", s.metrics_port), timeout=5)
        sk.sendall(b"\x00\x01\x02garbage\r\n\r\n")
        assert sk.recv(4096).startswith(b"HTTP/1.1 400")
        sk.close()
        # a request split across two packets still works
        sk = socket.create_connection(("127.0.0.1", s.metrics_port), timeout=5)
        sk.sendall(b"GET /healthz HT")
        time.sleep(0.1)
        sk.sendall(b"TP/1.1\r\nHost: x\r\n\r\n")
        assert b"200 OK" in sk.recv(4096)
        sk.close()
        # the Flux port is unaffected
        assert s.client().call("set", "k", "v") is None


@test
def metrics_port_can_be_disabled_and_must_differ():
    with Env() as e:
        s = e.server(metrics_port=0).start()
        s.client().call("get", "x")                      # data port works
        # nothing is listening on the default metrics port for this process
        assert s.proc.poll() is None
        port = free_port()
        r = subprocess.run(["./server", "--port", str(port), "--metrics-port", str(port),
                            "--data-dir", e.dir + "/clash"], stderr=subprocess.DEVNULL, timeout=5)
        assert r.returncode == 2


@test
def client_disconnect_mid_response_does_not_kill_the_server():
    """Regression: writing to a closed socket raised SIGPIPE and killed the process."""
    with Env() as e:
        s = e.server(fsync="no").start()
        c = s.client()
        # The reply to `keys` must be much bigger than the socket buffers, or the
        # whole thing is written in one go and the failing write never happens.
        for i in range(0, 300000, 10000):
            c.pipeline([("set", "key-%07d-padding-padding" % j, "v") for j in range(i, i + 10000)])
        for _ in range(40):
            if s.proc.poll() is not None:
                break
            sk = socket.create_connection(("127.0.0.1", s.port))
            sk.sendall(encode_request("keys"))         # ~8MB response
            time.sleep(0.02)
            sk.close()                                 # FIN while the reply is in flight
            time.sleep(0.05)
        time.sleep(0.3)
        assert s.proc.poll() is None, "server died with %s" % s.proc.returncode
        assert s.client().call("get", "key-0000001-padding-padding") == b"v"


@test
def sigterm_shuts_down_cleanly():
    with Env() as e:
        s = e.server(fsync="no").start()
        c = s.client()
        for i in range(50):
            c.call("set", "k%d" % i, "v")
        t0 = time.time()
        s.proc.send_signal(signal.SIGTERM)
        rc = s.proc.wait(timeout=5)
        assert rc == 0, "exit code %s" % rc
        assert time.time() - t0 < 2.5
        assert "shutting down" in s.log()
        assert len(read_wal(s.wal_path)) == 50           # fully flushed and parseable
        s.start()
        assert len(s.client().call("keys")) == 50


@test
def sigint_also_shuts_down_cleanly():
    with Env() as e:
        s = e.server().start()
        s.client().call("set", "a", "1")
        s.proc.send_signal(signal.SIGINT)
        assert s.proc.wait(timeout=5) == 0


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
    print("\n%d test(s) failed" % failed if failed else "\nall metrics tests passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
