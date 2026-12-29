#!/usr/bin/env python3
"""What does consensus cost?  python3 tools/raft_bench.py

Compares a standalone server with a 3-node Raft cluster on this machine, and times
failover. Prints a Markdown table. The load generator is Python, so read the numbers
relative to each other, not against the C++ benchmark's table."""
import argparse
import multiprocessing
import os
import platform
import shutil
import statistics
import tempfile
import time

from raft_cluster import ROOT, BINARY, Cluster, Server, Flux, build, call, is_err

VALUE = "x" * 100
KEYS = 1000


def worker(port, op, depth, seconds, ready, results):
    conn = Flux(port)
    latencies, done, errors, n = [], 0, 0, 0
    ready.wait()
    end = time.perf_counter() + seconds
    while time.perf_counter() < end:
        cmds = [("set", "k%d" % (i % KEYS), VALUE) if op == "set" else ("get", "k%d" % (i % KEYS))
                for i in range(n, n + depth)]
        n += depth
        start = time.perf_counter()
        replies = conn.pipeline(cmds)
        latencies.append(time.perf_counter() - start)
        bad = sum(1 for r in replies if is_err(r))
        errors += bad
        done += depth - bad
    conn.close()
    results.put((latencies, done, errors))


def load(port, op, depth, clients, seconds):
    ready = multiprocessing.Barrier(clients)
    results = multiprocessing.Queue()
    procs = [multiprocessing.Process(target=worker, args=(port, op, depth, seconds, ready, results))
             for _ in range(clients)]
    for p in procs:
        p.start()
    got = [results.get(timeout=seconds + 60) for _ in procs]
    for p in procs:
        p.join()
    lat = sorted(x for g in got for x in g[0])
    errors = sum(g[2] for g in got)
    if errors:
        print("   warning: %d error replies (not counted)" % errors)
    return (sum(g[1] for g in got) / seconds,
            lat[len(lat) // 2] * 1000, lat[int(len(lat) * 0.99)] * 1000)


def measure(name, port, args, rows):
    for op in ("set", "get"):
        for depth in (1, 64):
            print("running: %s, %s, pipeline %d" % (name, op, depth))
            ops, p50, p99 = load(port, op, depth, args.clients, args.seconds)
            rows.append("| %s | %s | %d | %s | %.2f | %.2f |"
                        % (name, op.upper(), depth, format(int(ops), ","), p50, p99))


def failover_times(cluster, trials):
    times = []
    for _ in range(trials):
        old = cluster.wait_leader()
        start = time.perf_counter()
        cluster.nodes[old].kill9()
        cluster.wait_leader()
        times.append(time.perf_counter() - start)
        cluster.nodes[old].start()
        deadline = time.time() + 20
        while cluster.role(old) != "follower":
            if time.time() > deadline:
                raise RuntimeError("node %d did not rejoin" % old)
            time.sleep(0.05)
        time.sleep(1)
    return times


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--clients", type=int, default=8)
    ap.add_argument("--seconds", type=float, default=10)
    ap.add_argument("--failovers", type=int, default=10)
    # deliberately not /tmp: on many distributions it is RAM, where fsync costs nothing
    ap.add_argument("--data-root", default=os.path.join(ROOT, "bench-data"))
    args = ap.parse_args()

    build()
    os.makedirs(args.data_root, exist_ok=True)
    data = tempfile.mkdtemp(dir=args.data_root)
    rows = []
    try:
        for fsync in ("everysec", "always"):
            d = os.path.join(data, "solo-" + fsync)
            os.makedirs(d)
            s = Server(d, fsync=fsync, binary=BINARY, extra_args=["--metrics-port", "0"]).start()
            try:
                measure("standalone, fsync %s" % fsync, s.port, args, rows)
            finally:
                s.stop()
        with Cluster(os.path.join(data, "raft")) as c:
            leader = c.wait_leader()
            measure("Raft, 3 nodes", c.port(leader), args, rows)
            print("running: %d failovers" % args.failovers)
            times = failover_times(c, args.failovers)
    finally:
        shutil.rmtree(data, ignore_errors=True)

    print("\n%s, %d CPUs, %d client processes, 100-byte values, %gs per row\n"
          % (platform.platform(), os.cpu_count(), args.clients, args.seconds))
    print("| Setup | Op | Pipeline | ops/s | p50 ms | p99 ms |")
    print("|---|---|---|---|---|---|")
    print("\n".join(rows))
    print("\nLatency is per batch. All three Raft nodes share one disk and have no network between them.")
    print("Failover (kill -9 the leader until a write succeeds), %d trials: median %.2fs, max %.2fs"
          % (len(times), statistics.median(times), max(times)))


if __name__ == "__main__":
    main()
