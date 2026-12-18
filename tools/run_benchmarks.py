#!/usr/bin/env python3
"""Reproducible benchmark runner: starts fresh servers, runs ./benchmark several times
per scenario, and prints (or writes into the README) Markdown tables of medians.

    make server benchmark
    python3 tools/run_benchmarks.py                       # print tables
    python3 tools/run_benchmarks.py --update-readme README.md
    python3 tools/run_benchmarks.py --cpus 2,4,6          # pin server, follower, client to cores

Tips for numbers worth publishing: plug in the laptop, close other programs, use --cpus on a
machine with 4+ cores so the client, leader and follower do not share one, and keep --data-root
on a real disk (a RAM disk makes `--fsync always` look free).
"""
import argparse
import os
import platform
import re
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tests"))
from flux_client import Flux  # noqa: E402

OPS = ["SET", "GET", "ZADD", "ZSCORE"]


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def sh(cmd):
    try:
        return subprocess.check_output(cmd, shell=True, text=True, stderr=subprocess.DEVNULL).strip()
    except Exception:
        return ""


def environment(data_root):
    cpu = ""
    try:
        for line in open("/proc/cpuinfo"):
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    rev = sh("git -C %s rev-parse --short HEAD" % ROOT)
    if sh("git -C %s status --porcelain" % ROOT):
        rev += "+local-changes"
    return {
        "cpu": cpu or platform.processor() or "unknown CPU",
        "cores": os.cpu_count(),
        "kernel": platform.release(),
        "os": sh("grep -m1 PRETTY_NAME /etc/os-release | cut -d= -f2 | tr -d '\"'") or platform.system(),
        "compiler": sh("g++ --version | head -1"),
        "commit": rev or "unknown",
        "fs": sh("stat -f -c %%T %s" % data_root) or "unknown",
    }


class Node:
    def __init__(self, data_dir, replicaof=None, fsync="everysec", cpu=None):
        self.port = free_port()
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        cmd = [os.path.join(ROOT, "server"), "--port", str(self.port), "--metrics-port", "0",
               "--data-dir", data_dir, "--fsync", fsync, "--node-id", os.path.basename(data_dir)]
        if replicaof:
            cmd += ["--replicaof", "127.0.0.1:%d" % replicaof.port]
        if cpu is not None:
            cmd = ["taskset", "-c", str(cpu)] + cmd
        self.proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        deadline = time.time() + 10
        while True:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                break
            except OSError:
                if time.time() > deadline or self.proc.poll() is not None:
                    raise RuntimeError("server did not start")
                time.sleep(0.05)

    def stop(self):
        self.proc.terminate()
        try:
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.kill()


def wait_linked(follower, timeout=15):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            c = Flux(follower.port)
            r = c.call("role")
            c.close()
            if r[3] == 1:
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise RuntimeError("follower never linked to the leader")


def parse(output):
    res, cur = {}, None
    for line in output.splitlines():
        m = re.match(r"\s*Benchmark:\s+(\w+)", line)
        if m:
            cur = m.group(1)
            res[cur] = {}
        m = re.match(r"\s*(Throughput|Latency p50|Latency p99|Latency p999):\s+([\d.]+)", line)
        if m and cur:
            res[cur][m.group(1)] = float(m.group(2))
    return res


def one_run(args, scenario, work):
    shutil.rmtree(work, ignore_errors=True)
    cpus = args.cpus
    nodes = []
    try:
        leader = Node(os.path.join(work, "leader"), fsync=scenario["fsync"], cpu=cpus[0] if cpus else None)
        nodes.append(leader)
        if scenario.get("follower"):
            f = Node(os.path.join(work, "follower"), replicaof=leader, fsync=scenario["fsync"],
                     cpu=cpus[1] if cpus else None)
            nodes.append(f)
            wait_linked(f)
        cmd = [os.path.join(ROOT, "benchmark"), "-n", str(scenario["n"]), "-P", str(scenario["depth"]),
               "-c", str(scenario["clients"]), "-k", str(args.keyspace)]
        if cpus:
            cmd = ["taskset", "-c", str(cpus[2])] + cmd
        out = subprocess.check_output(cmd, env=dict(os.environ, FLUX_PORT=str(leader.port)), text=True)
        return parse(out)
    finally:
        for n in reversed(nodes):
            n.stop()


def median_of(runs, op, key):
    vals = [r[op][key] for r in runs if op in r and key in r[op]]
    return statistics.median(vals) if vals else None, (min(vals), max(vals)) if vals else None


def kops(v):
    return "n/a" if v is None else ("%.0fk" % (v / 1000.0))


def us(v):
    return "n/a" if v is None else ("%.1f" % v)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--runs", type=int, default=5, help="runs per scenario; the median is reported")
    ap.add_argument("--requests", type=int, default=50000, help="requests per operation per run")
    ap.add_argument("--depth", type=int, default=32, help="pipeline depth for the throughput scenarios")
    ap.add_argument("--keyspace", type=int, default=100000)
    ap.add_argument("--cpus", help="server,follower,client core numbers for taskset, e.g. 2,4,6")
    ap.add_argument("--data-root", default=os.path.join(ROOT, ".bench-data"))
    ap.add_argument("--update-readme", metavar="README", help="replace the block between the bench markers")
    ap.add_argument("--no-follower", action="store_true", help="skip the replication scenario")
    args = ap.parse_args()
    args.cpus = [int(x) for x in args.cpus.split(",")] if args.cpus else None
    if args.cpus and len(args.cpus) != 3:
        ap.error("--cpus wants exactly three core numbers: server,follower,client")
    for b in ("server", "benchmark"):
        if not os.path.exists(os.path.join(ROOT, b)):
            sys.exit("missing ./%s: run `make server benchmark` first" % b)

    os.makedirs(args.data_root, exist_ok=True)
    env = environment(args.data_root)
    scenarios = [
        ("everysec", dict(fsync="everysec", depth=args.depth, clients=1, n=args.requests)),
        ("everysec, 8 clients", dict(fsync="everysec", depth=args.depth, clients=8, n=args.requests)),
        ("always", dict(fsync="always", depth=args.depth, clients=1, n=args.requests)),
    ]
    if not args.no_follower:
        scenarios.append(("everysec + 1 follower", dict(fsync="everysec", depth=args.depth, clients=1,
                                                         n=args.requests, follower=True)))
    rtt = ("rtt", dict(fsync="everysec", depth=1, clients=1, n=min(args.requests, 20000)))

    results = {}
    for name, sc in scenarios + [rtt]:
        runs = []
        for i in range(args.runs):
            print("[%s] run %d/%d" % (name, i + 1, args.runs), file=sys.stderr)
            runs.append(one_run(args, sc, os.path.join(args.data_root, "work")))
        results[name] = runs
    shutil.rmtree(os.path.join(args.data_root, "work"), ignore_errors=True)

    names = [n for n, _ in scenarios]
    heads = {"everysec": "default (`--fsync everysec`)", "everysec, 8 clients": "8 clients",
             "always": "`--fsync always`", "everysec + 1 follower": "default + 1 follower attached"}
    md = []
    md.append("**Throughput** (operations/second, pipeline depth %d, %d requests per operation, "
              "median of %d runs, %s random keys):\n" % (args.depth, args.requests, args.runs,
                                                          "{:,}".format(args.keyspace)))
    md.append("| Operation | " + " | ".join(heads[n] for n in names) + " |")
    md.append("|---|" + "---|" * len(names))
    for op in OPS:
        row = []
        for n in names:
            med, rng = median_of(results[n], op, "Throughput")
            row.append("%s (%s-%s)" % (kops(med), kops(rng[0]), kops(rng[1])) if rng else "n/a")
        md.append("| %s | %s |" % (op, " | ".join(row)))
    md.append("")
    md.append("**Round-trip latency** (pipeline depth 1, single client, median of %d runs, microseconds):\n" % args.runs)
    md.append("| Operation | p50 | p99 | p99.9 |")
    md.append("|---|---|---|---|")
    for op in OPS:
        md.append("| %s | %s | %s | %s |" % (op, us(median_of(results["rtt"], op, "Latency p50")[0]),
                                          us(median_of(results["rtt"], op, "Latency p99")[0]),
                                          us(median_of(results["rtt"], op, "Latency p999")[0])))
    md.append("")
    pinned = "pinned (server core %d, follower core %d, client core %d)" % tuple(args.cpus) if args.cpus else "not pinned to cores"
    md.append("_Environment: %s, %s cores, %s, kernel %s, %s; commit `%s`; data on `%s`; %s. "
              "Ranges in parentheses are min-max over the runs. Client and servers share this one machine._" %
              (env["cpu"], env["cores"], env["os"], env["kernel"], env["compiler"], env["commit"], env["fs"], pinned))
    if env["fs"] in ("tmpfs", "ramfs"):
        md.append("\n> **Warning:** the data directory is on `%s`, a RAM-backed filesystem, so fsync costs nothing "
                  "and the `--fsync always` column is meaningless. Re-run with `--data-root` on a real disk." % env["fs"])
    text = "\n".join(md)

    if args.update_readme:
        s = open(args.update_readme).read()
        a, b = "<!-- bench:start -->", "<!-- bench:end -->"
        if a not in s or b not in s:
            sys.exit("markers %s ... %s not found in %s" % (a, b, args.update_readme))
        i, j = s.index(a) + len(a), s.index(b)
        open(args.update_readme, "w").write(s[:i] + "\n\n" + text + "\n\n" + s[j:])
        print("updated %s" % args.update_readme, file=sys.stderr)
    print(text)


if __name__ == "__main__":
    main()
