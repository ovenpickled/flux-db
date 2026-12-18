#!/usr/bin/env python3
"""Steady, varied traffic so the Grafana dashboard has something worth a screenshot.

    kubectl port-forward svc/flux-fluxdb 1234:1234 &
    python3 tools/showcase_load.py --seconds 240            # a few thousand ops/s, mixed commands

Mixes SET/GET/APPEND/ZADD/ZSCORE/ZQUERY, short TTLs (so expirations show up), and a trickle of
wrong-type and unknown-command errors (so the error panels are not empty). Ctrl-C to stop.
"""
import argparse
import os
import random
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tests"))
from flux_client import Flux  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=int(os.environ.get("FLUX_PORT", "1234")))
    ap.add_argument("--seconds", type=int, default=240)
    ap.add_argument("--rate", type=int, default=3000, help="approximate operations per second")
    args = ap.parse_args()
    rnd = random.Random(7)
    deadline = time.time() + args.seconds
    total = 0
    while time.time() < deadline:
        t0 = time.time()
        try:
            c = Flux(args.port, args.host)
        except OSError as e:
            sys.exit("cannot connect to %s:%d (%s). Is the port-forward running?" % (args.host, args.port, e))
        batch = []
        for _ in range(max(50, args.rate // 10)):
            r = rnd.random()
            k = "user:%d" % rnd.randrange(5000)
            if r < 0.35:
                batch.append(("get", k))
            elif r < 0.60:
                batch.append(("set", k, "v" * rnd.randrange(8, 64)))
            elif r < 0.70:
                batch.append(("append", "log:%d" % rnd.randrange(50), "x"))
            elif r < 0.80:
                batch.append(("zadd", "leaderboard", str(rnd.random() * 1000), "player%d" % rnd.randrange(2000)))
            elif r < 0.88:
                batch.append(("zscore", "leaderboard", "player%d" % rnd.randrange(2000)))
            elif r < 0.92:
                batch.append(("zquery", "leaderboard", "0", "", "0", "5"))
            elif r < 0.97:
                batch.append(("set", "session:%d" % rnd.randrange(100000), "tok"))
                batch.append(("pexpire", "session:%d" % rnd.randrange(100000), str(rnd.randrange(500, 5000))))
            elif r < 0.985:
                batch.append(("zadd", k, "1", "m"))          # wrong type once k holds a string: an error reply
            else:
                batch.append(("frobnicate",))                 # unknown command: an error reply
        try:
            c.pipeline(batch)
        except (OSError, ConnectionError) as e:
            print("connection lost (%s); reconnecting" % e, file=sys.stderr)
            time.sleep(1)
            continue
        c.close()
        total += len(batch)
        time.sleep(max(0.0, 0.1 - (time.time() - t0)))
    print("sent %d operations" % total)


if __name__ == "__main__":
    main()
