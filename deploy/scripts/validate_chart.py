#!/usr/bin/env python3
"""Render the Helm chart in several configurations and schema-validate every
core Kubernetes object (strict: misspelled fields are errors).

  pip install kubernetes-validate pyyaml
  python3 deploy/scripts/validate_chart.py            # needs `helm` on PATH (or HELM=/path)

CRDs (ServiceMonitor, PrometheusRule) are skipped: they are not in the core schema.
"""
import json
import os
import subprocess
import sys

import kubernetes_validate as kv
import yaml

HELM = os.environ.get("HELM", "helm")
K8S_VERSION = os.environ.get("K8S_VERSION", "1.30")
CHART = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "helm", "fluxdb")
CRDS = {"ServiceMonitor", "PrometheusRule"}

CONFIGS = {
    "defaults": [],
    "everything on": ["metrics.serviceMonitor.enabled=true", "metrics.prometheusRule.enabled=true",
                      "grafanaDashboard.enabled=true", "podDisruptionBudget.enabled=true"],
    "no persistence": ["persistence.enabled=false"],
    "custom ports/fsync": ["server.port=4000", "server.metricsPort=4001", "server.fsync=always"],
    "replication x3": ["replicaCount=3", "replication.enabled=true", "metrics.serviceMonitor.enabled=true",
                       "metrics.prometheusRule.enabled=true", "grafanaDashboard.enabled=true",
                       "podDisruptionBudget.enabled=true"],
    "replication, leader=1": ["replicaCount=3", "replication.enabled=true", "replication.leaderOrdinal=1"],
}


def render(sets):
    cmd = [HELM, "template", "t", CHART, "-n", "demo"]
    for s in sets:
        cmd += ["--set", s]
    return [d for d in yaml.safe_load_all(subprocess.check_output(cmd)) if d]


def main():
    failures = 0
    for name, sets in CONFIGS.items():
        docs = render(sets)
        for d in docs:
            kind, obj = d["kind"], d["metadata"]["name"]
            if kind in CRDS:
                continue
            try:
                kv.validate(d, K8S_VERSION, strict=True)
            except Exception as e:  # noqa: BLE001
                failures += 1
                print("INVALID [%s] %s/%s: %s" % (name, kind, obj, e))
        cm = [d for d in docs if d["kind"] == "ConfigMap"]
        for c in cm:
            json.loads(c["data"]["fluxdb.json"])          # dashboard must be valid JSON
        print("ok  %-20s %d objects" % (name, len(docs)))

    # chart guards: (values, must succeed?, text expected in the error)
    guards = [
        (["replicaCount=3"], False, "requires replication.enabled"),
        (["replicaCount=3", "replication.enabled=true"], True, ""),
        (["replicaCount=3", "replication.enabled=true", "replication.leaderOrdinal=3"], False, "leaderOrdinal"),
        (["replicaCount=3", "replication.enabled=true", "replication.leaderOrdinal=-1"], False, "leaderOrdinal"),
        (["server.fsync=maybe"], False, "server.fsync"),
    ]
    for sets, should_pass, text in guards:
        cmd = [HELM, "template", "t", CHART]
        for x in sets:
            cmd += ["--set", x]
        r = subprocess.run(cmd, capture_output=True, text=True)
        if (r.returncode == 0) != should_pass or (not should_pass and text not in r.stderr):
            failures += 1
            print("INVALID guard behaviour for %s: rc=%d %s" % (sets, r.returncode, r.stderr.strip()[:120]))
    print("ok  chart guards")

    # Actually run the generated launch script (with the server stubbed out) for every
    # ordinal: the leader must get no --replicaof, followers must point at the leader pod.
    for leader in (0, 1):
        sets = ["replicaCount=3", "replication.enabled=true", "replication.leaderOrdinal=%d" % leader]
        for d in render(sets):
            if d["kind"] != "StatefulSet":
                continue
            c = d["spec"]["template"]["spec"]["containers"][0]
            script = c["args"][0].replace("/app/server", "printf '%s\\n'")
            for ordinal in range(3):
                host = "t-fluxdb-%d" % ordinal
                r = subprocess.run(["sh", "-c", script], capture_output=True, text=True,
                                   env={"HOSTNAME": host, "PATH": os.environ["PATH"]})
                args = r.stdout.split()
                want_follower = ordinal != leader
                target = "t-fluxdb-%d.t-fluxdb-headless.demo.svc:1234" % leader
                ok = (r.returncode == 0 and ("--replicaof" in args) == want_follower and
                      (not want_follower or args[args.index("--replicaof") + 1] == target) and
                      args[args.index("--node-id") + 1] == host)
                if not ok:
                    failures += 1
                    print("INVALID launch script: leader=%d host=%s -> rc=%d %s %s" % (leader, host, r.returncode, args, r.stderr))
    print("ok  launch script picks the right role for every ordinal")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
