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

    # the replication guard must refuse N>1 until Raft exists
    r = subprocess.run([HELM, "template", "t", CHART, "--set", "replicaCount=3"],
                       capture_output=True, text=True)
    if r.returncode == 0 or "not supported yet" not in r.stderr:
        failures += 1
        print("INVALID: replicaCount=3 should be rejected")
    else:
        print("ok  replicaCount=3 is rejected")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
