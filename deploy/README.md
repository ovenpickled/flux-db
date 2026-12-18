# Deploying Flux DB on Kubernetes

The Helm chart in `helm/fluxdb` runs Flux DB as a StatefulSet with persistent volumes, health probes and
Prometheus metrics: a single node by default, or a leader with asynchronous followers
(`replication.enabled`).

## Try it locally with kind

```bash
make docker                                   # builds fluxdb:dev
kind create cluster --name flux
kind load docker-image fluxdb:dev --name flux
helm install flux deploy/helm/fluxdb

kubectl port-forward svc/flux-fluxdb 1234:1234 &
make client && ./client set hello world && ./client get hello
kubectl port-forward pod/flux-fluxdb-0 9100:9100 &
curl localhost:9100/metrics | head
```

## Leader plus followers

```bash
helm upgrade flux deploy/helm/fluxdb --set replicaCount=3 --set replication.enabled=true
kubectl rollout status sts/flux-fluxdb
kubectl exec flux-fluxdb-1 -- sh -c 'FLUX_PORT=1234 /app/client role'   # follower, link_up = 1
```
Pod 0 is the leader (`replication.leaderOrdinal`). `flux-fluxdb` reaches the leader; `flux-fluxdb-read`
reaches every pod (reads may be stale). Replication is asynchronous and failover is manual, see
[`docs/runbook.md`](../docs/runbook.md). Without `replication.enabled`, the chart refuses `replicaCount > 1`.

## With Prometheus and Grafana (kube-prometheus-stack)

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm install kps prometheus-community/kube-prometheus-stack -n monitoring --create-namespace \
  -f deploy/monitoring/kube-prometheus-stack-values.yaml

helm upgrade flux deploy/helm/fluxdb \
  --set metrics.serviceMonitor.enabled=true \
  --set metrics.prometheusRule.enabled=true \
  --set grafanaDashboard.enabled=true
```
`deploy/monitoring/kube-prometheus-stack-values.yaml` is for a **local** cluster (fixed Grafana
password, small footprint). It also makes Prometheus pick up every `ServiceMonitor` and
`PrometheusRule` instead of only those labelled with its own release name; on a stack
installed with default values you must instead set
`metrics.serviceMonitor.labels.release=<stack release>` (and the same for `prometheusRule`).
The dashboard ConfigMap carries `grafana_dashboard: "1"`, which the stack's Grafana sidecar
watches for in all namespaces.

## Checking your changes

```bash
helm lint deploy/helm/fluxdb
pip install kubernetes-validate pyyaml && python3 deploy/scripts/validate_chart.py
```
`validate_chart.py` renders the chart in several configurations and schema-checks every
core object (misspelled fields are errors).

See `../docs/runbook.md` for alerts and operating procedures.
