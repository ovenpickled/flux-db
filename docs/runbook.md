# Flux DB runbook

> **Status of this document.** The alert expressions, dashboard queries and chart
> rendering have been validated (Prometheus evaluated them against a live server;
> manifests are schema-checked). The `kubectl` procedures below have **not yet been
> exercised on a live cluster**; the kind-based CI job that does so is a later
> milestone. Treat them as a starting point and fix what you find.

**Current scope:** one node (StatefulSet, 1 replica, 1 PVC). There is no replication
yet, so *a node outage is a service outage*. This runbook grows with each milestone.

## Quick reference

| What | Where |
|---|---|
| Data port (Flux protocol) | `:1234` (Service `<release>-fluxdb`) |
| Metrics / health (plain HTTP) | `:9100` `/metrics` `/healthz` `/readyz` |
| Data | PVC `data-<release>-fluxdb-0`, file `/data/wal.log` |
| Dashboard | Grafana → "Flux DB / Overview" |
| Logs | `kubectl logs <release>-fluxdb-0` (the server logs to stderr) |

```bash
NS=default; POD=flux-fluxdb-0           # <release>-fluxdb-0 for `helm install flux ...`
kubectl -n $NS get pod $POD
kubectl -n $NS logs $POD --tail=50
kubectl -n $NS port-forward $POD 9100:9100 &  curl -s localhost:9100/readyz
curl -s localhost:9100/metrics | grep -E '^fluxdb_(ready|keys|wal_size_bytes|wal_torn)'
```

Health semantics: `/healthz` = the event loop is answering (liveness; deliberately
independent of everything else). `/readyz` = the log has been recovered and the server
is serving. During start-up the log is replayed *before* the port opens, so on a large
log the pod is simply unreachable for a while; the startup probe allows 5 minutes.

## Alerts

### FluxDBDown
Prometheus cannot scrape a pod for 2 minutes. **Clients are probably failing too.**
1. `kubectl get pod $POD`; is it `Running`/`Ready`? `CrashLoopBackOff`? `Pending` (PVC or scheduling)?
2. `kubectl describe pod $POD` (events: OOMKilled, probe failures, volume mount errors).
3. `kubectl logs $POD --previous` for the last crash.
4. If the node is gone, the StatefulSet reschedules the pod; the PVC follows it if the
   storage is network-attached. Local volumes pin the pod to the node: recover the node.

### FluxDBTargetMissing
No scrape target exists at all. Usually a deploy/monitoring problem, not a Flux problem:
`kubectl get servicemonitor`, check the release label your Prometheus selects on
(`metrics.serviceMonitor.labels`), and that the headless Service has endpoints
(`kubectl get endpoints <release>-fluxdb-headless`).

### FluxDBNotReady
`fluxdb_ready == 0` for 2 minutes. The process is up but not serving. Today that means
it is shutting down; check whether a rollout or eviction is in progress.

### FluxDBCrashLooping
3+ restarts in 15 minutes. Check `kubectl logs --previous`. Known causes:
- **OOMKilled**: the whole dataset lives in RAM. Raise `resources.limits.memory` (and
  expect restart time to grow with the log, which is replayed on every start).
- **`[wal] fatal: ... is corrupt`**: the log has damage in the *middle* (not just a torn
  tail). The server refuses to start rather than serve a partial history. Do **not**
  delete the file; see "Corrupt log" below.
- **`[wal] fatal: write: No space left on device`**: the volume is full. See FluxDBDiskFillingUp.

### FluxDBWalFsyncSlow
p99 `fdatasync` above 100 ms for 10 minutes: the disk is slow or contended. With
`--fsync always` every write batch waits on it; with `everysec` it only delays the
background thread (writes stay fast, but the durability window grows past one second).
Check the storage class / node disk pressure; consider a faster class.

### FluxDBCommandErrorRateHigh
Over 5% of commands return errors. Look at `fluxdb_command_errors_total` by `cmd` on the
dashboard. `unknown` = clients sending unsupported commands; `zadd`/`set`/`append` =
wrong-type errors (a key used as two different types). This is almost always a client bug.

### FluxDBDiskFillingUp
The volume is over 85% full. **The WAL is never compacted yet** (snapshots/compaction
are a later milestone), so it grows with every write, including overwrites of the same key.
1. Check `fluxdb_wal_size_bytes` and its growth rate on the dashboard.
2. Grow the volume if the StorageClass allows it:
   `kubectl patch pvc data-<release>-fluxdb-0 -p '{"spec":{"resources":{"requests":{"storage":"5Gi"}}}}'`
3. Otherwise plan a restore into a larger PVC (see "Backup and restore").

## Procedures

### Upgrade
`helm upgrade` replaces the single pod. The server handles SIGTERM by stopping the
loop, flushing and fsyncing the log, and exiting 0, so no acknowledged write is lost
across a rollout, but with one replica there **is** downtime for the restart plus
log replay. Watch `/readyz` and `fluxdb_wal_recovered_records` after it comes back.

### Backup and restore
The log is append-only, so a copy taken while running is safe: at worst it ends in a
torn record, which recovery drops (and reports in `fluxdb_wal_torn_tail_recovered`).
```bash
kubectl -n $NS exec $POD -- cat /data/wal.log > wal-$(date +%F-%H%M).bak
```
Restore: scale to 0, put the file at `/data/wal.log` on the PVC (e.g. a throwaway pod
mounting `data-<release>-fluxdb-0`), scale back to 1.
Backups taken with `--fsync everysec` can lack the last second of writes.

### Corrupt log
Symptom: `[wal] fatal: <path> is corrupt: ...` and the pod crash-loops.
1. Keep the damaged file (copy it off the volume). Do not edit it.
2. Restore the most recent backup (above), accepting the loss since that backup.
3. A corrupt *tail* (a crash mid-write) is **not** this case; it is repaired
   automatically and logged as `dropping torn tail`.

## Durability, in one paragraph
`--fsync always` fsyncs once per request batch before any reply: an acknowledged write
survives power loss. `everysec` (default) writes before replying (survives a process
crash or SIGTERM) but fsyncs about once a second, so **power loss or node failure can lose
up to roughly a second of acknowledged writes**. `no` leaves flushing to the OS.

## Known limitations (current milestone)
- Single node, no replication or automatic failover.
- No log compaction/snapshots: the WAL and start-up time grow without bound.
- Idle client connections are closed after 5 s (clients must reconnect).
- `/metrics` is unauthenticated plain HTTP; restrict it with a NetworkPolicy if the
  namespace is shared.
- Data port has no authentication or TLS.
