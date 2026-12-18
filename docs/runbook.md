# Flux DB runbook

> **Status of this document.** Alert expressions, dashboard queries and chart rendering are
> validated (Prometheus evaluated them against live servers; manifests are schema-checked).
> **Exercised on a live kind cluster:** install and upgrade, probes, non-root volume access,
> data surviving pod deletion, graceful SIGTERM, log backup (`cat wal.log`), a leader plus two
> followers, a leader pod restart (followers reconnect), and a manual switchover
> (`replicaof no one`, then `helm upgrade --set replication.leaderOrdinal=1`, with no writes in
> between). **Not yet exercised:** restoring a backup, wiping a diverged follower's volume,
> resizing a PVC, rolling upgrades under write load, and an alert reaching *Firing* (as opposed
> to *Pending*). Treat those procedures as a starting point and fix what you find.

**Current scope:** a single node, or a leader with asynchronous followers
(`replication.enabled`). A single node's outage is a service outage; with followers, reads
survive a leader outage but writes do not until you fail over by hand. This runbook grows with each milestone.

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

### FluxDBNoLeader
No pod reports being the leader, so **writes fail** (reads from followers still work, but go stale).
1. `kubectl get pods`: is the leader pod (`<release>-fluxdb-<leaderOrdinal>`) down or crash-looping? Often
   `FluxDBDown` is firing for it too. If it comes back with its volume, it resumes as leader on its own.
2. If it cannot come back soon, do a manual failover: see "Failover on Kubernetes" below.

### FluxDBMultipleLeaders
Two or more pods accept writes: **split brain**. Their logs are now diverging. Usually a manual promotion
(`replicaof no one`) without demoting the old leader.
1. Decide which pod is the real leader (the one the Service points at, normally `leaderOrdinal`).
2. Stop writes to the other one, then re-attach it: `replicaof <real-leader-host> <port>`. If it took writes the
   real leader lacks, it will be refused as diverged; those writes are lost unless you recover them by hand.
   Wipe it and let it re-sync.

### FluxDBReplicaLinkDown
A follower has had no replication link for 2 minutes. Look at its `last_error` (`role` command):
`cannot connect/resolve` (network, DNS, or the leader is down) or `diverged`/`ahead` (see "Replication" above).
While the link is down the follower serves stale data.

### FluxDBReplicaLagging
A follower is more than `replication.alerts.lagRecords` records behind for 5 minutes. Check the leader's write
rate, the follower's CPU/disk (`FluxDBWalFsyncSlow`), and the network. A brand-new follower catching up on a
long log also trips this until it is done.

### FluxDBReplicationApplyErrors
A follower failed to apply a command the leader had applied, so it **has diverged and stopped replicating**.
Keep its log for investigation, then wipe it and let it re-sync. Treat it as a bug report: this should not happen.

### FluxDBFollowersMissing
The leader has fewer followers attached than `replicaCount - 1` for 5 minutes. Check the missing follower pods
(`kubectl get pods`) and their `last_error`.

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

## Replication (leader-follower)

Enable it in the chart with `--set replicaCount=3 --set replication.enabled=true`. Pod `replication.leaderOrdinal`
(default 0) is the leader; the others follow it. Service `<release>-fluxdb` points at the leader (reads and writes),
`<release>-fluxdb-read` at all pods (reads only, possibly stale). Readiness is deliberately **not** tied to
replication health, so followers keep serving reads when the leader is gone.

Check state on any node with `role` (`./client role`): `[role, leader, last_index, followers|link_up, last_error]`.
Compare `last_index` on the leader and a follower, or watch `fluxdb_repl_lag_records`.

**Follower is not catching up** (`link_up` is 0 / `last_error` is set):
- `cannot connect to leader` / `cannot resolve leader address`: network or DNS to the leader.
- `logs diverged at index N` or `follower is ahead of this leader`: the follower holds records the
  leader does not (typically after a failover). It will **not** sync by itself, on purpose. Decide
  which side is right; to discard the follower's copy, stop it, delete its `wal.log`, start it again.
- `replicated command failed to apply`: the follower has diverged from the leader's state. Same
  remedy: wipe the follower and let it re-sync, and keep the log for investigation.

**Leader lost, manual failover.** Pick the follower with the highest `last_index`, run
`replicaof no one` on it, point clients at it, and re-point the other followers with
`replicaof <host> <port>`. **Anything the old leader acknowledged but had not replicated is gone**
(asynchronous replication). If the old leader returns with extra records it will be refused as
diverged; wipe it before making it a follower.

**Failover on Kubernetes** (manual; the leader Service is pinned to one pod and nothing promotes automatically).
> Steps 1-3 have been run on a kind cluster (without writes in flight). Step 4, wiping a diverged old leader, has not.
1. Find the most up-to-date follower: `kubectl exec <pod> -- sh -c 'FLUX_PORT=1234 /app/client role'` on each;
   take the highest `last_index`.
2. Promote it right away: `kubectl exec <release>-fluxdb-1 -- sh -c 'FLUX_PORT=1234 /app/client replicaof no one'`.
3. Make it permanent, otherwise a restart would put it back under the old leader:
   `helm upgrade <release> deploy/helm/fluxdb --reset-then-reuse-values --set replication.leaderOrdinal=1`.
   This repoints the main Service immediately and rolls the pods (highest ordinal first), each restarting with its new role.
4. If the old leader returns holding records the new one lacks, it will report `logs diverged` and refuse to follow.
   Wipe it: `kubectl delete pvc data-<release>-fluxdb-0 --wait=false && kubectl delete pod <release>-fluxdb-0`
   (the StatefulSet recreates both and it re-syncs). Those records are lost.

**Stale reads.** A follower answers from what it has applied. Under lag it returns older values;
route reads that need the latest value to the leader.

## Durability, in one paragraph
`--fsync always` fsyncs once per request batch before any reply: an acknowledged write
survives power loss. `everysec` (default) writes before replying (survives a process
crash or SIGTERM) but fsyncs about once a second, so **power loss or node failure can lose
up to roughly a second of acknowledged writes**. `no` leaves flushing to the OS.

## Known limitations (current milestone)
- Replication is asynchronous with a manual, pinned leader: a leader failure can lose acknowledged writes, and nothing fails over automatically (the Raft milestone changes this).
- No log compaction/snapshots: the WAL, start-up time and the time to bring up a new follower grow without bound.
- Idle client connections are closed after 5 s (clients must reconnect).
- `/metrics` is unauthenticated plain HTTP; restrict it with a NetworkPolicy if the
  namespace is shared.
- Data port has no authentication or TLS.
