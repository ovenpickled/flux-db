# Raft runbook

Alert rules: `deploy/monitoring/raft-alerts.yaml`. These steps are for a cluster you run by
hand or with your own tooling; the Helm chart does not deploy Raft mode yet. They have not
been rehearsed in a real incident.

## First look

For each node:

```bash
./client -p <port> role        # role, leader address, last log index, peers
curl -s <host>:<metrics-port>/metrics | grep -E '^fluxdb_(raft|repl_is_leader)'
```

A 3-node cluster works with 2 nodes. With 1 it stops serving, on purpose.

## FluxRaftNoLeader

1. Count the running nodes. Fewer than 2: restart them on their existing data directories.
2. All running but no leader: check that every node can reach every other node's Raft port,
   and that all were started with the same `--raft-peers`.
3. Read the logs. `raft.meta is unreadable` or `raft.snap is damaged` means that node will
   not start: see "Replacing a node's data".

## FluxRaftTwoLeaders

A cut-off leader steps down within a couple of election timeouts, so this should not last.
Check that the nodes agree on `--raft-peers` and that no two share a `--raft-id`.
Keep the data directories and logs of all nodes before restarting anything.

## FluxRaftPeerMissing

The cluster still works, with no spare. Restart the missing node or repair its network.

## FluxRaftLeaderFlapping

Usual causes: an overloaded or swapping host, slow fsync (check
`fluxdb_wal_fsync_duration_seconds`), or snapshot pauses close to the election timeout.
Raising `--raft-tick-ms` on all nodes tolerates longer stalls, at the cost of slower failover.

## FluxRaftNodeBehind

A node that is far behind receives a snapshot automatically; look for `installed snapshot`
in its log. If it keeps falling behind, its disk or network cannot keep up with the leader.

## FluxRaftWritesStuck

The leader accepted writes but cannot get a majority to store them. Treat it as
FluxRaftNoLeader, and check for a full disk. Clients that see error 7 must read before
retrying anything that is not safe to repeat.

## FluxRaftLogNotCompacting

Check that `--raft-snapshot-entries` and `--raft-snapshot-bytes` are not 0, and that the data
directory has free space for a snapshot plus a copy of the remaining log.

## FluxRaftSnapshotSlow

The server answers nothing while it writes a snapshot. A larger `--raft-snapshot-entries`
makes pauses rarer, not shorter. Raise `--raft-tick-ms` if they cause leader changes.

## Replacing a node's data

Deleting a data directory also deletes that node's vote, so it could vote twice in one term.
Prefer restoring the disk. If it is truly lost:

1. Confirm the other two nodes are healthy and the same node has led them for several minutes.
2. Start the node with the same `--raft-id` and an empty data directory.
3. Do not restart the other two until `fluxdb_raft_applied_index` has caught up.

Never do this to two nodes. If a majority has lost its data, there is no safe automatic
recovery: restore from backup and accept that writes after the backup are gone.

## Backup

Stop one follower, copy its whole data directory (`raft.meta`, `raft.snap`, `wal.log`),
and start it again. The other two keep serving.
