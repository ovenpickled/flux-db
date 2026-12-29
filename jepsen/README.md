# flux-jepsen: failure testing for Flux DB

A Jepsen-style test: start real `./server` processes, run concurrent clients against them
while injecting faults, record every operation, and ask
[Porcupine](https://github.com/anishathalye/porcupine) (the linearizability checker used by
etcd and TiDB) whether the recorded history could have come from a correct register.

It is *Jepsen-style*, not Jepsen: the real framework is Clojure and drives machines over SSH.
This harness is a single Go program on one machine, with the same ideas: a history of
operations with invocation/completion times, a nemesis that breaks things on a schedule, and
a model-based checker.

```bash
make server
make jepsen-test        # unit tests of the pieces (protocol, proxy, checker)
make jepsen             # run every scenario; non-zero exit if any result is not what was expected
cd jepsen && go run . -scenario failover-async -v     # one scenario, with the fault timeline
```

Results (per scenario, in `jepsen/results/<name>/`): `timeline.html` (open it in a browser: it
shows every operation as a bar on a timeline and, for a violation, the part that cannot be
ordered), `history.json`, `run.log`, and the servers' own logs.

## Scenarios

Each scenario states what the checker is *expected* to say. A scenario that should find a
problem but doesn't would mean the harness cannot see it, so both outcomes are tested.

| Scenario | Fault | Expected |
|---|---|---|
| `control` | none | linearizable (the harness must not invent problems) |
| `leader-crash-restart` | `kill -9` the leader, restart it on the same data directory | linearizable: acknowledged writes survive a crash |
| `failover-async` | cut the replication link, keep writing to the leader, `kill -9` it, promote the follower | **violation**: asynchronous replication loses acknowledged writes |
| `stale-follower-reads` | read from the follower over a slow replication link | **violation**: follower reads are stale |
| `raft-control` | none, 3 nodes | linearizable |
| `raft-leader-kill` | `kill -9` the leader three times | linearizable |
| `raft-leader-partition` | cut the leader off | linearizable, and the majority keeps committing |
| `raft-failover` | the `failover-async` schedule, no wipe | linearizable |
| `raft-leader-pause` | `SIGSTOP` and cut off the leader, wake it with reads waiting | linearizable: no stale reads |
| `raft-chaos` | 5 nodes, random kills and isolations | linearizable |
| `raft-snapshot` | a follower misses thousands of writes | linearizable, caught up by snapshot, logs bounded |
| `raft-snapshot-chaos` | `raft-chaos` while compacting every 20 entries | linearizable |

Raft scenarios also require a write to commit after healing. Unknown writes whose value no
read ever returned are left out of the check, which cannot change the verdict.

## How a history is recorded

Clients do `set key value` (values are unique per write, so any lost or stale value can be
traced) and `get key` on a few contended keys. For each operation:

- the server answered: recorded with its invoke and return times;
- the request was never sent (connection refused) or the server said "not leader": **dropped**,
  because it definitely did not happen;
- a **write** was sent but never answered (timeout, connection reset): recorded as *unknown*,
  which the checker treats as "may take effect at any time from now until the end";
- a **read** that never answered is dropped: it tells us nothing.

After the faults heal, every key is read once from the leader, which is the cheapest way to
catch a write that was acknowledged and then lost.

A lost write can only be *detected* if someone reads the stale value before a later write
covers it up. After a failover the workload therefore briefly turns into reads only, like an
operator checking the data. Without that, one run in five was linearizable by luck.

## How the faults work

Followers replicate through a small TCP proxy (`proxy.go`); Raft clusters use one proxy per
direction between each pair of nodes, and clients still reach a cut-off node. `Block()` is a partition: nothing
crosses the link, and **bytes that were "in flight" are lost if the sender dies while it is
blocked**, just as they would be on a real network. `SetDelay()` makes the link slow while
preserving order. This is a deterministic way to create replication lag, instead of hoping to
catch a race.

The `failover-async` run prints the independent evidence for its verdict: the leader's log
length when it was killed versus the follower's length at promotion. The difference is the
number of acknowledged writes that existed only on the dead leader.

## What this does not test

- **Power loss.** `kill -9` stops the process but the operating system keeps its page cache,
  so unsynced data survives. Whether `--fsync everysec` loses a second of writes on power loss
  needs a fault-injecting filesystem (for example LazyFS), not a process kill.
- **Partitions between clients and servers.** Only links between servers are faulty.
- **Multi-key behaviour.** Each key is checked as its own register; there are no transactions
  to check. Only `set` and `get` are exercised, not `del`, `append`, TTLs or sorted sets.
- **Scale.** Five clients on three keys for several seconds: enough to expose these bugs, far
  from a soak test.
- **Clock behaviour.** Timestamps come from the harness's own monotonic clock.

A passing run is evidence, not proof: Porcupine proves a *recorded* history is linearizable,
not that every possible history is.

## How the harness itself is tested

`make jepsen-test` runs unit tests with known answers: a stale read, a lost write and an
unwritten value must be rejected; concurrent reads, unknown writes and independent keys must be
accepted. Also tested: the wire protocol, the "sent or not sent" distinction that decides
whether a failed request is dropped or recorded as unknown, and the proxy's partition and delay
semantics. Breaking the proxy, the model, or the server's logging on purpose makes the matching
tests or scenarios fail.
