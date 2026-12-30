<div align="center">

<img src="docs/banner.gif" alt="flux-db banner" width="100%">
 
# Flux DB
 
*A Redis-inspired key-value store, built from scratch in C++17.*
 
</div>

Every data structure is implemented by hand, no external dependencies.

The server handles multiple concurrent clients over TCP using a non-blocking, event-driven loop with `poll()`. A background thread pool handles slow work like large deletions and WAL fsync without stalling the main loop. Data survives restarts via a binary, CRC-checked write-ahead log (WAL).

**Supported commands:** `get` · `set` · `del` · `keys` · `pexpire` · `pttl` · `zadd` · `zrem` · `zscore` · `zquery` · `append` · `pexpireat`

---

## Demo

**[Try the live cluster](https://flux-db.onrender.com/)**: kill the leader and watch it recover.

![Three-node cluster](docs/cluster.png)
![Failover with one node down](docs/failover.png)
---

## How It Works

- **Incremental rehashing** - [`hashtable.cpp`](hashtable.cpp) maintains two hash tables simultaneously during resize. On each insert or lookup, it migrates a fixed batch of 128 keys from the old table to the new one, avoiding the latency spike of a full stop-the-world rehash.

- **[`container_of` macro](https://en.wikipedia.org/wiki/Offsetof)** - used throughout to recover a pointer to an enclosing struct from a pointer to an embedded member (e.g. `HNode`, `AVLNode`). This enables intrusive data structures where nodes carry no heap allocation of their own.

- **Intrusive linked list for idle timeouts** - [`list.h`](include/list.h) implements a doubly-linked list embedded directly into `Conn`. The server keeps connections sorted by last-active time so idle timeout checks are O(1): just inspect the head of the list.

- **Min-heap with stable back-references** - [`heap.cpp`](heap.cpp) stores a `size_t *ref` pointer alongside each heap value. When an item moves during sift-up or sift-down, it updates the back-reference in the owning `Entry`. This makes heap deletion by arbitrary position O(log n) without a secondary lookup.

- **Dual-timer design** - [`server.cpp`](server.cpp) uses two different timer mechanisms for two different purposes: a sorted linked list for idle connection timeouts (naturally ordered by insertion), and a min-heap for TTL expiry (arbitrary future times). The `next_timer_ms()` function checks both and passes the nearest deadline to `poll()`.

- **Non-blocking I/O with `poll()`** - the server uses [`fcntl` with `O_NONBLOCK`](https://man7.org/linux/man-pages/man2/fcntl.2.html) on all sockets and a single [`poll()`](https://man7.org/linux/man-pages/man2/poll.2.html) loop to multiplex reads, writes, and error conditions across all connections without threads.

- **Deferred deletion via thread pool** - large sorted sets (`ZSet` with over 1,000 entries) are deleted in a background thread to avoid stalling the event loop. Small structures are freed inline to avoid unnecessary context switches.

- **Write-ahead log with group commit** - [`wal.cpp`](wal.cpp) writes length-prefixed, CRC32-checked binary records (so any byte string is safe as a key or value). Commands are buffered while a batch of requests is parsed, then written with a single `write()` *before* any response for that batch is sent. `--fsync` selects durability: `always` fsyncs once per batch before replying, `everysec` (default) fsyncs from the thread pool about once a second, `no` leaves it to the OS. On startup a torn final record (a crash mid-append) is truncated; corruption anywhere else aborts startup instead of serving a partial history.

- **Replayable state changes** - only commands that succeeded *and* changed state are logged. TTLs are logged as absolute wall-clock deadlines (`PEXPIRE` is rewritten to `PEXPIREAT`), and key expiry is logged as a `del`, so replaying the log reproduces exactly the live state: deadlines don't restart and expired keys don't come back.

- **Sorted set implemented as AVL + hash map** - [`zset.cpp`](zset.cpp) maintains two parallel indexes per sorted set: an AVL tree keyed by `(score, name)` for range queries, and a hash map keyed by name for O(1) point lookups. Both share the same `ZNode` through embedded struct members.

- **`avl_offset` for O(log n) rank navigation** - [`avl.cpp`](avl.cpp) uses subtree size counts stored in each `AVLNode` to jump to any node by rank offset in O(log n) time, regardless of offset distance. This is used in `zquery` to support paginated range queries.

---

## Non-Obvious Technologies

- **[pthreads](https://man7.org/linux/man-pages/man7/pthreads.7.html)** - the thread pool in [`thread_pool.cpp`](thread_pool.cpp) uses `pthread_mutex_t` and `pthread_cond_t` directly rather than C++ `<thread>` or `<mutex>`. Workers block on a condition variable until work is enqueued.

- **[`poll(2)`](https://man7.org/linux/man-pages/man2/poll.2.html)** - used instead of `select` or `epoll`. Simpler to set up than `epoll` and portable across POSIX systems, at the cost of O(n) scan per wake-up.

- **[`CLOCK_MONOTONIC` via `clock_gettime`](https://man7.org/linux/man-pages/man2/clock_gettime.2.html)** - used for all timer logic instead of wall-clock time, so the server is immune to system time adjustments.

- **[AddressSanitizer and UBSan](https://clang.llvm.org/docs/AddressSanitizer.html)** - the `debug` Makefile target compiles with `-fsanitize=address,undefined` for catching memory errors and undefined behavior during development.

- **Python test harness** - [`tests/test_cmds.py`](tests/test_cmds.py) encodes expected client/server interactions as an inline shell-script-style transcript, then drives the compiled `client` binary with `subprocess` and diffs output.

---

## Installation

**Docker (recommended):**
```bash
docker run -d --name fluxdb -p 1234:1234 -v fluxdb-data:/data awwyan/fluxdb
docker exec fluxdb ./client set foo bar
```

**Binary (Linux x86_64):**

Download the latest release from the [releases page](https://github.com/ovenpickled/flux-db/releases).
```bash
tar -xzf fluxdb-v2.0.0-linux-x86_64.tar.gz
./server
```

**Build from source:**
```bash
git clone https://github.com/ovenpickled/flux-db
cd flux-db
make
./server
```

Once the server is running on port 1234, use the client to connect:
```bash
./client set foo bar
./client get foo
```

**Configuration** (flags override environment variables):

| Flag | Env | Default | |
|------|-----|---------|-|
| `--port N` | `FLUX_PORT` | `1234` | listen port |
| `--metrics-port N` | `FLUX_METRICS_PORT` | `9100` | plain-HTTP `/metrics`, `/healthz`, `/readyz` (`0` disables) |
| `--data-dir DIR` | `FLUX_DATA_DIR` | `.` | directory for `wal.log` (created if missing) |
| `--replicaof HOST:PORT` | `FLUX_REPLICAOF` | *(none)* | start as a read-only follower of that leader |
| `--node-id NAME` | `FLUX_NODE_ID` | hostname | name this node reports to its leader (metric label) |
| `--fsync always\|everysec\|no` | `FLUX_FSYNC` | `everysec` (`always` in Raft mode) | WAL durability |
| `--raft-id N` | `FLUX_RAFT_ID` | *(none)* | this node's id; turns on Raft mode |
| `--raft-peers 1=H:P,2=H:P,...` | `FLUX_RAFT_PEERS` | *(none)* | Raft address of every node, including this one |
| `--advertise HOST:PORT` | `FLUX_ADVERTISE` | `127.0.0.1:<port>` | client address given out in redirects |
| `--raft-tick-ms N` | `FLUX_RAFT_TICK_MS` | `100` | heartbeat every 2 ticks, election after 10-20 |
| `--raft-snapshot-entries N` | `FLUX_RAFT_SNAPSHOT_ENTRIES` | `10000` | snapshot and compact after this many applied entries (0: off) |
| `--raft-snapshot-bytes N` | `FLUX_RAFT_SNAPSHOT_BYTES` | `67108864` | ...or after this much log (0: off) |

The client reads `FLUX_HOST` / `FLUX_PORT` (default `127.0.0.1:1234`). It exits 0 on
a successful reply (including `(nil)`) and non-zero on a server error or network failure.

> **Upgrading:** the old text `aof.log` is not read. The server refuses to start on a file that isn't a Flux WAL rather than misparse it.

## Replication

Flux DB supports **asynchronous leader-follower replication**. Start a follower with
`--replicaof HOST:PORT`; it streams the leader's write-ahead log and keeps its own copy.

```bash
./server --port 1234 --data-dir /tmp/leader
./server --port 1235 --data-dir /tmp/f1 --metrics-port 9101 --replicaof 127.0.0.1:1234
FLUX_PORT=1235 ./client set a b      # (err) 5 not the leader; writes go to 127.0.0.1:1234
```

- **How it works.** The leader sends its log bytes as-is; the follower applies each record and
  stores the same bytes, so the two WAL files are byte-identical up to the follower's last index.
  A follower resumes from its own last index after a restart, and a brand-new follower replays
  the whole log. Records are CRC-checked again on arrival.
- **Handshake safety.** A follower sends its next index *and the CRC of its last record*. The
  leader refuses it if the follower is ahead of the leader or holds a different record at that
  index (logs have diverged), instead of silently "catching up" into corrupted data.
- **Roles at runtime.** `role` reports `[role, leader, last_index, followers|link_up, last_error]`.
  `replicaof no one` promotes a node to leader; `replicaof HOST PORT` makes it follow another.
- **Reads and writes.** Followers serve reads (which may be stale) and reject every write with
  error code 5 naming the leader. Only the leader expires keys; it logs a `del`, which the
  followers then apply.
- **Metrics.** `fluxdb_repl_*`: link state, applied index, lag in records (per follower on the
  leader), bytes streamed, apply errors, link resets.

**What this does *not* give you**:

- It is *asynchronous*: a write is acknowledged before any follower has it, so **if the leader
  dies, acknowledged writes that had not yet reached a follower are lost**.
- There is **no automatic failover**; promotion is a manual `replicaof no one`. A promoted
  follower may have missed writes the old leader acknowledged, and the old leader's extra
  records make it *diverge*, which the handshake detects and refuses (wipe it to re-sync).
- A follower that fails to apply a record stops replicating (and says so) rather than drifting.
- The log is never compacted yet, so a new follower replays the full history.

## Raft mode

Three or five nodes elect a leader. A write is appended to the log, stored durably by a
majority, then applied and answered. Reads are linearizable (ReadIndex). Followers reply
with error code 5 naming the leader.

```bash
P=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
for i in 1 2 3; do
  ./server --raft-id $i --raft-peers $P --port 123$i --metrics-port 910$i --data-dir data$i &
done
./client -p 1231 role
```

| Error code | Meaning | What a client should do |
|---|---|---|
| 5 | not the leader; nothing was executed | retry at the address in the message |
| 6 | unavailable; nothing was executed | retry, possibly on another node |
| 7 | leadership was lost; the write may or may not apply | read before retrying a non-idempotent write |

### Snapshots and log compaction

Each node periodically writes its whole state to `raft.snap` and drops the log that the
snapshot covers, keeping a quarter of the interval so a slightly slow follower can catch up
from the log. A follower that is further behind is sent the snapshot.

A snapshot is written on the event loop, so the node answers nothing while it runs. Measured
on one development container with 100-byte values: 11 ms at 10k keys, 0.1 s at 100k, 0.5 s at
500k. Well beyond that the pause can exceed the election timeout and cause leader changes;
raise `--raft-tick-ms` if so.

Limits: the cluster size is fixed, the dataset must fit in memory, a data directory cannot be
converted from standalone to Raft, and peer traffic is neither authenticated nor encrypted,
so keep the Raft port private. The Helm chart does not deploy Raft mode yet.

The core (`raft.cpp`) does no I/O. `make raft_sim && ./raft_sim` runs it through seeded
crashes and partitions, and `make raft-mutants` checks that the simulator catches planted bugs.

### Cost of consensus

Operations per second, with p99 latency in ms in brackets. One 12-CPU Linux machine,
8 client processes, 100-byte values. `python3 tools/raft_bench.py` reproduces it.

| Operation | Standalone, fsync everysec | Standalone, fsync always | Raft, 3 nodes |
|---|---|---|---|
| SET | 120,075 (0.14) | 1,559 (10.3) | 1,465 (10.4) |
| SET, pipeline 64 | 810,067 (1.03) | 84,934 (11.8) | 102,342 (10.9) |
| GET | 175,703 (0.08) | 176,579 (0.09) | 68,217 (0.17) |
| GET, pipeline 64 | 1,030,336 (0.64) | 1,030,534 (0.64) | 818,809 (0.81) |

Failover (kill -9 the leader until a write succeeds): median 1.28 s, max 1.75 s, 10 trials.

All three Raft nodes share one disk with no network between them, so a real cluster will differ.
The load generator is Python. Raft outpaces standalone `fsync always` on pipelined writes
probably because it shares one fsync across connections, which standalone mode does not yet do.

See also the [Raft runbook](docs/runbook-raft.md) and [future work](docs/future-work.md).

## Failure testing

[`jepsen/`](jepsen/README.md) is a Jepsen-style harness written in Go. It runs real server
processes under faults (`kill -9`, a partitioned or slow replication link, promoting a follower),
records every client operation, and uses [Porcupine](https://github.com/anishathalye/porcupine)
to check whether the history is linearizable.

```bash
make server && make jepsen
```

It currently confirms that acknowledged writes survive a crash and restart, and that
**asynchronous replication loses acknowledged writes on failover** and serves stale reads from
followers. Raft mode passes the same failover schedule, plus leader kills, partitions, pauses
and random faults on five nodes. Each run writes a timeline you can open in a browser.

## Benchmarks

Reproduce (and refresh the numbers below) with:

```bash
make server benchmark
python3 tools/run_benchmarks.py --update-readme README.md     # add --cpus 2,4,6 to pin cores
```

<!-- bench:start -->

**Throughput** (operations/second, pipeline depth 32, 50000 requests per operation, median of 5 runs, 100,000 random keys):

| Operation | default (`--fsync everysec`) | 8 clients | `--fsync always` | default + 1 follower attached |
|---|---|---|---|---|
| SET | 836k (794k-920k) | 1125k (1099k-1154k) | 44k (43k-45k) | 862k (837k-890k) |
| GET | 1377k (1263k-1578k) | 2293k (2030k-2308k) | 1493k (1284k-1544k) | 1408k (1174k-1547k) |
| ZADD | 768k (708k-795k) | 960k (954k-968k) | 43k (43k-44k) | 731k (642k-736k) |
| ZSCORE | 1500k (1287k-1657k) | 2365k (2175k-2424k) | 1528k (1259k-1603k) | 1497k (1341k-1576k) |

**Round-trip latency** (pipeline depth 1, single client, median of 5 runs, microseconds):

| Operation | p50 | p99 | p99.9 |
|---|---|---|---|
| SET | 14.4 | 23.1 | 43.8 |
| GET | 12.0 | 16.6 | 21.5 |
| ZADD | 14.8 | 22.0 | 37.6 |
| ZSCORE | 12.1 | 16.1 | 22.2 |

_Environment: AMD Ryzen 5 220 w/ Radeon 740M Graphics, 12 cores, Arch Linux, kernel 7.3.6-arch1-1, g++ (GCC) 16.2.1 20260810; commit `fe2ba08+local-changes`; data on `btrfs`; not pinned to cores. Ranges in parentheses are min-max over the runs. Client and servers share this one machine._

<!-- bench:end -->

How to read these numbers:

- Keys are drawn at random from a 100,000-key space and GET/ZSCORE run against a loaded dataset,
  so this is not the best case of hitting a single hot key.
- Throughput uses one connection with 32 requests in flight (and 8 connections in the second column).
  Latency is measured per request, in nanoseconds, from when its batch was sent to when its reply
  arrived. At depth 1 that is the true round trip; deeper pipelines add queueing, so latency is reported at depth 1.
- `--fsync always` fsyncs once per batch before any reply, so it measures your disk as much as the server.
  The default `everysec` writes before replying but fsyncs about once a second.
- The follower column attaches one follower on the same machine. The follower competes for CPU
  unless you pin cores with `--cpus`; the leader's own cost for replication is small (see `docs/`).
- Everything runs on one machine over loopback, so network latency is not included.

---

## Project Structure

```
ovenpickled-flux-db/
├── server.cpp
├── client.cpp
├── wal.cpp
├── metrics.cpp
├── avl.cpp
├── hashtable.cpp
├── heap.cpp
├── zset.cpp
├── thread_pool.cpp
├── Makefile
├── LICENSE
├── include/
├── tests/
└── docs/
```

**`include/`** - headers for all modules. `list.h` and `common.h` are header-only.

**`deploy/`** - Helm chart (StatefulSet, probes, ServiceMonitor, alert rules, Grafana dashboard) and a chart validator; see [`deploy/README.md`](deploy/README.md). **`docs/runbook.md`** - alerts and operating procedures.

**`tests/`** - five C++ unit test binaries (`test_avl`, `test_heap`, `test_offset`, `test_wal`, `test_metrics`) and Python integration tests that each spawn their own server: `test_cmds.py` (command transcript) and `test_persistence.py` (kill -9 recovery, torn/corrupt log handling, TTL and expiry replay, group commit), and `test_metrics.py` (metrics/health endpoints, SIGTERM shutdown, disconnect-mid-response regression). Run everything with `make test`.

---

## License

MIT - see [LICENSE](LICENSE).
