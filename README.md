<div align="center">

<img src="docs/banner.gif" alt="flux-db banner" width="100%">
 
# Flux DB
 
*A Redis-inspired key-value store, built from scratch in C++17.*
 
</div>

Every data structure is implemented by hand, no external dependencies.

The server handles multiple concurrent clients over TCP using a non-blocking, event-driven loop with `poll()`. A background thread pool handles slow work like large deletions and AOF flushing without stalling the main loop. Data survives restarts via a binary, CRC-checked write-ahead log (WAL).

**Supported commands:** `get` · `set` · `del` · `keys` · `pexpire` · `pttl` · `zadd` · `zrem` · `zscore` · `zquery` · `append` · `pexpireat`

---

## Demo

> 📹 _Terminal recording_
>
> ![Demo](docs/demo.gif)

> 🖼️ _Screenshots_
>
> ![Screenshot](docs/screenshot1.png)
> *SET · GET · TTL expiry · sorted set operations across a live server/client session*
> 
> ![Screenshot](docs/screenshot2.png)
> *Keys restored on startup via AOF replay*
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
docker pull awwyan/fluxdb
docker run -p 1234:1234 awwyan/fluxdb
```

**Binary (Linux x86_64):**

Download the latest release from the [releases page](https://github.com/ovenpickled/flux-db/releases).
```bash
tar -xzf fluxdb-v1.0.0-linux-x86_64.tar.gz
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
| `--fsync always\|everysec\|no` | `FLUX_FSYNC` | `everysec` | WAL durability |

The client reads `FLUX_HOST` / `FLUX_PORT` (default `127.0.0.1:1234`).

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

**What this does *not* give you** (that is what the Raft milestone is for):

- It is *asynchronous*: a write is acknowledged before any follower has it, so **if the leader
  dies, acknowledged writes that had not yet reached a follower are lost**.
- There is **no automatic failover**; promotion is a manual `replicaof no one`. A promoted
  follower may have missed writes the old leader acknowledged, and the old leader's extra
  records make it *diverge*, which the handshake detects and refuses (wipe it to re-sync).
- A follower that fails to apply a record stops replicating (and says so) rather than drifting.
- The log is never compacted yet, so a new follower replays the full history.

## Benchmarks

Benchmarked on localhost using a custom pipelined benchmark tool
(pipeline depth 32, 50,000 requests per operation).

| Operation | Throughput    | p50  | p99   |
|-----------|--------------|------|-------|
| SET       | 150k ops/sec | ~1µs | 84µs  |
| GET       | 110k ops/sec | ~1µs | 195µs |
| ZADD      | 149k ops/sec | ~1µs | 85µs  |
| ZSCORE    | 134k ops/sec | ~1µs | 77µs  |

93-99% of requests complete under 100µs.
SET includes AOF persistence overhead (fsync every second).

Environment: Arch Linux, Intel(R) Core(TM) i5-9300HF CPU @ 2.40GHz, single-threaded event loop.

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
