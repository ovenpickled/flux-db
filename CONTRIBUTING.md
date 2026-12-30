# Contributing to Flux DB

Thanks for wanting to help. Small fixes are as welcome as big features.

## Getting started

You need Linux, `g++` with C++17, `make` and Python 3. The fault tests also need Go.

```bash
git clone https://github.com/ovenpickled/flux-db
cd flux-db
make
make test
```

Some tests also need the Python package `prometheus_client`.

## Where things live

| Path | What it is |
|---|---|
| `server.cpp` | event loop, commands, replication and the Raft glue |
| `raft.cpp`, `include/raft.h` | the Raft core: no I/O, no clocks, no threads |
| `wal.cpp` | the write-ahead log |
| `tests/raft_sim.cpp` | deterministic simulator for the Raft core |
| `jepsen/` | fault tests against real processes (Go, Porcupine) |
| `demo/` | the live web demo |

## Before you open a pull request

| If you changed | Also run |
|---|---|
| anything | `make test` |
| the Raft core | `./raft_sim --seeds 30000` and `make raft-mutants` |
| the server, WAL or replication | `make jepsen` |
| memory handling | `make debug && make test` (sanitizers) |

- One change per pull request, with a short note on why.
- A bug fix comes with a test that fails without it.
- No new dependencies in the server.
- If the simulator or harness fails, include the seed in your report.

## Finding something to do

Look for issues labelled `good first issue`, or read `docs/future-work.md`. For anything large,
open an issue first so we can agree on the approach.

## Reporting bugs

Include what you did, what you expected, what happened, your OS and compiler, and the server log.
For security problems, please use GitHub's private vulnerability reporting instead of a public
issue.
