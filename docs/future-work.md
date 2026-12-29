# Future work

## Snapshots pause the server

A snapshot is serialized and written on the event loop: about 11 ms at 10k keys, 0.1 s at
100k and 0.5 s at 500k (100-byte values, one development container). Past roughly a million
keys this can exceed the 1-2 s election timeout and cause leader changes.

Candidate fix: `fork()` and write from the child (copy-on-write, as Redis does), then compact
the log when the child succeeds. The server is multithreaded, so the child must do as little
as possible.

## Raft

- Membership changes, so a node can be added or replaced safely.
- Authentication and encryption between peers.
- Stream snapshots from disk; today the sender and receiver hold them in memory.
- The demo, CLI client and libraries should follow leader redirects themselves.

## Deployment

- A Raft mode for the Helm chart, with a way for clients to find the leader.

## Standalone group commit

With `--fsync always`, standalone mode syncs once per connection read. Syncing once per
event-loop pass, before any replies are sent, should raise pipelined write throughput.
