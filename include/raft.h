#pragma once

// Raft consensus core for Flux DB.
//
// Pure state machine: no sockets, files, threads or clocks. The caller drives it
// with tick() / step() / propose() and carries out the work it returns. The same
// code therefore runs in the server and in the deterministic simulator
// (tests/raft_sim.cpp).
//
// Driving contract, after any batch of tick/step/propose/read_index calls:
//
//   while (node.has_ready()) {
//     raft::Ready rd = node.take_ready();
//     1. persist rd.hard_state and rd.entries, and fsync
//     2. send rd.messages               (never before step 1)
//     3. apply rd.committed in order, then answer rd.reads
//     node.advance();
//   }
//
// No other call may be made between take_ready() and advance().
//
// Included: PreVote, CheckQuorum, no-op on election, fast log backtracking,
// ReadIndex, log compaction and InstallSnapshot. Not included: membership changes.
//
// Snapshots: the core never looks inside one. Once the caller has durably saved
// its state as of an applied index, it calls compact(). When a follower needs
// entries that are gone, a Snapshot message is emitted with no data; the caller
// attaches the saved bytes before sending. On the receiving side they come back
// in Ready::snapshot_data, to be saved and loaded before anything else.

#include <stddef.h>
#include <stdint.h>
#include <set>
#include <string>
#include <vector>

namespace raft {

typedef uint32_t NodeId;            // 0 means "none"

enum EntryType : uint8_t { ENTRY_CMD = 1, ENTRY_NOOP = 2 };

struct Entry {
  uint64_t index = 0;
  uint64_t term = 0;
  uint8_t type = ENTRY_CMD;
  std::string data;                 // opaque to Raft
};

enum class MsgType : uint8_t {
  PreVote, PreVoteResp, Vote, VoteResp, Append, AppendResp, Snapshot,
};

struct Message {
  MsgType type = MsgType::Append;
  NodeId from = 0;
  NodeId to = 0;
  uint64_t term = 0;
  // Vote / PreVote: the candidate's last entry.
  // Append: the entry preceding `entries`.
  // AppendResp: index is the rejected prev index (when !ok).
  uint64_t log_index = 0;
  uint64_t log_term = 0;
  bool ok = false;                  // vote granted / append accepted
  uint64_t commit = 0;              // Append: leader's commit index
  uint64_t match = 0;               // AppendResp ok: highest index now matching
  uint64_t hint = 0;                // AppendResp !ok: where to retry from
  uint64_t seq = 0;                 // ReadIndex round, echoed by the follower
  std::vector<Entry> entries;
  std::string snapshot;             // Snapshot: filled in by the caller
};

struct SnapshotMeta {               // a position in the log
  uint64_t index = 0;
  uint64_t term = 0;
};

// What a restarting node should load. `records` is the stored log in order; once
// compacted, its first record only marks the position the log starts after.
struct Recovered {
  bool ok = false;                  // false: storage is inconsistent
  bool reset_log = false;           // the log is behind the snapshot: replace it
  SnapshotMeta base;
  std::vector<Entry> log;
};
Recovered recover(const SnapshotMeta &snapshot, const std::vector<Entry> &records);

struct HardState {                  // must survive restarts
  uint64_t term = 0;
  NodeId voted_for = 0;
};

struct ReadState {                  // a read is safe once applied >= index
  uint64_t ctx = 0;
  uint64_t index = 0;
};

struct Ready {
  bool save_hard_state = false;
  HardState hard_state;
  // If set: durably replace state and log with this snapshot, before `entries`.
  bool has_snapshot = false;
  SnapshotMeta snapshot;
  std::string snapshot_data;
  // If non-empty: discard the stored log from entries[0].index on, then append.
  std::vector<Entry> entries;
  std::vector<Message> messages;
  std::vector<Entry> committed;
  std::vector<ReadState> reads;
};

struct Config {
  NodeId id = 0;
  std::vector<NodeId> peers;        // every voter, including `id`
  uint32_t election_ticks = 10;     // timeout is random in [n, 2n)
  uint32_t heartbeat_ticks = 2;
  uint32_t max_batch = 64;          // entries per Append
  size_t max_batch_bytes = 1 << 20; // ...and roughly this much data (>= 1 entry)
  uint64_t seed = 1;                // for election timeout jitter
  uint32_t snapshot_retry_ticks = 50;  // resend an unanswered snapshot after this
};

enum class Role : uint8_t { Follower, PreCandidate, Candidate, Leader };

class Node {
 public:
  // `log` holds the persisted entries following `base`, without gaps.
  // `snapshot` is the saved state the caller has loaded (base <= snapshot).
  Node(const Config &cfg, const HardState &hs, const std::vector<Entry> &log,
       const SnapshotMeta &snapshot = SnapshotMeta(), const SnapshotMeta &base = SnapshotMeta());

  // The caller has durably saved its state as of `index` (already applied and
  // advanced). Entries up to index - keep are forgotten; `keep` of them stay so
  // that a slightly slow follower doesn't need the whole snapshot.
  void compact(uint64_t index, uint64_t keep);

  void tick();
  void step(const Message &m);
  // Leader only. Returns the entry's index, or 0 if this node is not leader.
  // A non-zero result does NOT mean committed: wait to see (index, term) in
  // Ready::committed. If another term shows up at that index, it was lost.
  uint64_t propose(const std::string &data);
  // Ask for a linearizable read point. False if this node cannot serve it now.
  // Accepted requests are silently dropped if leadership is lost, so the caller
  // must time them out (or fail them when role() changes).
  bool read_index(uint64_t ctx);

  bool has_ready() const;
  Ready take_ready();
  void advance();

  NodeId id() const { return cfg_.id; }
  Role role() const { return role_; }
  NodeId leader() const { return leader_; }
  uint64_t term() const { return term_; }
  uint64_t commit_index() const { return commit_; }
  uint64_t last_index() const { return base_.index + log_.size(); }
  const SnapshotMeta &snapshot() const { return snap_; }
  const SnapshotMeta &base() const { return base_; }   // log() starts after this
  uint64_t term_at(uint64_t index) const;
  const std::vector<Entry> &log() const { return log_; }

 private:
  struct Peer {
    NodeId id = 0;
    uint64_t next = 1;
    uint64_t match = 0;
    uint64_t seq_acked = 0;
    bool active = false;            // answered since the last quorum check
    bool send = false;              // an Append is due
    uint32_t snapshot_wait = 0;     // ticks before a snapshot may be resent
  };
  struct PendingRead { uint64_t ctx, index, seq; };

  size_t quorum() const;
  uint64_t random();
  void reset_timer();
  void become_follower(uint64_t term, NodeId leader);
  void campaign(bool pre);
  void become_leader();
  void append_local(uint8_t type, const std::string &data);
  void mark_unstable(uint64_t index);
  void broadcast();
  bool maybe_commit();
  void check_reads();
  bool log_up_to_date(uint64_t index, uint64_t term) const;
  Message make(MsgType type, NodeId to, uint64_t term) const;
  Message make_append(const Peer &p) const;
  void handle_vote_request(const Message &m);
  void handle_vote_response(const Message &m);
  void handle_append(const Message &m);
  void handle_append_response(const Message &m);
  void handle_snapshot(const Message &m);
  const Entry &entry(uint64_t index) const { return log_[index - base_.index - 1]; }

  Config cfg_;
  uint64_t rng_;

  uint64_t term_ = 0;
  NodeId voted_for_ = 0;
  std::vector<Entry> log_;          // log_[i] has index base_.index + 1 + i
  SnapshotMeta base_;
  SnapshotMeta snap_;               // base_.index <= snap_.index <= applied_
  bool install_ = false;            // a received snapshot awaits the caller
  std::string install_data_;

  Role role_ = Role::Follower;
  NodeId leader_ = 0;
  uint64_t commit_ = 0;
  uint64_t applied_ = 0;            // handed out in Ready::committed

  uint32_t elapsed_ = 0;
  uint32_t timeout_ = 0;
  uint32_t heartbeat_elapsed_ = 0;

  std::set<NodeId> votes_;
  std::vector<Peer> peers_;         // everyone but us

  uint64_t unstable_ = 0;           // first index not yet handed out to persist
  uint64_t persisted_ = 0;          // highest index known to be durable
  uint64_t persisting_ = 0;         // becomes persisted_ on advance()
  HardState saved_;                 // last hard state handed out

  uint64_t seq_ = 0;
  std::vector<PendingRead> pending_reads_;
  std::vector<ReadState> ready_reads_;
  std::vector<Message> msgs_;
};

}  // namespace raft
