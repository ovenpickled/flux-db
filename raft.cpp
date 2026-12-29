#include <assert.h>
#include <algorithm>

#include "include/raft.h"

// The RAFT_MUTANT_* switches plant known Raft bugs. `make raft-mutants` builds
// each one and requires the simulator to catch it, which proves the invariant
// checks can actually fail. They are never defined in normal builds.

namespace raft {

Recovered recover(const SnapshotMeta &snapshot, const std::vector<Entry> &records) {
  Recovered r;
  size_t first = 0;
  if (!records.empty() && records[0].index > 1) {
    r.base.index = records[0].index;
    r.base.term = records[0].term;
    first = 1;
  }
  if (r.base.index > snapshot.index) return r;   // entries are gone and nothing covers them
  r.log.assign(records.begin() + first, records.end());
  uint64_t last = r.base.index + r.log.size();
  uint64_t term = 0;
  if (snapshot.index == r.base.index) term = r.base.term;
  else if (snapshot.index <= last) term = r.log[snapshot.index - r.base.index - 1].term;
  // a crash between saving a received snapshot and replacing the log
  if (snapshot.index > 0 && (snapshot.index > last || term != snapshot.term)) {
    r.reset_log = true;
    r.base = snapshot;
    r.log.clear();
  }
  r.ok = true;
  return r;
}

Node::Node(const Config &cfg, const HardState &hs, const std::vector<Entry> &log,
           const SnapshotMeta &snapshot, const SnapshotMeta &base)
    : cfg_(cfg), rng_(cfg.seed), term_(hs.term), voted_for_(hs.voted_for), log_(log),
      base_(base), snap_(snapshot) {
  assert(cfg_.id != 0);
  assert(cfg_.heartbeat_ticks > 0 && cfg_.election_ticks > cfg_.heartbeat_ticks);
  assert(cfg_.max_batch > 0);
  for (size_t i = 0; i < log_.size(); ++i) assert(log_[i].index == base_.index + 1 + i);
  assert(base_.index <= snap_.index && snap_.index <= last_index());
  commit_ = applied_ = snap_.index;       // a snapshot only ever covers applied entries
  for (NodeId p : cfg_.peers) {
    if (p == cfg_.id) continue;
    Peer peer;
    peer.id = p;
    peers_.push_back(peer);
  }
  assert(peers_.size() + 1 == cfg_.peers.size());
  persisted_ = persisting_ = last_index();
  saved_ = hs;
  reset_timer();
}

size_t Node::quorum() const {
#ifdef RAFT_MUTANT_SMALL_QUORUM
  return cfg_.peers.size() / 2;
#else
  return cfg_.peers.size() / 2 + 1;
#endif
}

uint64_t Node::random() {           // splitmix64: identical on every platform
  uint64_t z = (rng_ += 0x9E3779B97F4A7C15ull);
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
  return z ^ (z >> 31);
}

void Node::reset_timer() {
  elapsed_ = 0;
  timeout_ = cfg_.election_ticks + (uint32_t)(random() % cfg_.election_ticks);
}

uint64_t Node::term_at(uint64_t index) const {
  if (index == base_.index) return base_.term;
  if (index < base_.index || index > last_index()) return 0;
  return entry(index).term;
}

bool Node::log_up_to_date(uint64_t index, uint64_t term) const {
#ifdef RAFT_MUTANT_VOTE_ANY_LOG
  (void)index; (void)term;
  return true;
#else
  uint64_t mine = term_at(last_index());
  return term > mine || (term == mine && index >= last_index());
#endif
}

Message Node::make(MsgType type, NodeId to, uint64_t term) const {
  Message m;
  m.type = type;
  m.from = cfg_.id;
  m.to = to;
  m.term = term;
  return m;
}

// ---- roles ------------------------------------------------------------------

void Node::become_follower(uint64_t term, NodeId leader) {
  if (term > term_) {
    term_ = term;
    voted_for_ = 0;
  }
  role_ = Role::Follower;
  leader_ = leader;
  pending_reads_.clear();
  for (Peer &p : peers_) p.send = false;
  reset_timer();
}

// PreVote first asks "could I win?" without touching our term, so a node cut off
// from the cluster cannot inflate terms and depose a healthy leader on return.
void Node::campaign(bool pre) {
  leader_ = 0;
  pending_reads_.clear();
  votes_.clear();
  votes_.insert(cfg_.id);
  reset_timer();
  if (pre) {
    role_ = Role::PreCandidate;
  } else {
    role_ = Role::Candidate;
    term_++;
    voted_for_ = cfg_.id;
  }
  if (votes_.size() >= quorum()) {
    if (pre) campaign(false); else become_leader();
    return;
  }
  for (const Peer &p : peers_) {
    Message m = make(pre ? MsgType::PreVote : MsgType::Vote, p.id, pre ? term_ + 1 : term_);
    m.log_index = last_index();
    m.log_term = term_at(last_index());
    msgs_.push_back(m);
  }
}

void Node::become_leader() {
  role_ = Role::Leader;
  leader_ = cfg_.id;
  elapsed_ = 0;
  heartbeat_elapsed_ = 0;
  for (Peer &p : peers_) {
    p.next = last_index() + 1;
    p.match = 0;
    p.seq_acked = 0;
    p.active = false;
    p.snapshot_wait = 0;
  }
  // Entries from older terms only commit once an entry of this term does (5.4.2).
  append_local(ENTRY_NOOP, std::string());
  broadcast();
}

// ---- log --------------------------------------------------------------------

void Node::mark_unstable(uint64_t index) {
  if (unstable_ == 0 || index < unstable_) unstable_ = index;
  persisted_ = std::min(persisted_, index - 1);
}

void Node::append_local(uint8_t type, const std::string &data) {
  Entry e;
  e.index = last_index() + 1;
  e.term = term_;
  e.type = type;
  e.data = data;
  log_.push_back(e);
  mark_unstable(e.index);
}

void Node::broadcast() {
  for (Peer &p : peers_) p.send = true;
}

Message Node::make_append(const Peer &p) const {
  Message m = make(MsgType::Append, p.id, term_);
  m.log_index = p.next - 1;
  m.log_term = term_at(p.next - 1);
  m.commit = commit_;
  m.seq = seq_;
  if (p.next <= base_.index) {          // heartbeat while the snapshot is on its way
    m.log_index = base_.index;
    m.log_term = base_.term;
    return m;
  }
  uint64_t end = std::min<uint64_t>(last_index(), p.next - 1 + cfg_.max_batch);
  size_t bytes = 0;
  for (uint64_t i = p.next; i <= end; ++i) {
    bytes += entry(i).data.size();
    if (!m.entries.empty() && bytes > cfg_.max_batch_bytes) break;
    m.entries.push_back(entry(i));
  }
  return m;
}

bool Node::maybe_commit() {
  for (uint64_t n = last_index(); n > commit_; --n) {
#ifndef RAFT_MUTANT_COMMIT_OLD_TERM
    if (term_at(n) != term_) break;       // never count replicas of an old term
#endif
    size_t count = persisted_ >= n ? 1 : 0;   // our own copy counts only once durable
    for (const Peer &p : peers_) count += p.match >= n ? 1 : 0;
    if (count >= quorum()) {
      commit_ = n;
      return true;
    }
  }
  return false;
}

// ---- client requests ---------------------------------------------------------

uint64_t Node::propose(const std::string &data) {
  if (role_ != Role::Leader) return 0;
  append_local(ENTRY_CMD, data);
  broadcast();
  return last_index();
}

bool Node::read_index(uint64_t ctx) {
  // Until an entry of our own term commits, commit_ may lag behind what an
  // earlier leader already acknowledged.
  if (role_ != Role::Leader || term_at(commit_) != term_) return false;
#ifdef RAFT_MUTANT_STALE_READ
  ready_reads_.push_back(ReadState{ctx, commit_});
#else
  pending_reads_.push_back(PendingRead{ctx, commit_, ++seq_});
  broadcast();
  check_reads();
#endif
  return true;
}

// A read is safe once a majority answered a message sent after it arrived:
// that proves no newer leader existed at that moment.
void Node::check_reads() {
  size_t done = 0;
  for (; done < pending_reads_.size(); ++done) {
    const PendingRead &r = pending_reads_[done];
    size_t count = 1;
    for (const Peer &p : peers_) count += p.seq_acked >= r.seq ? 1 : 0;
    if (count < quorum()) break;
    ready_reads_.push_back(ReadState{r.ctx, r.index});
  }
  pending_reads_.erase(pending_reads_.begin(), pending_reads_.begin() + done);
}

// ---- time and messages -------------------------------------------------------

void Node::tick() {
  elapsed_++;
  if (role_ != Role::Leader) {
    if (elapsed_ >= timeout_) campaign(true);
    return;
  }
  // CheckQuorum: a leader that lost contact with the majority steps down.
  if (elapsed_ >= cfg_.election_ticks) {
    elapsed_ = 0;
    size_t count = 1;
    for (Peer &p : peers_) {
      count += p.active ? 1 : 0;
      p.active = false;
    }
    if (count < quorum()) {
      become_follower(term_, 0);
      return;
    }
  }
  for (Peer &p : peers_) {
    if (p.snapshot_wait > 0) p.snapshot_wait--;
  }
  if (++heartbeat_elapsed_ >= cfg_.heartbeat_ticks) {
    heartbeat_elapsed_ = 0;
    broadcast();
  }
}

void Node::step(const Message &m) {
  if (m.to != cfg_.id) return;
  bool vote_request = m.type == MsgType::PreVote || m.type == MsgType::Vote;

  if (m.term > term_) {
    // Leader stickiness: ignore elections while we are hearing from a leader.
    if (vote_request && leader_ != 0 && elapsed_ < cfg_.election_ticks) return;
    // A pre-vote, or a granted reply to one, names a term nobody is in yet.
    bool hypothetical = m.type == MsgType::PreVote || (m.type == MsgType::PreVoteResp && m.ok);
    if (!hypothetical) become_follower(m.term, m.type == MsgType::Append || m.type == MsgType::Snapshot ? m.from : 0);
  } else if (m.term < term_) {
    // Tell a stale sender about the newer term.
    if (m.type == MsgType::Append || m.type == MsgType::Snapshot) msgs_.push_back(make(MsgType::AppendResp, m.from, term_));
    if (m.type == MsgType::PreVote) msgs_.push_back(make(MsgType::PreVoteResp, m.from, term_));
    return;
  }

  switch (m.type) {
    case MsgType::PreVote:
    case MsgType::Vote:        handle_vote_request(m); break;
    case MsgType::PreVoteResp:
    case MsgType::VoteResp:    handle_vote_response(m); break;
    case MsgType::Append:      handle_append(m); break;
    case MsgType::AppendResp:  handle_append_response(m); break;
    case MsgType::Snapshot:    handle_snapshot(m); break;
  }
}

void Node::handle_vote_request(const Message &m) {
  bool fresh = log_up_to_date(m.log_index, m.log_term);
  if (m.type == MsgType::PreVote) {
    bool grant = m.term > term_ && fresh;
    Message r = make(MsgType::PreVoteResp, m.from, grant ? m.term : term_);
    r.ok = grant;
    msgs_.push_back(r);
    return;
  }
  bool grant = (voted_for_ == 0 || voted_for_ == m.from) && fresh;
  if (grant) {
    voted_for_ = m.from;
    elapsed_ = 0;
  }
  Message r = make(MsgType::VoteResp, m.from, term_);
  r.ok = grant;
  msgs_.push_back(r);
}

void Node::handle_vote_response(const Message &m) {
  if (!m.ok) return;
  bool pre = m.type == MsgType::PreVoteResp;
  if (pre && (role_ != Role::PreCandidate || m.term != term_ + 1)) return;
  if (!pre && (role_ != Role::Candidate || m.term != term_)) return;
  votes_.insert(m.from);
  if (votes_.size() < quorum()) return;
  if (pre) campaign(false); else become_leader();
}

void Node::handle_append(const Message &m) {
  assert(role_ != Role::Leader);      // two leaders in one term is impossible
  if (role_ != Role::Follower) become_follower(term_, m.from);
  leader_ = m.from;
  elapsed_ = 0;

  Message r = make(MsgType::AppendResp, m.from, term_);
  r.seq = m.seq;
  uint64_t prev = m.log_index;
  // Below our base everything is committed, so it matches by definition.
  if (prev >= base_.index && (prev > last_index() || term_at(prev) != m.log_term)) {
    r.log_index = prev;
    if (prev > last_index()) {
      r.hint = last_index() + 1;
    } else {                          // skip the whole conflicting term at once
      uint64_t i = prev;
      while (i > commit_ + 1 && term_at(i - 1) == term_at(prev)) --i;
      r.hint = i;
    }
    msgs_.push_back(r);
    return;
  }

  for (const Entry &e : m.entries) {
    if (e.index <= base_.index) continue;
#ifdef RAFT_MUTANT_ALWAYS_TRUNCATE
    if (e.index <= last_index()) {
#else
    if (e.index <= last_index() && term_at(e.index) != e.term) {
#endif
      // A conflict: drop it and everything after. A delayed Append that merely
      // repeats entries we already have must never shorten the log.
      log_.resize(e.index - base_.index - 1);
    }
    if (e.index == last_index() + 1) {
      log_.push_back(e);
      mark_unstable(e.index);
    }
  }
  r.ok = true;
  r.match = std::max<uint64_t>(prev + m.entries.size(), base_.index);
  commit_ = std::max(commit_, std::min(m.commit, r.match));
  msgs_.push_back(r);
}

void Node::handle_snapshot(const Message &m) {
  assert(role_ != Role::Leader);
  if (role_ != Role::Follower) become_follower(term_, m.from);
  leader_ = m.from;
  elapsed_ = 0;

  Message r = make(MsgType::AppendResp, m.from, term_);
  r.seq = m.seq;
  r.ok = true;
  r.match = m.log_index;
#ifndef RAFT_MUTANT_SNAPSHOT_REWINDS
  if (m.log_index <= commit_) {          // old or repeated: never go backwards
    r.match = commit_;
  } else
#endif
  if (term_at(m.log_index) == m.log_term) {
    commit_ = std::max(commit_, m.log_index);   // we have the entries: just apply them
  } else {
    log_.clear();
    base_.index = m.log_index;
    base_.term = m.log_term;
    snap_ = base_;
    commit_ = applied_ = persisted_ = persisting_ = m.log_index;
    unstable_ = 0;
    install_ = true;
    install_data_ = m.snapshot;
  }
  msgs_.push_back(r);
}

void Node::compact(uint64_t index, uint64_t keep) {
  assert(index <= applied_ && index <= persisted_);
  if (index <= snap_.index) return;
  snap_.term = term_at(index);
#ifdef RAFT_MUTANT_WRONG_SNAPSHOT_TERM
  snap_.term = term_;
#endif
  snap_.index = index;
  uint64_t cut = index > keep ? index - keep : 0;
  if (cut <= base_.index) return;
  uint64_t cut_term = cut == index ? snap_.term : term_at(cut);
  log_.erase(log_.begin(), log_.begin() + (cut - base_.index));
  base_.index = cut;
  base_.term = cut_term;
}

void Node::handle_append_response(const Message &m) {
  if (role_ != Role::Leader) return;
  for (Peer &p : peers_) {
    if (p.id != m.from) continue;
    p.active = true;
    p.seq_acked = std::max(p.seq_acked, m.seq);
    if (m.ok) {
      if (m.match > p.match) {
        p.match = m.match;
        p.next = std::max(p.next, m.match + 1);
        if (p.match >= base_.index) p.snapshot_wait = 0;
        if (maybe_commit()) broadcast();
        if (p.next <= last_index()) p.send = true;
      }
    } else if (m.log_index >= p.match && m.log_index < p.next) {   // not stale
      p.next = std::max(p.match + 1, std::min(m.hint, m.log_index));
      p.send = true;
    }
    check_reads();
    return;
  }
}

// ---- handing work to the caller ---------------------------------------------

bool Node::has_ready() const {
  if (term_ != saved_.term || voted_for_ != saved_.voted_for) return true;
  if (install_ || unstable_ != 0 || !msgs_.empty() || !ready_reads_.empty()) return true;
  if (commit_ > applied_) return true;
  for (const Peer &p : peers_) {
    if (p.send) return true;
  }
  return false;
}

Ready Node::take_ready() {
  Ready rd;
  if (term_ != saved_.term || voted_for_ != saved_.voted_for) {
    saved_.term = term_;
    saved_.voted_for = voted_for_;
    rd.save_hard_state = true;
    rd.hard_state = saved_;
  }
  if (install_) {
    install_ = false;
    rd.has_snapshot = true;
    rd.snapshot = snap_;
    rd.snapshot_data.swap(install_data_);
  }
  if (unstable_ != 0) {
    for (uint64_t i = unstable_; i <= last_index(); ++i) rd.entries.push_back(entry(i));
    unstable_ = 0;
  }
  persisting_ = last_index();
  // Appends are built here, so many proposals in one batch share one message.
  rd.messages.swap(msgs_);
  for (Peer &p : peers_) {
    if (p.send && role_ == Role::Leader) {
      if (p.next <= base_.index && p.snapshot_wait == 0) {
        // the entries it needs are compacted away
        Message m = make(MsgType::Snapshot, p.id, term_);
        m.log_index = snap_.index;
        m.log_term = snap_.term;
        m.seq = seq_;
        rd.messages.push_back(m);
        p.snapshot_wait = cfg_.snapshot_retry_ticks;
        p.send = false;
        continue;
      }
      rd.messages.push_back(make_append(p));
      // Pipeline: assume it arrives, so the next batch doesn't resend these. A
      // lost message makes the follower reject the next one, which rewinds us.
      p.next += rd.messages.back().entries.size();
    }
    p.send = false;
  }
  while (applied_ < commit_) rd.committed.push_back(entry(++applied_));
  rd.reads.swap(ready_reads_);
  return rd;
}

void Node::advance() {
  persisted_ = persisting_;
  if (role_ == Role::Leader && maybe_commit()) broadcast();
}

}  // namespace raft
