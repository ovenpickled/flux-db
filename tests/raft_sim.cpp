// Deterministic simulator for the Raft core.
//
// A whole cluster runs in one thread on virtual time. Every random choice
// (delays, drops, duplicates, partitions, crashes) comes from one seeded PRNG,
// so a failing seed replays exactly:
//
//   ./raft_sim                     1000 seeds
//   ./raft_sim --seed 42 --trace   replay one seed with its event log
//
// Safety invariants are checked as the run goes; after the faults heal, the
// cluster must also make progress (liveness).

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <algorithm>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "../include/raft.h"

using raft::Entry;
using raft::Message;
using raft::MsgType;
using raft::NodeId;
using raft::Role;

namespace {

bool g_trace = false;

struct Rng {
  uint64_t s;
  uint64_t next() {
    uint64_t z = (s += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
  }
  uint64_t below(uint64_t n) { return next() % n; }
  bool chance(uint32_t per_mille) { return below(1000) < per_mille; }
};

struct Failure { std::string what; };

struct SimNode {
  std::unique_ptr<raft::Node> node;   // null while crashed
  raft::HardState disk_hs;
  std::vector<Entry> disk_log;
  uint64_t applied = 0;               // volatile: reset by a crash
  uint64_t max_term_seen = 0;
};

struct Stats { uint64_t committed = 0, reads = 0, crashes = 0, partitions = 0, terms = 0; };

class Sim {
 public:
  Sim(uint64_t seed, uint32_t n) : seed_(seed), n_(n), rng_{seed} {
    nodes_.resize(n_ + 1);
    blocked_.assign(n_ + 1, std::vector<bool>(n_ + 1, false));
    // small batches make partially replicated logs much more common
    max_batch_ = 1 + (uint32_t)rng_.below(4);
    for (NodeId i = 1; i <= n_; ++i) start(i);
  }

  Stats run(uint32_t steps) {
    for (now_ = 0; now_ < steps; ++now_) {
      nemesis();
      client();
      for (NodeId i = 1; i <= n_; ++i) {
        if (nodes_[i].node && !rng_.chance(100)) nodes_[i].node->tick();   // clock skew
        drain(i, true);
      }
      deliver(true);
      check_leaders();
      if (now_ % 50 == 0) check_log_matching();
    }
    converge();
    stats_.committed = committed_.size();
    stats_.terms = leaders_.size();
    return stats_;
  }

 private:
  void fail(const std::string &what) {
    throw Failure{"tick " + std::to_string(now_) + ": " + what};
  }

  void trace(const char *fmt, ...) __attribute__((format(printf, 2, 3))) {
    if (!g_trace) return;
    printf("[%6llu] ", (unsigned long long)now_);
    va_list ap;
    va_start(ap, fmt);
    vprintf(fmt, ap);
    va_end(ap);
    printf("\n");
  }

  void start(NodeId i) {
    SimNode &s = nodes_[i];
    raft::Config cfg;
    cfg.id = i;
    for (NodeId p = 1; p <= n_; ++p) cfg.peers.push_back(p);
    cfg.max_batch = max_batch_;
    cfg.seed = rng_.next();
    raft::HardState hs = s.disk_hs;
#ifdef RAFT_MUTANT_FORGET_VOTE
    hs.voted_for = 0;
#endif
    s.node.reset(new raft::Node(cfg, hs, s.disk_log));
    s.applied = 0;
  }

  void crash(NodeId i) {
    if (!nodes_[i].node) return;
    trace("crash n%u", i);
    nodes_[i].node.reset();
    stats_.crashes++;
  }

  void heal() {
    for (auto &row : blocked_) row.assign(n_ + 1, false);
  }

  void nemesis() {
    if (rng_.chance(8)) crash(1 + (NodeId)rng_.below(n_));
    if (rng_.chance(25)) {
      NodeId i = 1 + (NodeId)rng_.below(n_);
      if (!nodes_[i].node) { trace("restart n%u", i); start(i); }
    }
    if (rng_.chance(10)) {          // two-way split, possibly isolating the leader
      heal();
      std::vector<bool> side(n_ + 1);
      for (NodeId i = 1; i <= n_; ++i) side[i] = rng_.chance(500);
      for (NodeId a = 1; a <= n_; ++a)
        for (NodeId b = 1; b <= n_; ++b) blocked_[a][b] = side[a] != side[b];
      stats_.partitions++;
      trace("partition");
    }
    if (rng_.chance(5)) {           // one-way link failure
      NodeId a = 1 + (NodeId)rng_.below(n_), b = 1 + (NodeId)rng_.below(n_);
      if (a != b) { blocked_[a][b] = true; trace("block n%u -> n%u", a, b); }
    }
    if (rng_.chance(15)) { heal(); trace("heal"); }
  }

  void client() {
    for (NodeId i = 1; i <= n_; ++i) {
      raft::Node *nd = nodes_[i].node.get();
      // any node that *believes* it leads gets traffic, including stale leaders
      if (!nd || nd->role() != Role::Leader) continue;
      if (rng_.chance(150)) nd->propose("v" + std::to_string(++next_value_));
      if (rng_.chance(80)) {
        uint64_t ctx = ++next_read_;
        // a linearizable read must observe everything committed before it began
        if (nd->read_index(ctx)) read_floor_[ctx] = committed_.size();
      }
    }
  }

  void send(const Message &m, bool faulty) {
    if (m.type == MsgType::VoteResp && m.ok) {
      auto key = std::make_pair(m.from, m.term);
      auto it = votes_.find(key);
      if (it != votes_.end() && it->second != m.to)
        fail("n" + std::to_string(m.from) + " voted twice in term " + std::to_string(m.term));
      votes_[key] = m.to;
    }
    if (faulty && rng_.chance(50)) return;                        // drop
    int copies = faulty && rng_.chance(30) ? 2 : 1;               // duplicate
    for (int c = 0; c < copies; ++c) {
      uint64_t delay = 1 + (faulty ? rng_.below(rng_.chance(50) ? 60 : 4) : 0);
      net_.emplace(now_ + delay, m);                              // reordering
    }
  }

  // carry out Ready batches, optionally crashing at the dangerous points
  void drain(NodeId i, bool faulty) {
    SimNode &s = nodes_[i];
    for (int round = 0; s.node && s.node->has_ready(); ++round) {
      if (round > 1000) fail("n" + std::to_string(i) + " never runs out of work");
      raft::Ready rd = s.node->take_ready();
#ifdef RAFT_MUTANT_SEND_BEFORE_FSYNC
      // a broken caller: messages leave before the state they promise is durable
      for (const Message &m : rd.messages) send(m, faulty);
      rd.messages.clear();
#endif
      if (faulty && rng_.chance(1)) { crash(i); return; }         // before fsync
      if (rd.save_hard_state) {
        if (rd.hard_state.term < s.disk_hs.term) fail("term went backwards");
        s.disk_hs = rd.hard_state;
      }
      if (!rd.entries.empty()) {
        uint64_t first = rd.entries[0].index;
        if (first > s.disk_log.size() + 1) fail("gap in persisted log");
        s.disk_log.resize(first - 1);
        s.disk_log.insert(s.disk_log.end(), rd.entries.begin(), rd.entries.end());
      }
      if (faulty && rng_.chance(1)) { crash(i); return; }         // before send
      for (const Message &m : rd.messages) send(m, faulty);
      for (const Entry &e : rd.committed) apply(i, e);
      for (const raft::ReadState &r : rd.reads) {
        if (r.index < read_floor_.at(r.ctx))
          fail("stale read on n" + std::to_string(i) + ": read index " + std::to_string(r.index) +
               " < " + std::to_string(read_floor_.at(r.ctx)) + " committed before the read");
        stats_.reads++;
      }
      s.node->advance();
    }
  }

  void apply(NodeId i, const Entry &e) {
    SimNode &s = nodes_[i];
    if (e.index != s.applied + 1) fail("n" + std::to_string(i) + " applied out of order");
    s.applied = e.index;
    if (e.index <= committed_.size()) {
      const Entry &c = committed_[e.index - 1];
      if (c.term != e.term || c.data != e.data)
        fail("state machine safety: n" + std::to_string(i) + " applied a different entry at index " +
             std::to_string(e.index));
      return;
    }
    if (e.index != committed_.size() + 1) fail("commit skipped an index");
    size_t durable = 0;
    for (NodeId p = 1; p <= n_; ++p) {
      const std::vector<Entry> &l = nodes_[p].disk_log;
      if (l.size() >= e.index && l[e.index - 1].term == e.term) durable++;
    }
    if (durable < n_ / 2 + 1)
      fail("index " + std::to_string(e.index) + " committed but durable on only " +
           std::to_string(durable) + " node(s)");
    committed_.push_back(e);
    commit_term_.push_back(s.node->term());
    trace("commit %llu (term %llu) on n%u", (unsigned long long)e.index,
          (unsigned long long)e.term, i);
  }

  void deliver(bool faulty) {
    while (!net_.empty() && net_.begin()->first <= now_) {
      Message m = net_.begin()->second;
      net_.erase(net_.begin());
      if (!nodes_[m.to].node || blocked_[m.from][m.to]) continue;
      nodes_[m.to].node->step(m);
      drain(m.to, faulty);
      check_leaders();
    }
  }

  // election safety and leader completeness
  void check_leaders() {
    for (NodeId i = 1; i <= n_; ++i) {
      raft::Node *nd = nodes_[i].node.get();
      if (!nd) continue;
      if (nd->term() < nodes_[i].max_term_seen) fail("n" + std::to_string(i) + " term regressed");
      nodes_[i].max_term_seen = nd->term();
      if (nd->role() != Role::Leader) continue;
      auto it = leaders_.find(nd->term());
      if (it != leaders_.end()) {
        if (it->second != i) fail("two leaders in term " + std::to_string(nd->term()));
        continue;
      }
      leaders_[nd->term()] = i;
      trace("n%u is leader of term %llu", i, (unsigned long long)nd->term());
      for (size_t k = 0; k < committed_.size(); ++k) {
        if (commit_term_[k] < nd->term() && nd->term_at(k + 1) != committed_[k].term)
          fail("leader n" + std::to_string(i) + " is missing committed index " + std::to_string(k + 1));
      }
    }
  }

  void check_log_matching() {
    for (NodeId a = 1; a <= n_; ++a) {
      for (NodeId b = a + 1; b <= n_; ++b) {
        if (!nodes_[a].node || !nodes_[b].node) continue;
        const std::vector<Entry> &x = nodes_[a].node->log(), &y = nodes_[b].node->log();
        size_t k = std::min(x.size(), y.size());
        while (k > 0 && x[k - 1].term != y[k - 1].term) --k;
        for (size_t j = 0; j < k; ++j) {
          if (x[j].term != y[j].term || x[j].data != y[j].data)
            fail("log matching violated at index " + std::to_string(j + 1));
        }
      }
    }
  }

  // heal everything; the cluster must elect a leader and commit a new value
  void converge() {
    heal();
    for (NodeId i = 1; i <= n_; ++i) if (!nodes_[i].node) start(i);
    const std::string marker = "final";
    uint64_t proposed_term = 0;
    bool marker_committed = false;
    for (uint64_t end = now_ + 3000; now_ < end; ++now_) {
      for (NodeId i = 1; i <= n_; ++i) {
        nodes_[i].node->tick();
        drain(i, false);
      }
      deliver(false);
      check_leaders();
      // propose once per term: a proposal to a stale leader is legitimately lost
      for (NodeId i = 1; i <= n_; ++i) {
        raft::Node &nd = *nodes_[i].node;
        if (nd.role() == Role::Leader && nd.term() > proposed_term) {
          nd.propose(marker);
          proposed_term = nd.term();
        }
      }
      if (!committed_.empty() && committed_.back().data == marker) marker_committed = true;
      bool done = marker_committed;
      for (NodeId i = 1; i <= n_ && done; ++i) done = nodes_[i].applied == committed_.size();
      if (done) {
        check_log_matching();
        return;
      }
    }
    fail("liveness: no progress after all faults healed");
  }

  uint64_t seed_;
  uint32_t n_;
  uint32_t max_batch_ = 1;
  Rng rng_;
  uint64_t now_ = 0;
  uint64_t next_value_ = 0;
  uint64_t next_read_ = 0;
  std::vector<SimNode> nodes_;
  std::vector<std::vector<bool>> blocked_;
  std::multimap<uint64_t, Message> net_;                       // keyed by delivery tick
  std::map<uint64_t, NodeId> leaders_;                         // term -> leader
  std::map<std::pair<NodeId, uint64_t>, NodeId> votes_;        // (voter, term) -> candidate
  std::map<uint64_t, uint64_t> read_floor_;
  std::vector<Entry> committed_;
  std::vector<uint64_t> commit_term_;                          // term when first seen committed
  Stats stats_;
};

}  // namespace

int main(int argc, char **argv) {
  uint64_t first = 1, seeds = 1000;
  uint32_t steps = 3000;
  for (int i = 1; i < argc; ++i) {
    bool has = i + 1 < argc;
    if (!strcmp(argv[i], "--seed") && has) { first = strtoull(argv[++i], NULL, 10); seeds = 1; }
    else if (!strcmp(argv[i], "--seeds") && has) seeds = strtoull(argv[++i], NULL, 10);
    else if (!strcmp(argv[i], "--steps") && has) steps = (uint32_t)strtoul(argv[++i], NULL, 10);
    else if (!strcmp(argv[i], "--trace")) g_trace = true;
    else {
      fprintf(stderr, "usage: %s [--seed N | --seeds N] [--steps N] [--trace]\n", argv[0]);
      return 2;
    }
  }
  Stats total;
  for (uint64_t seed = first; seed < first + seeds; ++seed) {
    uint32_t n = seed % 2 ? 3 : 5;
    try {
      Stats s = Sim(seed, n).run(steps);
      total.committed += s.committed;
      total.reads += s.reads;
      total.crashes += s.crashes;
      total.partitions += s.partitions;
      total.terms += s.terms;
    } catch (const Failure &f) {
      printf("FAIL seed %llu (%u nodes): %s\n", (unsigned long long)seed, n, f.what.c_str());
      printf("replay: %s --seed %llu --steps %u --trace\n", argv[0], (unsigned long long)seed, steps);
      return 1;
    }
  }
  printf("ok: %llu seeds | %llu entries committed, %llu reads, %llu leader terms, "
         "%llu crashes, %llu partitions\n",
         (unsigned long long)seeds, (unsigned long long)total.committed,
         (unsigned long long)total.reads, (unsigned long long)total.terms,
         (unsigned long long)total.crashes, (unsigned long long)total.partitions);
  return 0;
}
