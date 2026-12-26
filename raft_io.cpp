#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "include/raft_io.h"

namespace {

void put_u8(std::string &b, uint8_t v) { b.push_back((char)v); }
void put_u32(std::string &b, uint32_t v) { b.append((const char *)&v, 4); }
void put_u64(std::string &b, uint64_t v) { b.append((const char *)&v, 8); }
void put_str(std::string &b, const std::string &s) {
  put_u32(b, (uint32_t)s.size());
  b.append(s);
}

struct Reader {
  const char *p;
  const char *end;
  bool ok;
  explicit Reader(const std::string &s) : p(s.data()), end(s.data() + s.size()), ok(true) {}
  void take(void *out, size_t n) {
    if (!ok || (size_t)(end - p) < n) { ok = false; return; }
    memcpy(out, p, n);
    p += n;
  }
  uint8_t u8() { uint8_t v = 0; take(&v, 1); return v; }
  uint32_t u32() { uint32_t v = 0; take(&v, 4); return v; }
  uint64_t u64() { uint64_t v = 0; take(&v, 8); return v; }
  std::string str() {
    uint32_t n = u32();
    if (!ok || (size_t)(end - p) < n) { ok = false; return std::string(); }
    std::string s(p, n);
    p += n;
    return s;
  }
  bool done() const { return ok && p == end; }
};

void die(const char *what) {
  fprintf(stderr, "[raft] fatal: %s: %s\n", what, strerror(errno));
  abort();
}

}  // namespace

std::string raft_encode_cmd(const std::vector<std::string> &cmd) {
  std::string b;
  put_u32(b, (uint32_t)cmd.size());
  for (const std::string &s : cmd) put_str(b, s);
  return b;
}

bool raft_decode_cmd(const std::string &data, std::vector<std::string> &cmd) {
  Reader r(data);
  uint32_t n = r.u32();
  cmd.clear();
  for (uint32_t i = 0; r.ok && i < n; ++i) cmd.push_back(r.str());
  return r.done();
}

std::string raft_encode_msg(const raft::Message &m) {
  std::string b;
  put_u8(b, (uint8_t)m.type);
  put_u32(b, m.from);
  put_u32(b, m.to);
  put_u64(b, m.term);
  put_u64(b, m.log_index);
  put_u64(b, m.log_term);
  put_u8(b, m.ok ? 1 : 0);
  put_u64(b, m.commit);
  put_u64(b, m.match);
  put_u64(b, m.hint);
  put_u64(b, m.seq);
  put_u32(b, (uint32_t)m.entries.size());
  for (const raft::Entry &e : m.entries) {
    put_u64(b, e.index);
    put_u64(b, e.term);
    put_u8(b, e.type);
    put_str(b, e.data);
  }
  return b;
}

bool raft_decode_msg(const std::string &data, raft::Message &m) {
  Reader r(data);
  uint8_t type = r.u8();
  if (type > (uint8_t)raft::MsgType::AppendResp) return false;
  m.type = (raft::MsgType)type;
  m.from = r.u32();
  m.to = r.u32();
  m.term = r.u64();
  m.log_index = r.u64();
  m.log_term = r.u64();
  m.ok = r.u8() != 0;
  m.commit = r.u64();
  m.match = r.u64();
  m.hint = r.u64();
  m.seq = r.u64();
  uint32_t n = r.u32();
  m.entries.clear();
  for (uint32_t i = 0; r.ok && i < n; ++i) {
    raft::Entry e;
    e.index = r.u64();
    e.term = r.u64();
    e.type = r.u8();
    e.data = r.str();
    if (e.index != m.log_index + 1 + i) return false;   // must be contiguous
    m.entries.push_back(e);
  }
  return r.done();
}

RaftMetaStatus raft_meta_load(const std::string &dir, raft::NodeId *id, raft::HardState *hs) {
  FILE *fp = fopen((dir + "/raft.meta").c_str(), "r");
  if (!fp) return errno == ENOENT ? RAFT_META_MISSING : RAFT_META_BAD;
  unsigned node = 0, vote = 0;
  unsigned long long term = 0;
  char end[8] = {0};
  int n = fscanf(fp, "fluxraft1 %u %llu %u %3s", &node, &term, &vote, end);
  fclose(fp);
  if (n != 4 || strcmp(end, "end") != 0) return RAFT_META_BAD;
  *id = node;
  hs->term = term;
  hs->voted_for = vote;
  return RAFT_META_OK;
}

void raft_meta_save(const std::string &dir, raft::NodeId id, const raft::HardState &hs) {
  std::string path = dir + "/raft.meta", tmp = path + ".tmp";
  char buf[96];
  int n = snprintf(buf, sizeof(buf), "fluxraft1 %u %llu %u end\n", id,
                   (unsigned long long)hs.term, hs.voted_for);
  int fd = open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) die("open raft.meta.tmp");
  if (write(fd, buf, (size_t)n) != n) die("write raft.meta");
  if (fsync(fd) != 0) die("fsync raft.meta");
  close(fd);
  if (rename(tmp.c_str(), path.c_str()) != 0) die("rename raft.meta");
  int dfd = open(dir.c_str(), O_RDONLY | O_DIRECTORY);
  if (dfd < 0 || fsync(dfd) != 0) die("fsync data dir");
  close(dfd);
}
