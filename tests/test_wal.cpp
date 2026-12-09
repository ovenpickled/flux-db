// Unit tests for the write-ahead log: round trips, binary-safe arguments,
// torn-write recovery at every cut point, and corruption detection.
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#include <string>
#include <vector>

#include "../include/wal.h"

typedef std::vector<std::string> Cmd;

static std::string g_dir;
static int g_case = 0;

static std::string new_path() {
  return g_dir + "/wal" + std::to_string(g_case++) + ".log";
}

static std::string slurp(const std::string &path) {
  FILE *fp = fopen(path.c_str(), "rb");
  assert(fp);
  std::string out;
  char buf[4096];
  size_t n;
  while ((n = fread(buf, 1, sizeof(buf), fp)) > 0) out.append(buf, n);
  fclose(fp);
  return out;
}

static void spit(const std::string &path, const std::string &data) {
  FILE *fp = fopen(path.c_str(), "wb");
  assert(fp);
  fwrite(data.data(), 1, data.size(), fp);
  fclose(fp);
}

static std::vector<Cmd> replay_all(const std::string &path, WalScan *out = NULL) {
  std::vector<Cmd> cmds;
  WalScan s = wal_scan(path.c_str(), [&](const WalRecord &r) { cmds.push_back(r.cmd); });
  if (out) *out = s;
  return cmds;
}

static std::vector<Cmd> sample() {
  std::string big(1 << 20, 'x');
  big[12345] = '\0';
  return {
    {"set", "k", "v"},
    {"set", "has space", "has \"quotes\" and\nnewlines\r\n"},
    {"set", std::string("nul\0byte", 8), std::string("\0\0\0", 3)},
    {"set", "", ""},                         // empty key and value
    {"set", "unicode", "h\xc3\xa9llo \xe2\x9c\x93"},
    {"set", "big", big},
    {"zadd", "z", "1.5", "m"},
  };
}

static void write_sample(const std::string &path, const std::vector<Cmd> &cmds, WalFsync mode) {
  wal_open(path.c_str(), mode, nullptr);
  for (const Cmd &c : cmds) {
    wal_append(c);
  }
  wal_sync_point();
  wal_close();
}

static void test_crc_known_vector() {
  // standard CRC-32 check value
  assert(wal_crc32((const uint8_t *)"123456789", 9) == 0xCBF43926u);
}

static void test_roundtrip_binary_safe() {
  for (WalFsync mode : {WAL_FSYNC_NO, WAL_FSYNC_EVERYSEC, WAL_FSYNC_ALWAYS}) {
    std::string path = new_path();
    std::vector<Cmd> cmds = sample();
    write_sample(path, cmds, mode);
    WalScan s;
    std::vector<Cmd> got = replay_all(path, &s);
    assert(!s.corrupt && !s.torn_tail);
    assert(s.records == cmds.size());
    assert(s.last_index == cmds.size());
    assert(got == cmds);
  }
}

static void test_reopen_continues_index() {
  std::string path = new_path();
  write_sample(path, {{"set", "a", "1"}, {"set", "b", "2"}}, WAL_FSYNC_NO);

  std::vector<Cmd> replayed;
  WalScan s = wal_open(path.c_str(), WAL_FSYNC_NO,
                       [&](const WalRecord &r) { replayed.push_back(r.cmd); });
  assert(s.records == 2 && replayed.size() == 2);
  // appends during replay must be ignored
  assert(wal_last_index() == 2);
  uint64_t idx = wal_append({"set", "c", "3"});
  assert(idx == 3);
  wal_sync_point();
  wal_close();

  WalScan s2;
  std::vector<Cmd> got = replay_all(path, &s2);
  assert(got.size() == 3 && s2.last_index == 3);
  assert(got[2] == (Cmd{"set", "c", "3"}));
}

static void test_failed_replay_append_is_noop() {
  std::string path = new_path();
  write_sample(path, {{"set", "a", "1"}}, WAL_FSYNC_NO);
  uint64_t seen = 99;
  wal_open(path.c_str(), WAL_FSYNC_NO, [&](const WalRecord &) {
    seen = wal_append({"set", "should", "be-ignored"});   // like a replayed command
  });
  assert(seen == 0);
  wal_close();
  assert(replay_all(path).size() == 1);
}

// Cut the file at every byte offset inside the last record. Each cut is what a
// crash mid-write could leave behind; every one must recover to N-1 records.
static void test_torn_tail_every_cut_point() {
  std::string base = new_path();
  std::vector<Cmd> cmds = {{"set", "a", "1"}, {"set", "b", "2"}, {"set", "c", "3333"}};
  write_sample(base, cmds, WAL_FSYNC_NO);
  std::string full = slurp(base);

  // find where the last record starts: scan the first two records
  WalScan two;
  {
    std::string p2 = new_path();
    write_sample(p2, {cmds[0], cmds[1]}, WAL_FSYNC_NO);
    two = wal_scan(p2.c_str(), nullptr);
  }
  size_t last_start = (size_t)two.valid_bytes;
  assert(last_start < full.size());

  for (size_t cut = last_start; cut < full.size(); ++cut) {
    std::string path = new_path();
    spit(path, full.substr(0, cut));

    std::vector<Cmd> replayed;
    WalScan s = wal_open(path.c_str(), WAL_FSYNC_NO,
                         [&](const WalRecord &r) { replayed.push_back(r.cmd); });
    assert(!s.corrupt);
    assert(replayed.size() == 2);
    // the dropped tail leaves the file exactly at the last good record
    assert(slurp(path).size() == last_start);
    // and the log is writable again, continuing from index 3
    assert(wal_append({"set", "d", "4"}) == 3);
    wal_sync_point();
    wal_close();
    WalScan s2;
    std::vector<Cmd> got = replay_all(path, &s2);
    assert(!s2.corrupt && !s2.torn_tail && got.size() == 3);
    assert(got[2] == (Cmd{"set", "d", "4"}));
  }
}

static void test_bad_crc_on_last_record_is_torn() {
  std::string path = new_path();
  write_sample(path, {{"set", "a", "1"}, {"set", "b", "2"}}, WAL_FSYNC_NO);
  std::string data = slurp(path);
  data[data.size() - 1] ^= 0x40;     // flip a bit in the last record's payload
  spit(path, data);
  WalScan s;
  std::vector<Cmd> got = replay_all(path, &s);
  assert(!s.corrupt && s.torn_tail);
  assert(got.size() == 1);
}

static void test_mid_file_corruption_is_fatal() {
  std::string path = new_path();
  write_sample(path, {{"set", "a", "1"}, {"set", "b", "2"}, {"set", "c", "3"}}, WAL_FSYNC_NO);
  std::string data = slurp(path);
  data[8 + 8 + 4 + 2] ^= 0x01;       // inside the FIRST record's payload
  spit(path, data);
  WalScan s;
  replay_all(path, &s);
  assert(s.corrupt);
  assert(s.error.find("offset") != std::string::npos);
}

static void test_bad_magic_is_fatal() {
  std::string path = new_path();
  spit(path, "set foo bar\nset a b\n");      // looks like the legacy text AOF
  WalScan s = wal_scan(path.c_str(), nullptr);
  assert(s.corrupt);
}

static void test_missing_and_empty_file() {
  std::string path = new_path();
  WalScan s = wal_scan(path.c_str(), nullptr);
  assert(!s.corrupt && s.records == 0);
  spit(path, "");
  s = wal_scan(path.c_str(), nullptr);
  assert(!s.corrupt && s.records == 0);
  // torn inside the magic itself
  spit(path, "FLUX");
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr);
  assert(wal_append({"set", "a", "1"}) == 1);
  wal_sync_point();
  wal_close();
  assert(replay_all(path).size() == 1);
}

static void test_group_commit_batches() {
  std::string path = new_path();
  wal_open(path.c_str(), WAL_FSYNC_ALWAYS, nullptr);
  size_t before = slurp(path).size();
  for (int i = 0; i < 100; ++i) {
    wal_append({"set", "k" + std::to_string(i), "v"});
  }
  // nothing hits the file until the sync point
  assert(slurp(path).size() == before);
  wal_sync_point();
  assert(slurp(path).size() > before);
  assert(!wal_dirty());               // ALWAYS mode fsyncs inside the sync point
  wal_close();
  assert(replay_all(path).size() == 100);
}

static void test_everysec_dirty_flag() {
  std::string path = new_path();
  wal_open(path.c_str(), WAL_FSYNC_EVERYSEC, nullptr);
  assert(!wal_dirty());
  wal_append({"set", "a", "1"});
  wal_sync_point();
  assert(wal_dirty());                // written, not yet fsynced
  wal_fsync_if_dirty();
  assert(!wal_dirty());
  wal_close();
}

int main() {
  char tmpl[] = "/tmp/fluxwal.XXXXXX";
  assert(mkdtemp(tmpl));
  g_dir = tmpl;

  test_crc_known_vector();
  test_roundtrip_binary_safe();
  test_reopen_continues_index();
  test_failed_replay_append_is_noop();
  test_torn_tail_every_cut_point();
  test_bad_crc_on_last_record_is_torn();
  test_mid_file_corruption_is_fatal();
  test_bad_magic_is_fatal();
  test_missing_and_empty_file();
  test_group_commit_batches();
  test_everysec_dirty_flag();

  std::string cmd = "rm -rf " + g_dir;
  if (system(cmd.c_str()) != 0) {}
  printf("test_wal: all tests passed\n");
  return 0;
}
