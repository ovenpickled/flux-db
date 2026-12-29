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


// ---- replication support ---------------------------------------------------

static void fill(int n) {
  for (int i = 1; i <= n; ++i) {
    wal_append({"set", "key" + std::to_string(i), "val" + std::to_string(i)});
  }
  wal_sync_point();
}

static std::vector<uint64_t> read_indexes(WalCursor &cur, size_t max_bytes) {
  std::vector<uint64_t> got;
  for (;;) {
    std::string raw;
    uint64_t last = 0;
    if (wal_cursor_read(cur, max_bytes, raw, &last) == 0) break;
    size_t pos = 0;
    while (pos < raw.size()) {
      WalRecord r;
      size_t used = 0;
      assert(wal_parse_record((const uint8_t *)raw.data() + pos, raw.size() - pos, r, &used) == 1);
      got.push_back(r.index);
      pos += used;
    }
    assert(got.back() == last);
  }
  return got;
}

static void test_cursor_positions_across_sparse_index() {
  std::string path = new_path();
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr);
  fill(400);                                   // spans several sparse-index entries
  for (uint64_t from : {1, 2, 127, 128, 129, 130, 255, 256, 257, 258, 399, 400}) {
    WalCursor cur;
    assert(wal_cursor_open(from, cur));
    assert(cur.next_index == from);
    std::vector<uint64_t> got = read_indexes(cur, 1 << 20);
    assert(got.size() == 401 - from);
    for (size_t i = 0; i < got.size(); ++i) assert(got[i] == from + i);
  }
  WalCursor cur;
  assert(wal_cursor_open(401, cur));           // "next record": positioned at EOF
  assert(read_indexes(cur, 1 << 20).empty());
  assert(!wal_cursor_open(0, cur));
  assert(!wal_cursor_open(402, cur));
  wal_close();

  // the sparse index must be rebuilt from the file on reopen
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr);
  assert(wal_cursor_open(300, cur));
  assert(read_indexes(cur, 1 << 20).size() == 101);
  wal_close();
}

static void test_cursor_only_sees_written_records() {
  std::string path = new_path();
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr);
  wal_append({"set", "a", "1"});
  wal_append({"set", "b", "2"});
  WalCursor cur;
  assert(wal_cursor_open(1, cur));
  assert(read_indexes(cur, 1 << 20).empty());  // still only in the buffer
  assert(!wal_cursor_open(3, cur));            // index 3 is beyond "written + 1"
  wal_sync_point();
  assert(read_indexes(cur, 1 << 20).size() == 2);
  wal_close();
}

static void test_cursor_batching_respects_max_bytes() {
  std::string path = new_path();
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr);
  fill(10);
  WalCursor cur;
  assert(wal_cursor_open(1, cur));
  std::string raw;
  uint64_t last = 0;
  assert(wal_cursor_read(cur, 1, raw, &last) > 0);   // tiny budget: still one whole record
  assert(last == 1 && cur.next_index == 2);
  raw.clear();
  wal_cursor_read(cur, 1 << 20, raw, &last);          // the rest
  assert(last == 10 && cur.next_index == 11);
  wal_close();
}

static void test_crc_at_and_last_crc() {
  std::string path = new_path();
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr);
  assert(wal_last_crc() == 0);
  fill(200);
  std::vector<uint32_t> crcs;
  wal_close();
  wal_scan(path.c_str(), [&](const WalRecord &r) { crcs.push_back(r.crc); });
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr);
  assert(wal_last_crc() == crcs.back());              // restored on reopen
  for (uint64_t i : {1, 2, 128, 129, 200}) {
    uint32_t c = 0;
    assert(wal_crc_at(i, &c) && c == crcs[i - 1]);
  }
  uint32_t c = 0;
  assert(!wal_crc_at(0, &c) && !wal_crc_at(201, &c));
  wal_append({"set", "x", "y"});
  uint32_t before = wal_last_crc();
  assert(before != crcs.back());                      // tracked on append
  wal_close();
}

static void test_parse_record_edge_cases() {
  std::string path = new_path();
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr);
  fill(1);
  WalCursor cur;
  assert(wal_cursor_open(1, cur));
  std::string raw;
  wal_cursor_read(cur, 1 << 20, raw, nullptr);
  wal_close();
  const uint8_t *p = (const uint8_t *)raw.data();
  WalRecord r;
  size_t used = 0;
  assert(wal_parse_record(p, raw.size(), r, &used) == 1 && used == raw.size());
  assert(r.cmd == (Cmd{"set", "key1", "val1"}));
  for (size_t cut = 0; cut < raw.size(); ++cut) {      // every truncation: "need more"
    assert(wal_parse_record(p, cut, r, &used) == 0);
  }
  std::string bad = raw;
  bad.back() ^= 0x01;                                   // flip a payload bit
  assert(wal_parse_record((const uint8_t *)bad.data(), bad.size(), r, &used) == -1);
  std::string huge = raw;
  uint32_t big = 0xFFFFFFF0u;
  memcpy(&huge[0], &big, 4);                            // absurd length
  assert(wal_parse_record((const uint8_t *)huge.data(), huge.size(), r, &used) == -1);
}

// The core replication property: a follower that appends the leader's raw
// records ends up with a byte-identical log.
static void test_append_raw_gives_byte_identical_logs() {
  std::string lpath = new_path(), fpath = new_path();
  wal_open(lpath.c_str(), WAL_FSYNC_NO, nullptr);
  fill(300);
  WalCursor cur;
  assert(wal_cursor_open(1, cur));
  std::string stream;
  wal_cursor_read(cur, 1 << 24, stream, nullptr);
  wal_close();

  wal_open(fpath.c_str(), WAL_FSYNC_NO, nullptr);
  size_t pos = 0;
  while (pos < stream.size()) {
    WalRecord r;
    size_t used = 0;
    assert(wal_parse_record((const uint8_t *)stream.data() + pos, stream.size() - pos, r, &used) == 1);
    assert(wal_append_raw((const uint8_t *)stream.data() + pos, used));
    pos += used;
  }
  wal_sync_point();
  assert(wal_last_index() == 300);
  wal_close();
  assert(slurp(lpath) == slurp(fpath));

  // and it keeps working as a normal log afterwards
  wal_open(fpath.c_str(), WAL_FSYNC_NO, nullptr);
  assert(wal_append({"set", "after", "x"}) == 301);
  wal_sync_point();
  wal_close();
  assert(replay_all(fpath).size() == 301);
}

static void test_append_raw_rejects_bad_input() {
  std::string path = new_path();
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr);
  fill(3);
  WalCursor cur;
  assert(wal_cursor_open(2, cur));
  std::string rec2;                                     // raw record with index 2
  uint64_t last = 0;
  wal_cursor_read(cur, 1, rec2, &last);
  assert(last == 2);
  // index 2 is not the next index (4): rejected, nothing changes
  assert(!wal_append_raw((const uint8_t *)rec2.data(), rec2.size()));
  assert(wal_last_index() == 3);
  // corrupt bytes and trailing garbage are rejected too
  assert(wal_cursor_open(3, cur));
  std::string rec3;
  wal_cursor_read(cur, 1, rec3, &last);
  std::string bad = rec3; bad.back() ^= 1;
  assert(!wal_append_raw((const uint8_t *)bad.data(), bad.size()));
  std::string extra = rec3 + "x";
  assert(!wal_append_raw((const uint8_t *)extra.data(), extra.size()));
  assert(wal_last_index() == 3);
  wal_close();
}

static void test_suppress_append() {
  std::string path = new_path();
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr);
  wal_suppress_append(true);
  assert(wal_append({"set", "no", "log"}) == 0);
  wal_suppress_append(false);
  assert(wal_append({"set", "yes", "log"}) == 1);     // index space has no hole
  wal_sync_point();
  wal_close();
  std::vector<Cmd> got = replay_all(path);
  assert(got.size() == 1 && got[0][1] == "yes");
}

static void test_bad_length_mid_file_is_fatal() {
  std::string path = new_path();
  write_sample(path, {{"set", "a", "1"}, {"set", "b", "2"}, {"set", "c", "3"}}, WAL_FSYNC_NO);
  std::string data = slurp(path);
  data[8 + 2] ^= 1;                     // first record now claims to run past EOF
  spit(path, data);
  WalScan s;
  replay_all(path, &s);
  assert(s.corrupt);
}

static void test_zero_filled_tail_is_torn() {
  std::string path = new_path();
  write_sample(path, {{"set", "a", "1"}}, WAL_FSYNC_NO);
  spit(path, slurp(path) + std::string(4096, '\0'));
  WalScan s;
  assert(replay_all(path, &s).size() == 1);
  assert(!s.corrupt && s.torn_tail);
}

static void test_truncate_suffix_then_append() {
  std::string path = new_path();
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr);
  for (int i = 1; i <= 400; ++i) wal_append({"set", "k", std::to_string(i)}, 1);
  assert(wal_truncate_from(200));
  assert(wal_last_index() == 199);
  assert(!wal_truncate_from(202));
  assert(wal_append({"set", "k", "new"}, 2) == 200);
  wal_append({}, 2, WAL_REC_NOOP);
  wal_sync_point();
  WalCursor cur;
  assert(wal_cursor_open(201, cur));
  wal_close();
  WalScan s;
  std::vector<Cmd> got = replay_all(path, &s);
  assert(!s.corrupt && got.size() == 201 && got[199][2] == "new" && got[200].empty());
}

static std::vector<uint64_t> indexes_in(const std::string &path) {
  std::vector<uint64_t> out;
  WalScan s = wal_scan(path.c_str(), [&](const WalRecord &r) { out.push_back(r.index); }, true);
  assert(!s.corrupt && !s.torn_tail);
  return out;
}

static void test_compact_then_append_and_reopen() {
  std::string path = new_path();
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr, true);
  for (int i = 1; i <= 1000; ++i) wal_append({"set", "k", std::to_string(i)}, 1);
  assert(wal_compact(700));
  assert(wal_compact(701));                       // compacting twice is fine
  assert(!wal_compact(1002));
  assert(wal_append({"set", "k", "v"}, 2) == 1001);
  wal_sync_point();
  WalCursor cur;
  assert(!wal_cursor_open(700, cur) && wal_cursor_open(900, cur));
  assert(wal_truncate_from(950) && wal_last_index() == 949);
  wal_close();
  std::vector<uint64_t> got = indexes_in(path);
  assert(got.front() == 701 && got.back() == 949 && got.size() == 249);
  assert(wal_scan(path.c_str(), nullptr).corrupt);  // standalone mode refuses it
  wal_open(path.c_str(), WAL_FSYNC_NO, nullptr, true);
  assert(wal_last_index() == 949);
  wal_reset(5000, 7);
  assert(wal_append({"del", "k"}, 7) == 5001);
  wal_close();
  got = indexes_in(path);
  assert(got.size() == 2 && got[0] == 5000 && got[1] == 5001);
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
  test_cursor_positions_across_sparse_index();
  test_cursor_only_sees_written_records();
  test_cursor_batching_respects_max_bytes();
  test_crc_at_and_last_crc();
  test_parse_record_edge_cases();
  test_append_raw_gives_byte_identical_logs();
  test_append_raw_rejects_bad_input();
  test_suppress_append();
  test_bad_length_mid_file_is_fatal();
  test_zero_filled_tail_is_torn();
  test_truncate_suffix_then_append();
  test_compact_then_append_and_reopen();

  std::string cmd = "rm -rf " + g_dir;
  if (system(cmd.c_str()) != 0) {}
  printf("test_wal: all tests passed\n");
  return 0;
}
