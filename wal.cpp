#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#include <algorithm>
#include <atomic>
#include <sched.h>
#include <time.h>

#include "include/wal.h"

static const char k_magic[8] = {'F', 'L', 'U', 'X', 'W', 'A', 'L', '1'};
static const size_t k_header = 4 + 4;          // payload_len(u32) + crc32(u32)
static const uint32_t k_max_payload = 64u << 20;

// ---- CRC-32 (IEEE) ----------------------------------------------------------

static uint32_t g_crc_table[256];
static bool g_crc_ready = false;

static void crc_init() {
  if (g_crc_ready) return;
  for (uint32_t i = 0; i < 256; ++i) {
    uint32_t c = i;
    for (int k = 0; k < 8; ++k) {
      c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
    }
    g_crc_table[i] = c;
  }
  g_crc_ready = true;
}

uint32_t wal_crc32(const uint8_t *data, size_t len) {
  crc_init();
  uint32_t c = 0xFFFFFFFFu;
  for (size_t i = 0; i < len; ++i) {
    c = g_crc_table[(c ^ data[i]) & 0xFF] ^ (c >> 8);
  }
  return c ^ 0xFFFFFFFFu;
}

// ---- encoding ---------------------------------------------------------------

static void put_u32(std::string &b, uint32_t v) { b.append((const char *)&v, 4); }
static void put_u64(std::string &b, uint64_t v) { b.append((const char *)&v, 8); }

// encode one full record (header + payload) onto `out`
static void encode_record(std::string &out, uint64_t index, uint64_t term, uint8_t type,
                          const std::vector<std::string> &cmd) {
  std::string payload;
  put_u64(payload, index);
  put_u64(payload, term);
  payload.push_back((char)type);
  put_u32(payload, (uint32_t)cmd.size());
  for (const std::string &s : cmd) {
    put_u32(payload, (uint32_t)s.size());
    payload.append(s);
  }
  assert(payload.size() <= k_max_payload);
  put_u32(out, (uint32_t)payload.size());
  put_u32(out, wal_crc32((const uint8_t *)payload.data(), payload.size()));
  out.append(payload);
}

// decode a payload; false if it is malformed
static bool decode_payload(const uint8_t *p, size_t n, WalRecord &rec) {
  const uint8_t *end = p + n;
  if (n < 8 + 8 + 1 + 4) return false;
  memcpy(&rec.index, p, 8);  p += 8;
  memcpy(&rec.term, p, 8);   p += 8;
  rec.type = *p++;
  uint32_t nargs = 0;
  memcpy(&nargs, p, 4);      p += 4;
  rec.cmd.clear();
  for (uint32_t i = 0; i < nargs; ++i) {
    if (p + 4 > end) return false;
    uint32_t len = 0;
    memcpy(&len, p, 4);      p += 4;
    if ((size_t)(end - p) < len) return false;
    rec.cmd.emplace_back((const char *)p, len);
    p += len;
  }
  return p == end;
}

// ---- scanning ---------------------------------------------------------------

static bool read_file(const char *path, std::string &out, bool &exists) {
  exists = true;
  FILE *fp = fopen(path, "rb");
  if (!fp) {
    if (errno == ENOENT) { exists = false; return true; }
    return false;
  }
  char buf[1 << 16];
  size_t n;
  while ((n = fread(buf, 1, sizeof(buf), fp)) > 0) out.append(buf, n);
  bool ok = !ferror(fp);
  fclose(fp);
  return ok;
}

static bool all_zero(const uint8_t *p, size_t n) {
  for (size_t i = 0; i < n; ++i) {
    if (p[i] != 0) return false;
  }
  return true;
}

// Is there an intact later record after the damaged one at `bad`? A crash
// cannot normally leave one, so it means mid-file damage (for example a flipped
// bit in a length field), and truncating would throw away good records.
static bool record_follows(const uint8_t *base, size_t bad, size_t size, uint64_t last_index,
                           bool any_index) {
  const size_t k_min_payload = 8 + 8 + 1 + 4;
  uint64_t max_index = last_index + 1 + (size - bad) / (k_header + k_min_payload);
  for (size_t pos = bad + 1; pos + k_header + k_min_payload <= size; ++pos) {
    uint32_t len = 0, crc = 0;
    uint64_t index = 0;
    memcpy(&len, base + pos, 4);
    memcpy(&crc, base + pos + 4, 4);
    memcpy(&index, base + pos + k_header, 8);
    // cheap checks first, so the CRC is rarely computed
    if (!any_index && (index <= last_index + 1 || index > max_index)) continue;
    if (len < k_min_payload || len > size - pos - k_header) continue;
    if (wal_crc32(base + pos + k_header, len) == crc) return true;
  }
  return false;
}

WalScan wal_scan(const char *path, const std::function<void(const WalRecord &)> &fn,
                 bool compacted) {
  WalScan res;
  std::string data;
  bool exists = false;
  if (!read_file(path, data, exists)) {
    res.corrupt = true;
    res.error = std::string("cannot read ") + path + ": " + strerror(errno);
    return res;
  }
  if (!exists || data.empty()) {
    return res;
  }
  if (data.size() < sizeof(k_magic)) {
    // torn while writing the very first bytes: treat as empty
    res.torn_tail = true;
    return res;
  }
  if (memcmp(data.data(), k_magic, sizeof(k_magic)) != 0) {
    res.corrupt = true;
    res.error = "bad magic (not a Flux WAL, or a legacy text AOF)";
    return res;
  }

  const uint8_t *base = (const uint8_t *)data.data();
  size_t pos = sizeof(k_magic);
  res.valid_bytes = pos;
  while (pos < data.size()) {
    size_t remaining = data.size() - pos;
    // a power loss can extend the file with zeros that were never written
    if (all_zero(base + pos, remaining)) { res.torn_tail = true; break; }
    if (remaining < k_header) { res.torn_tail = true; break; }
    uint32_t len = 0, crc = 0;
    memcpy(&len, base + pos, 4);
    memcpy(&crc, base + pos + 4, 4);
    if (k_header + (size_t)len > remaining) {
      // cut off by EOF: a torn write, unless good records still follow
      // a damaged first record of a compacted log: its index is unknown
      if (record_follows(base, pos, data.size(), res.last_index, compacted && res.records == 0)) {
        res.corrupt = true;
        res.error = "bad record length at offset " + std::to_string(pos) +
                    " with valid records after it";
        return res;
      }
      res.torn_tail = true;
      break;
    }
    const uint8_t *payload = base + pos + k_header;
    size_t rec_end = pos + k_header + len;
    bool last = (rec_end == data.size());
    WalRecord rec;
    bool ok = len <= k_max_payload && wal_crc32(payload, len) == crc &&
              decode_payload(payload, len, rec);
    if (!ok) {
      if (last) {
        res.torn_tail = true;   // partially persisted final record
        break;
      }
      res.corrupt = true;
      res.error = "checksum/format error in record at offset " + std::to_string(pos) +
                  " with " + std::to_string(data.size() - rec_end) + " bytes after it";
      return res;
    }
    bool first_may_differ = compacted && res.records == 0 && rec.index > 0;
    if (!first_may_differ && rec.index != res.last_index + 1) {
      res.corrupt = true;
      res.error = "index gap at offset " + std::to_string(pos) + ": expected " +
                  std::to_string(res.last_index + 1) + ", found " + std::to_string(rec.index);
      return res;
    }
    rec.offset = pos;
    rec.crc = crc;
    if (fn) fn(rec);
    res.last_index = rec.index;
    res.records++;
    pos = rec_end;
    res.valid_bytes = pos;
  }
  return res;
}

// ---- writer -----------------------------------------------------------------

static struct {
  int fd = -1;
  WalFsync mode = WAL_FSYNC_EVERYSEC;
  uint64_t next_index = 1;
  bool replaying = false;
  std::string buf;                    // main thread only
  std::atomic<bool> dirty{false};     // written but not fsynced
  std::atomic<bool> syncing{false};
  // stats (main thread, except `fsyncs` which the fsync thread also bumps)
  uint64_t records_appended = 0;
  uint64_t bytes_written = 0;
  uint64_t file_bytes = 0;
  uint64_t recovered_records = 0;
  bool torn_tail_recovered = false;
  std::atomic<uint64_t> fsyncs{0};
  // replication support
  int rfd = -1;                       // read-only fd for cursors
  bool suppress = false;              // wal_append() is a no-op
  uint32_t last_crc = 0;
  uint64_t written_index = 0;         // last index that is in the file (not just buffered)
  std::vector<std::pair<uint64_t, uint64_t>> sparse;   // (index, file offset) every k_sparse records
} g_wal;

static bool pread_full(int fd, void *buf, size_t n, uint64_t off);
static const uint64_t k_sparse = 128;
static std::string g_wal_path;

static bool sparse_due(uint64_t index) {
  return g_wal.sparse.empty() || (index - 1) % k_sparse == 0;
}

static Histogram g_fsync_hist(k_fsync_latency_bounds);

static void wal_die(const char *what) {
  fprintf(stderr, "[wal] fatal: %s: %s\n", what, strerror(errno));
  abort();
}

static uint64_t now_ns() {
  struct timespec tv = {0, 0};
  clock_gettime(CLOCK_MONOTONIC, &tv);
  return (uint64_t)tv.tv_sec * 1000000000ull + (uint64_t)tv.tv_nsec;
}

// fdatasync with latency accounting; callable from any thread
static void timed_fdatasync() {
  uint64_t t0 = now_ns();
  if (fdatasync(g_wal.fd) != 0) wal_die("fdatasync");
  g_fsync_hist.observe_ns(now_ns() - t0);
  g_wal.fsyncs.fetch_add(1, std::memory_order_relaxed);
}

static void fsync_dir_of(const char *path) {
  std::string p(path);
  size_t slash = p.find_last_of('/');
  std::string dir = slash == std::string::npos ? "." : (slash == 0 ? "/" : p.substr(0, slash));
  int dfd = open(dir.c_str(), O_RDONLY | O_DIRECTORY);
  if (dfd >= 0) {
    (void)fsync(dfd);
    close(dfd);
  }
}

static void write_all_or_die(int fd, const char *p, size_t n) {
  while (n > 0) {
    ssize_t rv = write(fd, p, n);
    if (rv < 0 && errno == EINTR) continue;
    if (rv < 0) wal_die("write");      // e.g. ENOSPC: never pretend it was logged
    p += rv;
    n -= (size_t)rv;
  }
}

WalScan wal_open(const char *path, WalFsync mode,
                 const std::function<void(const WalRecord &)> &replay, bool compacted) {
  assert(g_wal.fd < 0);
  g_wal_path = path;
  g_wal.mode = mode;
  g_wal.replaying = true;
  g_wal.sparse.clear();
  g_wal.last_crc = 0;
  WalScan res = wal_scan(path, [&](const WalRecord &r) {
    if (sparse_due(r.index)) g_wal.sparse.emplace_back(r.index, r.offset);
    g_wal.last_crc = r.crc;
    if (replay) replay(r);
  }, compacted);
  g_wal.replaying = false;
  if (res.corrupt) {
    fprintf(stderr, "[wal] fatal: %s is corrupt: %s\n", path, res.error.c_str());
    fprintf(stderr, "[wal] refusing to start with a partial history; restore from backup\n");
    abort();
  }

  bool fresh = (res.valid_bytes == 0);
  int fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (fd < 0) wal_die("open");
  if (fresh) {
    // new file, or a torn header: (re)write the magic from scratch
    if (ftruncate(fd, 0) != 0) wal_die("ftruncate");
    write_all_or_die(fd, k_magic, sizeof(k_magic));
    res.valid_bytes = sizeof(k_magic);
  } else if (res.torn_tail) {
    fprintf(stderr, "[wal] dropping torn tail: truncating to %llu bytes (last index %llu)\n",
            (unsigned long long)res.valid_bytes, (unsigned long long)res.last_index);
    if (ftruncate(fd, (off_t)res.valid_bytes) != 0) wal_die("ftruncate");
  }
  if (fsync(fd) != 0) wal_die("fsync");
  fsync_dir_of(path);

  g_wal.fd = fd;
  g_wal.rfd = open(path, O_RDONLY);
  if (g_wal.rfd < 0) wal_die("open (read)");
  g_wal.written_index = res.last_index;
  g_wal.next_index = res.last_index + 1;
  g_wal.dirty = false;
  g_wal.file_bytes = res.valid_bytes;
  g_wal.recovered_records = res.records;
  g_wal.torn_tail_recovered = res.torn_tail;
  fprintf(stderr, "[wal] opened %s: %llu records replayed, next index %llu\n", path,
          (unsigned long long)res.records, (unsigned long long)g_wal.next_index);
  return res;
}

void wal_close() {
  if (g_wal.fd >= 0) {
    wal_sync_point();
    // a background wal_fsync_if_dirty() may still be using the descriptor
    while (g_wal.syncing.exchange(true)) sched_yield();
    (void)fsync(g_wal.fd);
    close(g_wal.fd);
    g_wal.fd = -1;
    g_wal.syncing = false;
  }
  if (g_wal.rfd >= 0) {
    close(g_wal.rfd);
    g_wal.rfd = -1;
  }
  g_wal.suppress = false;
  g_wal.buf.clear();
  g_wal.dirty = false;
}

uint64_t wal_append(const std::vector<std::string> &cmd, uint64_t term, uint8_t type) {
  if (g_wal.replaying || g_wal.suppress) return 0;
  assert(g_wal.fd >= 0);
  uint64_t index = g_wal.next_index++;
  size_t start = g_wal.buf.size();
  if (sparse_due(index)) g_wal.sparse.emplace_back(index, g_wal.file_bytes + start);
  encode_record(g_wal.buf, index, term, type, cmd);
  memcpy(&g_wal.last_crc, g_wal.buf.data() + start + 4, 4);
  g_wal.records_appended++;
  return index;
}

void wal_sync_point() {
  if (g_wal.buf.empty()) return;
  assert(g_wal.fd >= 0);
  write_all_or_die(g_wal.fd, g_wal.buf.data(), g_wal.buf.size());
  g_wal.bytes_written += g_wal.buf.size();
  g_wal.file_bytes += g_wal.buf.size();
  g_wal.written_index = g_wal.next_index - 1;
  g_wal.buf.clear();
  g_wal.dirty = true;
  if (g_wal.mode == WAL_FSYNC_ALWAYS) {
    timed_fdatasync();
    g_wal.dirty = false;
  }
}

bool wal_truncate_from(uint64_t index) {
  wal_sync_point();
  if (index < 1 || index > g_wal.written_index + 1) return false;
  if (index == g_wal.written_index + 1) return true;
  WalCursor cur;
  uint32_t crc = 0;
  if (!wal_cursor_open(index, cur)) return false;
  if (index > 1 && !wal_crc_at(index - 1, &crc)) return false;
  if (ftruncate(g_wal.fd, (off_t)cur.offset) != 0) wal_die("ftruncate");
  if (fdatasync(g_wal.fd) != 0) wal_die("fdatasync");
  g_wal.next_index = index;
  g_wal.written_index = index - 1;
  g_wal.file_bytes = cur.offset;
  g_wal.last_crc = crc;
  while (!g_wal.sparse.empty() && g_wal.sparse.back().first >= index) g_wal.sparse.pop_back();
  return true;
}

// Atomically make `content` the log file and reopen both descriptors on it.
static void replace_file(const std::string &content) {
  std::string tmp = g_wal_path + ".tmp";
  int fd = open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_APPEND, 0644);
  if (fd < 0) wal_die("open (rewrite)");
  write_all_or_die(fd, content.data(), content.size());
  if (fsync(fd) != 0) wal_die("fsync (rewrite)");
  if (rename(tmp.c_str(), g_wal_path.c_str()) != 0) wal_die("rename (rewrite)");
  fsync_dir_of(g_wal_path.c_str());
  int rfd = open(g_wal_path.c_str(), O_RDONLY);
  if (rfd < 0) wal_die("open (read)");
  while (g_wal.syncing.exchange(true)) sched_yield();   // the fsync thread uses fd
  close(g_wal.fd);
  close(g_wal.rfd);
  g_wal.fd = fd;
  g_wal.rfd = rfd;
  g_wal.dirty = false;
  g_wal.syncing = false;
  g_wal.file_bytes = content.size();
}

bool wal_compact(uint64_t keep_from) {
  wal_sync_point();
  WalCursor cur;
  if (keep_from > g_wal.written_index || !wal_cursor_open(keep_from, cur)) return false;
  std::string content(k_magic, sizeof(k_magic));
  content.resize(sizeof(k_magic) + (size_t)(g_wal.file_bytes - cur.offset));
  if (!pread_full(g_wal.rfd, &content[sizeof(k_magic)], content.size() - sizeof(k_magic), cur.offset))
    wal_die("read (compact)");
  std::vector<std::pair<uint64_t, uint64_t>> sparse;
  sparse.emplace_back(keep_from, sizeof(k_magic));
  for (const auto &s : g_wal.sparse) {
    if (s.first > keep_from) sparse.emplace_back(s.first, s.second - cur.offset + sizeof(k_magic));
  }
  replace_file(content);
  g_wal.sparse.swap(sparse);
  return true;
}

void wal_reset(uint64_t index, uint64_t term) {
  g_wal.buf.clear();
  std::string content(k_magic, sizeof(k_magic));
  encode_record(content, index, term, WAL_REC_NOOP, std::vector<std::string>());
  replace_file(content);
  memcpy(&g_wal.last_crc, content.data() + sizeof(k_magic) + 4, 4);
  g_wal.next_index = index + 1;
  g_wal.written_index = index;
  g_wal.sparse.assign(1, std::make_pair(index, (uint64_t)sizeof(k_magic)));
}

void wal_fsync_if_dirty() {
  if (g_wal.fd < 0) return;
  if (g_wal.syncing.exchange(true)) return;   // a sync is already running
  if (g_wal.dirty.exchange(false)) {
    timed_fdatasync();
  }
  g_wal.syncing = false;
}

bool wal_dirty() { return g_wal.dirty.load(); }
uint64_t wal_last_index() { return g_wal.next_index - 1; }
WalFsync wal_mode() { return g_wal.mode; }

WalStats wal_stats() {
  WalStats s;
  s.records_appended = g_wal.records_appended;
  s.bytes_written = g_wal.bytes_written;
  s.file_bytes = g_wal.file_bytes;
  s.fsyncs = g_wal.fsyncs.load(std::memory_order_relaxed);
  s.recovered_records = g_wal.recovered_records;
  s.torn_tail_recovered = g_wal.torn_tail_recovered;
  return s;
}

const Histogram &wal_fsync_histogram() { return g_fsync_hist; }

// ---- replication support ------------------------------------------------------

int wal_parse_record(const uint8_t *p, size_t avail, WalRecord &rec, size_t *used) {
  if (avail < k_header) return 0;
  uint32_t len = 0, crc = 0;
  memcpy(&len, p, 4);
  memcpy(&crc, p + 4, 4);
  if (len > k_max_payload) return -1;
  if (avail < k_header + (size_t)len) return 0;
  const uint8_t *payload = p + k_header;
  if (wal_crc32(payload, len) != crc) return -1;
  if (!decode_payload(payload, len, rec)) return -1;
  rec.crc = crc;
  *used = k_header + (size_t)len;
  return 1;
}

bool wal_append_raw(const uint8_t *data, size_t len) {
  if (g_wal.replaying || g_wal.fd < 0) return false;
  WalRecord r;
  size_t used = 0;
  if (wal_parse_record(data, len, r, &used) != 1 || used != len) return false;
  if (r.index != g_wal.next_index) return false;
  size_t start = g_wal.buf.size();
  if ((r.index - 1) % k_sparse == 0) g_wal.sparse.emplace_back(r.index, g_wal.file_bytes + start);
  g_wal.buf.append((const char *)data, len);
  g_wal.next_index++;
  g_wal.records_appended++;
  g_wal.last_crc = r.crc;
  return true;
}

void wal_suppress_append(bool on) { g_wal.suppress = on; }
uint32_t wal_last_crc() { return g_wal.last_crc; }

static bool pread_full(int fd, void *buf, size_t n, uint64_t off) {
  uint8_t *p = (uint8_t *)buf;
  while (n > 0) {
    ssize_t rv = pread(fd, p, n, (off_t)off);
    if (rv < 0 && errno == EINTR) continue;
    if (rv <= 0) return false;
    p += rv;
    n -= (size_t)rv;
    off += (uint64_t)rv;
  }
  return true;
}

bool wal_cursor_open(uint64_t from_index, WalCursor &cur) {
  if (g_wal.rfd < 0 || from_index < 1 || from_index > g_wal.written_index + 1) return false;
  if (from_index == g_wal.written_index + 1) {
    cur.next_index = from_index;
    cur.offset = g_wal.file_bytes;
    return true;
  }
  // nearest sparse entry at or before from_index, then walk record headers
  size_t lo = 0, hi = g_wal.sparse.size();
  while (lo < hi) {                       // first entry with index > from_index
    size_t mid = (lo + hi) / 2;
    if (g_wal.sparse[mid].first <= from_index) lo = mid + 1; else hi = mid;
  }
  if (lo == 0) return false;
  uint64_t idx = g_wal.sparse[lo - 1].first;
  uint64_t off = g_wal.sparse[lo - 1].second;
  while (idx < from_index) {
    uint32_t len = 0;
    if (!pread_full(g_wal.rfd, &len, 4, off)) return false;
    off += k_header + len;
    idx++;
  }
  cur.next_index = idx;
  cur.offset = off;
  return true;
}

size_t wal_cursor_read(WalCursor &cur, size_t max_bytes, std::string &out, uint64_t *last_index) {
  uint64_t avail = g_wal.file_bytes > cur.offset ? g_wal.file_bytes - cur.offset : 0;
  if (avail < k_header) return 0;
  // One pread for the whole batch, then split it into records in memory.
  size_t want = (size_t)std::min<uint64_t>(avail, std::max<size_t>(max_bytes, k_header));
  std::string chunk(want, '\0');
  if (!pread_full(g_wal.rfd, &chunk[0], want, cur.offset)) return 0;

  size_t pos = 0;
  uint64_t count = 0;
  while (pos + k_header <= chunk.size()) {
    uint32_t len = 0;
    memcpy(&len, chunk.data() + pos, 4);
    size_t total = k_header + (size_t)len;
    if (pos + total > chunk.size()) break;                  // record continues past the chunk
    pos += total;
    count++;
  }
  if (count == 0) {
    // the first record alone is bigger than max_bytes: read exactly that record
    uint32_t len = 0;
    memcpy(&len, chunk.data(), 4);
    size_t total = k_header + (size_t)len;
    if (cur.offset + total > g_wal.file_bytes) return 0;    // not fully written yet
    chunk.resize(total);
    if (total > want && !pread_full(g_wal.rfd, &chunk[0], total, cur.offset)) return 0;
    pos = total;
    count = 1;
  }
  out.append(chunk.data(), pos);
  cur.offset += pos;
  cur.next_index += count;
  if (last_index) *last_index = cur.next_index - 1;
  return pos;
}

bool wal_crc_at(uint64_t index, uint32_t *crc) {
  WalCursor cur;
  if (index < 1 || index > g_wal.written_index || !wal_cursor_open(index, cur)) return false;
  uint8_t hdr[8];
  if (!pread_full(g_wal.rfd, hdr, 8, cur.offset)) return false;
  memcpy(crc, hdr + 4, 4);
  return true;
}
