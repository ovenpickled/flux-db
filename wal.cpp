#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#include <atomic>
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

WalScan wal_scan(const char *path, const std::function<void(const WalRecord &)> &fn) {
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
    if (remaining < k_header) { res.torn_tail = true; break; }
    uint32_t len = 0, crc = 0;
    memcpy(&len, base + pos, 4);
    memcpy(&crc, base + pos + 4, 4);
    if (k_header + (size_t)len > remaining) {
      // cut off by EOF: classic torn write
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
    if (rec.index != res.last_index + 1) {
      res.corrupt = true;
      res.error = "index gap at offset " + std::to_string(pos) + ": expected " +
                  std::to_string(res.last_index + 1) + ", found " + std::to_string(rec.index);
      return res;
    }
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
} g_wal;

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
                 const std::function<void(const WalRecord &)> &replay) {
  assert(g_wal.fd < 0);
  g_wal.mode = mode;
  g_wal.replaying = true;
  WalScan res = wal_scan(path, replay);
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
    (void)fsync(g_wal.fd);
    close(g_wal.fd);
    g_wal.fd = -1;
  }
  g_wal.buf.clear();
  g_wal.dirty = false;
}

uint64_t wal_append(const std::vector<std::string> &cmd, uint64_t term) {
  if (g_wal.replaying) return 0;
  assert(g_wal.fd >= 0);
  uint64_t index = g_wal.next_index++;
  encode_record(g_wal.buf, index, term, WAL_REC_CMD, cmd);
  g_wal.records_appended++;
  return index;
}

void wal_sync_point() {
  if (g_wal.buf.empty()) return;
  assert(g_wal.fd >= 0);
  write_all_or_die(g_wal.fd, g_wal.buf.data(), g_wal.buf.size());
  g_wal.bytes_written += g_wal.buf.size();
  g_wal.file_bytes += g_wal.buf.size();
  g_wal.buf.clear();
  g_wal.dirty = true;
  if (g_wal.mode == WAL_FSYNC_ALWAYS) {
    timed_fdatasync();
    g_wal.dirty = false;
  }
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
