#pragma once

// Write-ahead log for Flux DB.
//
// On-disk layout (host byte order, like the wire protocol):
//
//   file    := MAGIC(8) record*
//   record  := payload_len(u32) crc32(u32, over payload) payload
//   payload := index(u64) term(u64) type(u8) nargs(u32) { len(u32) bytes }*
//
// `index` is a dense, strictly increasing sequence number starting at 1.
// `term` is always 0 until Raft lands (M4/M5); it is in the format now so the
// same file can later serve as the replicated log without a migration.
//
// Recovery policy:
//   * A record that is cut off by EOF, or whose CRC fails but which is the very
//     last record in the file, is a torn write from a crash. It is dropped and
//     the file is truncated back to the last good record.
//   * Anything else (bad CRC with more data after it, a gap in indexes, bad
//     magic) is real corruption. The server refuses to start rather than
//     silently serving a partial history.

#include <stdint.h>
#include <stddef.h>
#include <functional>
#include <string>
#include <vector>

#include "metrics.h"

enum WalFsync {
  WAL_FSYNC_NO = 0,        // never fsync (OS decides)
  WAL_FSYNC_EVERYSEC = 1,  // fsync from a background thread, ~once a second
  WAL_FSYNC_ALWAYS = 2,    // fsync before any response for the batch is sent
};

enum WalRecordType : uint8_t {
  WAL_REC_CMD = 1,         // a state machine command
};

struct WalRecord {
  uint64_t index = 0;
  uint64_t term = 0;
  uint8_t type = WAL_REC_CMD;
  std::vector<std::string> cmd;
};

struct WalScan {
  uint64_t records = 0;       // number of valid records
  uint64_t last_index = 0;    // index of the last valid record (0 if none)
  uint64_t valid_bytes = 0;   // file offset just past the last valid record
  bool torn_tail = false;     // trailing bytes were dropped (crash artifact)
  bool corrupt = false;       // unrecoverable corruption was found
  std::string error;          // human readable reason when corrupt
};

// Read-only scan. Calls `fn` for each valid record in order. Does not modify
// the file. A missing file scans as empty.
WalScan wal_scan(const char *path, const std::function<void(const WalRecord &)> &fn);

// Recover and open for appending: scans `path` (feeding each record to
// `replay`), truncates a torn tail, and positions for append. Aborts the
// process on corruption. Creates the file (and fsyncs its directory) if absent.
WalScan wal_open(const char *path, WalFsync mode,
                 const std::function<void(const WalRecord &)> &replay);
void wal_close();

// Buffer one command for the log and return its index. No I/O happens here.
// Returns 0 (and does nothing) while replaying during wal_open.
uint64_t wal_append(const std::vector<std::string> &cmd, uint64_t term = 0);

// Call once per event-loop batch, BEFORE sending responses for it.
// Writes buffered records to the file and, in WAL_FSYNC_ALWAYS mode, fsyncs.
// This is group commit: one write (and one fsync) covers every command parsed
// since the previous call.
void wal_sync_point();

// Safe to call from another thread. fdatasyncs if anything was written since
// the last sync. Used for WAL_FSYNC_EVERYSEC.
void wal_fsync_if_dirty();

// True if written-but-not-yet-fsynced data exists (main thread uses this to
// decide whether it needs a wake-up timer).
bool wal_dirty();

uint64_t wal_last_index();
WalFsync wal_mode();

// Counters for the metrics endpoint. Safe to call from the main thread.
struct WalStats {
  uint64_t records_appended = 0;     // since process start
  uint64_t bytes_written = 0;        // since process start
  uint64_t file_bytes = 0;           // current size of the log file
  uint64_t fsyncs = 0;               // since process start
  uint64_t recovered_records = 0;    // replayed at startup
  bool torn_tail_recovered = false;  // a torn final record was dropped at startup
};
WalStats wal_stats();
const Histogram &wal_fsync_histogram();

// CRC-32 (IEEE 802.3, same as zlib's crc32), exposed for tests.
uint32_t wal_crc32(const uint8_t *data, size_t len);
