#pragma once

// Byte formats that connect the pure Raft core (raft.h) to the server: peer
// messages, log entry payloads, and the durable term/vote file.

#include <string>
#include <vector>

#include "raft.h"

// a command (argument list) <-> the opaque data of a Raft entry
std::string raft_encode_cmd(const std::vector<std::string> &cmd);
bool raft_decode_cmd(const std::string &data, std::vector<std::string> &cmd);

// peer messages (host byte order, like the rest of Flux)
std::string raft_encode_msg(const raft::Message &m);
bool raft_decode_msg(const std::string &data, raft::Message &m);   // false: malformed

// <dir>/raft.meta: replaced atomically and fsynced before save returns
enum RaftMetaStatus { RAFT_META_OK, RAFT_META_MISSING, RAFT_META_BAD };
RaftMetaStatus raft_meta_load(const std::string &dir, raft::NodeId *id, raft::HardState *hs);
void raft_meta_save(const std::string &dir, raft::NodeId id, const raft::HardState &hs);  // aborts on I/O error
