// protocol.h - message formats shared by servers, the client library and the tools.
//
// Every request payload starts with a MsgType byte. Every reply to a client-facing
// request starts with a ReplyHeader: [u8 status][i32 leader_hint].
#pragma once

#include <cstdint>
#include <set>
#include <string>
#include <vector>

#include "common.h"

namespace skv {

enum MsgType : uint8_t {
  MSG_REQUEST_VOTE = 1,    // Raft, between replicas of one shard
  MSG_APPEND_ENTRIES = 2,  // Raft, between replicas of one shard
  MSG_KV = 3,              // client -> shard leader: Get/Put/Append/Delete
  MSG_TXN = 4,             // client -> coordinator shard leader: cross-shard transaction
  MSG_PREPARE = 5,         // coordinator -> participant shard leader (2PC phase 1)
  MSG_DECIDE = 6,          // coordinator -> participant shard leader (2PC phase 2)
  MSG_QUERY = 7,           // participant -> coordinator shard: "what was decided for txid?"
  MSG_STATUS = 8,          // admin: node status
  MSG_FAULT = 9,           // admin: set fault-injection settings
};

enum Status : uint8_t {
  ST_OK = 0,
  ST_NO_KEY = 1,
  ST_WRONG_LEADER = 2,
  ST_TIMEOUT = 3,      // the leader did not commit the request in time; retry
  ST_LOCKED = 4,       // key is locked by an in-progress transaction; retry later
  ST_BAD_REQUEST = 5,
  ST_WRONG_SHARD = 6,
};
const char* status_name(uint8_t st);

enum OpType : uint8_t { OP_GET = 1, OP_PUT = 2, OP_APPEND = 3, OP_DELETE = 4 };

// ---- transactions ----
enum TxnOpType : uint8_t {
  TXN_GET = 1,  // read the key (returned to the client if the txn commits)
  TXN_PUT = 2,  // set the key to value
  TXN_ADD = 3,  // add delta to the integer stored at key; votes NO if the result would be < 0
};

struct TxnOp {
  uint8_t type;
  std::string key;
  std::string value;  // TXN_PUT
  int64_t delta;      // TXN_ADD
  TxnOp() : type(TXN_GET), delta(0) {}
};

struct TxnRead {
  std::string key;
  bool found;
  std::string value;
  TxnRead() : found(false) {}
};

enum Vote : uint8_t { VOTE_NO = 0, VOTE_YES = 1, VOTE_DECIDED_COMMIT = 2, VOTE_DECIDED_ABORT = 3 };

void encode_ops(Encoder* e, const std::vector<TxnOp>& ops);
bool decode_ops(Decoder* d, std::vector<TxnOp>* ops);
void encode_reads(Encoder* e, const std::vector<TxnRead>& reads);
bool decode_reads(Decoder* d, std::vector<TxnRead>* reads);

// ---- fault injection settings (applied by the receiving node) ----
struct FaultConfig {
  std::set<int> blocked;  // Raft messages to/from these node ids are dropped (network partition)
  double drop;            // probability an outgoing Raft message is dropped
  double dup;             // probability an outgoing Raft message is sent twice
  int delay_ms;           // outgoing Raft messages are delayed uniformly in [0, delay_ms]
  double drop_reply;      // probability a client reply is dropped after the request is executed
  FaultConfig() : drop(0), dup(0), delay_ms(0), drop_reply(0) {}
  bool any() const { return !blocked.empty() || drop > 0 || dup > 0 || delay_ms > 0 || drop_reply > 0; }
};
void encode_fault(Encoder* e, const FaultConfig& f);
bool decode_fault(Decoder* d, FaultConfig* f);
std::string fault_string(const FaultConfig& f);

// ---- node status (admin) ----
struct NodeStatus {
  int id;
  int shard;
  std::string role;  // leader / follower / candidate
  uint64_t term;
  int leader;        // known leader id or -1
  uint64_t commit_index;
  uint64_t last_applied;
  uint64_t last_index;
  uint64_t applied_hash;  // rolling hash of every applied log entry (compares replicas)
  uint64_t num_keys;
  uint64_t locked_keys;
  std::string fault;
  NodeStatus() : id(-1), shard(-1), term(0), leader(-1), commit_index(0), last_applied(0),
                 last_index(0), applied_hash(0), num_keys(0), locked_keys(0) {}
};
void encode_status(Encoder* e, const NodeStatus& s);
bool decode_status(Decoder* d, NodeStatus* s);

// ---- Raft log commands (the data inside each log entry) ----
enum CmdType : uint8_t {
  CMD_NOOP = 0,      // appended by every new leader
  CMD_OP = 1,        // client Get/Put/Append/Delete
  CMD_PREPARE = 2,   // participant: lock keys and vote
  CMD_DECIDE = 3,    // participant: apply or discard a prepared txn, unlock keys
  CMD_DECISION = 4,  // coordinator: durable commit/abort decision (first decision wins)
};

}  // namespace skv
