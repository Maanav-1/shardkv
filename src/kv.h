// kv.h - the replicated state machine of one shard.
//
// Every replica applies the same committed Raft commands in the same order, so
// every replica ends up with the same state. The state is:
//   * data       - the key/value map
//   * sessions   - last request seq number (and reply) per client, so a retried
//                  request is executed only once
//   * locks/txns - 2PC participant state (which keys are locked by which txn)
//   * decisions  - 2PC coordinator decisions (commit/abort per txid)
// Nothing here is written to disk directly: after a restart the state is rebuilt
// by re-applying the durable Raft log.
#pragma once

#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <vector>

#include "protocol.h"

namespace skv {

struct ApplyResult {
  uint8_t status;
  std::string value;            // OP_GET
  uint8_t vote;                 // CMD_PREPARE
  bool commit;                  // CMD_DECISION
  std::vector<TxnRead> reads;   // CMD_PREPARE / CMD_DECISION
  ApplyResult() : status(ST_OK), vote(VOTE_NO), commit(false) {}
};

// Command encoders (the payload of a Raft log entry).
std::string encode_op_cmd(uint64_t client_id, uint64_t seq, uint8_t op, const std::string& key,
                          const std::string& value);
std::string encode_prepare_cmd(const std::string& txid, int coord_shard, const std::vector<TxnOp>& ops);
std::string encode_decide_cmd(const std::string& txid, bool commit);
std::string encode_decision_cmd(const std::string& txid, bool commit, const std::vector<TxnRead>& reads);

struct PendingTxn {
  std::string txid;
  int coord_shard;
};

class KVStore {
 public:
  ApplyResult apply(const std::string& cmd);

  // Prepared transactions that have been waiting for a decision since before
  // `before_ms` (mono clock on this replica). Used to resolve orphaned txns.
  std::vector<PendingTxn> stuck_txns(int64_t before_ms);
  // Coordinator side: looks up a decision already made for txid.
  bool find_decision(const std::string& txid, bool* commit, std::vector<TxnRead>* reads);
  void stats(uint64_t* num_keys, uint64_t* locked_keys);

 private:
  enum TxnState { TXN_PREPARED, TXN_COMMITTED, TXN_ABORTED };
  struct TxnRecord {
    TxnState state;
    int coord_shard;
    std::vector<TxnOp> ops;
    std::vector<TxnRead> reads;
    int64_t prepared_at_ms;
  };
  struct Session {
    uint64_t seq;
    ApplyResult reply;
  };
  struct Decision {
    bool commit;
    std::vector<TxnRead> reads;
  };

  ApplyResult apply_op(Decoder* d);
  ApplyResult apply_prepare(Decoder* d);
  ApplyResult apply_decide(Decoder* d);
  ApplyResult apply_decision(Decoder* d);
  bool locked_by_other(const std::string& key, const std::string& txid) const;

  std::mutex mu_;  // apply() runs on the applier thread; queries come from others
  std::map<std::string, std::string> data_;
  std::map<uint64_t, Session> sessions_;
  std::map<std::string, std::string> locks_;  // key -> txid
  std::map<std::string, TxnRecord> txns_;     // participant records
  std::map<std::string, Decision> decisions_; // coordinator records
};

bool parse_int64(const std::string& s, int64_t* out);

}  // namespace skv
