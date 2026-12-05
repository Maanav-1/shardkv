// client.h - client library.
//
// ShardCaller sends one request to "the leader of shard S": it remembers the last
// known leader per shard, follows leader hints, tries the other replicas on
// timeouts or errors, and keeps retrying until a deadline. It is used by the
// Clerk (clients) and by servers (2PC messages between shards).
//
// Clerk is the client API: Get/Put/Append/Delete and cross-shard transactions.
// Each Clerk has a random 64-bit id and numbers its requests; a retry reuses the
// same number so the servers execute it only once. A Clerk is used by one thread
// at a time (one request outstanding), matching the assumptions in the design.
#pragma once

#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "config.h"
#include "net.h"
#include "protocol.h"

namespace skv {

class ShardCaller {
 public:
  explicit ShardCaller(const Config& cfg);

  // Returns true when a final reply arrived (anything except WRONG_LEADER /
  // TIMEOUT, and LOCKED if retry_locked); *resp then holds the whole reply,
  // starting with the ReplyHeader. Returns false if the deadline passed.
  // attempt_timeout_ms (0 = default) bounds each single RPC attempt; it must exceed
  // the time the server may legitimately take to answer.
  bool call(int shard, const std::string& req, std::string* resp, int64_t deadline_ms,
            bool retry_locked, int attempt_timeout_ms = 0);

  void set_attempt_timeout_ms(int ms) { attempt_timeout_ms_ = ms; }
  // Fault injection: probability of sending each request twice.
  void set_dup_prob(double p) { dup_prob_ = p; }

 private:
  RpcClient* client(int node);
  int cached_leader(int shard);
  void set_leader(int shard, int node);
  int next_node(int shard, int node);

  const Config cfg_;
  int attempt_timeout_ms_;
  double dup_prob_;
  std::mutex mu_;
  std::vector<int> leader_;
  std::map<int, std::shared_ptr<RpcClient> > clients_;
};

class Clerk {
 public:
  explicit Clerk(const Config& cfg, int op_timeout_ms = 30000);

  // Each returns ST_OK, ST_NO_KEY, or ST_TIMEOUT (gave up; the operation may or
  // may not have been applied).
  uint8_t get(const std::string& key, std::string* value);
  uint8_t put(const std::string& key, const std::string& value);
  uint8_t append(const std::string& key, const std::string& value);
  uint8_t del(const std::string& key);

  // Runs ops atomically across shards (2PC). Returns ST_OK with *committed set,
  // or ST_TIMEOUT if no answer arrived (outcome unknown). Reads are filled for
  // TXN_GET ops when the transaction commits.
  uint8_t txn(const std::vector<TxnOp>& ops, bool* committed, std::vector<TxnRead>* reads);

  uint64_t id() const { return id_; }
  ShardCaller* caller() { return &caller_; }
  const Config& config() const { return cfg_; }

 private:
  uint8_t do_op(uint8_t op, const std::string& key, const std::string& value, std::string* out);

  const Config cfg_;
  ShardCaller caller_;
  uint64_t id_;
  uint64_t seq_;
  int op_timeout_ms_;
};

// Admin helpers used by shardkv_ctl and the benchmark tool.
bool fetch_status(const Config& cfg, int node, NodeStatus* st, int timeout_ms);
bool send_fault(const Config& cfg, int node, const FaultConfig& f, int timeout_ms);

}  // namespace skv
