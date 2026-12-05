// server.h - one ShardKV server process: a replica of one shard.
//
// Request handling:
//   MSG_KV       Get/Put/Append/Delete. Every op (reads too) goes through the Raft
//                log, so a reply always reflects the latest committed state.
//   MSG_TXN      this node acts as 2PC coordinator for a cross-shard transaction.
//   MSG_PREPARE / MSG_DECIDE   2PC participant steps (logged through Raft).
//   MSG_QUERY    a participant asks the coordinator shard for a txn's outcome;
//                if nothing was decided yet, ABORT is logged and returned.
//   MSG_REQUEST_VOTE / MSG_APPEND_ENTRIES  Raft.
//   MSG_STATUS / MSG_FAULT                 admin.
#pragma once

#include <condition_variable>
#include <map>
#include <mutex>
#include <string>

#include "client.h"
#include "config.h"
#include "fault.h"
#include "kv.h"
#include "net.h"
#include "raft.h"

namespace skv {

class Server {
 public:
  Server(const Config& cfg, int id, const std::string& data_dir, const RaftOptions& opts);
  bool start(std::string* err);

 private:
  struct Waiter {
    uint64_t term;
    bool done;
    uint64_t applied_term;
    ApplyResult res;
    std::condition_variable cv;
    Waiter() : term(0), done(false), applied_term(0) {}
  };

  bool handle(const std::string& req, std::string* resp);
  void on_apply(uint64_t index, uint64_t term, const std::string& data);
  // Proposes cmd and waits until it is applied. Returns ST_OK (result in *res),
  // ST_WRONG_LEADER or ST_TIMEOUT.
  uint8_t submit(const std::string& cmd, ApplyResult* res);
  void header(Encoder* out, uint8_t status);

  bool handle_kv(Decoder* d, Encoder* out);
  void handle_txn(Decoder* d, Encoder* out);
  void handle_prepare(Decoder* d, Encoder* out);
  void handle_decide(Decoder* d, Encoder* out);
  void handle_query(Decoder* d, Encoder* out);
  void handle_status(Encoder* out);
  void handle_fault(Decoder* d, Encoder* out);

  // 2PC helpers
  bool send_decide(int shard, const std::string& txid, bool commit, int64_t deadline_ms);
  void resolver_loop();

  const Config cfg_;
  const int id_;
  const int shard_;
  const int submit_timeout_ms_;
  Fault fault_;
  KVStore kv_;
  Raft raft_;
  ShardCaller caller_;  // for messages to other shards
  RpcServer rpc_;

  std::mutex wmu_;
  std::map<uint64_t, Waiter*> waiters_;  // log index -> request waiting for it
};

}  // namespace skv
