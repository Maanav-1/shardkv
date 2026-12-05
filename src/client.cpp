#include "client.h"

#include <algorithm>
#include <cstdio>
#include <set>

#include "common.h"

namespace skv {

// ---------------- ShardCaller ----------------

ShardCaller::ShardCaller(const Config& cfg)
    : cfg_(cfg), attempt_timeout_ms_(1500), dup_prob_(0), leader_(cfg.num_shards(), -1) {}

RpcClient* ShardCaller::client(int node) {
  std::lock_guard<std::mutex> g(mu_);
  std::map<int, std::shared_ptr<RpcClient> >::iterator it = clients_.find(node);
  if (it == clients_.end()) {
    std::shared_ptr<RpcClient> c = std::make_shared<RpcClient>(cfg_.node(node).host, cfg_.node(node).port);
    it = clients_.insert(std::make_pair(node, c)).first;
  }
  return it->second.get();
}

int ShardCaller::cached_leader(int shard) {
  std::lock_guard<std::mutex> g(mu_);
  int l = leader_[shard];
  if (l < 0) {
    const std::vector<int>& nodes = cfg_.shard_nodes(shard);
    l = nodes[rand_int(0, static_cast<int>(nodes.size()) - 1)];
  }
  return l;
}

void ShardCaller::set_leader(int shard, int node) {
  std::lock_guard<std::mutex> g(mu_);
  leader_[shard] = node;
}

int ShardCaller::next_node(int shard, int node) {
  const std::vector<int>& nodes = cfg_.shard_nodes(shard);
  for (size_t i = 0; i < nodes.size(); i++) {
    if (nodes[i] == node) return nodes[(i + 1) % nodes.size()];
  }
  return nodes[0];
}

bool ShardCaller::call(int shard, const std::string& req, std::string* resp, int64_t deadline_ms,
                       bool retry_locked, int attempt_timeout_ms) {
  if (shard < 0 || shard >= cfg_.num_shards()) return false;
  if (attempt_timeout_ms <= 0) attempt_timeout_ms = attempt_timeout_ms_;
  int node = cached_leader(shard);
  int failures = 0;
  const int replicas = static_cast<int>(cfg_.shard_nodes(shard).size());
  for (;;) {
    int64_t left = deadline_ms - mono_ms();
    if (left <= 0) return false;
    int timeout = static_cast<int>(std::min<int64_t>(left, attempt_timeout_ms));
    RpcClient* c = client(node);
    if (dup_prob_ > 0 && rand_double() < dup_prob_) {
      std::string ignored;
      c->call(req, &ignored, timeout);  // injected duplicate request
    }
    bool ok = c->call(req, resp, timeout);
    if (ok) {
      Decoder d(*resp);
      uint8_t st = d.u8();
      int hint = d.i32();
      if (!d.good()) {
        ok = false;
      } else if (st == ST_WRONG_LEADER) {
        bool valid = hint >= 0 && cfg_.valid_node(hint) && cfg_.node(hint).shard == shard && hint != node;
        node = valid ? hint : next_node(shard, node);
        if (valid) continue;  // follow the hint immediately
      } else if (st == ST_TIMEOUT) {
        node = next_node(shard, node);
      } else if (st == ST_LOCKED && retry_locked) {
        set_leader(shard, node);
        sleep_ms(rand_int(1, 10));
        continue;
      } else {
        set_leader(shard, node);
        return true;
      }
    } else {
      node = next_node(shard, node);
    }
    // Back off a little after every full round of failures (e.g. during an election).
    failures++;
    if (failures % replicas == 0) sleep_ms(rand_int(10, 50));
  }
}

// ---------------- Clerk ----------------

Clerk::Clerk(const Config& cfg, int op_timeout_ms)
    : cfg_(cfg), caller_(cfg), id_(rand_u64()), seq_(0), op_timeout_ms_(op_timeout_ms) {}

uint8_t Clerk::do_op(uint8_t op, const std::string& key, const std::string& value, std::string* out) {
  seq_++;
  Encoder e;
  e.u8(MSG_KV);
  e.u64(id_);
  e.u64(seq_);
  e.u8(op);
  e.str(key);
  e.str(value);
  std::string resp;
  int shard = cfg_.shard_of(key);
  if (!caller_.call(shard, e.data(), &resp, mono_ms() + op_timeout_ms_, true)) return ST_TIMEOUT;
  Decoder d(resp);
  uint8_t st = d.u8();
  d.i32();
  if (!d.good()) return ST_TIMEOUT;
  if (st != ST_OK && st != ST_NO_KEY) return st;  // e.g. BAD_REQUEST / WRONG_SHARD
  std::string v = d.str();
  if (!d.good()) return ST_TIMEOUT;
  if (out) *out = v;
  return st;
}

uint8_t Clerk::get(const std::string& key, std::string* value) { return do_op(OP_GET, key, "", value); }
uint8_t Clerk::put(const std::string& key, const std::string& value) { return do_op(OP_PUT, key, value, NULL); }
uint8_t Clerk::append(const std::string& key, const std::string& value) {
  return do_op(OP_APPEND, key, value, NULL);
}
uint8_t Clerk::del(const std::string& key) { return do_op(OP_DELETE, key, "", NULL); }

uint8_t Clerk::txn(const std::vector<TxnOp>& ops, bool* committed, std::vector<TxnRead>* reads) {
  *committed = false;
  if (ops.empty()) return ST_BAD_REQUEST;
  seq_++;
  char txid[64];
  snprintf(txid, sizeof(txid), "%016llx:%llu", static_cast<unsigned long long>(id_),
           static_cast<unsigned long long>(seq_));
  // The coordinator is the leader of the lowest-numbered shard involved.
  int coord = cfg_.num_shards();
  for (size_t i = 0; i < ops.size(); i++) coord = std::min(coord, cfg_.shard_of(ops[i].key));
  Encoder e;
  e.u8(MSG_TXN);
  e.str(txid);
  encode_ops(&e, ops);
  std::string resp;
  // The coordinator may need up to ~2 s per 2PC phase plus a Raft commit to answer.
  if (!caller_.call(coord, e.data(), &resp, mono_ms() + op_timeout_ms_, true, 6000)) return ST_TIMEOUT;
  Decoder d(resp);
  uint8_t st = d.u8();
  d.i32();
  if (st != ST_OK) return st;
  bool c = d.u8() != 0;
  std::vector<TxnRead> r;
  if (!decode_reads(&d, &r)) return ST_TIMEOUT;
  *committed = c;
  if (reads) *reads = r;
  return ST_OK;
}

// ---------------- admin helpers ----------------

bool fetch_status(const Config& cfg, int node, NodeStatus* st, int timeout_ms) {
  RpcClient c(cfg.node(node).host, cfg.node(node).port);
  Encoder e;
  e.u8(MSG_STATUS);
  std::string resp;
  if (!c.call(e.data(), &resp, timeout_ms)) return false;
  Decoder d(resp);
  uint8_t code = d.u8();
  d.i32();
  if (!d.good() || code != ST_OK) return false;
  return decode_status(&d, st);
}

bool send_fault(const Config& cfg, int node, const FaultConfig& f, int timeout_ms) {
  RpcClient c(cfg.node(node).host, cfg.node(node).port);
  Encoder e;
  e.u8(MSG_FAULT);
  encode_fault(&e, f);
  std::string resp;
  if (!c.call(e.data(), &resp, timeout_ms)) return false;
  Decoder d(resp);
  return d.u8() == ST_OK && d.good();
}

}  // namespace skv
