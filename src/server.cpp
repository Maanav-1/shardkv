#include "server.h"

#include <thread>
#include <vector>

#include "common.h"

namespace skv {

static const int kTxnPhaseTimeoutMs = 2000;   // max wait for prepare votes / decide acks
static const int kTxnStuckAfterMs = 3000;      // prepared this long without decision -> resolve
static const size_t kMaxRequestBytes = 1u << 20;  // keeps every log entry far below the 64 MB frame limit

Server::Server(const Config& cfg, int id, const std::string& data_dir, const RaftOptions& opts)
    : cfg_(cfg),
      id_(id),
      shard_(cfg.node(id).shard),
      submit_timeout_ms_(cfg.param_int("submit_timeout_ms", 1000)),
      raft_(cfg, id, data_dir, opts, &fault_,
            std::bind(&Server::on_apply, this, std::placeholders::_1, std::placeholders::_2,
                      std::placeholders::_3)),
      caller_(cfg),
      rpc_(cfg.node(id).port,
           std::bind(&Server::handle, this, std::placeholders::_1, std::placeholders::_2)) {}

bool Server::start(std::string* err) {
  if (!raft_.init(err)) return false;
  if (!rpc_.start(err)) return false;
  raft_.start();
  std::thread(&Server::resolver_loop, this).detach();
  LOGI("server %d (shard %d) listening on port %d", id_, shard_, cfg_.node(id_).port);
  return true;
}

void Server::header(Encoder* out, uint8_t status) {
  out->u8(status);
  out->i32(raft_.leader_hint());
}

// ---------------------------------------------------------------- Raft glue

void Server::on_apply(uint64_t index, uint64_t term, const std::string& data) {
  ApplyResult r = kv_.apply(data);
  std::lock_guard<std::mutex> g(wmu_);
  std::map<uint64_t, Waiter*>::iterator it = waiters_.find(index);
  if (it == waiters_.end()) return;
  Waiter* w = it->second;
  w->done = true;
  w->applied_term = term;
  w->res = r;
  w->cv.notify_one();
  waiters_.erase(it);
}

uint8_t Server::submit(const std::string& cmd, ApplyResult* res) {
  Waiter w;
  uint64_t index = 0;
  std::unique_lock<std::mutex> lk(wmu_);
  if (!raft_.propose(cmd, &index, &w.term)) return ST_WRONG_LEADER;
  // An older waiter on the same index belongs to an entry that was overwritten
  // after a leadership change; tell it that it lost.
  std::map<uint64_t, Waiter*>::iterator old = waiters_.find(index);
  if (old != waiters_.end()) {
    old->second->done = true;
    old->second->applied_term = 0;
    old->second->cv.notify_one();
  }
  waiters_[index] = &w;
  int64_t deadline = mono_ms() + submit_timeout_ms_;
  while (!w.done) {
    int64_t left = deadline - mono_ms();
    if (left <= 0) break;
    w.cv.wait_for(lk, std::chrono::milliseconds(left));
  }
  if (!w.done) {
    std::map<uint64_t, Waiter*>::iterator it = waiters_.find(index);
    if (it != waiters_.end() && it->second == &w) waiters_.erase(it);
    return ST_TIMEOUT;
  }
  // A different term at our index means another leader's entry won.
  if (w.applied_term != w.term) return ST_WRONG_LEADER;
  *res = w.res;
  return ST_OK;
}

// ---------------------------------------------------------------- dispatch

bool Server::handle(const std::string& req, std::string* resp) {
  Decoder d(req);
  uint8_t type = d.u8();
  Encoder out;
  bool reply = true;
  switch (type) {
    case MSG_REQUEST_VOTE: reply = raft_.handle_request_vote(&d, &out); break;
    case MSG_APPEND_ENTRIES: reply = raft_.handle_append_entries(&d, &out); break;
    case MSG_KV: reply = handle_kv(&d, &out); break;
    case MSG_TXN: handle_txn(&d, &out); break;
    case MSG_PREPARE: handle_prepare(&d, &out); break;
    case MSG_DECIDE: handle_decide(&d, &out); break;
    case MSG_QUERY: handle_query(&d, &out); break;
    case MSG_STATUS: handle_status(&out); break;
    case MSG_FAULT: handle_fault(&d, &out); break;
    default: header(&out, ST_BAD_REQUEST); break;
  }
  if (!reply) return false;
  *resp = out.data();
  return true;
}

bool Server::handle_kv(Decoder* d, Encoder* out) {
  uint64_t client_id = d->u64();
  uint64_t seq = d->u64();
  uint8_t op = d->u8();
  std::string key = d->str();
  std::string value = d->str();
  if (!d->good() || op < OP_GET || op > OP_DELETE || key.size() + value.size() > kMaxRequestBytes) {
    header(out, ST_BAD_REQUEST);
    return true;
  }
  if (cfg_.shard_of(key) != shard_) {
    header(out, ST_WRONG_SHARD);
    return true;
  }
  ApplyResult res;
  uint8_t st = submit(encode_op_cmd(client_id, seq, op, key, value), &res);
  if (st != ST_OK) {
    header(out, st);
    out->str("");
  } else {
    header(out, res.status);
    out->str(res.value);
  }
  // Fault injection: the op was executed, but the client never hears back and retries.
  return !fault_.drop_reply();
}

// ---------------------------------------------------------------- 2PC coordinator

void Server::handle_txn(Decoder* d, Encoder* out) {
  std::string txid = d->str();
  std::vector<TxnOp> ops;
  size_t total = 0;
  bool ok = decode_ops(d, &ops) && !ops.empty();
  for (size_t i = 0; ok && i < ops.size(); i++) total += ops[i].key.size() + ops[i].value.size() + 16;
  if (!ok || total > kMaxRequestBytes) {
    header(out, ST_BAD_REQUEST);
    return;
  }
  if (!raft_.is_leader()) {
    header(out, ST_WRONG_LEADER);
    return;
  }
  std::map<int, std::vector<TxnOp> > by_shard;
  for (size_t i = 0; i < ops.size(); i++) by_shard[cfg_.shard_of(ops[i].key)].push_back(ops[i]);
  std::vector<int> shards;
  for (std::map<int, std::vector<TxnOp> >::iterator it = by_shard.begin(); it != by_shard.end(); ++it)
    shards.push_back(it->first);

  bool commit = false;
  std::vector<TxnRead> reads;
  if (!kv_.find_decision(txid, &commit, &reads)) {
    // Phase 1: ask every involved shard (in parallel) to lock and vote. Each
    // participant logs its vote through its own Raft group before answering.
    std::vector<uint8_t> votes(shards.size(), VOTE_NO);
    std::vector<std::vector<TxnRead> > shard_reads(shards.size());
    std::vector<std::string> reqs(shards.size());
    for (size_t i = 0; i < shards.size(); i++) {
      Encoder req;
      req.u8(MSG_PREPARE);
      req.str(txid);
      req.i32(shard_);
      encode_ops(&req, by_shard[shards[i]]);
      reqs[i] = req.data();
    }
    std::vector<std::thread> threads;
    int64_t deadline = mono_ms() + kTxnPhaseTimeoutMs;
    for (size_t i = 0; i < shards.size(); i++) {
      threads.push_back(std::thread([&, i]() {
        std::string resp;
        if (!caller_.call(shards[i], reqs[i], &resp, deadline, false)) return;  // no answer = NO
        Decoder rd(resp);
        uint8_t st = rd.u8();
        rd.i32();
        uint8_t vote = rd.u8();
        std::vector<TxnRead> r;
        if (st == ST_OK && decode_reads(&rd, &r)) {
          votes[i] = vote;
          shard_reads[i] = r;
        }
      }));
    }
    for (size_t i = 0; i < threads.size(); i++) threads[i].join();
    bool all_yes = true;
    for (size_t i = 0; i < votes.size(); i++) {
      if (votes[i] != VOTE_YES && votes[i] != VOTE_DECIDED_COMMIT) all_yes = false;
    }
    std::vector<TxnRead> all_reads;
    if (all_yes) {
      for (size_t i = 0; i < shard_reads.size(); i++)
        all_reads.insert(all_reads.end(), shard_reads[i].begin(), shard_reads[i].end());
    }
    // The decision is durable (logged through Raft) before anyone is told.
    // The first decision logged for a txid wins, so read back the real outcome.
    ApplyResult res;
    uint8_t st = submit(encode_decision_cmd(txid, all_yes, all_reads), &res);
    if (st != ST_OK) {
      header(out, st);  // client retries with the same txid
      return;
    }
    commit = res.commit;
    reads = res.reads;
  }

  // Phase 2: tell every participant (in parallel). Participants that miss this
  // message will ask us later through MSG_QUERY, so we do not wait forever.
  std::vector<std::thread> threads;
  int64_t deadline = mono_ms() + kTxnPhaseTimeoutMs;
  for (size_t i = 0; i < shards.size(); i++) {
    int s = shards[i];
    threads.push_back(std::thread([this, s, &txid, commit, deadline]() { send_decide(s, txid, commit, deadline); }));
  }
  for (size_t i = 0; i < threads.size(); i++) threads[i].join();

  header(out, ST_OK);
  out->u8(commit ? 1 : 0);
  encode_reads(out, commit ? reads : std::vector<TxnRead>());
}

bool Server::send_decide(int shard, const std::string& txid, bool commit, int64_t deadline_ms) {
  Encoder req;
  req.u8(MSG_DECIDE);
  req.str(txid);
  req.u8(commit ? 1 : 0);
  std::string resp;
  if (!caller_.call(shard, req.data(), &resp, deadline_ms, false)) return false;
  Decoder d(resp);
  return d.u8() == ST_OK;
}

// ---------------------------------------------------------------- 2PC participant

void Server::handle_prepare(Decoder* d, Encoder* out) {
  std::string txid = d->str();
  int coord_shard = d->i32();
  std::vector<TxnOp> ops;
  if (!decode_ops(d, &ops) || coord_shard < 0 || coord_shard >= cfg_.num_shards()) {
    header(out, ST_BAD_REQUEST);
    return;
  }
  for (size_t i = 0; i < ops.size(); i++) {
    if (cfg_.shard_of(ops[i].key) != shard_) {
      header(out, ST_WRONG_SHARD);
      return;
    }
  }
  ApplyResult res;
  uint8_t st = submit(encode_prepare_cmd(txid, coord_shard, ops), &res);
  header(out, st);
  if (st == ST_OK) {
    out->u8(res.vote);
    encode_reads(out, res.reads);
  }
}

void Server::handle_decide(Decoder* d, Encoder* out) {
  std::string txid = d->str();
  bool commit = d->u8() != 0;
  if (!d->good()) {
    header(out, ST_BAD_REQUEST);
    return;
  }
  ApplyResult res;
  header(out, submit(encode_decide_cmd(txid, commit), &res));
}

void Server::handle_query(Decoder* d, Encoder* out) {
  std::string txid = d->str();
  if (!d->good()) {
    header(out, ST_BAD_REQUEST);
    return;
  }
  // Logging ABORT is a no-op if a decision already exists (first decision wins),
  // so this either returns the real decision or makes sure the txn can never commit.
  ApplyResult res;
  uint8_t st = submit(encode_decision_cmd(txid, false, std::vector<TxnRead>()), &res);
  header(out, st);
  if (st == ST_OK) out->u8(res.commit ? 1 : 0);
}

// Finishes transactions whose coordinator crashed (or whose decide message was
// lost): a prepared txn that waited too long asks the coordinator shard.
void Server::resolver_loop() {
  for (;;) {
    sleep_ms(500);
    if (!raft_.is_leader()) continue;
    std::vector<PendingTxn> stuck = kv_.stuck_txns(mono_ms() - kTxnStuckAfterMs);
    for (size_t i = 0; i < stuck.size(); i++) {
      const PendingTxn& p = stuck[i];
      bool commit = false;
      if (p.coord_shard < 0 || p.coord_shard >= cfg_.num_shards()) {
        commit = false;  // cannot happen (validated in handle_prepare); abort defensively
      } else if (p.coord_shard == shard_) {
        ApplyResult res;
        if (submit(encode_decision_cmd(p.txid, false, std::vector<TxnRead>()), &res) != ST_OK) continue;
        commit = res.commit;
      } else {
        Encoder req;
        req.u8(MSG_QUERY);
        req.str(p.txid);
        std::string resp;
        if (!caller_.call(p.coord_shard, req.data(), &resp, mono_ms() + kTxnPhaseTimeoutMs, false)) continue;
        Decoder d(resp);
        uint8_t st = d.u8();
        d.i32();
        uint8_t c = d.u8();
        if (!d.good() || st != ST_OK) continue;
        commit = c != 0;
      }
      ApplyResult res;
      if (submit(encode_decide_cmd(p.txid, commit), &res) == ST_OK) {
        LOGI("resolved stuck txn %s -> %s", p.txid.c_str(), commit ? "COMMIT" : "ABORT");
      }
    }
  }
}

// ---------------------------------------------------------------- admin

void Server::handle_status(Encoder* out) {
  NodeStatus st;
  st.id = id_;
  st.shard = shard_;
  raft_.fill_status(&st);
  kv_.stats(&st.num_keys, &st.locked_keys);
  st.fault = fault_string(fault_.get());
  header(out, ST_OK);
  encode_status(out, st);
}

void Server::handle_fault(Decoder* d, Encoder* out) {
  FaultConfig f;
  if (!decode_fault(d, &f)) {
    header(out, ST_BAD_REQUEST);
    return;
  }
  fault_.set(f);
  LOGI("fault injection set: %s", fault_string(f).c_str());
  header(out, ST_OK);
}

}  // namespace skv
