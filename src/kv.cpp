#include "kv.h"

#include <cctype>
#include <cerrno>
#include <cstdlib>
#include <sstream>

#include "common.h"

namespace skv {

bool parse_int64(const std::string& s, int64_t* out) {
  if (s.empty()) return false;
  errno = 0;
  char* end = NULL;
  long long v = strtoll(s.c_str(), &end, 10);
  if (errno != 0 || end != s.c_str() + s.size() || isspace(static_cast<unsigned char>(s[0]))) return false;
  *out = v;
  return true;
}

static std::string int_to_string(int64_t v) {
  std::ostringstream o;
  o << v;
  return o.str();
}

std::string encode_op_cmd(uint64_t client_id, uint64_t seq, uint8_t op, const std::string& key,
                          const std::string& value) {
  Encoder e;
  e.u8(CMD_OP);
  e.u64(client_id);
  e.u64(seq);
  e.u8(op);
  e.str(key);
  e.str(value);
  return e.data();
}

std::string encode_prepare_cmd(const std::string& txid, int coord_shard, const std::vector<TxnOp>& ops) {
  Encoder e;
  e.u8(CMD_PREPARE);
  e.str(txid);
  e.i32(coord_shard);
  encode_ops(&e, ops);
  return e.data();
}

std::string encode_decide_cmd(const std::string& txid, bool commit) {
  Encoder e;
  e.u8(CMD_DECIDE);
  e.str(txid);
  e.u8(commit ? 1 : 0);
  return e.data();
}

std::string encode_decision_cmd(const std::string& txid, bool commit, const std::vector<TxnRead>& reads) {
  Encoder e;
  e.u8(CMD_DECISION);
  e.str(txid);
  e.u8(commit ? 1 : 0);
  encode_reads(&e, reads);
  return e.data();
}

ApplyResult KVStore::apply(const std::string& cmd) {
  std::lock_guard<std::mutex> g(mu_);
  Decoder d(cmd);
  uint8_t type = d.u8();
  switch (type) {
    case CMD_NOOP: return ApplyResult();
    case CMD_OP: return apply_op(&d);
    case CMD_PREPARE: return apply_prepare(&d);
    case CMD_DECIDE: return apply_decide(&d);
    case CMD_DECISION: return apply_decision(&d);
    default: {
      // Every replica sees the same bytes, so ignoring a bad command keeps them identical.
      LOGE("kv: unknown command type %d", type);
      ApplyResult r;
      r.status = ST_BAD_REQUEST;
      return r;
    }
  }
}

bool KVStore::locked_by_other(const std::string& key, const std::string& txid) const {
  std::map<std::string, std::string>::const_iterator it = locks_.find(key);
  return it != locks_.end() && it->second != txid;
}

ApplyResult KVStore::apply_op(Decoder* d) {
  uint64_t client_id = d->u64();
  uint64_t seq = d->u64();
  uint8_t op = d->u8();
  std::string key = d->str();
  std::string value = d->str();
  ApplyResult r;
  if (!d->good()) {
    r.status = ST_BAD_REQUEST;
    return r;
  }
  // Duplicate detection: each client has at most one request outstanding, so the
  // highest seq seen per client is enough. A retry returns the saved reply.
  std::map<uint64_t, Session>::iterator s = sessions_.find(client_id);
  if (s != sessions_.end() && seq <= s->second.seq) {
    if (seq == s->second.seq) return s->second.reply;
    return r;  // an old duplicate; the client has already moved on
  }
  // A key locked by a prepared 2PC transaction cannot be touched until the
  // transaction is decided. Not recorded in the session table, so a retry runs again.
  if (locks_.count(key)) {
    r.status = ST_LOCKED;
    return r;
  }
  switch (op) {
    case OP_GET: {
      std::map<std::string, std::string>::iterator it = data_.find(key);
      if (it == data_.end()) {
        r.status = ST_NO_KEY;
      } else {
        r.value = it->second;
      }
      break;
    }
    case OP_PUT: data_[key] = value; break;
    case OP_APPEND: data_[key].append(value); break;
    case OP_DELETE:
      if (data_.erase(key) == 0) r.status = ST_NO_KEY;
      break;
    default: r.status = ST_BAD_REQUEST; break;
  }
  Session& sess = sessions_[client_id];
  sess.seq = seq;
  sess.reply = r;
  return r;
}

ApplyResult KVStore::apply_prepare(Decoder* d) {
  std::string txid = d->str();
  int coord_shard = d->i32();
  std::vector<TxnOp> ops;
  ApplyResult r;
  if (!decode_ops(d, &ops)) {
    r.status = ST_BAD_REQUEST;
    return r;
  }
  std::map<std::string, TxnRecord>::iterator it = txns_.find(txid);
  if (it != txns_.end()) {  // duplicate prepare: answer the same way again
    if (it->second.state == TXN_PREPARED) {
      r.vote = VOTE_YES;
      r.reads = it->second.reads;
    } else {
      r.vote = it->second.state == TXN_COMMITTED ? VOTE_DECIDED_COMMIT : VOTE_DECIDED_ABORT;
    }
    return r;
  }
  // Check every op without waiting: a locked key or a failed check means vote NO.
  // `pending` simulates the txn's own earlier PUT/ADD ops so later ops are checked
  // against the value they would really see at commit.
  bool ok = true;
  std::map<std::string, std::string> pending;
  for (size_t i = 0; i < ops.size() && ok; i++) {
    const TxnOp& op = ops[i];
    if (locked_by_other(op.key, txid)) {
      ok = false;
    } else if (op.type == TXN_PUT) {
      pending[op.key] = op.value;
    } else if (op.type == TXN_ADD) {
      int64_t cur = 0, next = 0;
      std::map<std::string, std::string>::iterator p = pending.find(op.key);
      std::map<std::string, std::string>::iterator v = data_.find(op.key);
      if (p != pending.end()) {
        ok = parse_int64(p->second, &cur);
      } else if (v != data_.end()) {
        ok = parse_int64(v->second, &cur);
      }
      if (ok && __builtin_add_overflow(cur, op.delta, &next)) ok = false;
      if (ok && next < 0) ok = false;  // e.g. not enough money
      pending[op.key] = int_to_string(next);
    }
  }
  TxnRecord rec;
  rec.coord_shard = coord_shard;
  rec.prepared_at_ms = mono_ms();
  if (!ok) {
    rec.state = TXN_ABORTED;
    txns_[txid] = rec;
    r.vote = VOTE_NO;
    return r;
  }
  rec.state = TXN_PREPARED;
  for (size_t i = 0; i < ops.size(); i++) {
    locks_[ops[i].key] = txid;
    if (ops[i].type == TXN_GET) {
      TxnRead rd;
      rd.key = ops[i].key;
      std::map<std::string, std::string>::iterator v = data_.find(ops[i].key);
      rd.found = v != data_.end();
      if (rd.found) rd.value = v->second;
      rec.reads.push_back(rd);
    }
  }
  rec.ops = ops;
  txns_[txid] = rec;
  r.vote = VOTE_YES;
  r.reads = rec.reads;
  return r;
}

ApplyResult KVStore::apply_decide(Decoder* d) {
  std::string txid = d->str();
  bool commit = d->u8() != 0;
  ApplyResult r;
  if (!d->good()) {
    r.status = ST_BAD_REQUEST;
    return r;
  }
  std::map<std::string, TxnRecord>::iterator it = txns_.find(txid);
  if (it == txns_.end()) {
    // Decision for a txn we never prepared (e.g. our prepare is still in flight):
    // remember it so a late prepare does not lock anything.
    TxnRecord rec;
    rec.state = commit ? TXN_COMMITTED : TXN_ABORTED;
    rec.coord_shard = -1;
    rec.prepared_at_ms = 0;
    txns_[txid] = rec;
    return r;
  }
  TxnRecord& rec = it->second;
  if (rec.state != TXN_PREPARED) return r;  // already decided
  if (commit) {
    for (size_t i = 0; i < rec.ops.size(); i++) {
      const TxnOp& op = rec.ops[i];
      if (op.type == TXN_PUT) {
        data_[op.key] = op.value;
      } else if (op.type == TXN_ADD) {
        // Prepare already checked that this parses and does not overflow, and the
        // key has been locked since then, so the same computation succeeds here.
        int64_t cur = 0, next = 0;
        std::map<std::string, std::string>::iterator v = data_.find(op.key);
        if (v != data_.end()) parse_int64(v->second, &cur);
        if (__builtin_add_overflow(cur, op.delta, &next)) next = cur;
        data_[op.key] = int_to_string(next);
      }
    }
  }
  for (size_t i = 0; i < rec.ops.size(); i++) {
    std::map<std::string, std::string>::iterator l = locks_.find(rec.ops[i].key);
    if (l != locks_.end() && l->second == txid) locks_.erase(l);
  }
  rec.state = commit ? TXN_COMMITTED : TXN_ABORTED;
  rec.ops.clear();
  rec.reads.clear();
  return r;
}

ApplyResult KVStore::apply_decision(Decoder* d) {
  std::string txid = d->str();
  bool commit = d->u8() != 0;
  std::vector<TxnRead> reads;
  ApplyResult r;
  if (!decode_reads(d, &reads)) {
    r.status = ST_BAD_REQUEST;
    return r;
  }
  // The first decision logged for a txid wins. A coordinator that proposes COMMIT
  // after a participant already forced ABORT (via MSG_QUERY) learns ABORT here.
  std::map<std::string, Decision>::iterator it = decisions_.find(txid);
  if (it == decisions_.end()) {
    Decision dec;
    dec.commit = commit;
    if (commit) dec.reads = reads;
    it = decisions_.insert(std::make_pair(txid, dec)).first;
  }
  r.commit = it->second.commit;
  r.reads = it->second.reads;
  return r;
}

std::vector<PendingTxn> KVStore::stuck_txns(int64_t before_ms) {
  std::lock_guard<std::mutex> g(mu_);
  std::vector<PendingTxn> out;
  for (std::map<std::string, TxnRecord>::iterator it = txns_.begin(); it != txns_.end(); ++it) {
    if (it->second.state == TXN_PREPARED && it->second.prepared_at_ms < before_ms) {
      PendingTxn p;
      p.txid = it->first;
      p.coord_shard = it->second.coord_shard;
      out.push_back(p);
    }
  }
  return out;
}

bool KVStore::find_decision(const std::string& txid, bool* commit, std::vector<TxnRead>* reads) {
  std::lock_guard<std::mutex> g(mu_);
  std::map<std::string, Decision>::iterator it = decisions_.find(txid);
  if (it == decisions_.end()) return false;
  *commit = it->second.commit;
  *reads = it->second.reads;
  return true;
}

void KVStore::stats(uint64_t* num_keys, uint64_t* locked_keys) {
  std::lock_guard<std::mutex> g(mu_);
  *num_keys = data_.size();
  *locked_keys = locks_.size();
}

}  // namespace skv
