#include "protocol.h"

#include <cstdio>
#include <sstream>

namespace skv {

const char* status_name(uint8_t st) {
  switch (st) {
    case ST_OK: return "OK";
    case ST_NO_KEY: return "NO_KEY";
    case ST_WRONG_LEADER: return "WRONG_LEADER";
    case ST_TIMEOUT: return "TIMEOUT";
    case ST_LOCKED: return "LOCKED";
    case ST_BAD_REQUEST: return "BAD_REQUEST";
    case ST_WRONG_SHARD: return "WRONG_SHARD";
    default: return "UNKNOWN";
  }
}

void encode_ops(Encoder* e, const std::vector<TxnOp>& ops) {
  e->u32(static_cast<uint32_t>(ops.size()));
  for (size_t i = 0; i < ops.size(); i++) {
    e->u8(ops[i].type);
    e->str(ops[i].key);
    e->str(ops[i].value);
    e->i64(ops[i].delta);
  }
}

bool decode_ops(Decoder* d, std::vector<TxnOp>* ops) {
  uint32_t n = d->u32();
  if (!d->good() || n > 1000000) return false;
  ops->clear();
  for (uint32_t i = 0; i < n && d->good(); i++) {
    TxnOp op;
    op.type = d->u8();
    op.key = d->str();
    op.value = d->str();
    op.delta = d->i64();
    if (op.type < TXN_GET || op.type > TXN_ADD) return false;
    ops->push_back(op);
  }
  return d->good();
}

void encode_reads(Encoder* e, const std::vector<TxnRead>& reads) {
  e->u32(static_cast<uint32_t>(reads.size()));
  for (size_t i = 0; i < reads.size(); i++) {
    e->str(reads[i].key);
    e->u8(reads[i].found ? 1 : 0);
    e->str(reads[i].value);
  }
}

bool decode_reads(Decoder* d, std::vector<TxnRead>* reads) {
  uint32_t n = d->u32();
  if (!d->good() || n > 1000000) return false;
  reads->clear();
  for (uint32_t i = 0; i < n && d->good(); i++) {
    TxnRead r;
    r.key = d->str();
    r.found = d->u8() != 0;
    r.value = d->str();
    reads->push_back(r);
  }
  return d->good();
}

static void encode_double(Encoder* e, double v) {
  if (!(v > 0)) v = 0;  // also maps NaN to 0
  if (v > 1) v = 1;     // all encoded doubles are probabilities
  e->u64(static_cast<uint64_t>(v * 1e6 + 0.5));
}
static double decode_double(Decoder* d) { return static_cast<double>(d->u64()) / 1e6; }

void encode_fault(Encoder* e, const FaultConfig& f) {
  e->u32(static_cast<uint32_t>(f.blocked.size()));
  for (std::set<int>::const_iterator it = f.blocked.begin(); it != f.blocked.end(); ++it) e->i32(*it);
  encode_double(e, f.drop);
  encode_double(e, f.dup);
  e->i32(f.delay_ms);
  encode_double(e, f.drop_reply);
}

bool decode_fault(Decoder* d, FaultConfig* f) {
  uint32_t n = d->u32();
  if (!d->good() || n > 100000) return false;
  f->blocked.clear();
  for (uint32_t i = 0; i < n && d->good(); i++) f->blocked.insert(d->i32());
  f->drop = decode_double(d);
  f->dup = decode_double(d);
  f->delay_ms = d->i32();
  f->drop_reply = decode_double(d);
  return d->good();
}

std::string fault_string(const FaultConfig& f) {
  if (!f.any()) return "-";
  std::ostringstream o;
  if (!f.blocked.empty()) {
    o << "block=";
    bool first = true;
    for (std::set<int>::const_iterator it = f.blocked.begin(); it != f.blocked.end(); ++it) {
      if (!first) o << ",";
      o << *it;
      first = false;
    }
    o << " ";
  }
  if (f.drop > 0) o << "drop=" << f.drop << " ";
  if (f.dup > 0) o << "dup=" << f.dup << " ";
  if (f.delay_ms > 0) o << "delay=" << f.delay_ms << "ms ";
  if (f.drop_reply > 0) o << "drop_reply=" << f.drop_reply << " ";
  std::string s = o.str();
  return trim(s);
}

void encode_status(Encoder* e, const NodeStatus& s) {
  e->i32(s.id);
  e->i32(s.shard);
  e->str(s.role);
  e->u64(s.term);
  e->i32(s.leader);
  e->u64(s.commit_index);
  e->u64(s.last_applied);
  e->u64(s.last_index);
  e->u64(s.applied_hash);
  e->u64(s.num_keys);
  e->u64(s.locked_keys);
  e->str(s.fault);
}

bool decode_status(Decoder* d, NodeStatus* s) {
  s->id = d->i32();
  s->shard = d->i32();
  s->role = d->str();
  s->term = d->u64();
  s->leader = d->i32();
  s->commit_index = d->u64();
  s->last_applied = d->u64();
  s->last_index = d->u64();
  s->applied_hash = d->u64();
  s->num_keys = d->u64();
  s->locked_keys = d->u64();
  s->fault = d->str();
  return d->good();
}

}  // namespace skv
