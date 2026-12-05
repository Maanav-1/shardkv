#include "raft.h"

#include <algorithm>
#include <thread>

#include "common.h"

namespace skv {

typedef std::unique_lock<std::mutex> Lock;

Raft::Raft(const Config& cfg, int my_id, const std::string& data_dir, const RaftOptions& opts,
           Fault* fault, ApplyFn apply)
    : cfg_(cfg),
      me_(my_id),
      shard_(cfg.node(my_id).shard),
      dir_(data_dir),
      opts_(opts),
      fault_(fault),
      apply_(apply),
      current_term_(0),
      voted_for_(-1),
      role_(FOLLOWER),
      leader_id_(-1),
      commit_index_(0),
      last_applied_(0),
      applied_hash_(kFnvOffset),
      synced_index_(0),
      log_gen_(0),
      election_deadline_(0),
      votes_(0),
      leader_since_ms_(0) {
  const std::vector<int>& members = cfg_.shard_nodes(shard_);
  for (size_t i = 0; i < members.size(); i++) {
    int id = members[i];
    if (id == me_) continue;
    peers_.push_back(id);
    clients_[id] = std::make_shared<RpcClient>(cfg_.node(id).host, cfg_.node(id).port);
  }
}

bool Raft::init(std::string* err) {
  Lock lk(mu_);
  if (!storage_.open(dir_, opts_.fsync, &current_term_, &voted_for_, &log_, err)) return false;
  synced_index_ = last_index_locked();
  reset_election_timer_locked();
  LOGI("raft: loaded term=%llu voted_for=%d log entries=%llu",
       static_cast<unsigned long long>(current_term_), voted_for_,
       static_cast<unsigned long long>(last_index_locked()));
  return true;
}

void Raft::start() {
  std::thread(&Raft::ticker_loop, this).detach();
  std::thread(&Raft::persister_loop, this).detach();
  std::thread(&Raft::applier_loop, this).detach();
  for (size_t i = 0; i < peers_.size(); i++) std::thread(&Raft::replicator_loop, this, peers_[i]).detach();
}

bool Raft::propose(const std::string& data, uint64_t* index, uint64_t* term) {
  Lock lk(mu_);
  if (role_ != LEADER) return false;
  append_local_locked(data);
  *index = last_index_locked();
  *term = current_term_;
  return true;
}

bool Raft::is_leader() {
  Lock lk(mu_);
  return role_ == LEADER;
}

int Raft::leader_hint() {
  Lock lk(mu_);
  return leader_id_;
}

void Raft::fill_status(NodeStatus* st) {
  Lock lk(mu_);
  st->role = role_ == LEADER ? "leader" : (role_ == CANDIDATE ? "candidate" : "follower");
  st->term = current_term_;
  st->leader = leader_id_;
  st->commit_index = commit_index_;
  st->last_applied = last_applied_;
  st->last_index = last_index_locked();
  st->applied_hash = applied_hash_;
}

// ---------------------------------------------------------------- helpers

void Raft::reset_election_timer_locked() {
  election_deadline_ = mono_ms() + rand_int(opts_.election_min_ms, opts_.election_max_ms);
}

void Raft::append_local_locked(const std::string& data) {
  LogEntry e;
  e.term = current_term_;
  e.data = data;
  log_.push_back(e);
  storage_.append(log_, last_index_locked());
  persist_cv_.notify_one();
  repl_cv_.notify_all();
}

void Raft::become_follower_locked(uint64_t term) {
  if (term > current_term_) {
    current_term_ = term;
    voted_for_ = -1;
    leader_id_ = -1;
    storage_.save_meta(current_term_, voted_for_);
  }
  if (role_ == LEADER) {
    LOGI("raft: stepping down as leader (term %llu)", static_cast<unsigned long long>(current_term_));
  }
  role_ = FOLLOWER;
}

void Raft::become_leader_locked() {
  role_ = LEADER;
  leader_id_ = me_;
  leader_since_ms_ = mono_ms();
  for (size_t i = 0; i < peers_.size(); i++) {
    next_index_[peers_[i]] = last_index_locked() + 1;
    match_index_[peers_[i]] = 0;
    last_ack_ms_[peers_[i]] = leader_since_ms_;
  }
  // The leader uniqueness checker greps for this exact line.
  log_msg(LOG_INFO, "EVENT LEADER shard=%d term=%llu node=%d", shard_,  // never filtered
       static_cast<unsigned long long>(current_term_), me_);
  // A no-op entry lets the new leader commit entries left over from earlier terms.
  Encoder e;
  e.u8(CMD_NOOP);
  append_local_locked(e.data());
  if (peers_.empty()) advance_commit_locked();
}

void Raft::advance_commit_locked() {
  if (role_ != LEADER) return;
  std::vector<uint64_t> match;
  match.push_back(synced_index_);  // the leader counts only once its own copy is durable
  for (size_t i = 0; i < peers_.size(); i++) match.push_back(match_index_[peers_[i]]);
  std::sort(match.begin(), match.end(), std::greater<uint64_t>());
  uint64_t n = match[match.size() / 2];  // the highest index stored on a majority
  // Only entries from the current term are committed by counting replicas (Raft 5.4.2).
  if (n > commit_index_ && n <= last_index_locked() && log_[n].term == current_term_) {
    commit_index_ = n;
    apply_cv_.notify_one();
  }
}

bool Raft::send_rpc(int peer, const std::string& req, std::string* resp) {
  int delay = 0;
  bool dup = false;
  if (!fault_->outgoing(peer, &delay, &dup)) return false;  // injected drop / partition
  if (delay > 0) sleep_ms(delay);
  RpcClient* c = clients_.at(peer).get();
  if (dup) c->call(req, resp, opts_.rpc_timeout_ms);  // injected duplicate delivery
  return c->call(req, resp, opts_.rpc_timeout_ms);
}

// ---------------------------------------------------------------- election

void Raft::ticker_loop() {
  for (;;) {
    sleep_ms(10);
    Lock lk(mu_);
    int64_t now = mono_ms();
    if (role_ != LEADER) {
      if (now >= election_deadline_) start_election_locked();
      continue;
    }
    // Check quorum: a leader that has not heard from a majority for a while steps
    // down, so that clients stop sending requests to an isolated leader.
    int64_t window = 2 * opts_.election_max_ms;
    if (now - leader_since_ms_ < window) continue;
    int reachable = 1;
    for (size_t i = 0; i < peers_.size(); i++) {
      if (now - last_ack_ms_[peers_[i]] <= window) reachable++;
    }
    if (reachable * 2 <= static_cast<int>(peers_.size()) + 1) {
      LOGW("raft: leader lost contact with a majority; stepping down");
      role_ = FOLLOWER;
      leader_id_ = -1;
      reset_election_timer_locked();
    }
  }
}

void Raft::start_election_locked() {
  current_term_++;
  role_ = CANDIDATE;
  voted_for_ = me_;
  leader_id_ = -1;
  storage_.save_meta(current_term_, voted_for_);
  votes_ = 1;
  reset_election_timer_locked();
  LOGD("raft: starting election for term %llu", static_cast<unsigned long long>(current_term_));
  if (votes_ * 2 > static_cast<int>(peers_.size()) + 1) {
    become_leader_locked();
    return;
  }
  for (size_t i = 0; i < peers_.size(); i++) {
    std::thread(&Raft::request_vote, this, peers_[i], current_term_, last_index_locked(),
                last_term_locked()).detach();
  }
}

void Raft::request_vote(int peer, uint64_t term, uint64_t last_index, uint64_t last_term) {
  Encoder req;
  req.u8(MSG_REQUEST_VOTE);
  req.u64(term);
  req.i32(me_);
  req.u64(last_index);
  req.u64(last_term);
  std::string resp;
  if (!send_rpc(peer, req.data(), &resp)) return;
  Decoder d(resp);
  uint64_t reply_term = d.u64();
  bool granted = d.u8() != 0;
  if (!d.good()) return;
  Lock lk(mu_);
  if (reply_term > current_term_) {
    become_follower_locked(reply_term);
    reset_election_timer_locked();
    return;
  }
  if (role_ != CANDIDATE || current_term_ != term || !granted) return;
  votes_++;
  if (votes_ * 2 > static_cast<int>(peers_.size()) + 1) become_leader_locked();
}

bool Raft::handle_request_vote(Decoder* d, Encoder* out) {
  uint64_t term = d->u64();
  int candidate = d->i32();
  uint64_t last_index = d->u64();
  uint64_t last_term = d->u64();
  if (!d->good()) return false;
  if (fault_->blocked(candidate)) return false;  // partitioned: drop
  Lock lk(mu_);
  if (term > current_term_) become_follower_locked(term);
  bool granted = false;
  bool up_to_date = last_term > last_term_locked() ||
                    (last_term == last_term_locked() && last_index >= last_index_locked());
  if (term == current_term_ && (voted_for_ == -1 || voted_for_ == candidate) && up_to_date) {
    voted_for_ = candidate;
    storage_.save_meta(current_term_, voted_for_);
    reset_election_timer_locked();
    granted = true;
  }
  out->u64(current_term_);
  out->u8(granted ? 1 : 0);
  return true;
}

// ---------------------------------------------------------------- replication

void Raft::replicator_loop(int peer) {
  Lock lk(mu_);
  int64_t last_send = 0;
  int64_t retry_at = 0;
  for (;;) {
    if (role_ != LEADER) {
      last_send = 0;
      retry_at = 0;
      repl_cv_.wait_for(lk, std::chrono::milliseconds(100));
      continue;
    }
    int64_t now = mono_ms();
    if (now < retry_at) {
      repl_cv_.wait_for(lk, std::chrono::milliseconds(retry_at - now));
      continue;
    }
    uint64_t next = next_index_[peer];
    bool has_new = next <= last_index_locked();
    if (!has_new && now - last_send < opts_.heartbeat_ms) {
      repl_cv_.wait_for(lk, std::chrono::milliseconds(opts_.heartbeat_ms - (now - last_send)));
      continue;
    }

    uint64_t term = current_term_;
    uint64_t prev = next - 1;
    Encoder req;
    req.u8(MSG_APPEND_ENTRIES);
    req.u64(term);
    req.i32(me_);
    req.u64(prev);
    req.u64(log_[prev].term);
    req.u64(commit_index_);
    // Batch limit: max_batch entries or ~4 MB (always at least one entry).
    uint64_t count = 0;
    size_t bytes = 0;
    for (uint64_t i = next; i <= last_index_locked() && count < static_cast<uint64_t>(opts_.max_batch); i++) {
      size_t sz = log_[i].data.size() + 12;
      if (count > 0 && bytes + sz > (4u << 20)) break;
      count++;
      bytes += sz;
    }
    req.u32(static_cast<uint32_t>(count));
    for (uint64_t i = next; i < next + count; i++) {
      req.u64(log_[i].term);
      req.str(log_[i].data);
    }
    lk.unlock();
    last_send = mono_ms();
    std::string resp;
    bool ok = send_rpc(peer, req.data(), &resp);
    lk.lock();
    if (!ok) {
      retry_at = mono_ms() + opts_.heartbeat_ms;  // peer down/unreachable: back off
      continue;
    }
    Decoder d(resp);
    uint64_t reply_term = d.u64();
    bool success = d.u8() != 0;
    uint64_t match = d.u64();
    uint64_t conflict_index = d.u64();
    uint64_t conflict_term = d.u64();
    if (!d.good()) continue;
    if (reply_term > current_term_) {
      become_follower_locked(reply_term);
      reset_election_timer_locked();
      continue;
    }
    if (role_ != LEADER || current_term_ != term) continue;  // stale reply
    last_ack_ms_[peer] = mono_ms();
    if (success) {
      if (match > match_index_[peer]) match_index_[peer] = match;
      next_index_[peer] = match_index_[peer] + 1;
      advance_commit_locked();
    } else {
      // Fast backtracking: skip the follower's whole conflicting term at once.
      uint64_t ni = conflict_index;
      if (conflict_term != 0) {
        for (uint64_t i = last_index_locked(); i > 0; i--) {
          if (log_[i].term == conflict_term) {
            ni = i + 1;
            break;
          }
          if (log_[i].term < conflict_term) break;
        }
      }
      if (ni < 1) ni = 1;
      if (ni > last_index_locked() + 1) ni = last_index_locked() + 1;
      if (ni <= match_index_[peer]) ni = match_index_[peer] + 1;
      next_index_[peer] = ni;
    }
  }
}

bool Raft::handle_append_entries(Decoder* d, Encoder* out) {
  uint64_t term = d->u64();
  int leader = d->i32();
  uint64_t prev = d->u64();
  uint64_t prev_term = d->u64();
  uint64_t leader_commit = d->u64();
  uint32_t n = d->u32();
  if (!d->good()) return false;
  std::vector<LogEntry> entries;
  for (uint32_t i = 0; i < n && d->good(); i++) {
    LogEntry e;
    e.term = d->u64();
    e.data = d->str();
    entries.push_back(e);
  }
  if (!d->good()) return false;
  if (fault_->blocked(leader)) return false;  // partitioned: drop

  Lock lk(mu_);
  bool success = false;
  uint64_t match = 0, conflict_index = 0, conflict_term = 0;
  if (term >= current_term_) {
    if (term > current_term_ || role_ != FOLLOWER) become_follower_locked(term);
    leader_id_ = leader;
    reset_election_timer_locked();
    if (prev > last_index_locked()) {
      conflict_index = last_index_locked() + 1;
    } else if (log_[prev].term != prev_term) {
      conflict_term = log_[prev].term;
      uint64_t ci = prev;
      while (ci > 1 && log_[ci - 1].term == conflict_term) ci--;
      conflict_index = ci;
    } else {
      uint64_t first_new = 0;
      for (uint32_t i = 0; i < entries.size(); i++) {
        uint64_t idx = prev + 1 + i;
        if (idx <= last_index_locked()) {
          if (log_[idx].term == entries[i].term) continue;  // already have it
          if (idx <= commit_index_) fatal("raft: refusing to truncate committed entry %llu",
                                          static_cast<unsigned long long>(idx));
          log_.resize(idx);
          storage_.truncate_from(idx);
          log_gen_++;
          if (synced_index_ >= idx) synced_index_ = idx - 1;
        }
        if (first_new == 0) first_new = idx;
        log_.push_back(entries[i]);
      }
      if (first_new != 0) storage_.append(log_, first_new);
      match = prev + entries.size();
      if (synced_index_ < match) {
        storage_.sync();  // durable before we acknowledge
        synced_index_ = last_index_locked();
      }
      if (leader_commit > commit_index_) {
        uint64_t c = std::min(leader_commit, match);
        if (c > commit_index_) {
          commit_index_ = c;
          apply_cv_.notify_one();
        }
      }
      success = true;
    }
  }
  out->u64(current_term_);
  out->u8(success ? 1 : 0);
  out->u64(match);
  out->u64(conflict_index);
  out->u64(conflict_term);
  return true;
}

// ---------------------------------------------------------------- persistence / apply

void Raft::persister_loop() {
  Lock lk(mu_);
  for (;;) {
    while (synced_index_ >= last_index_locked()) persist_cv_.wait(lk);
    uint64_t target = last_index_locked();
    uint64_t gen = log_gen_;
    lk.unlock();
    storage_.sync();  // group commit: one fsync covers every entry appended so far
    lk.lock();
    if (gen == log_gen_ && target > synced_index_ && target <= last_index_locked()) {
      synced_index_ = target;
      advance_commit_locked();
    }
  }
}

void Raft::applier_loop() {
  Lock lk(mu_);
  for (;;) {
    while (last_applied_ >= commit_index_) apply_cv_.wait(lk);
    uint64_t first = last_applied_ + 1;
    uint64_t last = std::min(commit_index_, first + 999);
    std::vector<LogEntry> batch(log_.begin() + first, log_.begin() + last + 1);
    uint64_t h = applied_hash_;
    lk.unlock();
    for (size_t i = 0; i < batch.size(); i++) {
      apply_(first + i, batch[i].term, batch[i].data);
      Encoder t;
      t.u64(batch[i].term);
      h = fnv1a(t.data(), h);
      h = fnv1a(batch[i].data, h);
    }
    lk.lock();
    last_applied_ = last;
    applied_hash_ = h;
  }
}

}  // namespace skv
