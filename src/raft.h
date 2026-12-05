// raft.h - Raft consensus for one shard (Ongaro & Ousterhout, 2014).
//
// Implemented: leader election with randomized timeouts, log replication with
// fast conflict backtracking, commit by majority of *durable* copies, a no-op
// entry at the start of every term, persistence of term/vote/log before replying,
// and "check quorum" (a leader that cannot reach a majority steps down, so clients
// stop waiting on it). Not implemented (out of scope): snapshots/log compaction,
// membership changes.
//
// Threads:
//   ticker      - election timeouts and check-quorum
//   replicator  - one per peer; sends AppendEntries (new entries or heartbeats)
//   persister   - fsyncs the leader's newly appended entries (group commit)
//   applier     - hands committed entries to the state machine, in order
#pragma once

#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "config.h"
#include "fault.h"
#include "net.h"
#include "protocol.h"
#include "storage.h"

namespace skv {

struct RaftOptions {
  int heartbeat_ms;
  int election_min_ms;
  int election_max_ms;
  int rpc_timeout_ms;
  int max_batch;  // max entries per AppendEntries
  bool fsync;
  RaftOptions()
      : heartbeat_ms(50), election_min_ms(150), election_max_ms(300), rpc_timeout_ms(500),
        max_batch(1000), fsync(true) {}
};

class Raft {
 public:
  // Called by the applier thread for every committed entry, in log order, outside the Raft lock.
  typedef std::function<void(uint64_t index, uint64_t term, const std::string& data)> ApplyFn;

  Raft(const Config& cfg, int my_id, const std::string& data_dir, const RaftOptions& opts,
       Fault* fault, ApplyFn apply);

  bool init(std::string* err);  // loads persistent state from disk
  void start();                 // starts background threads

  // Appends data to the log if this node is the leader. Returns false otherwise.
  bool propose(const std::string& data, uint64_t* index, uint64_t* term);
  bool is_leader();
  int leader_hint();

  // RPC handlers: decode the request (after the MsgType byte) and encode the reply.
  bool handle_request_vote(Decoder* d, Encoder* out);
  bool handle_append_entries(Decoder* d, Encoder* out);

  void fill_status(NodeStatus* st);

 private:
  enum Role { FOLLOWER, CANDIDATE, LEADER };

  // all private methods ending in _locked require mu_ held
  void ticker_loop();
  void replicator_loop(int peer);
  void persister_loop();
  void applier_loop();

  void start_election_locked();
  void request_vote(int peer, uint64_t term, uint64_t last_index, uint64_t last_term);
  void become_follower_locked(uint64_t term);
  void become_leader_locked();
  void reset_election_timer_locked();
  void advance_commit_locked();
  void append_local_locked(const std::string& data);
  uint64_t last_index_locked() const { return log_.size() - 1; }
  uint64_t last_term_locked() const { return log_.back().term; }
  bool send_rpc(int peer, const std::string& req, std::string* resp);

  const Config cfg_;
  const int me_;
  const int shard_;
  const std::string dir_;
  const RaftOptions opts_;
  Fault* fault_;
  ApplyFn apply_;
  std::vector<int> peers_;  // other node ids in this shard
  std::map<int, std::shared_ptr<RpcClient> > clients_;

  std::mutex mu_;
  std::condition_variable repl_cv_;     // wakes replicators (new entries / role change)
  std::condition_variable persist_cv_;  // wakes the persister
  std::condition_variable apply_cv_;    // wakes the applier

  Storage storage_;
  // persistent state (mirrored on disk)
  uint64_t current_term_;
  int voted_for_;
  std::vector<LogEntry> log_;  // log_[0] is a dummy entry with term 0
  // volatile state
  Role role_;
  int leader_id_;
  uint64_t commit_index_;
  uint64_t last_applied_;
  uint64_t applied_hash_;
  uint64_t synced_index_;  // entries up to here are durable on local disk
  uint64_t log_gen_;       // bumped on truncation, so a concurrent fsync result is not trusted
  int64_t election_deadline_;
  int votes_;
  // leader state
  std::map<int, uint64_t> next_index_;
  std::map<int, uint64_t> match_index_;
  std::map<int, int64_t> last_ack_ms_;  // last successful AppendEntries reply per peer
  int64_t leader_since_ms_;
};

}  // namespace skv
