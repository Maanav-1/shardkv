// fault.h - in-process fault injection (no root access needed).
//
// Each server holds one Fault object, set at runtime through the MSG_FAULT admin RPC
// (see `shardkv_ctl fault/partition/heal`). It can
//   * cut Raft traffic to/from chosen peers (network partition),
//   * drop, delay or duplicate outgoing Raft messages,
//   * drop client replies after the request was executed (forces client retries).
#pragma once

#include <mutex>

#include "protocol.h"

namespace skv {

class Fault {
 public:
  void set(const FaultConfig& cfg);
  FaultConfig get();

  bool blocked(int peer);
  // Decides what happens to one outgoing Raft message.
  // Returns false if the message must be dropped; otherwise *delay_ms and *dup are set.
  bool outgoing(int peer, int* delay_ms, bool* dup);
  bool drop_reply();

 private:
  std::mutex mu_;
  FaultConfig cfg_;
};

}  // namespace skv
