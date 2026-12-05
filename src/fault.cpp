#include "fault.h"

namespace skv {

void Fault::set(const FaultConfig& cfg) {
  std::lock_guard<std::mutex> g(mu_);
  cfg_ = cfg;
}

FaultConfig Fault::get() {
  std::lock_guard<std::mutex> g(mu_);
  return cfg_;
}

bool Fault::blocked(int peer) {
  std::lock_guard<std::mutex> g(mu_);
  return cfg_.blocked.count(peer) > 0;
}

bool Fault::outgoing(int peer, int* delay_ms, bool* dup) {
  std::lock_guard<std::mutex> g(mu_);
  *delay_ms = 0;
  *dup = false;
  if (cfg_.blocked.count(peer)) return false;
  if (cfg_.drop > 0 && rand_double() < cfg_.drop) return false;
  if (cfg_.delay_ms > 0) *delay_ms = rand_int(0, cfg_.delay_ms);
  if (cfg_.dup > 0 && rand_double() < cfg_.dup) *dup = true;
  return true;
}

bool Fault::drop_reply() {
  std::lock_guard<std::mutex> g(mu_);
  return cfg_.drop_reply > 0 && rand_double() < cfg_.drop_reply;
}

}  // namespace skv
