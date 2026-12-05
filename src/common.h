// common.h - small shared utilities: time, logging, hashing, random numbers,
// and a tiny binary encoder/decoder used for every network message and log record.
#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

namespace skv {

// ---------- time ----------
// Monotonic clock (for timeouts and latency measurements).
inline int64_t mono_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now().time_since_epoch()).count();
}
inline int64_t mono_us() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::steady_clock::now().time_since_epoch()).count();
}
// Wall clock (only for log timestamps and cross-process experiment timelines).
inline int64_t wall_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch()).count();
}
void sleep_ms(int64_t ms);

// ---------- logging ----------
enum LogLevel { LOG_DEBUG = 0, LOG_INFO = 1, LOG_WARN = 2, LOG_ERROR = 3 };
extern int g_log_level;
void set_log_prefix(const std::string& prefix);
void log_msg(int level, const char* fmt, ...) __attribute__((format(printf, 2, 3)));

#define LOGD(...) do { if (skv::g_log_level <= skv::LOG_DEBUG) skv::log_msg(skv::LOG_DEBUG, __VA_ARGS__); } while (0)
#define LOGI(...) do { if (skv::g_log_level <= skv::LOG_INFO)  skv::log_msg(skv::LOG_INFO,  __VA_ARGS__); } while (0)
#define LOGW(...) do { if (skv::g_log_level <= skv::LOG_WARN)  skv::log_msg(skv::LOG_WARN,  __VA_ARGS__); } while (0)
#define LOGE(...) skv::log_msg(skv::LOG_ERROR, __VA_ARGS__)

// Logs the message and terminates the process (used for unrecoverable disk errors).
void fatal(const char* fmt, ...) __attribute__((format(printf, 1, 2), noreturn));

// ---------- hashing ----------
const uint64_t kFnvOffset = 14695981039346656037ULL;
uint64_t fnv1a(const char* p, size_t n, uint64_t h = kFnvOffset);
inline uint64_t fnv1a(const std::string& s, uint64_t h = kFnvOffset) { return fnv1a(s.data(), s.size(), h); }
uint32_t checksum32(const char* p, size_t n);

// ---------- random (thread-local generator) ----------
uint64_t rand_u64();
double rand_double();          // uniform in [0, 1)
int rand_int(int lo, int hi);  // uniform in [lo, hi]

// ---------- strings ----------
std::vector<std::string> split(const std::string& s, char sep);
std::string trim(const std::string& s);

// ---------- binary encoding (little endian, length-prefixed strings) ----------
class Encoder {
 public:
  void u8(uint8_t v) { buf_.push_back(static_cast<char>(v)); }
  void u32(uint32_t v);
  void u64(uint64_t v);
  void i32(int32_t v) { u32(static_cast<uint32_t>(v)); }
  void i64(int64_t v) { u64(static_cast<uint64_t>(v)); }
  void str(const std::string& s) { u32(static_cast<uint32_t>(s.size())); buf_.append(s); }
  const std::string& data() const { return buf_; }
  std::string& mutable_data() { return buf_; }

 private:
  std::string buf_;
};

// Decoder never throws: on malformed input it sets good() = false and returns zero values.
class Decoder {
 public:
  explicit Decoder(const std::string& s) : s_(s), pos_(0), ok_(true) {}
  explicit Decoder(const std::string&& s) = delete;  // would dangle: keeps a reference
  uint8_t u8();
  uint32_t u32();
  uint64_t u64();
  int32_t i32() { return static_cast<int32_t>(u32()); }
  int64_t i64() { return static_cast<int64_t>(u64()); }
  std::string str();
  bool good() const { return ok_; }
  bool done() const { return pos_ == s_.size(); }

 private:
  bool need(size_t n);
  const std::string& s_;
  size_t pos_;
  bool ok_;
};

}  // namespace skv
