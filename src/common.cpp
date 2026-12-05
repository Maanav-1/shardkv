#include "common.h"

#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <mutex>
#include <random>
#include <sstream>
#include <thread>
#include <unistd.h>

namespace skv {

int g_log_level = LOG_INFO;

static std::mutex g_log_mu;
static std::string g_log_prefix;

void sleep_ms(int64_t ms) {
  if (ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

void set_log_prefix(const std::string& prefix) {
  std::lock_guard<std::mutex> g(g_log_mu);
  g_log_prefix = prefix;
}

static void vlog(int level, const char* fmt, va_list ap) {
  static const char* names[] = {"DEBUG", "INFO", "WARN", "ERROR"};
  char msg[2048];
  vsnprintf(msg, sizeof(msg), fmt, ap);
  int64_t now = wall_ms();
  time_t secs = static_cast<time_t>(now / 1000);
  struct tm tmv;
  localtime_r(&secs, &tmv);
  char ts[32];
  strftime(ts, sizeof(ts), "%H:%M:%S", &tmv);
  std::lock_guard<std::mutex> g(g_log_mu);
  fprintf(stderr, "%s.%03d %s %s%s\n", ts, static_cast<int>(now % 1000), names[level],
          g_log_prefix.c_str(), msg);
  fflush(stderr);
}

void log_msg(int level, const char* fmt, ...) {
  va_list ap;
  va_start(ap, fmt);
  vlog(level, fmt, ap);
  va_end(ap);
}

void fatal(const char* fmt, ...) {
  va_list ap;
  va_start(ap, fmt);
  vlog(LOG_ERROR, fmt, ap);
  va_end(ap);
  _exit(1);
}

uint64_t fnv1a(const char* p, size_t n, uint64_t h) {
  for (size_t i = 0; i < n; i++) {
    h ^= static_cast<unsigned char>(p[i]);
    h *= 1099511628211ULL;
  }
  return h;
}

uint32_t checksum32(const char* p, size_t n) {
  uint64_t h = fnv1a(p, n);
  return static_cast<uint32_t>(h ^ (h >> 32));
}

static uint64_t make_seed() {
  std::random_device rd;
  return (static_cast<uint64_t>(rd()) << 32) ^ rd() ^ static_cast<uint64_t>(mono_us()) ^
         std::hash<std::thread::id>()(std::this_thread::get_id());
}

static std::mt19937_64& rng() {
  static thread_local std::mt19937_64 gen(make_seed());  // destroyed when the thread exits
  return gen;
}

uint64_t rand_u64() { return rng()(); }

double rand_double() { return std::uniform_real_distribution<double>(0.0, 1.0)(rng()); }

int rand_int(int lo, int hi) {
  if (hi <= lo) return lo;
  return std::uniform_int_distribution<int>(lo, hi)(rng());
}

std::vector<std::string> split(const std::string& s, char sep) {
  std::vector<std::string> out;
  std::string cur;
  for (size_t i = 0; i < s.size(); i++) {
    if (s[i] == sep) {
      out.push_back(cur);
      cur.clear();
    } else {
      cur.push_back(s[i]);
    }
  }
  out.push_back(cur);
  return out;
}

std::string trim(const std::string& s) {
  size_t b = s.find_first_not_of(" \t\r\n");
  if (b == std::string::npos) return "";
  size_t e = s.find_last_not_of(" \t\r\n");
  return s.substr(b, e - b + 1);
}

// ---------- Encoder / Decoder ----------
void Encoder::u32(uint32_t v) {
  for (int i = 0; i < 4; i++) buf_.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}

void Encoder::u64(uint64_t v) {
  for (int i = 0; i < 8; i++) buf_.push_back(static_cast<char>((v >> (8 * i)) & 0xff));
}

bool Decoder::need(size_t n) {
  if (!ok_ || s_.size() - pos_ < n) {
    ok_ = false;
    return false;
  }
  return true;
}

uint8_t Decoder::u8() {
  if (!need(1)) return 0;
  return static_cast<uint8_t>(s_[pos_++]);
}

uint32_t Decoder::u32() {
  if (!need(4)) return 0;
  uint32_t v = 0;
  for (int i = 0; i < 4; i++) v |= static_cast<uint32_t>(static_cast<unsigned char>(s_[pos_ + i])) << (8 * i);
  pos_ += 4;
  return v;
}

uint64_t Decoder::u64() {
  if (!need(8)) return 0;
  uint64_t v = 0;
  for (int i = 0; i < 8; i++) v |= static_cast<uint64_t>(static_cast<unsigned char>(s_[pos_ + i])) << (8 * i);
  pos_ += 8;
  return v;
}

std::string Decoder::str() {
  uint32_t n = u32();
  if (!need(n)) return std::string();
  std::string out = s_.substr(pos_, n);
  pos_ += n;
  return out;
}

}  // namespace skv
