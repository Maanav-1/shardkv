#include "storage.h"

#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstdio>
#include <cstring>

#include "common.h"

namespace skv {

static bool mkdir_p(const std::string& path) {
  std::string cur;
  std::vector<std::string> parts = split(path, '/');
  for (size_t i = 0; i < parts.size(); i++) {
    if (i > 0) cur += "/";
    cur += parts[i];
    if (cur.empty()) continue;
    if (mkdir(cur.c_str(), 0755) < 0 && errno != EEXIST) return false;
  }
  return true;
}

// Reads a whole file. Returns false on error; *missing is set if the file does not exist.
static bool read_file(const std::string& path, std::string* out, bool* missing) {
  *missing = false;
  int fd = ::open(path.c_str(), O_RDONLY);
  if (fd < 0) {
    *missing = errno == ENOENT;
    return false;
  }
  out->clear();
  char buf[1 << 16];
  for (;;) {
    ssize_t r = read(fd, buf, sizeof(buf));
    if (r < 0) {
      if (errno == EINTR) continue;
      close(fd);
      return false;
    }
    if (r == 0) break;
    out->append(buf, static_cast<size_t>(r));
  }
  close(fd);
  return true;
}

static void write_all_or_die(int fd, const std::string& data, const char* what) {
  const char* p = data.data();
  size_t n = data.size();
  while (n > 0) {
    ssize_t w = write(fd, p, n);
    if (w < 0) {
      if (errno == EINTR) continue;
      fatal("storage: write %s failed: %s", what, strerror(errno));
    }
    p += w;
    n -= static_cast<size_t>(w);
  }
}

Storage::~Storage() {
  if (log_fd_ >= 0) close(log_fd_);
}

bool Storage::open(const std::string& dir, bool fsync, uint64_t* term, int* voted_for,
                   std::vector<LogEntry>* log, std::string* err) {
  dir_ = dir;
  fsync_ = fsync;
  if (!mkdir_p(dir)) {
    *err = "cannot create data dir " + dir + ": " + strerror(errno);
    return false;
  }

  // meta
  *term = 0;
  *voted_for = -1;
  std::string meta;
  bool missing = false;
  if (read_file(dir + "/meta", &meta, &missing)) {
    Decoder d(meta);
    uint64_t t = d.u64();
    int v = d.i32();
    uint32_t sum = d.u32();
    if (d.good() && sum == checksum32(meta.data(), 12)) {
      *term = t;
      *voted_for = v;
    } else {
      *err = "corrupt meta file in " + dir;
      return false;
    }
  } else if (!missing) {
    *err = "cannot read meta file in " + dir + ": " + strerror(errno);
    return false;
  }

  // log
  log->clear();
  LogEntry dummy;
  dummy.term = 0;
  log->push_back(dummy);
  offsets_.assign(1, 0);
  std::string path = dir + "/log";
  std::string data;
  if (!read_file(path, &data, &missing) && !missing) {  // missing file = empty log
    *err = "cannot read log file " + path + ": " + strerror(errno);
    return false;
  }
  size_t pos = 0;
  while (data.size() - pos >= 8) {
    std::string hdr_bytes = data.substr(pos, 8);
    Decoder hdr(hdr_bytes);
    uint32_t len = hdr.u32();
    uint32_t sum = hdr.u32();
    if (len < 8 || data.size() - pos - 8 < len) break;  // torn record
    const char* payload = data.data() + pos + 8;
    if (checksum32(payload, len) != sum) break;  // corrupt record
    std::string term_bytes(payload, 8);
    Decoder d(term_bytes);
    LogEntry e;
    e.term = d.u64();
    e.data = std::string(payload + 8, len - 8);
    offsets_.push_back(static_cast<off_t>(pos));
    log->push_back(e);
    pos += 8 + len;
  }
  if (pos != data.size()) {
    LOGW("storage: discarding %zu bytes of torn/corrupt log tail", data.size() - pos);
  }
  log_fd_ = ::open(path.c_str(), O_RDWR | O_CREAT, 0644);
  if (log_fd_ < 0) {
    *err = "cannot open log file " + path + ": " + strerror(errno);
    return false;
  }
  end_ = static_cast<off_t>(pos);
  if (ftruncate(log_fd_, end_) < 0) {
    *err = std::string("ftruncate: ") + strerror(errno);
    return false;
  }
  if (lseek(log_fd_, end_, SEEK_SET) < 0) {
    *err = std::string("lseek: ") + strerror(errno);
    return false;
  }
  sync();
  if (fsync_) {  // make the (possibly new) log file's directory entry durable
    int dfd = ::open(dir_.c_str(), O_RDONLY);
    if (dfd >= 0) {
      ::fsync(dfd);
      close(dfd);
    }
  }
  return true;
}

void Storage::save_meta(uint64_t term, int voted_for) {
  Encoder e;
  e.u64(term);
  e.i32(voted_for);
  e.u32(checksum32(e.data().data(), 12));
  std::string tmp = dir_ + "/meta.tmp";
  int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) fatal("storage: open %s: %s", tmp.c_str(), strerror(errno));
  write_all_or_die(fd, e.data(), "meta");
  if (fsync_ && fsync(fd) < 0) fatal("storage: fsync meta: %s", strerror(errno));
  close(fd);
  std::string final_path = dir_ + "/meta";
  if (rename(tmp.c_str(), final_path.c_str()) < 0) fatal("storage: rename meta: %s", strerror(errno));
  if (fsync_) {
    int dfd = ::open(dir_.c_str(), O_RDONLY);
    if (dfd >= 0) {
      fsync(dfd);
      close(dfd);
    }
  }
}

void Storage::append(const std::vector<LogEntry>& log, uint64_t first_index) {
  if (first_index != offsets_.size()) {
    fatal("storage: append at index %llu but log file has %zu entries",
          static_cast<unsigned long long>(first_index), offsets_.size() - 1);
  }
  std::string buf;
  for (uint64_t i = first_index; i < log.size(); i++) {
    Encoder payload;
    payload.u64(log[i].term);
    payload.mutable_data().append(log[i].data);
    Encoder rec;
    rec.u32(static_cast<uint32_t>(payload.data().size()));
    rec.u32(checksum32(payload.data().data(), payload.data().size()));
    offsets_.push_back(end_ + static_cast<off_t>(buf.size()));
    buf.append(rec.data());
    buf.append(payload.data());
  }
  write_all_or_die(log_fd_, buf, "log");
  end_ += static_cast<off_t>(buf.size());
}

void Storage::truncate_from(uint64_t index) {
  if (index == 0 || index >= offsets_.size()) return;
  end_ = offsets_[index];
  offsets_.resize(index);
  if (ftruncate(log_fd_, end_) < 0) fatal("storage: ftruncate: %s", strerror(errno));
  if (lseek(log_fd_, end_, SEEK_SET) < 0) fatal("storage: lseek: %s", strerror(errno));
}

void Storage::sync() {
  if (!fsync_) return;
  if (fdatasync(log_fd_) < 0) fatal("storage: fdatasync: %s", strerror(errno));
}

}  // namespace skv
