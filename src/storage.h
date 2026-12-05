// storage.h - durable Raft state on local disk.
//
//   <dir>/meta : current term and voted-for, replaced atomically (write tmp, fsync, rename)
//   <dir>/log  : append-only file of log records [u32 len][u32 checksum][u64 term][data]
//
// On restart the log file is read back; a torn or corrupt record at the end
// (crash in the middle of a write) is cut off. Entries are never acknowledged
// before sync() returns, so cutting off an unsynced tail is always safe.
//
// Thread safety: append/truncate/save_meta are called with the Raft lock held;
// sync() may be called concurrently from the persister thread.
#pragma once

#include <sys/types.h>

#include <cstdint>
#include <string>
#include <vector>

namespace skv {

struct LogEntry {
  uint64_t term;
  std::string data;
};

class Storage {
 public:
  Storage() : log_fd_(-1), end_(0), fsync_(true) {}
  ~Storage();

  // Creates the directory if needed and loads the saved state. log gets a dummy
  // entry at index 0 (term 0) followed by the saved entries 1..N.
  bool open(const std::string& dir, bool fsync, uint64_t* term, int* voted_for,
            std::vector<LogEntry>* log, std::string* err);

  void save_meta(uint64_t term, int voted_for);
  // Writes entries that will have log indices first_index, first_index+1, ...
  void append(const std::vector<LogEntry>& log, uint64_t first_index);
  // Removes log entries with index >= index.
  void truncate_from(uint64_t index);
  // Makes everything appended so far durable.
  void sync();

 private:
  std::string dir_;
  int log_fd_;
  std::vector<off_t> offsets_;  // offsets_[i] = file offset of entry i (offsets_[0] unused)
  off_t end_;
  bool fsync_;
};

}  // namespace skv
