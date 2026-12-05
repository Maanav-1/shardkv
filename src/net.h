// net.h - request/response RPC over TCP.
//
// Every message is a frame: a 4-byte little-endian length followed by the payload.
// A client sends one request frame and waits for one response frame on the same
// connection. The server runs one thread per connection, so a handler is allowed
// to block (for example while waiting for a Raft entry to commit).
#pragma once

#include <atomic>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace skv {

// Reads/writes one frame. deadline_ms is an absolute mono_ms() time; <= 0 means no deadline.
bool write_frame(int fd, const std::string& payload, int64_t deadline_ms);
bool read_frame(int fd, std::string* payload, int64_t deadline_ms);

class RpcServer {
 public:
  // Fills *resp and returns true to reply, or returns false to close the
  // connection without replying (used by fault injection to simulate a lost reply).
  typedef std::function<bool(const std::string& req, std::string* resp)> Handler;

  RpcServer(int port, Handler handler);
  bool start(std::string* err);

 private:
  void accept_loop();
  void serve(int fd);

  int port_;
  Handler handler_;
  int listen_fd_;
};

// Client side of the RPC layer for one destination. Thread-safe; keeps a small
// pool of idle connections so concurrent callers do not block each other.
class RpcClient {
 public:
  RpcClient(const std::string& host, int port);
  ~RpcClient();

  // Sends req and waits up to timeout_ms for the response. Returns false on any
  // network error or timeout (the request may or may not have been executed).
  bool call(const std::string& req, std::string* resp, int timeout_ms);

 private:
  int connect_fd(int64_t deadline_ms);
  int take_idle();
  void put_idle(int fd);

  std::string host_;
  int port_;
  std::mutex mu_;
  std::vector<int> idle_;
};

}  // namespace skv
