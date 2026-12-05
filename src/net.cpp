#include "net.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstring>

#include "common.h"

namespace skv {

static const uint32_t kMaxFrame = 64u * 1024u * 1024u;

// Waits until fd is readable/writable or the deadline passes.
static bool wait_fd(int fd, short events, int64_t deadline_ms) {
  for (;;) {
    int timeout = -1;
    if (deadline_ms > 0) {
      int64_t left = deadline_ms - mono_ms();
      if (left <= 0) return false;
      timeout = static_cast<int>(left);
    }
    struct pollfd p;
    p.fd = fd;
    p.events = events;
    p.revents = 0;
    int r = poll(&p, 1, timeout);
    if (r > 0) return true;
    if (r == 0) return false;
    if (errno != EINTR) return false;
  }
}

static bool write_all(int fd, const char* p, size_t n, int64_t deadline_ms) {
  while (n > 0) {
    if (!wait_fd(fd, POLLOUT, deadline_ms)) return false;
    ssize_t w = send(fd, p, n, MSG_NOSIGNAL | MSG_DONTWAIT);
    if (w < 0) {
      if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
      return false;
    }
    p += w;
    n -= static_cast<size_t>(w);
  }
  return true;
}

static bool read_all(int fd, char* p, size_t n, int64_t deadline_ms) {
  while (n > 0) {
    if (!wait_fd(fd, POLLIN, deadline_ms)) return false;
    ssize_t r = recv(fd, p, n, MSG_DONTWAIT);
    if (r == 0) return false;  // peer closed
    if (r < 0) {
      if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
      return false;
    }
    p += r;
    n -= static_cast<size_t>(r);
  }
  return true;
}

bool write_frame(int fd, const std::string& payload, int64_t deadline_ms) {
  std::string buf;
  buf.reserve(4 + payload.size());
  uint32_t n = static_cast<uint32_t>(payload.size());
  for (int i = 0; i < 4; i++) buf.push_back(static_cast<char>((n >> (8 * i)) & 0xff));
  buf.append(payload);
  return write_all(fd, buf.data(), buf.size(), deadline_ms);
}

bool read_frame(int fd, std::string* payload, int64_t deadline_ms) {
  unsigned char hdr[4];
  if (!read_all(fd, reinterpret_cast<char*>(hdr), 4, deadline_ms)) return false;
  uint32_t n = hdr[0] | (hdr[1] << 8) | (hdr[2] << 16) | (static_cast<uint32_t>(hdr[3]) << 24);
  if (n > kMaxFrame) return false;
  payload->resize(n);
  if (n == 0) return true;
  return read_all(fd, &(*payload)[0], n, deadline_ms);
}

static void set_nodelay(int fd) {
  int one = 1;
  setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

// ---------------- RpcServer ----------------

RpcServer::RpcServer(int port, Handler handler) : port_(port), handler_(handler), listen_fd_(-1) {}

bool RpcServer::start(std::string* err) {
  listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd_ < 0) {
    *err = std::string("socket: ") + strerror(errno);
    return false;
  }
  int one = 1;
  setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  struct sockaddr_in addr;
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons(static_cast<uint16_t>(port_));
  if (bind(listen_fd_, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) < 0) {
    *err = std::string("bind: ") + strerror(errno);
    close(listen_fd_);
    return false;
  }
  if (listen(listen_fd_, 512) < 0) {
    *err = std::string("listen: ") + strerror(errno);
    close(listen_fd_);
    return false;
  }
  std::thread(&RpcServer::accept_loop, this).detach();
  return true;
}

void RpcServer::accept_loop() {
  for (;;) {
    int fd = accept(listen_fd_, NULL, NULL);
    if (fd < 0) {
      if (errno == EINTR || errno == ECONNABORTED) continue;
      LOGW("accept failed: %s", strerror(errno));
      sleep_ms(10);
      continue;
    }
    set_nodelay(fd);
    std::thread(&RpcServer::serve, this, fd).detach();
  }
}

void RpcServer::serve(int fd) {
  std::string req, resp;
  for (;;) {
    if (!read_frame(fd, &req, 0)) break;
    resp.clear();
    if (!handler_(req, &resp)) break;  // drop the reply: close the connection
    if (!write_frame(fd, resp, mono_ms() + 5000)) break;
  }
  close(fd);
}

// ---------------- RpcClient ----------------

RpcClient::RpcClient(const std::string& host, int port) : host_(host), port_(port) {}

RpcClient::~RpcClient() {
  std::lock_guard<std::mutex> g(mu_);
  for (size_t i = 0; i < idle_.size(); i++) close(idle_[i]);
}

int RpcClient::take_idle() {
  std::lock_guard<std::mutex> g(mu_);
  if (idle_.empty()) return -1;
  int fd = idle_.back();
  idle_.pop_back();
  return fd;
}

void RpcClient::put_idle(int fd) {
  std::lock_guard<std::mutex> g(mu_);
  if (idle_.size() >= 16) {
    close(fd);
  } else {
    idle_.push_back(fd);
  }
}

int RpcClient::connect_fd(int64_t deadline_ms) {
  struct addrinfo hints;
  memset(&hints, 0, sizeof(hints));
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  struct addrinfo* res = NULL;
  char port[16];
  snprintf(port, sizeof(port), "%d", port_);
  if (getaddrinfo(host_.c_str(), port, &hints, &res) != 0 || res == NULL) return -1;
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    freeaddrinfo(res);
    return -1;
  }
  int flags = fcntl(fd, F_GETFL, 0);
  fcntl(fd, F_SETFL, flags | O_NONBLOCK);
  int r = connect(fd, res->ai_addr, res->ai_addrlen);
  freeaddrinfo(res);
  if (r < 0 && errno != EINPROGRESS) {
    close(fd);
    return -1;
  }
  if (r < 0) {
    if (!wait_fd(fd, POLLOUT, deadline_ms)) {
      close(fd);
      return -1;
    }
    int soerr = 0;
    socklen_t len = sizeof(soerr);
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &len) < 0 || soerr != 0) {
      close(fd);
      return -1;
    }
  }
  set_nodelay(fd);
  return fd;
}

bool RpcClient::call(const std::string& req, std::string* resp, int timeout_ms) {
  int64_t deadline = mono_ms() + timeout_ms;
  // A pooled connection may have been closed by the server (e.g. it restarted).
  // In that case retry once on a fresh connection; requests are safe to resend.
  for (int attempt = 0; attempt < 2; attempt++) {
    bool pooled = true;
    int fd = attempt == 0 ? take_idle() : -1;  // the retry always uses a fresh connection
    if (fd < 0) {
      pooled = false;
      fd = connect_fd(deadline);
      if (fd < 0) return false;
    }
    if (write_frame(fd, req, deadline) && read_frame(fd, resp, deadline)) {
      put_idle(fd);
      return true;
    }
    close(fd);
    if (!pooled || mono_ms() >= deadline) return false;
  }
  return false;
}

}  // namespace skv
