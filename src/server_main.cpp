// shardkv_server --config FILE --id N [--data DIR] [--fsync 0|1] [--log-level debug|info|warn]
#include <signal.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "common.h"
#include "config.h"
#include "server.h"

using namespace skv;

static void usage() {
  fprintf(stderr,
          "usage: shardkv_server --config FILE --id N [--data DIR] [--fsync 0|1] "
          "[--log-level debug|info|warn]\n"
          "  --data defaults to <data_root>/node<N>; data_root is the config param 'data_root'\n"
          "  (default /tmp/shardkv-$USER). Use a local disk, not the NFS home directory.\n");
  exit(2);
}

int main(int argc, char** argv) {
  signal(SIGPIPE, SIG_IGN);
  std::string config_path, data_dir, level = "info";
  int id = -1;
  int fsync_flag = -1;
  for (int i = 1; i < argc; i++) {
    std::string a = argv[i];
    if (i + 1 >= argc) usage();
    if (a == "--config") config_path = argv[++i];
    else if (a == "--id") id = atoi(argv[++i]);
    else if (a == "--data") data_dir = argv[++i];
    else if (a == "--fsync") fsync_flag = atoi(argv[++i]);
    else if (a == "--log-level") level = argv[++i];
    else usage();
  }
  if (config_path.empty() || id < 0) usage();
  if (level == "debug") g_log_level = LOG_DEBUG;
  else if (level == "warn") g_log_level = LOG_WARN;

  Config cfg;
  std::string err;
  if (!Config::load(config_path, &cfg, &err)) {
    fprintf(stderr, "config error: %s\n", err.c_str());
    return 1;
  }
  if (!cfg.valid_node(id)) {
    fprintf(stderr, "node id %d not in config\n", id);
    return 1;
  }
  if (data_dir.empty()) {
    const char* user = getenv("USER");
    std::string root = cfg.param_str("data_root", std::string("/tmp/shardkv-") + (user ? user : "user"));
    data_dir = root + "/node" + std::to_string(id);
  }
  RaftOptions opts;
  opts.heartbeat_ms = cfg.param_int("heartbeat_ms", opts.heartbeat_ms);
  opts.election_min_ms = cfg.param_int("election_min_ms", opts.election_min_ms);
  opts.election_max_ms = cfg.param_int("election_max_ms", opts.election_max_ms);
  opts.rpc_timeout_ms = cfg.param_int("rpc_timeout_ms", opts.rpc_timeout_ms);
  opts.max_batch = cfg.param_int("max_batch", opts.max_batch);
  opts.fsync = (fsync_flag >= 0 ? fsync_flag : cfg.param_int("fsync", 1)) != 0;

  char prefix[64];
  snprintf(prefix, sizeof(prefix), "[n%d s%d] ", id, cfg.node(id).shard);
  set_log_prefix(prefix);
  LOGI("starting: pid=%d data=%s fsync=%d heartbeat=%dms election=%d-%dms", getpid(), data_dir.c_str(),
       opts.fsync ? 1 : 0, opts.heartbeat_ms, opts.election_min_ms, opts.election_max_ms);

  Server server(cfg, id, data_dir, opts);
  if (!server.start(&err)) {
    LOGE("failed to start: %s", err.c_str());
    return 1;
  }
  for (;;) pause();
}
