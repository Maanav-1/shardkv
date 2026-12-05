// config.h - the static cluster configuration (which node runs which shard where).
//
// File format (one item per line, '#' starts a comment):
//   node  <id> <shard> <host> <port>
//   param <name> <value>
// Node ids must be 0..N-1 and shards 0..S-1. Every shard should have the same
// number of replicas (normally 3).
#pragma once

#include <map>
#include <string>
#include <vector>

namespace skv {

struct NodeInfo {
  int id;
  int shard;
  std::string host;
  int port;
};

class Config {
 public:
  static bool load(const std::string& path, Config* out, std::string* err);

  int num_shards() const { return static_cast<int>(shard_nodes_.size()); }
  int num_nodes() const { return static_cast<int>(nodes_.size()); }
  const NodeInfo& node(int id) const { return nodes_[id]; }
  const std::vector<int>& shard_nodes(int shard) const { return shard_nodes_[shard]; }
  bool valid_node(int id) const { return id >= 0 && id < num_nodes(); }

  // The shard that owns a key: hash(key) mod number-of-shards (same on every machine).
  int shard_of(const std::string& key) const;

  int param_int(const std::string& name, int def) const;
  std::string param_str(const std::string& name, const std::string& def) const;

 private:
  std::vector<NodeInfo> nodes_;
  std::vector<std::vector<int> > shard_nodes_;
  std::map<std::string, std::string> params_;
};

}  // namespace skv
