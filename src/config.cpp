#include "config.h"

#include <cstdlib>
#include <fstream>
#include <sstream>

#include "common.h"

namespace skv {

bool Config::load(const std::string& path, Config* out, std::string* err) {
  std::ifstream in(path.c_str());
  if (!in) {
    *err = "cannot open config file " + path;
    return false;
  }
  Config c;
  std::map<int, NodeInfo> nodes;
  std::string line;
  int lineno = 0;
  while (std::getline(in, line)) {
    lineno++;
    size_t hash = line.find('#');
    if (hash != std::string::npos) line = line.substr(0, hash);
    line = trim(line);
    if (line.empty()) continue;
    std::istringstream ss(line);
    std::string kind;
    ss >> kind;
    if (kind == "node") {
      NodeInfo n;
      if (!(ss >> n.id >> n.shard >> n.host >> n.port) || n.id < 0 || n.shard < 0 || n.port <= 0) {
        std::ostringstream e;
        e << path << ":" << lineno << ": expected 'node <id> <shard> <host> <port>'";
        *err = e.str();
        return false;
      }
      if (nodes.count(n.id)) {
        std::ostringstream e;
        e << path << ":" << lineno << ": duplicate node id " << n.id;
        *err = e.str();
        return false;
      }
      nodes[n.id] = n;
    } else if (kind == "param") {
      std::string name, value;
      if (!(ss >> name >> value)) {
        std::ostringstream e;
        e << path << ":" << lineno << ": expected 'param <name> <value>'";
        *err = e.str();
        return false;
      }
      c.params_[name] = value;
    } else {
      std::ostringstream e;
      e << path << ":" << lineno << ": unknown directive '" << kind << "'";
      *err = e.str();
      return false;
    }
  }
  if (nodes.empty()) {
    *err = "config has no nodes";
    return false;
  }
  int max_shard = -1;
  for (std::map<int, NodeInfo>::iterator it = nodes.begin(); it != nodes.end(); ++it) {
    if (it->first != static_cast<int>(c.nodes_.size())) {
      *err = "node ids must be 0..N-1 without gaps";
      return false;
    }
    c.nodes_.push_back(it->second);
    if (it->second.shard > max_shard) max_shard = it->second.shard;
  }
  c.shard_nodes_.resize(max_shard + 1);
  for (size_t i = 0; i < c.nodes_.size(); i++) c.shard_nodes_[c.nodes_[i].shard].push_back(c.nodes_[i].id);
  for (int s = 0; s <= max_shard; s++) {
    if (c.shard_nodes_[s].empty()) {
      std::ostringstream e;
      e << "shard " << s << " has no nodes (shards must be numbered 0..S-1)";
      *err = e.str();
      return false;
    }
  }
  *out = c;
  return true;
}

int Config::shard_of(const std::string& key) const {
  return static_cast<int>(fnv1a(key) % static_cast<uint64_t>(num_shards()));
}

int Config::param_int(const std::string& name, int def) const {
  std::map<std::string, std::string>::const_iterator it = params_.find(name);
  if (it == params_.end()) return def;
  return atoi(it->second.c_str());
}

std::string Config::param_str(const std::string& name, const std::string& def) const {
  std::map<std::string, std::string>::const_iterator it = params_.find(name);
  return it == params_.end() ? def : it->second;
}

}  // namespace skv
