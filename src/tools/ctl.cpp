// shardkv_ctl - command line client and admin tool.
//
//   shardkv_ctl --config FILE status
//   shardkv_ctl --config FILE leader --shard S [--wait-ms MS]
//   shardkv_ctl --config FILE get KEY | put KEY VALUE | append KEY VALUE | del KEY
//   shardkv_ctl --config FILE transfer FROM_KEY TO_KEY AMOUNT     (cross-shard txn)
//   shardkv_ctl --config FILE fault --node N [--block a,b] [--drop P] [--dup P]
//                                          [--delay MS] [--drop-reply P]
//   shardkv_ctl --config FILE partition --node N   (cut N off from its shard peers)
//   shardkv_ctl --config FILE heal [--node N]      (clear faults; default: every node)
//   shardkv_ctl --config FILE checklogs [--shard S] [--wait-s SEC]
//        waits until all replicas of the shard(s) applied the same log and compares
//        the applied-log hashes; exit status 0 if they match.
#include <signal.h>

#include <cstdio>
#include <cstdlib>
#include <map>
#include <string>
#include <vector>

#include "client.h"
#include "common.h"
#include "config.h"

using namespace skv;

static void usage() {
  fprintf(stderr,
          "usage: shardkv_ctl --config FILE <command> [args]\n"
          "commands:\n"
          "  status\n"
          "  leader --shard S [--wait-ms MS]\n"
          "  get KEY | put KEY VALUE | append KEY VALUE | del KEY\n"
          "  transfer FROM_KEY TO_KEY AMOUNT\n"
          "  fault --node N [--block a,b] [--drop P] [--dup P] [--delay MS] [--drop-reply P]\n"
          "  partition --node N\n"
          "  heal [--node N]\n"
          "  checklogs [--shard S] [--wait-s SEC]\n");
  exit(2);
}

static std::map<std::string, std::string> parse_flags(const std::vector<std::string>& args, size_t from,
                                                       std::vector<std::string>* positional) {
  std::map<std::string, std::string> flags;
  for (size_t i = from; i < args.size(); i++) {
    if (args[i].compare(0, 2, "--") == 0) {
      if (i + 1 >= args.size()) usage();
      flags[args[i].substr(2)] = args[i + 1];
      i++;
    } else {
      positional->push_back(args[i]);
    }
  }
  return flags;
}

static int flag_int(const std::map<std::string, std::string>& f, const std::string& k, int def) {
  std::map<std::string, std::string>::const_iterator it = f.find(k);
  return it == f.end() ? def : atoi(it->second.c_str());
}

static int find_leader(const Config& cfg, int shard, int wait_ms) {
  int64_t deadline = mono_ms() + wait_ms;
  do {
    const std::vector<int>& nodes = cfg.shard_nodes(shard);
    uint64_t best_term = 0;
    int leader = -1;
    for (size_t i = 0; i < nodes.size(); i++) {
      NodeStatus st;
      if (fetch_status(cfg, nodes[i], &st, 500) && st.role == "leader" && st.term >= best_term) {
        best_term = st.term;
        leader = nodes[i];
      }
    }
    if (leader >= 0) return leader;
    sleep_ms(50);
  } while (mono_ms() < deadline);
  return -1;
}

static int cmd_status(const Config& cfg) {
  printf("%-4s %-5s %-24s %-9s %-6s %-6s %-8s %-8s %-8s %-8s %-6s %-16s %s\n", "node", "shard", "address",
         "role", "term", "leader", "commit", "applied", "lastidx", "keys", "locks", "applied_hash", "faults");
  for (int id = 0; id < cfg.num_nodes(); id++) {
    const NodeInfo& n = cfg.node(id);
    char addr[128];
    snprintf(addr, sizeof(addr), "%s:%d", n.host.c_str(), n.port);
    NodeStatus st;
    if (!fetch_status(cfg, id, &st, 1000)) {
      printf("%-4d %-5d %-24s %s\n", id, n.shard, addr, "DOWN");
      continue;
    }
    printf("%-4d %-5d %-24s %-9s %-6llu %-6d %-8llu %-8llu %-8llu %-8llu %-6llu %016llx %s\n", id, n.shard, addr,
           st.role.c_str(), (unsigned long long)st.term, st.leader, (unsigned long long)st.commit_index,
           (unsigned long long)st.last_applied, (unsigned long long)st.last_index,
           (unsigned long long)st.num_keys, (unsigned long long)st.locked_keys,
           (unsigned long long)st.applied_hash, st.fault.c_str());
  }
  return 0;
}

static int cmd_checklogs(const Config& cfg, int only_shard, int wait_s) {
  int64_t deadline = mono_ms() + wait_s * 1000LL;
  bool all_ok = true;
  for (int s = 0; s < cfg.num_shards(); s++) {
    if (only_shard >= 0 && s != only_shard) continue;
    const std::vector<int>& nodes = cfg.shard_nodes(s);
    bool ok = false;
    std::vector<NodeStatus> sts;
    for (;;) {
      sts.clear();
      bool reachable = true;
      for (size_t i = 0; i < nodes.size(); i++) {
        NodeStatus st;
        if (!fetch_status(cfg, nodes[i], &st, 1000)) {
          reachable = false;
          break;
        }
        sts.push_back(st);
      }
      if (reachable) {
        ok = true;
        for (size_t i = 0; i < sts.size(); i++) {
          if (sts[i].last_applied != sts[0].last_applied || sts[i].applied_hash != sts[0].applied_hash ||
              sts[i].last_applied != sts[i].commit_index || sts[i].last_index != sts[0].last_index)
            ok = false;
        }
        if (ok) break;
      }
      if (mono_ms() > deadline) break;
      sleep_ms(200);
    }
    if (ok) {
      printf("shard %d: logs MATCH on %zu replicas (applied=%llu hash=%016llx)\n", s, sts.size(),
             (unsigned long long)sts[0].last_applied, (unsigned long long)sts[0].applied_hash);
    } else {
      all_ok = false;
      printf("shard %d: logs DIFFER or replicas unreachable:\n", s);
      for (size_t i = 0; i < sts.size(); i++)
        printf("  node %d commit=%llu applied=%llu lastidx=%llu hash=%016llx\n", sts[i].id,
               (unsigned long long)sts[i].commit_index, (unsigned long long)sts[i].last_applied,
               (unsigned long long)sts[i].last_index, (unsigned long long)sts[i].applied_hash);
    }
  }
  return all_ok ? 0 : 1;
}

int main(int argc, char** argv) {
  signal(SIGPIPE, SIG_IGN);
  std::vector<std::string> args(argv + 1, argv + argc);
  if (args.size() < 3 || args[0] != "--config") usage();
  Config cfg;
  std::string err;
  if (!Config::load(args[1], &cfg, &err)) {
    fprintf(stderr, "config error: %s\n", err.c_str());
    return 1;
  }
  std::string cmd = args[2];
  std::vector<std::string> pos;
  std::map<std::string, std::string> flags = parse_flags(args, 3, &pos);

  if (cmd == "status") return cmd_status(cfg);

  if (cmd == "leader") {
    int shard = flag_int(flags, "shard", -1);
    if (shard < 0 || shard >= cfg.num_shards()) usage();
    int l = find_leader(cfg, shard, flag_int(flags, "wait-ms", 5000));
    if (l < 0) {
      fprintf(stderr, "no leader found for shard %d\n", shard);
      return 1;
    }
    printf("%d\n", l);
    return 0;
  }

  if (cmd == "get" || cmd == "put" || cmd == "append" || cmd == "del") {
    Clerk ck(cfg, 10000);
    uint8_t st;
    std::string value;
    if (cmd == "get" && pos.size() == 1) st = ck.get(pos[0], &value);
    else if (cmd == "put" && pos.size() == 2) st = ck.put(pos[0], pos[1]);
    else if (cmd == "append" && pos.size() == 2) st = ck.append(pos[0], pos[1]);
    else if (cmd == "del" && pos.size() == 1) st = ck.del(pos[0]);
    else usage();
    if (cmd == "get" && st == ST_OK) printf("%s\n", value.c_str());
    else printf("%s\n", status_name(st));
    return st == ST_OK ? 0 : 1;
  }

  if (cmd == "transfer") {
    if (pos.size() != 3) usage();
    int64_t amount = atoll(pos[2].c_str());
    if (amount <= 0) {
      fprintf(stderr, "AMOUNT must be a positive integer\n");
      return 2;
    }
    std::vector<TxnOp> ops(2);
    ops[0].type = TXN_ADD;
    ops[0].key = pos[0];
    ops[0].delta = -amount;
    ops[1].type = TXN_ADD;
    ops[1].key = pos[1];
    ops[1].delta = amount;
    Clerk ck(cfg, 10000);
    bool committed = false;
    uint8_t st = ck.txn(ops, &committed, NULL);
    if (st != ST_OK) {
      printf("%s\n", status_name(st));
      return 1;
    }
    printf("%s (shards %d -> %d)\n", committed ? "COMMITTED" : "ABORTED", cfg.shard_of(pos[0]),
           cfg.shard_of(pos[1]));
    return committed ? 0 : 1;
  }

  if (cmd == "fault") {
    int node = flag_int(flags, "node", -1);
    if (!cfg.valid_node(node)) usage();
    FaultConfig f;
    if (flags.count("block")) {
      std::vector<std::string> ids = split(flags["block"], ',');
      for (size_t i = 0; i < ids.size(); i++)
        if (!trim(ids[i]).empty()) f.blocked.insert(atoi(ids[i].c_str()));
    }
    if (flags.count("drop")) f.drop = atof(flags["drop"].c_str());
    if (flags.count("dup")) f.dup = atof(flags["dup"].c_str());
    if (flags.count("delay")) f.delay_ms = atoi(flags["delay"].c_str());
    if (flags.count("drop-reply")) f.drop_reply = atof(flags["drop-reply"].c_str());
    if (!send_fault(cfg, node, f, 2000)) {
      fprintf(stderr, "node %d unreachable\n", node);
      return 1;
    }
    printf("node %d: %s\n", node, fault_string(f).c_str());
    return 0;
  }

  if (cmd == "partition") {
    int node = flag_int(flags, "node", -1);
    if (!cfg.valid_node(node)) usage();
    const std::vector<int>& peers = cfg.shard_nodes(cfg.node(node).shard);
    FaultConfig isolated;
    int rc = 0;
    for (size_t i = 0; i < peers.size(); i++) {
      if (peers[i] == node) continue;
      isolated.blocked.insert(peers[i]);
      FaultConfig other;  // the peer drops traffic from `node`
      other.blocked.insert(node);
      if (!send_fault(cfg, peers[i], other, 2000)) rc = 1;
    }
    if (!send_fault(cfg, node, isolated, 2000)) rc = 1;
    printf("node %d partitioned from its shard peers%s\n", node, rc ? " (some nodes unreachable)" : "");
    return rc;
  }

  if (cmd == "heal") {
    int node = flag_int(flags, "node", -1);
    int rc = 0;
    for (int id = 0; id < cfg.num_nodes(); id++) {
      if (node >= 0 && id != node) continue;
      if (!send_fault(cfg, id, FaultConfig(), 2000)) {
        if (node >= 0) rc = 1;  // when healing everything, down nodes are fine
      }
    }
    printf("faults cleared\n");
    return rc;
  }

  if (cmd == "checklogs" && flag_int(flags, "shard", -1) >= cfg.num_shards()) usage();
  if (cmd == "checklogs") return cmd_checklogs(cfg, flag_int(flags, "shard", -1), flag_int(flags, "wait-s", 30));

  usage();
  return 2;
}
