// shardkv_check - offline checkers for histories written by shardkv_bench and for
// server logs. Reads files only; never talks to the cluster.
//
//   shardkv_check register H...    single-register linearizability (one writer, many readers)
//   shardkv_check append H...      appends are applied exactly once and in order
//   shardkv_check durability H...  acknowledged writes survive crashes and restarts
//   shardkv_check bank H...        cross-shard transfers conserve money
//   shardkv_check leaders LOG...   at most one leader per (shard, term)
//
// History files are checked one at a time. Prints "PASS: ..." or "FAIL: ..." plus
// up to 20 example violations. Exit status: 0 = PASS, 1 = FAIL, 2 = usage error.
// The rules are listed in docs/TOOLS_SPEC.md and above each checker below.
#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include "common.h"

using namespace skv;

static const size_t kMaxExamples = 20;

// ---------------------------------------------------------------- helpers

// Collects violations; prints the verdict.
class Report {
 public:
  explicit Report(const std::string& what) : what_(what), count_(0) {}

  void violation(const std::string& msg) {
    count_++;
    if (examples_.size() < kMaxExamples) examples_.push_back(msg);
  }
  bool ok() const { return count_ == 0; }

  // Prints PASS (with `summary`) or FAIL with examples; returns the exit status.
  int finish(const std::string& summary) const {
    if (ok()) {
      printf("PASS: %s: %s\n", what_.c_str(), summary.c_str());
      return 0;
    }
    printf("FAIL: %s: %zu violation(s) (%s)\n", what_.c_str(), count_, summary.c_str());
    for (size_t i = 0; i < examples_.size(); i++) printf("  - %s\n", examples_[i].c_str());
    if (count_ > examples_.size()) printf("  ... and %zu more\n", count_ - examples_.size());
    return 1;
  }

 private:
  std::string what_;
  size_t count_;
  std::vector<std::string> examples_;
};

static std::string str(long long v) {
  std::ostringstream o;
  o << v;
  return o.str();
}

static std::vector<std::string> fields(const std::string& line) {
  std::istringstream in(line);
  std::vector<std::string> out;
  std::string f;
  while (in >> f) out.push_back(f);
  return out;
}

static bool to_i64(const std::string& s, long long* out) {
  if (s.empty()) return false;
  errno = 0;
  char* end = NULL;
  long long v = strtoll(s.c_str(), &end, 10);
  if (errno != 0 || *end != '\0') return false;
  *out = v;
  return true;
}

// Reads all lines of a file (without the newline). Returns false if unreadable.
static bool read_lines(const std::string& path, std::vector<std::string>* lines) {
  FILE* f = fopen(path.c_str(), "r");
  if (!f) return false;
  std::string cur;
  int c;
  while ((c = fgetc(f)) != EOF) {
    if (c == '\n') {
      lines->push_back(cur);
      cur.clear();
    } else if (c != '\r') {
      cur.push_back(static_cast<char>(c));
    }
  }
  if (!cur.empty()) lines->push_back(cur);
  fclose(f);
  return true;
}

static std::string where(const std::string& path, size_t line_no) { return path + ":" + str(line_no); }

// ---------------------------------------------------------------- register
//
// For every ok read r returning v:
//   (a) v >= every ok write that completed before r was invoked
//   (b) v >= every ok read that completed before r was invoked
//   (c) v <= the largest write (ok or fail) invoked before r completed
//   (d) v is 0 (missing key) or a value some write wrote

struct RegOp {
  bool write;
  int client;
  long long inv, comp, value;
  bool ok;
  size_t line;
};

static std::string describe(const RegOp& o) {
  return std::string(o.write ? "write" : "read") + " by client " + str(o.client) + " of " + str(o.value) + " [" +
         str(o.inv) + ", " + str(o.comp) + "] (line " + str(o.line) + ")";
}

// Answers "which op with time < t has the largest value?" for a fixed set of ops,
// where time is either the invoke or the completion time.
class PrefixMax {
 public:
  PrefixMax(std::vector<const RegOp*> ops, bool by_completion) : by_comp_(by_completion) {
    std::sort(ops.begin(), ops.end(), [this](const RegOp* a, const RegOp* b) { return time(a) < time(b); });
    const RegOp* best = NULL;
    for (size_t i = 0; i < ops.size(); i++) {
      if (!best || ops[i]->value > best->value) best = ops[i];
      times_.push_back(time(ops[i]));
      best_.push_back(best);
    }
  }
  // Largest-value op with time < t.
  const RegOp* before(long long t) const {
    size_t n = std::lower_bound(times_.begin(), times_.end(), t) - times_.begin();
    return n == 0 ? NULL : best_[n - 1];
  }
  // Largest-value op with time <= t. Timestamps bracket the real operation (taken
  // before the send and after the reply), so an op that completed at exactly the
  // time another was invoked really did finish first.
  const RegOp* before_or_at(long long t) const {
    size_t n = std::upper_bound(times_.begin(), times_.end(), t) - times_.begin();
    return n == 0 ? NULL : best_[n - 1];
  }

 private:
  long long time(const RegOp* o) const { return by_comp_ ? o->comp : o->inv; }
  bool by_comp_;
  std::vector<long long> times_;
  std::vector<const RegOp*> best_;  // best_[i] = largest value among the first i+1 ops
};

static int check_register(const std::string& path, const std::vector<std::string>& lines) {
  Report rep("register " + path);
  std::vector<RegOp> ops;
  for (size_t i = 0; i < lines.size(); i++) {
    std::vector<std::string> f = fields(lines[i]);
    if (f.empty()) continue;
    RegOp o;
    long long client = 0;
    o.line = i + 1;
    if (f.size() != 6 || (f[0] != "W" && f[0] != "R") || !to_i64(f[1], &client) || !to_i64(f[2], &o.inv) ||
        !to_i64(f[3], &o.comp) || !to_i64(f[4], &o.value) || (f[5] != "ok" && f[5] != "fail") || o.comp < o.inv) {
      rep.violation("malformed line " + where(path, i + 1) + ": " + lines[i]);
      continue;
    }
    o.write = f[0] == "W";
    o.client = static_cast<int>(client);
    o.ok = f[5] == "ok";
    ops.push_back(o);
  }

  std::vector<const RegOp*> ok_writes, all_writes, ok_reads;
  std::set<long long> written;
  for (size_t i = 0; i < ops.size(); i++) {
    if (ops[i].write) {
      all_writes.push_back(&ops[i]);
      written.insert(ops[i].value);
      if (ops[i].ok) ok_writes.push_back(&ops[i]);
    } else if (ops[i].ok) {
      ok_reads.push_back(&ops[i]);
    }
  }
  PrefixMax ok_writes_done(ok_writes, true), ok_reads_done(ok_reads, true), writes_started(all_writes, false);

  for (size_t i = 0; i < ok_reads.size(); i++) {
    const RegOp& r = *ok_reads[i];
    const RegOp* w = ok_writes_done.before_or_at(r.inv);
    if (w && r.value < w->value)
      rep.violation("stale read: " + describe(r) + " but " + describe(*w) + " completed before it started");
    const RegOp* r2 = ok_reads_done.before_or_at(r.inv);
    if (r2 && r.value < r2->value)
      rep.violation("read went back in time: " + describe(r) + " but earlier " + describe(*r2) +
                    " completed before it started");
    const RegOp* latest = writes_started.before(r.comp);
    if (r.value > (latest ? latest->value : 0))
      rep.violation("read from the future: " + describe(r) + " but the largest write started before it ended is " +
                    (latest ? describe(*latest) : std::string("none")));
    if (r.value != 0 && !written.count(r.value))
      rep.violation("read of a value never written: " + describe(r));
  }
  // A history with nothing acknowledged proves nothing: treat it as a failed test.
  if (ok_reads.empty() || ok_writes.empty()) rep.violation("no acknowledged reads or writes: nothing was tested");
  return rep.finish(str(ok_reads.size()) + " ok reads, " + str(all_writes.size()) + " writes (" +
                    str(ok_writes.size()) + " ok) checked");
}

// ---------------------------------------------------------------- append
//
// Every ok token appears exactly once in the final value of its key; no token
// appears more than once anywhere; every token present was attempted on that key
// (an A line exists); each client's tokens appear in issue order within a key.

struct Attempt {
  int client;
  std::string key;
  bool ok;
  size_t line;
};

// Tokens look like c<client>.<n>; returns false for anything else.
static bool parse_token(const std::string& t, long long* client, long long* n) {
  size_t dot = t.find('.');
  return t.size() > 1 && t[0] == 'c' && dot != std::string::npos && to_i64(t.substr(1, dot - 1), client) &&
         to_i64(t.substr(dot + 1), n);
}

static std::string strip_semicolon(const std::string& t) {
  return !t.empty() && t[t.size() - 1] == ';' ? t.substr(0, t.size() - 1) : t;
}

static int check_append(const std::string& path, const std::vector<std::string>& lines) {
  Report rep("append " + path);
  std::map<std::string, Attempt> attempts;    // token (without ';') -> attempt
  std::map<std::string, std::string> finals;  // key -> final value
  for (size_t i = 0; i < lines.size(); i++) {
    std::vector<std::string> f = fields(lines[i]);
    if (f.empty()) continue;
    long long client = 0;
    if (f[0] == "A" && f.size() == 5 && to_i64(f[1], &client) && (f[4] == "ok" || f[4] == "fail")) {
      std::string token = strip_semicolon(f[3]);
      if (attempts.count(token)) {
        rep.violation("token " + token + " attempted twice (" + where(path, i + 1) + ")");
        continue;
      }
      Attempt a;
      a.client = static_cast<int>(client);
      a.key = f[2];
      a.ok = f[4] == "ok";
      a.line = i + 1;
      attempts[token] = a;
    } else if (f[0] == "F" && (f.size() == 2 || f.size() == 3)) {
      std::string value = f.size() == 3 ? f[2] : "";
      if (finals.count(f[1]) && finals[f[1]] != value)
        rep.violation("two different final values for key " + f[1] + " (" + where(path, i + 1) + ")");
      finals[f[1]] = value;
    } else {
      rep.violation("malformed line " + where(path, i + 1) + ": " + lines[i]);
    }
  }

  std::map<std::string, int> occurrences;  // token -> times seen in any final value
  for (std::map<std::string, std::string>::iterator k = finals.begin(); k != finals.end(); ++k) {
    std::map<long long, long long> last_n;  // client -> last token number seen in this key
    std::vector<std::string> tokens = split(k->second, ';');
    for (size_t i = 0; i < tokens.size(); i++) {
      const std::string& t = tokens[i];
      if (t.empty()) continue;
      occurrences[t]++;
      std::map<std::string, Attempt>::iterator a = attempts.find(t);
      if (a == attempts.end()) {
        rep.violation("token " + t + " in final value of " + k->first + " was never attempted");
      } else if (a->second.key != k->first) {
        rep.violation("token " + t + " found in " + k->first + " but was appended to " + a->second.key);
      }
      long long client = 0, n = 0;
      if (parse_token(t, &client, &n)) {
        if (last_n.count(client) && n < last_n[client])  // equal = duplicate, reported below
          rep.violation("out of order in " + k->first + ": token " + t + " after c" + str(client) + "." +
                        str(last_n[client]));
        last_n[client] = n;
      }
    }
  }
  int ok_tokens = 0;
  std::set<std::string> keys_without_final;
  for (std::map<std::string, int>::iterator o = occurrences.begin(); o != occurrences.end(); ++o) {
    if (o->second > 1) rep.violation("token " + o->first + " appears " + str(o->second) + " times");
  }
  for (std::map<std::string, Attempt>::iterator a = attempts.begin(); a != attempts.end(); ++a) {
    if (!a->second.ok) continue;
    ok_tokens++;
    if (!finals.count(a->second.key)) {
      if (keys_without_final.insert(a->second.key).second)
        rep.violation("no final value (F line) for key " + a->second.key);
    } else if (!occurrences.count(a->first)) {
      rep.violation("lost append: ok token " + a->first + " (line " + str(a->second.line) +
                    ") missing from final value of " + a->second.key);
    }
  }
  if (ok_tokens == 0) rep.violation("no acknowledged appends: nothing was tested");
  return rep.finish(str(attempts.size()) + " appends (" + str(ok_tokens) + " ok), " + str(finals.size()) +
                    " final values checked");
}

// ---------------------------------------------------------------- durability
//
// For each key, every final read (F line) equals the last ok write to that key or
// a later (fail = unknown outcome) write; MISSING is only allowed if the key has
// no ok write. Every written key must have been read back.

struct DurWrite {
  std::string value;
  bool ok;
  size_t line;
};

static int check_durability(const std::string& path, const std::vector<std::string>& lines) {
  Report rep("durability " + path);
  std::map<std::string, std::vector<DurWrite> > writes;  // key -> writes in issue order
  std::vector<std::pair<std::string, std::string> > reads;  // (key, value) of F lines
  int ok_writes = 0;
  for (size_t i = 0; i < lines.size(); i++) {
    std::vector<std::string> f = fields(lines[i]);
    if (f.empty()) continue;
    long long client = 0;
    if (f[0] == "W" && f.size() == 5 && to_i64(f[1], &client) && (f[4] == "ok" || f[4] == "fail")) {
      DurWrite w;
      w.value = f[3];
      w.ok = f[4] == "ok";
      w.line = i + 1;
      writes[f[2]].push_back(w);
      if (w.ok) ok_writes++;
    } else if (f[0] == "F" && f.size() == 3) {
      reads.push_back(std::make_pair(f[1], f[2]));
    } else {
      rep.violation("malformed line " + where(path, i + 1) + ": " + lines[i]);
    }
  }

  std::set<std::string> read_keys;
  for (size_t i = 0; i < reads.size(); i++) {
    const std::string& key = reads[i].first;
    const std::string& value = reads[i].second;
    read_keys.insert(key);
    std::map<std::string, std::vector<DurWrite> >::iterator it = writes.find(key);
    if (it == writes.end()) {
      rep.violation("final read of " + key + " but the history has no write to it");
      continue;
    }
    const std::vector<DurWrite>& ws = it->second;
    int last_ok = -1;
    for (size_t j = 0; j < ws.size(); j++)
      if (ws[j].ok) last_ok = static_cast<int>(j);
    if (value == "MISSING" || value == "<MISSING>") {
      if (last_ok >= 0)
        rep.violation("lost write: " + key + " is missing but write " + ws[last_ok].value + " (line " +
                      str(ws[last_ok].line) + ") was acknowledged");
      continue;
    }
    // Allowed: the last ok write, or any write issued after it (all of those failed).
    bool allowed = false;
    for (size_t j = std::max(last_ok, 0); j < ws.size() && !allowed; j++) allowed = ws[j].value == value;
    if (allowed) continue;
    bool older = false;
    for (int j = 0; j < last_ok && !older; j++) older = ws[j].value == value;
    if (older)
      rep.violation("lost write: " + key + " = " + value + " but the later write " + ws[last_ok].value +
                    " (line " + str(ws[last_ok].line) + ") was acknowledged");
    else
      rep.violation("bad value: " + key + " = " + value + ", which was never written to it");
  }
  for (std::map<std::string, std::vector<DurWrite> >::iterator it = writes.begin(); it != writes.end(); ++it) {
    if (!read_keys.count(it->first)) rep.violation("key " + it->first + " was never read back (no F line)");
  }
  if (ok_writes == 0) rep.violation("no acknowledged writes: nothing was tested");
  return rep.finish(str(writes.size()) + " keys, " + str(ok_writes) + " acknowledged writes, " + str(reads.size()) +
                    " final reads checked");
}

// ---------------------------------------------------------------- bank
//
// Every AUDIT total and the FINAL total equal accounts * initial; FINAL must exist.

static int check_bank(const std::string& path, const std::vector<std::string>& lines) {
  Report rep("bank " + path);
  long long accounts = -1, initial = 0, expected = 0;
  for (size_t i = 0; i < lines.size(); i++) {
    std::vector<std::string> f = fields(lines[i]);
    if (!f.empty() && f[0] == "INIT" && f.size() == 3 && to_i64(f[1], &accounts) && to_i64(f[2], &initial)) {
      expected = accounts * initial;
      break;
    }
  }
  if (accounts < 0) rep.violation("no INIT line");
  int audits = 0, audit_fails = 0, finals = 0;
  long long final_total = 0;
  for (size_t i = 0; i < lines.size(); i++) {
    std::vector<std::string> f = fields(lines[i]);
    long long v = 0;
    if (f.empty()) continue;
    if (f[0] == "INIT" && f.size() == 3) {
      long long a = 0, x = 0;
      if (!to_i64(f[1], &a) || !to_i64(f[2], &x) || a != accounts || x != initial)
        rep.violation("conflicting INIT at " + where(path, i + 1));
    } else if (f[0] == "AUDIT" && f.size() == 2 && to_i64(f[1], &v)) {
      audits++;
      if (accounts >= 0 && v != expected)
        rep.violation("audit #" + str(audits) + " (line " + str(i + 1) + ") total " + str(v) + " != expected " +
                      str(expected) + " (diff " + str(v - expected) + ")");
    } else if (f[0] == "AUDIT_FAIL" && f.size() == 1) {
      audit_fails++;
    } else if (f[0] == "FINAL" && f.size() == 2 && to_i64(f[1], &v)) {
      finals++;
      final_total = v;
      if (accounts >= 0 && v != expected)
        rep.violation("FINAL total " + str(v) + " != expected " + str(expected) + " (diff " + str(v - expected) + ")");
    } else {
      rep.violation("malformed line " + where(path, i + 1) + ": " + lines[i]);
    }
  }
  if (finals == 0) rep.violation("no FINAL line (the final audit did not commit)");
  return rep.finish(str(audits) + " audits ok, " + str(audit_fails) + " audits gave up, final total " +
                    (finals ? str(final_total) : std::string("?")) + ", expected " + str(expected));
}

// ---------------------------------------------------------------- leaders
//
// Parses "EVENT LEADER shard=S term=T node=N" lines from server logs; at most one
// node may become leader of a shard in any term.

static int check_leaders(const std::vector<std::string>& paths) {
  Report rep("leaders");
  std::map<std::pair<int, long long>, std::set<int> > leaders;  // (shard, term) -> nodes
  std::map<std::pair<int, long long>, std::string> first_seen;  // (shard, term) -> file:line
  size_t events = 0;
  for (size_t p = 0; p < paths.size(); p++) {
    std::vector<std::string> lines;
    if (!read_lines(paths[p], &lines)) {
      rep.violation("cannot read " + paths[p]);
      continue;
    }
    for (size_t i = 0; i < lines.size(); i++) {
      const char* e = strstr(lines[i].c_str(), "EVENT LEADER ");
      int shard = 0, node = 0;
      long long term = 0;
      if (!e) continue;
      if (sscanf(e, "EVENT LEADER shard=%d term=%lld node=%d", &shard, &term, &node) != 3) {
        rep.violation("malformed leader event at " + where(paths[p], i + 1));
        continue;
      }
      events++;
      std::pair<int, long long> k(shard, term);
      std::set<int>& nodes = leaders[k];
      if (nodes.empty()) {
        first_seen[k] = where(paths[p], i + 1);
      } else if (!nodes.count(node)) {
        rep.violation("shard " + str(shard) + " term " + str(term) + ": node " + str(node) + " (" +
                      where(paths[p], i + 1) + ") and node " + str(*nodes.begin()) + " (" + first_seen[k] +
                      ") were both leader");
      }
      nodes.insert(node);
    }
  }
  std::map<int, int> elections;  // shard -> number of terms with a leader
  for (std::map<std::pair<int, long long>, std::set<int> >::iterator it = leaders.begin(); it != leaders.end(); ++it)
    elections[it->first.first]++;
  std::string per_shard;
  for (std::map<int, int>::iterator it = elections.begin(); it != elections.end(); ++it)
    per_shard += (per_shard.empty() ? "" : ", ") + std::string("shard ") + str(it->first) + ": " + str(it->second);
  printf("elections per shard: %s\n", per_shard.empty() ? "none found" : per_shard.c_str());
  // Every run elects at least one leader, so zero events means the logs are missing/incomplete.
  if (events == 0) rep.violation("no EVENT LEADER lines found (missing logs or log level above info?)");
  return rep.finish(str(events) + " leader events in " + str(paths.size()) + " file(s), " + str(leaders.size()) +
                    " (shard, term) pairs");
}

// ---------------------------------------------------------------- main

__attribute__((noreturn)) static void usage(int code) {
  fprintf(code == 0 ? stdout : stderr,
          "usage: shardkv_check <kind> FILES...\n"
          "  register H...    linearizability of the register workload history\n"
          "  append H...      exactly-once, in-order appends\n"
          "  durability H...  acknowledged writes survive (durability-write + durability-read history)\n"
          "  bank H...        audits and the final total equal accounts * initial\n"
          "  leaders LOG...   at most one leader per (shard, term) in server logs\n"
          "Exit status: 0 = PASS, 1 = FAIL, 2 = usage error.\n");
  exit(code);
}

int main(int argc, char** argv) {
  if (argc >= 2 && (strcmp(argv[1], "--help") == 0 || strcmp(argv[1], "-h") == 0)) usage(0);
  if (argc < 3) usage(2);
  std::string kind = argv[1];
  std::vector<std::string> paths(argv + 2, argv + argc);
  if (kind == "leaders") return check_leaders(paths);

  typedef int (*Checker)(const std::string&, const std::vector<std::string>&);
  Checker fn = NULL;
  if (kind == "register") fn = check_register;
  else if (kind == "append") fn = check_append;
  else if (kind == "durability") fn = check_durability;
  else if (kind == "bank") fn = check_bank;
  else usage(2);
  int rc = 0;
  for (size_t i = 0; i < paths.size(); i++) {
    std::vector<std::string> lines;
    if (!read_lines(paths[i], &lines)) {
      printf("FAIL: %s %s: cannot read file\n", kind.c_str(), paths[i].c_str());
      rc = 1;
      continue;
    }
    if (fn(paths[i], lines) != 0) rc = 1;
  }
  return rc;
}
