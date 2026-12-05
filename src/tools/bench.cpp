// shardkv_bench - load generator and history recorder for ShardKV experiments.
//
//   shardkv_bench --config FILE --workload W [flags]      (full contract: docs/TOOLS_SPEC.md)
//
// Workloads:
//   perf              Get/Put mix over preloaded keys; throughput and latency
//   register          one writer + many readers on one key (history for a linearizability check)
//   append            unique-token appends (history + final values for an exactly-once check)
//   durability-write  every client writes increasing values to its own keys
//   durability-read   reads back every key of a durability-write history (after crashes)
//   bank              cross-shard money transfers with periodic audits (atomicity check)
//
// Threading: every client is one std::thread with its own Clerk (a Clerk is not
// thread-safe). Each thread records into its own Stats object; the objects are
// merged after all threads have been joined, so the hot path needs no locking.
// All history times come from one steady clock (mono_us) in this process.
#include <signal.h>

#include <algorithm>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <map>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "client.h"
#include "common.h"
#include "config.h"
#include "protocol.h"

using namespace skv;

static const int kReadBackMs = 60000;  // final reads / setup writes retry this long
static const int kAuditMs = 30000;     // an audit retries aborted snapshots this long

// ---------------------------------------------------------------- options

struct Options {
  std::string config_path, workload, label, summary, history, timeline;
  int clients;
  double duration_s;
  int bucket_ms;
  int op_timeout_ms;
  double dup;
  // perf / append / durability
  double read_ratio;
  int keys;  // 0 = workload default (perf 1000, append 5, durability 20 per client)
  int value_size;
  std::string key;  // register
  // bank
  int accounts;
  long long initial;
  int audit_every_ms;

  Options()
      : clients(8), duration_s(10), bucket_ms(100), op_timeout_ms(30000), dup(0), read_ratio(0.95),
        keys(0), value_size(100), key("reg"), accounts(1000), initial(100), audit_every_ms(2000) {}
};

static Options g_opt;
static Config g_cfg;
// The measured phase: started by run_clients(), clients stop issuing at g_end_ms.
static int64_t g_start_ms = 0;
static int64_t g_start_wall_ms = 0;
static int64_t g_end_ms = 0;

__attribute__((noreturn)) static void usage(int code) {
  fprintf(code == 0 ? stdout : stderr,
          "usage: shardkv_bench --config FILE --workload W [flags]\n"
          "workloads: perf | register | append | durability-write | durability-read | bank\n"
          "common flags:\n"
          "  --clients N (8)  --duration S (10)  --label STR  --summary CSV  --history FILE\n"
          "  --timeline CSV  --bucket-ms MS (100)  --op-timeout-ms MS (30000)  --dup P (0)\n"
          "perf:     --read-ratio R (0.95)  --keys K (1000)  --value-size B (100)\n"
          "register: --key NAME (reg)\n"
          "append:   --keys K (5)\n"
          "durability-write: --keys K per client (20)    durability-read: --history H\n"
          "bank:     --accounts N (1000)  --initial X (100)  --audit-every-ms MS (2000)\n"
          "See docs/TOOLS_SPEC.md for history and CSV formats.\n");
  exit(code);
}

static void parse_args(int argc, char** argv) {
  std::map<std::string, std::string> f;
  for (int i = 1; i < argc; i++) {
    std::string a = argv[i];
    if (a == "--help" || a == "-h") usage(0);
    if (a.compare(0, 2, "--") != 0 || i + 1 >= argc) usage(2);
    f[a.substr(2)] = argv[++i];
  }
  static const char* known[] = {"config", "workload", "label", "summary", "history", "timeline",
                                "clients", "duration", "bucket-ms", "op-timeout-ms", "dup",
                                "read-ratio", "keys", "value-size", "key", "accounts", "initial",
                                "audit-every-ms"};
  std::set<std::string> known_set(known, known + sizeof(known) / sizeof(known[0]));
  for (std::map<std::string, std::string>::iterator it = f.begin(); it != f.end(); ++it) {
    if (!known_set.count(it->first)) {
      fprintf(stderr, "unknown flag --%s\n", it->first.c_str());
      usage(2);
    }
  }
  Options& o = g_opt;
  o.config_path = f["config"];
  o.workload = f["workload"];
  o.label = f["label"];
  o.summary = f["summary"];
  o.history = f["history"];
  o.timeline = f["timeline"];
  if (f.count("clients")) o.clients = atoi(f["clients"].c_str());
  if (f.count("duration")) o.duration_s = atof(f["duration"].c_str());
  if (f.count("bucket-ms")) o.bucket_ms = atoi(f["bucket-ms"].c_str());
  if (f.count("op-timeout-ms")) o.op_timeout_ms = atoi(f["op-timeout-ms"].c_str());
  if (f.count("dup")) o.dup = atof(f["dup"].c_str());
  if (f.count("read-ratio")) o.read_ratio = atof(f["read-ratio"].c_str());
  if (f.count("keys")) o.keys = atoi(f["keys"].c_str());
  if (f.count("value-size")) o.value_size = atoi(f["value-size"].c_str());
  if (f.count("key")) o.key = f["key"];
  if (f.count("accounts")) o.accounts = atoi(f["accounts"].c_str());
  if (f.count("initial")) o.initial = atoll(f["initial"].c_str());
  if (f.count("audit-every-ms")) o.audit_every_ms = atoi(f["audit-every-ms"].c_str());
  if (o.config_path.empty() || o.workload.empty() || o.clients < 1 || o.duration_s < 0 ||
      o.bucket_ms < 1 || o.op_timeout_ms < 1 || o.keys < 0 || o.value_size < 0 || o.accounts < 2) {
    usage(2);
  }
}

// ---------------------------------------------------------------- small helpers

static std::string strf(const char* fmt, ...) __attribute__((format(printf, 1, 2)));
static std::string strf(const char* fmt, ...) {
  va_list ap;
  va_start(ap, fmt);
  std::vector<char> buf(256);
  int n = vsnprintf(&buf[0], buf.size(), fmt, ap);
  va_end(ap);
  if (n >= static_cast<int>(buf.size())) {
    buf.resize(n + 1);
    va_start(ap, fmt);
    vsnprintf(&buf[0], buf.size(), fmt, ap);
    va_end(ap);
  }
  return n < 0 ? std::string() : std::string(&buf[0]);
}

static std::string random_value(int n) {
  std::string s(n, 'x');
  for (int i = 0; i < n; i++) s[i] = static_cast<char>('a' + rand_int(0, 25));
  return s;
}

static int keys_or(int def) { return g_opt.keys > 0 ? g_opt.keys : def; }

// True if the cluster gave a definite answer. Anything else (ST_TIMEOUT, or an
// unexpected error status) is recorded as "fail" = outcome unknown.
static bool answered(uint8_t st) { return st == ST_OK || st == ST_NO_KEY; }

// Applies the client-side fault injection (--dup) to a newly created Clerk.
static void configure(Clerk* ck) { ck->caller()->set_dup_prob(g_opt.dup); }

// Quotes a CSV field if it contains a comma or a quote.
static std::string csv_field(const std::string& s) {
  if (s.find_first_of(",\"\n") == std::string::npos) return s;
  std::string out = "\"";
  for (size_t i = 0; i < s.size(); i++) {
    if (s[i] == '"') out += '"';
    out += s[i];
  }
  return out + "\"";
}

// ---------------------------------------------------------------- per-client stats

struct Counts {
  int64_t ok, failed;
  Counts() : ok(0), failed(0) {}
};

struct HistLine {
  int64_t t;  // sort key: invoke time (us)
  std::string text;
  HistLine(int64_t t_, const std::string& text_) : t(t_), text(text_) {}
  bool operator<(const HistLine& o) const { return t < o.t; }
};

struct Stats {
  int id;  // client number (0 for merged stats)
  int64_t ok, failed;
  std::vector<int64_t> lat_us;                                // latency of each successful op
  std::map<std::pair<int64_t, int>, Counts> timeline;         // (bucket, shard) -> counts
  std::vector<HistLine> history;
  int64_t committed, aborted, timeouts, cross_shard;          // bank only
  int audits_ok, audits_failed, audit_attempts;               // bank only
  double elapsed_s;                                           // merged stats only

  Stats()
      : id(0), ok(0), failed(0), committed(0), aborted(0), timeouts(0), cross_shard(0), audits_ok(0),
        audits_failed(0), audit_attempts(0), elapsed_s(0) {}

  // Records one operation of the measured phase. `success` = the system gave a
  // definite answer (for bank: the transfer committed).
  void record(int shard, bool success, int64_t invoke_us, int64_t complete_us) {
    int64_t bucket = std::max<int64_t>(0, (complete_us / 1000 - g_start_ms) / g_opt.bucket_ms);
    Counts& c = timeline[std::make_pair(bucket, shard)];
    if (success) {
      ok++;
      c.ok++;
      lat_us.push_back(complete_us - invoke_us);
    } else {
      failed++;
      c.failed++;
    }
  }

  void add_history(int64_t t, const std::string& text) { history.push_back(HistLine(t, text)); }

  void merge(const Stats& o) {
    ok += o.ok;
    failed += o.failed;
    lat_us.insert(lat_us.end(), o.lat_us.begin(), o.lat_us.end());
    for (std::map<std::pair<int64_t, int>, Counts>::const_iterator it = o.timeline.begin();
         it != o.timeline.end(); ++it) {
      timeline[it->first].ok += it->second.ok;
      timeline[it->first].failed += it->second.failed;
    }
    history.insert(history.end(), o.history.begin(), o.history.end());
    committed += o.committed;
    aborted += o.aborted;
    timeouts += o.timeouts;
    cross_shard += o.cross_shard;
    audits_ok += o.audits_ok;
    audit_attempts += o.audit_attempts;
    audits_failed += o.audits_failed;
  }

  // Latency percentile (nearest rank) in ms; lat_us must be sorted.
  double pct_ms(double p) const {
    if (lat_us.empty()) return 0;
    size_t rank = static_cast<size_t>(p * lat_us.size() + 0.999999);
    rank = std::min(std::max<size_t>(rank, 1), lat_us.size());
    return lat_us[rank - 1] / 1000.0;
  }
  double mean_ms() const {
    if (lat_us.empty()) return 0;
    double sum = 0;
    for (size_t i = 0; i < lat_us.size(); i++) sum += lat_us[i];
    return sum / lat_us.size() / 1000.0;
  }
};

typedef std::function<void(Stats&, Clerk&)> ClientBody;

// Runs the measured phase: `body` on --clients threads (each with its own Clerk
// and Stats) for --duration seconds. Returns the merged, sorted stats.
static Stats run_clients(const ClientBody& body) {
  std::vector<Stats> per_client(g_opt.clients);
  g_start_ms = mono_ms();
  g_start_wall_ms = wall_ms();
  g_end_ms = g_start_ms + static_cast<int64_t>(g_opt.duration_s * 1000);
  std::vector<std::thread> threads;
  for (int i = 0; i < g_opt.clients; i++) {
    per_client[i].id = i;
    threads.push_back(std::thread([&body, &per_client, i]() {
      Clerk ck(g_cfg, g_opt.op_timeout_ms);
      configure(&ck);
      body(per_client[i], ck);
    }));
  }
  for (size_t i = 0; i < threads.size(); i++) threads[i].join();
  Stats total;
  total.elapsed_s = (mono_ms() - g_start_ms) / 1000.0;
  for (size_t i = 0; i < per_client.size(); i++) total.merge(per_client[i]);
  std::sort(total.lat_us.begin(), total.lat_us.end());
  std::stable_sort(total.history.begin(), total.history.end());
  return total;
}

// Untimed setup / read-back work: runs fn(clerk, i) for every i in [0, n), spread
// over --clients threads. fn returns true when item i is done; otherwise it is
// retried until `deadline` (mono ms). Returns the number of items never done.
static int for_each_item(size_t n, int64_t deadline, const std::function<bool(Clerk&, size_t)>& fn) {
  int nthreads = static_cast<int>(std::min<size_t>(g_opt.clients, std::max<size_t>(n, 1)));
  std::vector<int> undone(nthreads, 0);
  std::vector<std::thread> threads;
  for (int t = 0; t < nthreads; t++) {
    threads.push_back(std::thread([&, t]() {
      Clerk ck(g_cfg, g_opt.op_timeout_ms);
      configure(&ck);
      for (size_t i = t; i < n; i += nthreads) {
        while (!fn(ck, i)) {
          if (mono_ms() >= deadline) {
            undone[t]++;
            break;
          }
          sleep_ms(100);
        }
      }
    }));
  }
  for (size_t i = 0; i < threads.size(); i++) threads[i].join();
  int total = 0;
  for (size_t i = 0; i < undone.size(); i++) total += undone[i];
  return total;
}

// Deletes keys so that values left by an earlier run cannot appear in this history.
static bool clear_keys(const std::vector<std::string>& keys) {
  int undone = for_each_item(keys.size(), mono_ms() + kReadBackMs, [&keys](Clerk& ck, size_t i) {
    uint8_t st = ck.del(keys[i]);
    return st == ST_OK || st == ST_NO_KEY;
  });
  if (undone > 0) fprintf(stderr, "could not clear %d keys before the run\n", undone);
  return undone == 0;
}

// Reads keys[i] into values[i] (found[i] = 1 if it exists), retrying for up to
// kReadBackMs. done[i] = 1 if the read finished. Returns the number of unread keys.
static int read_back(const std::vector<std::string>& keys, std::vector<std::string>* values,
                     std::vector<char>* found, std::vector<char>* done) {
  values->assign(keys.size(), "");
  found->assign(keys.size(), 0);
  done->assign(keys.size(), 0);
  return for_each_item(keys.size(), mono_ms() + kReadBackMs, [&](Clerk& ck, size_t i) {
    uint8_t st = ck.get(keys[i], &(*values)[i]);
    if (st != ST_OK && st != ST_NO_KEY) return false;
    (*found)[i] = st == ST_OK;
    (*done)[i] = 1;
    return true;
  });
}

// ---------------------------------------------------------------- output files

static bool write_lines(const std::string& path, const char* mode, const std::vector<std::string>& lines) {
  FILE* f = fopen(path.c_str(), mode);
  if (!f) {
    perror(path.c_str());
    return false;
  }
  for (size_t i = 0; i < lines.size(); i++) fprintf(f, "%s\n", lines[i].c_str());
  bool ok = fclose(f) == 0;
  if (!ok) perror(path.c_str());
  return ok;
}

static bool write_history(const std::vector<HistLine>& hist, const std::vector<std::string>& extra) {
  if (g_opt.history.empty()) return true;
  std::vector<std::string> lines;
  for (size_t i = 0; i < hist.size(); i++) lines.push_back(hist[i].text);
  lines.insert(lines.end(), extra.begin(), extra.end());
  return write_lines(g_opt.history, "w", lines);
}

// One row per (bucket, shard), zeros included, from the start of the measured
// phase to the last bucket that saw an operation (at least the full duration).
static bool write_timeline(const Stats& s) {
  if (g_opt.timeline.empty()) return true;
  int64_t duration_ms = static_cast<int64_t>(g_opt.duration_s * 1000);
  int64_t last = (duration_ms + g_opt.bucket_ms - 1) / g_opt.bucket_ms - 1;
  if (!s.timeline.empty()) last = std::max(last, s.timeline.rbegin()->first.first);
  std::vector<std::string> lines;
  lines.push_back("wall_ms,shard,ok,failed");
  for (int64_t b = 0; b <= last; b++) {
    for (int shard = 0; shard < g_cfg.num_shards(); shard++) {
      Counts c;
      std::map<std::pair<int64_t, int>, Counts>::const_iterator it = s.timeline.find(std::make_pair(b, shard));
      if (it != s.timeline.end()) c = it->second;
      lines.push_back(strf("%lld,%d,%lld,%lld", (long long)(g_start_wall_ms + b * g_opt.bucket_ms), shard,
                           (long long)c.ok, (long long)c.failed));
    }
  }
  return write_lines(g_opt.timeline, "w", lines);
}

// Appends one CSV row, writing the header first if the file is new or empty.
static bool write_summary(const std::string& header, const std::string& row) {
  if (g_opt.summary.empty()) return true;
  bool empty = true;
  FILE* f = fopen(g_opt.summary.c_str(), "r");
  if (f) {
    empty = fgetc(f) == EOF;
    fclose(f);
  }
  std::vector<std::string> lines;
  if (empty) lines.push_back(header);
  lines.push_back(row);
  return write_lines(g_opt.summary, "a", lines);
}

// Summary row, timeline and stdout line shared by the non-bank workloads.
static int finish_ops(const Stats& s, const std::vector<std::string>& extra_history, const std::string& note) {
  bool perf = g_opt.workload == "perf";
  double thr = s.elapsed_s > 0 ? s.ok / s.elapsed_s : 0;
  bool ok = write_history(s.history, extra_history) && write_timeline(s);
  std::string row = strf("%s,%s,%d,%d,%s,%s,%.2f,%lld,%lld,%.1f,%.3f,%.3f,%.3f,%.3f", csv_field(g_opt.label).c_str(),
                         g_opt.workload.c_str(), g_cfg.num_shards(), g_opt.clients,
                         perf ? strf("%.3f", g_opt.read_ratio).c_str() : "",
                         perf ? strf("%d", g_opt.value_size).c_str() : "", s.elapsed_s, (long long)s.ok,
                         (long long)s.failed, thr, s.mean_ms(), s.pct_ms(0.50), s.pct_ms(0.99), s.pct_ms(1.0));
  ok = write_summary("label,workload,shards,clients,read_ratio,value_size,duration_s,ops_ok,ops_failed,"
                     "throughput,lat_mean_ms,lat_p50_ms,lat_p99_ms,lat_max_ms",
                     row) && ok;
  printf("%s: %d clients, %.1f s, %lld ok, %lld failed, %.1f ops/s, latency mean %.2f / p50 %.2f / p99 %.2f / "
         "max %.2f ms%s\n",
         g_opt.workload.c_str(), g_opt.clients, s.elapsed_s, (long long)s.ok, (long long)s.failed, thr,
         s.mean_ms(), s.pct_ms(0.50), s.pct_ms(0.99), s.pct_ms(1.0), note.c_str());
  return ok ? 0 : 1;
}

// ---------------------------------------------------------------- perf

static int run_perf() {
  const int nkeys = keys_or(1000);
  std::vector<std::string> keys;
  for (int i = 0; i < nkeys; i++) keys.push_back(strf("key-%d", i));
  int undone = for_each_item(keys.size(), mono_ms() + kReadBackMs, [&keys](Clerk& ck, size_t i) {
    return ck.put(keys[i], random_value(g_opt.value_size)) == ST_OK;
  });
  if (undone > 0) {
    fprintf(stderr, "preload failed for %d keys\n", undone);
    return 1;
  }
  Stats s = run_clients([&keys](Stats& st, Clerk& ck) {
    std::string value;
    while (mono_ms() < g_end_ms) {
      const std::string& key = keys[rand_int(0, static_cast<int>(keys.size()) - 1)];
      bool is_get = rand_double() < g_opt.read_ratio;
      std::string newval = is_get ? std::string() : random_value(g_opt.value_size);
      int64_t t0 = mono_us();
      uint8_t r = is_get ? ck.get(key, &value) : ck.put(key, newval);
      st.record(g_cfg.shard_of(key), answered(r), t0, mono_us());
    }
  });
  return finish_ops(s, std::vector<std::string>(), "");
}

// ---------------------------------------------------------------- register

// Client 0 writes 1, 2, 3, ... to one key; every other client reads it in a loop.
static int run_register() {
  const std::string key = g_opt.key;
  const int shard = g_cfg.shard_of(key);
  if (!clear_keys(std::vector<std::string>(1, key))) return 1;  // start from "missing" = 0
  const int64_t base_us = mono_us();  // history times are relative to this instant
  Stats s = run_clients([&](Stats& st, Clerk& ck) {
    long long next = 1;
    std::string got;
    while (mono_ms() < g_end_ms) {
      long long value = 0;
      int64_t t0 = mono_us();
      uint8_t r;
      if (st.id == 0) {
        value = next++;
        r = ck.put(key, strf("%lld", value));
      } else {
        r = ck.get(key, &got);
        if (r == ST_OK) value = atoll(got.c_str());
      }
      int64_t t1 = mono_us();
      bool ok = answered(r);
      st.record(shard, ok, t0, t1);
      st.add_history(t0, strf("%c %d %lld %lld %lld %s", st.id == 0 ? 'W' : 'R', st.id, (long long)(t0 - base_us),
                              (long long)(t1 - base_us), value, ok ? "ok" : "fail"));
    }
  });
  return finish_ops(s, std::vector<std::string>(), "");
}

// ---------------------------------------------------------------- append

// Each client appends unique tokens c<client>.<n>; to random keys; afterwards
// every key is read back and recorded as an F line.
static int run_append() {
  std::vector<std::string> keys;
  for (int i = 0; i < keys_or(5); i++) keys.push_back(strf("app-%d", i));
  if (!clear_keys(keys)) return 1;
  Stats s = run_clients([&keys](Stats& st, Clerk& ck) {
    for (long long n = 0; mono_ms() < g_end_ms; n++) {
      const std::string& key = keys[rand_int(0, static_cast<int>(keys.size()) - 1)];
      std::string token = strf("c%d.%lld;", st.id, n);
      int64_t t0 = mono_us();
      bool ok = answered(ck.append(key, token));
      st.record(g_cfg.shard_of(key), ok, t0, mono_us());
      st.add_history(t0, strf("A %d %s %s %s", st.id, key.c_str(), token.c_str(), ok ? "ok" : "fail"));
    }
  });
  std::vector<std::string> values;
  std::vector<char> found, done;
  int unread = read_back(keys, &values, &found, &done);
  std::vector<std::string> finals;
  for (size_t i = 0; i < keys.size(); i++) {
    if (done[i]) finals.push_back("F " + keys[i] + " " + values[i]);
  }
  if (unread > 0) fprintf(stderr, "could not read back %d keys within %d s\n", unread, kReadBackMs / 1000);
  int rc = finish_ops(s, finals, unread > 0 ? strf(" (%d keys unread)", unread) : std::string());
  return unread > 0 ? 1 : rc;
}

// ---------------------------------------------------------------- durability

// Client c owns keys dur-<c>-<j> and writes v<c>.<n> (n = 1, 2, ...) round-robin over them.
static int run_durability_write() {
  const int per_client = keys_or(20);
  std::vector<std::string> keys;
  for (int c = 0; c < g_opt.clients; c++)
    for (int j = 0; j < per_client; j++) keys.push_back(strf("dur-%d-%d", c, j));
  if (!clear_keys(keys)) return 1;
  Stats s = run_clients([per_client](Stats& st, Clerk& ck) {
    for (long long n = 1; mono_ms() < g_end_ms; n++) {
      std::string key = strf("dur-%d-%lld", st.id, (n - 1) % per_client);
      std::string value = strf("v%d.%lld", st.id, n);
      int64_t t0 = mono_us();
      bool ok = answered(ck.put(key, value));
      st.record(g_cfg.shard_of(key), ok, t0, mono_us());
      st.add_history(t0, strf("W %d %s %s %s", st.id, key.c_str(), value.c_str(), ok ? "ok" : "fail"));
    }
  });
  return finish_ops(s, std::vector<std::string>(), "");
}

// Reads every key named by a W/A line of --history and appends F lines to it.
static int run_durability_read() {
  if (g_opt.history.empty()) {
    fprintf(stderr, "durability-read needs --history FILE\n");
    return 2;
  }
  FILE* f = fopen(g_opt.history.c_str(), "r");
  if (!f) {
    perror(g_opt.history.c_str());
    return 1;
  }
  std::vector<std::string> keys;
  std::set<std::string> seen;
  char buf[4096];
  while (fgets(buf, sizeof(buf), f)) {
    char kind[8], key[1024];
    if (sscanf(buf, "%7s %*d %1023s", kind, key) == 2 && (std::string(kind) == "W" || std::string(kind) == "A") &&
        seen.insert(key).second) {
      keys.push_back(key);
    }
  }
  fclose(f);
  std::vector<std::string> values;
  std::vector<char> found, done;
  int unread = read_back(keys, &values, &found, &done);
  std::vector<std::string> lines;
  int missing = 0;
  for (size_t i = 0; i < keys.size(); i++) {
    if (!done[i]) continue;
    if (!found[i]) missing++;
    lines.push_back("F " + keys[i] + " " + (found[i] ? values[i] : std::string("MISSING")));
  }
  if (!write_lines(g_opt.history, "a", lines)) return 1;
  printf("durability-read: %zu keys, %zu read, %d missing, %d unreadable within %d s\n", keys.size(),
         lines.size(), missing, unread, kReadBackMs / 1000);
  return unread > 0 ? 1 : 0;
}

// ---------------------------------------------------------------- bank

static std::string account(int i) { return strf("acct-%d", i); }

// Reads every account in one transaction, retrying aborted attempts for up to
// kAuditMs. Returns true with the total balance if a snapshot committed; adds
// the number of transactions tried to *attempts.
static bool audit(Clerk& ck, long long* total, int* attempts) {
  std::vector<TxnOp> ops(g_opt.accounts);
  for (int i = 0; i < g_opt.accounts; i++) {
    ops[i].type = TXN_GET;
    ops[i].key = account(i);
  }
  int64_t deadline = mono_ms() + kAuditMs;
  while (mono_ms() < deadline) {
    bool committed = false;
    std::vector<TxnRead> reads;
    (*attempts)++;
    if (ck.txn(ops, &committed, &reads) == ST_OK && committed) {
      *total = 0;
      for (size_t i = 0; i < reads.size(); i++) {
        if (!reads[i].found) fprintf(stderr, "audit: %s missing\n", reads[i].key.c_str());
        else *total += atoll(reads[i].value.c_str());
      }
      if (static_cast<int>(reads.size()) != g_opt.accounts)
        fprintf(stderr, "audit: got %zu reads for %d accounts\n", reads.size(), g_opt.accounts);
      return true;
    }
    sleep_ms(rand_int(10, 50));  // an audit aborts whenever any account is locked
  }
  return false;
}

static int run_bank() {
  const int n = g_opt.accounts;
  const std::string init_value = strf("%lld", g_opt.initial);
  int undone = for_each_item(n, mono_ms() + kReadBackMs, [&init_value](Clerk& ck, size_t i) {
    return ck.put(account(static_cast<int>(i)), init_value) == ST_OK;
  });
  if (undone > 0) {
    fprintf(stderr, "could not initialize %d accounts\n", undone);
    return 1;
  }
  Stats s = run_clients([n](Stats& st, Clerk& ck) {
    int64_t next_audit = g_start_ms + g_opt.audit_every_ms;
    while (mono_ms() < g_end_ms) {
      if (st.id == 0 && g_opt.audit_every_ms > 0 && mono_ms() >= next_audit) {
        long long total = 0;
        bool ok = audit(ck, &total, &st.audit_attempts);
        st.add_history(mono_us(), ok ? strf("AUDIT %lld", total) : std::string("AUDIT_FAIL"));
        (ok ? st.audits_ok : st.audits_failed)++;
        next_audit = mono_ms() + g_opt.audit_every_ms;
        continue;
      }
      int from = rand_int(0, n - 1);
      int to = rand_int(0, n - 2);
      if (to >= from) to++;  // two distinct accounts
      int64_t amount = rand_int(1, 20);
      std::vector<TxnOp> ops(2);
      ops[0].type = ops[1].type = TXN_ADD;
      ops[0].key = account(from);
      ops[0].delta = -amount;
      ops[1].key = account(to);
      ops[1].delta = amount;
      int s0 = g_cfg.shard_of(ops[0].key), s1 = g_cfg.shard_of(ops[1].key);
      if (s0 != s1) st.cross_shard++;
      bool committed = false;
      int64_t t0 = mono_us();
      uint8_t r = ck.txn(ops, &committed, NULL);
      // Timeline shard = the coordinator (lowest shard involved).
      st.record(std::min(s0, s1), r == ST_OK && committed, t0, mono_us());
      if (r != ST_OK) st.timeouts++;
      else if (committed) st.committed++;
      else st.aborted++;
    }
  });

  // Final audit, after every transfer thread has stopped.
  Clerk ck(g_cfg, g_opt.op_timeout_ms);
  configure(&ck);
  long long final_total = 0;
  int final_attempts = 0;
  bool final_ok = audit(ck, &final_total, &final_attempts);
  std::vector<std::string> extra;
  extra.push_back(final_ok ? strf("FINAL %lld", final_total) : std::string("AUDIT_FAIL"));
  s.history.insert(s.history.begin(), HistLine(0, strf("INIT %d %lld", n, g_opt.initial)));

  int64_t attempts = s.committed + s.aborted + s.timeouts;
  double abort_rate = attempts > 0 ? static_cast<double>(s.aborted) / attempts : 0;
  double cross_frac = attempts > 0 ? static_cast<double>(s.cross_shard) / attempts : 0;
  double thr = s.elapsed_s > 0 ? s.committed / s.elapsed_s : 0;
  bool ok = write_history(s.history, extra) && write_timeline(s);
  std::string row = strf("%s,bank,%d,%d,%d,%.2f,%lld,%lld,%lld,%.4f,%.1f,%.3f,%.3f,%.4f", csv_field(g_opt.label).c_str(),
                         g_cfg.num_shards(), g_opt.clients, n, s.elapsed_s, (long long)s.committed,
                         (long long)s.aborted, (long long)s.timeouts, abort_rate, thr, s.pct_ms(0.50),
                         s.pct_ms(0.99), cross_frac);
  ok = write_summary("label,workload,shards,clients,accounts,duration_s,committed,aborted,timeouts,abort_rate,"
                     "commit_throughput,lat_p50_ms,lat_p99_ms,cross_shard_frac",
                     row) && ok;
  printf("bank: %d clients, %.1f s, %lld committed, %lld aborted (%.1f%%), %lld timeouts, %.1f commits/s, "
         "p50 %.2f / p99 %.2f ms, cross-shard %.1f%%, audits %d ok / %d failed (%d txns tried), final total %s after %d tries (expected %lld)\n",
         g_opt.clients, s.elapsed_s, (long long)s.committed, (long long)s.aborted, 100 * abort_rate,
         (long long)s.timeouts, thr, s.pct_ms(0.50), s.pct_ms(0.99), 100 * cross_frac, s.audits_ok,
         s.audits_failed, s.audit_attempts, final_ok ? strf("%lld", final_total).c_str() : "UNKNOWN", final_attempts,
         static_cast<long long>(n) * g_opt.initial);
  return ok && final_ok ? 0 : 1;
}

// ---------------------------------------------------------------- main

int main(int argc, char** argv) {
  signal(SIGPIPE, SIG_IGN);
  parse_args(argc, argv);
  std::string err;
  if (!Config::load(g_opt.config_path, &g_cfg, &err)) {
    fprintf(stderr, "config error: %s\n", err.c_str());
    return 1;
  }
  const std::string& w = g_opt.workload;
  if (w == "perf") return run_perf();
  if (w == "register") return run_register();
  if (w == "append") return run_append();
  if (w == "durability-write") return run_durability_write();
  if (w == "durability-read") return run_durability_read();
  if (w == "bank") return run_bank();
  fprintf(stderr, "unknown workload '%s'\n", w.c_str());
  usage(2);
}
