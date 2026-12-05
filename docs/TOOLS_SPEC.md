# ShardKV tools specification (bench, checker, scripts)

This file is the contract between the C++ tools and the bash/python scripts.

## Binaries (built by `make` into `bin/`)

| Binary | Purpose |
|---|---|
| `shardkv_server --config F --id N [--data DIR] [--fsync 0/1]` | one replica. Data dir default `<param data_root>/node<N>`, data_root default `/tmp/shardkv-$USER`. Logs to stderr. Prints `EVENT LEADER shard=S term=T node=N` whenever it becomes leader. |
| `shardkv_ctl --config F <cmd>` | admin/client CLI: `status`, `leader --shard S [--wait-ms]` (prints leader id), `get/put/append/del`, `transfer FROM TO AMT`, `fault --node N [--block a,b] [--drop P] [--dup P] [--delay MS] [--drop-reply P]`, `partition --node N`, `heal [--node N]`, `checklogs [--shard S] [--wait-s SEC]` (exit 0 iff all replicas of each shard applied identical logs) |
| `shardkv_bench --config F --workload W ...` | load generator + history recorder (below) |
| `shardkv_check <kind> FILES...` | offline checker (below). Exit 0 = PASS, 1 = FAIL. |

## Client library (src/client.h)
`Clerk ck(cfg, op_timeout_ms)`: `get/put/append/del` return `ST_OK`, `ST_NO_KEY` or `ST_TIMEOUT` (= gave up; outcome unknown).
`ck.txn(ops, &committed, &reads)` returns `ST_OK` (+committed flag) or `ST_TIMEOUT`. `TxnOp{type=TXN_GET|TXN_PUT|TXN_ADD, key, value, delta}`.
`ck.caller()->set_dup_prob(p)` makes the client send each request twice with probability p.
A Clerk must be used by one thread at a time. Use one Clerk per client thread.

## shardkv_bench

Common flags:
- `--clients N` (default 8) — client threads, each with its own Clerk
- `--duration S` (default 10) seconds of load
- `--label STR` free text copied into the summary row
- `--summary FILE` append one CSV row (write header first if file is new/empty)
- `--history FILE` write the operation history (format per workload below)
- `--timeline FILE` per-bucket counts: CSV `wall_ms,shard,ok,failed` for every bucket and shard (zeros included) — used for failover/availability plots
- `--bucket-ms MS` timeline bucket size (default 100)
- `--op-timeout-ms MS` Clerk op timeout (default 30000)
- `--dup P` client-side duplicate-request probability (default 0)

Workloads (`--workload`):

1. `perf` — `--read-ratio R` (0.95), `--keys K` (1000), `--value-size B` (100). Preloads all keys `key-<i>` first (parallel, not timed). Each client loops: Get with prob R else Put of a random value; keys uniform. Summary CSV columns:
   `label,workload,shards,clients,read_ratio,value_size,duration_s,ops_ok,ops_failed,throughput,lat_mean_ms,lat_p50_ms,lat_p99_ms,lat_max_ms`
2. `register` — linearizability test on one key (`--key`, default `reg`). Client 0 writes 1,2,3,... (Put), other clients Get in a loop. History lines (times = microseconds from one steady clock in the bench process):
   `W <client> <invoke_us> <complete_us> <value> ok|fail`
   `R <client> <invoke_us> <complete_us> <value> ok|fail` (missing key reads as 0)
3. `append` — `--keys K` (default 5) keys `app-<i>`. Each client appends unique tokens `c<client>.<n>;` to random keys. History: `A <client> <key> <token> ok|fail`. After the duration, reads every key (retrying up to 60 s) and writes `F <key> <value>` (value may be empty).
4. `durability-write` — client c owns keys `dur-<c>-<j>` for j < `--keys` (default 20 per client); writes values `v<c>.<n>` (n increasing) round-robin over its keys. History: `W <client> <key> <value> ok|fail` in issue order.
5. `durability-read` — `--history H`: reads every key that appears in H (retry up to 60 s) and appends `F <key> <value>` or `F <key> <MISSING>` lines to H.
6. `bank` — `--accounts N` (1000), `--initial X` (100). Before the run, sets `acct-<i>` = X for all i (plain Puts). Clients run transfers: two distinct random accounts, amount 1..20, as a txn `[ADD from -amt, ADD to +amt]`. Every `--audit-every-ms` (default 2000) client 0 runs an audit instead: one txn with TXN_GET of every account (retry until it commits, up to 30 s) and logs the sum. After the duration a final audit is done the same way. History: `INIT <accounts> <initial>`, `AUDIT <total>`, `AUDIT_FAIL`, `FINAL <total>`. Summary CSV columns:
   `label,workload,shards,clients,accounts,duration_s,committed,aborted,timeouts,abort_rate,commit_throughput,lat_p50_ms,lat_p99_ms,cross_shard_frac`

stdout: a one-line human summary.

## shardkv_check

- `shardkv_check register H` — for every ok read r with value v: (a) v >= every ok write completed before r invoked; (b) v >= every ok read completed before r invoked; (c) v <= max value of writes invoked before r completed (ok or fail); (d) v is 0 or some written value.
- `shardkv_check append H` — each `ok` token appears exactly once in the final value of its key; no token appears more than once anywhere; every token present was attempted (an A line exists); each client's tokens appear in issue order within a key.
- `shardkv_check durability H` — for each key, the final value equals the last `ok` write to that key or a later `fail` (unknown-outcome) write; `MISSING` only allowed if the key has no ok write.
- `shardkv_check bank H` — every AUDIT and the FINAL total equal accounts*initial; FINAL must exist.
- `shardkv_check leaders LOG...` — parses `EVENT LEADER shard=S term=T node=N` lines; FAIL if any (shard, term) has two different nodes. Prints the number of elections per shard.

Each prints `PASS: ...` or `FAIL: ...` with up to 20 example violations.
