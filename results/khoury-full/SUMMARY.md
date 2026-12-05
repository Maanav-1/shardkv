# ShardKV experiment summary

> **Note:** this file was regenerated with `run_all.sh --resume` after the full run, which is why every row says "kept from an earlier run" and the total time shows 0 min. The full run was interrupted by a dropped ssh session after e1 and e2, e3-e9 were rerun with `--resume`, and e2 was rerun once more after a measurement fix (see `docs/RESULTS.md`). Real per-experiment timings are in `run_all-resume.log`. The `logs/` folders mentioned below (raw server logs) are not included in the submission because of their size.

- date: 2026-12-04 19:01:43, driver host: linux-085.khoury.northeastern.edu, mode: full
- config: config/khoury.conf (9 nodes on hosts: linux-075.khoury.northeastern.edu linux-076.khoury.northeastern.edu linux-077.khoury.northeastern.edu linux-078.khoury.northeastern.edu linux-079.khoury.northeastern.edu linux-080.khoury.northeastern.edu linux-081.khoury.northeastern.edu linux-082.khoury.northeastern.edu linux-083.khoury.northeastern.edu )
- total time: 0 min

| experiment | result |
|---|---|
| e1_failover | PASS (kept from an earlier run) |
| e2_replication | PASS (kept from an earlier run) |
| e3_durability | PASS (kept from an earlier run) |
| e4_partition | PASS (kept from an earlier run) |
| e5_linearizability | PASS (kept from an earlier run) |
| e6_duplicates | PASS (kept from an earlier run) |
| e7_performance | PASS (kept from an earlier run) |
| e8_scaling | PASS (kept from an earlier run) |
| e9_bank | PASS (kept from an earlier run) |

## e1_failover - PASS (kept from an earlier run)

Leader failover time (repeated kill -9 of the shard-0 leader under load). Details: `e1_failover/` (run.log, check-*.txt, raw CSV/history, logs/).

- 20 leader kills of shard 0 under load (16 clients, 50% reads)
- failover time (ms): median 235, p90 291, max 460 (n=20)
- leader uniqueness: PASS: leaders: 23 leader events in 9 file(s), 23 (shard, term) pairs; elections per shard: shard 0: 21, shard 1: 1, shard 2: 1

Checks:
- leaders PASS
- checklogs PASS

## e2_replication - PASS (kept from an earlier run)

Majority availability (followers down one by one). Details: `e2_replication/` (run.log, check-*.txt, raw CSV/history, logs/).

- shard 0 leader node 0, follower A = node 1, follower B = node 2; 4 clients, 8s per phase

```
| phase | length s | shard 0 ok/s | shard 0 failed/s | other shards ok/s |
|---|---|---|---|---|
| all_up | 8.3 | 1823 | 0 | 3681 |
| A_down | 8.3 | 1810 | 0 | 3685 |
| A_B_down | 8.0 | 0 | 8 | 10 |
| B_back | 8.6 | 1854 | 0 | 3815 |
| all_back | 8.7 | 1804 | 0 | 3657 |
```

Checks:
- checklogs PASS
- leaders PASS
- shard0_available_with_one_follower_down PASS
- shard0_unavailable_without_majority PASS
- other_shards_available PASS
- shard0_recovers PASS

## e3_durability - PASS (kept from an earlier run)

Durability of acknowledged writes across crashes (incl. whole-shard crash). Details: `e3_durability/` (run.log, check-*.txt, raw CSV/history, logs/).

- 8 writers for 24s: 205739 acknowledged writes, 0 unknown-outcome writes, 160 keys read back
- 7 random single-node crashes, then all of shard 0 (nodes 0 1 2 ) crashed at once and restarted
- durability check: PASS: durability /home/maanavchellani/shardkv/results/khoury-full/e3_durability/history.txt: 160 keys, 205739 acknowledged writes, 160 final reads checked

Checks:
- durability PASS
- checklogs PASS
- leaders PASS

## e4_partition - PASS (kept from an earlier run)

Partitioned leader cannot commit; majority elects a new leader. Details: `e4_partition/` (run.log, check-*.txt, raw CSV/history, logs/).

- partitioned shard-0 leader node 0 (term 1) for 5s under load (8 clients, 50% reads)
- isolated leader commit index: 17786 at partition, 17786 after 5s (role then: candidate)
- new leader: node 2 in term 2

```
| phase | length s | shard 0 ok/s | shard 0 failed/s | other shards ok/s |
|---|---|---|---|---|
| before | 3.0 | 3418 | 0 | 6996 |
| partitioned | 5.1 | 3267 | 0 | 6590 |
| healed | 4.5 | 3347 | 0 | 6744 |
```

Checks:
- isolated_leader_commit_frozen PASS
- majority_elected_new_leader PASS
- shard0_writes_continue PASS
- checklogs PASS
- leaders PASS

## e5_linearizability - PASS (kept from an earlier run)

Linearizable register under leader crashes and partitions. Details: `e5_linearizability/` (run.log, check-*.txt, raw CSV/history, logs/).

- register workload, 8 clients, 30s: 29805 ok writes, 208636 ok reads, 0 timed-out ops
- faults injected on shard 1 (the register key's shard): 4 leader kills, 4 leader partitions
- register check: PASS: register /home/maanavchellani/shardkv/results/khoury-full/e5_linearizability/history.txt: 208636 ok reads, 29805 writes (29805 ok) checked

Checks:
- register PASS
- checklogs PASS
- leaders PASS

## e6_duplicates - PASS (kept from an earlier run)

Exactly-once appends under duplicated requests / dropped replies. Details: `e6_duplicates/` (run.log, check-*.txt, raw CSV/history, logs/).

- append workload, 8 clients, 20s, client dup 0.2, server faults: --drop-reply 0.3 --dup 0.2, 2 leader kills
- 68027 acknowledged appends, 0 unknown-outcome appends
- append check: PASS: append /home/maanavchellani/shardkv/results/khoury-full/e6_duplicates/history.txt: 68027 appends (68027 ok), 5 final values checked

Checks:
- append PASS
- checklogs PASS
- leaders PASS

## e7_performance - PASS (kept from an earlier run)

Single-shard throughput and latency vs clients. Details: `e7_performance/` (run.log, check-*.txt, raw CSV/history, logs/).

- 1 shard x 3 replicas, clients {1 2 4 8 16 32 64} x read ratio {0.95 0.5}, 5 repeat(s) of 10s

```
| shards | read ratio | clients | repeats | median ops/s | min-max ops/s | p50 ms | p99 ms | failed ops |
|---|---|---|---|---|---|---|---|---|
| 1 | 0.50 | 1 | 5 | 1193 | 1093-1402 | 0.76 | 1.80 | 0 |
| 1 | 0.50 | 2 | 5 | 2110 | 1618-2150 | 0.88 | 2.62 | 0 |
| 1 | 0.50 | 4 | 5 | 3813 | 3062-4199 | 0.90 | 2.89 | 0 |
| 1 | 0.50 | 8 | 5 | 9029 | 8339-10358 | 0.85 | 1.43 | 0 |
| 1 | 0.50 | 16 | 5 | 15206 | 14726-15462 | 1.01 | 1.71 | 0 |
| 1 | 0.50 | 32 | 5 | 17775 | 16983-20846 | 1.71 | 3.61 | 0 |
| 1 | 0.50 | 64 | 5 | 17749 | 15874-18508 | 3.48 | 7.63 | 0 |
| 1 | 0.95 | 1 | 5 | 1462 | 1439-1513 | 0.67 | 0.94 | 0 |
| 1 | 0.95 | 2 | 5 | 2744 | 2703-2868 | 0.72 | 0.99 | 0 |
| 1 | 0.95 | 4 | 5 | 5131 | 4860-5211 | 0.76 | 1.17 | 0 |
| 1 | 0.95 | 8 | 5 | 8777 | 8528-9295 | 0.90 | 1.40 | 0 |
| 1 | 0.95 | 16 | 5 | 15037 | 13899-15344 | 1.01 | 1.71 | 0 |
| 1 | 0.95 | 32 | 5 | 16460 | 15697-18906 | 1.84 | 3.93 | 0 |
| 1 | 0.95 | 64 | 5 | 16095 | 14918-17074 | 3.67 | 8.77 | 0 |
PEAK shards=1 read_ratio=0.50 throughput=17775 clients=32 p50_ms=1.71 p99_ms=3.61
PEAK shards=1 read_ratio=0.95 throughput=16460 clients=32 p50_ms=1.84 p99_ms=3.93
```

Checks:
- bench_runs PASS

## e8_scaling - PASS (kept from an earlier run)

Throughput scaling with the number of shards. Details: `e8_scaling/` (run.log, check-*.txt, raw CSV/history, logs/).

- shards {1 2 3} x clients {8 16 32 64 128} x read ratio {0.95 0.5}, 5 repeat(s) of 10s

```
| shards | read ratio | peak median ops/s | at clients | p50 ms | p99 ms | speed-up vs 1 shard(s) |
|---|---|---|---|---|---|---|
| 1 | 0.50 | 17660 | 32 | 1.69 | 3.81 | 1.00 |
| 2 | 0.50 | 30208 | 64 | 1.75 | 5.75 | 1.71 |
| 3 | 0.50 | 40366 | 64 | 1.29 | 5.13 | 2.29 |
| 1 | 0.95 | 20397 | 32 | 1.46 | 3.14 | 1.00 |
| 2 | 0.95 | 30295 | 64 | 1.71 | 5.97 | 1.49 |
| 3 | 0.95 | 41234 | 64 | 1.28 | 4.47 | 2.02 |

```

Checks:
- bench_runs PASS

## e9_bank - PASS (kept from an earlier run)

Cross-shard bank transactions (atomicity, abort rate). Details: `e9_bank/` (run.log, check-*.txt, raw CSV/history, logs/).

- 3 shards, 16 clients, 20s per run, 2 random leader kills per run

```
| label | accounts | clients | committed | aborted | timeouts | abort rate | commits/s | p50 ms | p99 ms | cross-shard |
|---|---|---|---|---|---|---|---|---|---|---|
| e9 accounts=10 | 10 | 16 | 12202 | 60689 | 0 | 83.3% | 609 | 3.59 | 14.39 | 71% |
| e9 accounts=100 | 100 | 16 | 49996 | 22879 | 0 | 31.4% | 2496 | 3.32 | 16.90 | 67% |
| e9 accounts=1000 | 1000 | 16 | 63501 | 6398 | 0 | 9.2% | 3171 | 3.37 | 22.82 | 67% |
```

Checks:
- bank-10 PASS
- checklogs-10 PASS
- leaders-10 PASS
- bank-100 PASS
- checklogs-100 PASS
- leaders-100 PASS
- bank-1000 PASS
- checklogs-1000 PASS
- leaders-1000 PASS
