# ShardKV evaluation results: Khoury Linux cluster, full run

* **Run date:** 2026-12-04.
* **Raw data:** `results/khoury-full/`. Each experiment has its own folder with `summary.md`, CSVs, checker output and server logs; `SUMMARY.md` is the combined table.
* **Plots:** `results/khoury-full/plots/`. They were drawn from the same CSVs with `scripts/analyze/*.py`. The Khoury machines have no matplotlib, so the plots were made on a laptop.

## Setup

| | |
|---|---|
| Servers | 9 `shardkv_server` processes, one per machine: linux-075 … linux-083 (3 shards × 3 replicas; shard s on 3 different machines) |
| Driver | linux-085 runs the load generator (`shardkv_bench`), fault injection (`cluster.sh`, `shardkv_ctl`) and the checker |
| Machines | Khoury Linux cluster, RHEL 8, 4 cores each, shared with other users; data on each machine's local `/tmp` |
| Build | `g++ 8.5 -std=c++11 -O2`, no external libraries |
| Raft parameters | heartbeat 50 ms, election timeout 150–300 ms, fsync on (every write is fsynced on a majority before it is acknowledged) |
| Workload | keys `key-<i>` (1000 keys), 100-byte values, closed-loop clients (one outstanding request each) |
| Command | `bash scripts/experiments/run_all.sh config/khoury.conf results/khoury-full`. A dropped ssh session interrupted the first attempt after e1 and e2, so e3–e9 were rerun with `--resume`. |

All 9 experiments **PASS**.

## Correctness experiments

| # | Experiment | Faults injected | Result |
|---|---|---|---|
| e1 | Leader failover (G1) | `kill -9` of the shard-0 leader **20 times** under load (16 clients, 50% reads), restarted each time | Failover time (client-visible gap in successful shard-0 operations): **median 235 ms, p90 291 ms, min 170 ms, max 460 ms**. 21 elections in shard 0; leader check: **never two leaders in one term**. All replica logs identical at the end. |
| e2 | Replication / majority (G1) | Kill follower A, then follower B, restart B, restart A (8 s per phase) | Shard-0 throughput by phase: all up 1,823 ops/s → A down 1,810 → **A+B down 0** (no majority, so nothing commits) → B back 1,854 → all back 1,804. While shard 0 is down the other shards also slow to 10 ops/s, because each closed-loop client keeps blocking on its shard-0 keys (500 ms op timeout). All availability checks pass; logs match. |
| e3 | Durability (G2) | 8 writers for 24 s, **7 random single-node crashes**, then **all 3 nodes of shard 0 killed at once** and restarted | **205,739 acknowledged writes, 0 lost** (`shardkv_check durability`). Logs match. |
| e4 | Network partition (G1) | Shard-0 leader cut off from its two followers for 5 s, then healed | The isolated leader's commit index **stayed at 17,786** (it stepped down to candidate via check-quorum). The majority elected node 2 in term 2; shard 0 kept serving **3,267 ops/s during the partition** (3,418 before). After healing, all logs match. |
| e5 | Linearizability (G3) | Register test, 8 clients, 30 s, **4 leader kills + 4 leader partitions** on the register's shard | **208,636 reads and 29,805 writes checked, 0 violations**: no stale read, no read going back in time, no read from the future. |
| e6 | Exactly-once (G3) | Append test, 20 s: client duplicates 20% of requests; servers **drop 30% of replies** (forcing retries) and **duplicate 20% of Raft messages**; 2 leader kills | **68,027 acknowledged appends, each present exactly once and in order.** |
| e9 | Cross-shard transactions (S1) | Bank transfers, 16 clients, 20 s per run, **2 random leader kills per run** | **Total money unchanged** in every audit and the final audit, for 10, 100 and 1000 accounts. 0 transactions timed out. |

## Performance

### e7: one shard (3 replicas), throughput and latency vs. clients

Median of 5 runs × 10 s per point. Plots: `e7_perf-throughput.png`, `e7_perf-latency.png`.

| clients | 50% reads ops/s | p50 / p99 ms | 95% reads ops/s | p50 / p99 ms |
|---|---|---|---|---|
| 1 | 1,193 | 0.76 / 1.80 | 1,462 | 0.67 / 0.94 |
| 2 | 2,110 | 0.88 / 2.62 | 2,744 | 0.72 / 0.99 |
| 4 | 3,813 | 0.90 / 2.89 | 5,131 | 0.76 / 1.17 |
| 8 | 9,029 | 0.85 / 1.43 | 8,777 | 0.90 / 1.40 |
| 16 | 15,206 | 1.01 / 1.71 | 15,037 | 1.01 / 1.71 |
| 32 | **17,775** | 1.71 / 3.61 | **16,460** | 1.84 / 3.93 |
| 64 | 17,749 | 3.48 / 7.63 | 16,095 | 3.67 / 8.77 |

* **Single-client latency:** about 0.7 ms per operation, including a majority fsync and two network hops.
* **Saturation:** throughput grows almost linearly up to 16 clients, then levels off at about 17–18k ops/s at 32 clients. After that, more clients only add queueing delay (p50 doubles from 32 to 64 clients).
* **Read-heavy vs. write-heavy:** they perform the same. Reads also go through the Raft log, which is what makes them linearizable, so a read costs as much as a write. Lease-based or read-index reads would be the next optimization.

### e8: scaling with the number of shards

Median of 5 runs × 10 s, 8–128 clients. Plot: `e8_scaling.png`.

| shards | peak ops/s, 50% reads | speed-up | peak ops/s, 95% reads | speed-up |
|---|---|---|---|---|
| 1 | 17,660 (32 clients) | 1.00× | 20,397 (32 clients) | 1.00× |
| 2 | 30,208 (64 clients) | 1.71× | 30,295 (64 clients) | 1.49× |
| 3 | 40,366 (64 clients) | **2.29×** | 41,234 (64 clients) | **2.02×** |

Each shard is an independent Raft group on its own machines, so peak throughput grows nearly linearly with the number of shards (G4).

Scaling is somewhat below the ideal 3× for two reasons:
* A single driver machine (4 cores) runs all the clients.
* Closed-loop clients pick keys uniformly at random, so each client waits on whichever shard is slowest at the moment.

### e9: cross-shard transactions (2PC), effect of contention

Plot: `e9_bank.png`.

| accounts | committed | aborted | abort rate | commits/s | p50 / p99 ms | cross-shard |
|---|---|---|---|---|---|---|
| 10 | 12,202 | 60,689 | 83.3% | 609 | 3.59 / 14.39 | 71% |
| 100 | 49,996 | 22,879 | 31.4% | 2,496 | 3.32 / 16.90 | 67% |
| 1000 | 63,501 | 6,398 | **9.2%** | 3,171 | 3.37 / 22.82 | 67% |

* **Cost of a transaction:** a committed transfer takes about 3.4 ms, about 5× a single-key operation. It needs three Raft commits in sequence: prepare in every shard involved, the decision in the coordinator shard, and decide in every shard involved.
* **Why aborts are high with few accounts:** participants never wait for a lock (no-wait locking). They vote NO immediately, which rules out deadlock but means contended keys abort often. With 10 accounts and 16 clients, most transfers conflict.
* **What an abort costs:** it goes through the same three Raft rounds as a commit (prepare, decision, decide) but changes no data and never blocks other transactions. The client simply tries a new transaction.

## Observations and limitations seen in the data

* **Throughput depends on which machine is the leader.** In e1 the shard-0 throughput alternates between about 6,000 and about 4,000 ops/s depending on which machine holds leadership. The Khoury machines are shared with other users, so per-machine speed and fsync latency vary. The first e2 run showed the same effect, with 969–1,799 ops/s across the phases where 2 or more nodes were up.
* **e2 was rerun once (after the full run).** The first run reported 50 ops/s in the no-majority phase. All of those operations fell in its last 350 ms, after follower B had already been restarted, because the script stamped the next phase only when the restart command returned. The script now stamps a "back" phase *before* its start command, and the rerun shows 0 ops/s without a majority. The combined `SUMMARY.md` was regenerated with `run_all.sh --resume`, which is why every row says "kept from an earlier run". Per-experiment durations are in `run_all-resume.log`.
* **Audits under heavy contention:** audits read every account in one 2PC transaction. Under load they rarely find all accounts unlocked, so only 1 mid-run audit committed per run. Conservation is still checked by those audits and by the final audit (the total was exactly accounts × 100 in all runs). A read-only snapshot protocol, such as MVCC, would make audits cheaper.
* **Failover times:** 19 of 20 failovers took 170–300 ms. That matches detection (no heartbeat for one election timeout, 150–300 ms) plus one RequestVote round and the client's retry. The one outlier (460 ms, the first kill) is consistent with a split vote that needed one more election timeout.

## Earlier runs (for reference)

* **`results/khoury-quick/`** (kept locally, not in the repository): quick mode on the same cluster. 8 of 9 passed; e9 failed to start because the original default port, 51900, lies inside the Linux ephemeral port range and was briefly in use on one machine. The default base port was moved below 32768, and e9 then passed (`results/khoury-quick-e9` on the cluster).
* **`results/wsl-quick/`** (kept locally, not in the repository): quick mode on a single WSL laptop, with all 9 servers sharing one disk. Everything passed, but throughput is limited by about 6.5 ms per fsync, so the shard count does not scale there.
