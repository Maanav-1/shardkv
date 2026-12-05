# ShardKV: a sharded, Raft-replicated key-value store with cross-shard transactions

CS 6650 (Building Scalable Distributed Systems) final project, Team 9, Maanav Chellani.

ShardKV is a key-value store, like a small Redis, that keeps working when machines crash.

* **Sharding:** keys are split into **S shards** by `hash(key) mod S`.
* **Replication:** each shard is replicated on **3 servers** kept consistent by the **Raft** consensus protocol, implemented from scratch.
* **Operations:** clients can `Get`, `Put`, `Append` and `Delete`. They can also run **atomic cross-shard transactions**, using two-phase commit (2PC) on top of the Raft groups (for example, a bank transfer between accounts on different shards).
* **Language and dependencies:** C++11, using only the STL, POSIX sockets and `std::thread`. There are no external libraries.
* **Evaluation tooling:** a load generator, a fault injector, an offline correctness checker, and scripts that deploy the system and rerun every experiment on the Khoury Linux cluster.

| Goal from the plan | Status | Where |
|---|---|---|
| G1 Raft: election, replication, survives 1 of 3 down | done | `src/raft.*`, experiments e1, e2, e4 |
| G2 Durability: fsync before ack, restart from disk | done | `src/storage.*`, experiment e3 |
| G3 Linearizable reads + exactly-once retries | done | `src/kv.*`, `src/server.*`, experiments e5, e6 |
| G4 Sharding: several Raft groups, throughput scales | done | `src/client.*`, experiment e8 |
| G5 Load generator, fault injector, cluster scripts | done | `src/tools/bench.cpp`, `src/fault.*`, `scripts/` |
| S1 (stretch) Cross-shard 2PC transactions | done | `src/server.cpp` (coordinator), `src/kv.cpp` (participant), experiment e9 |
| S2 (stretch) Automatic history checker | done | `src/tools/check.cpp`, used by e1, e3, e5, e6, e9 |

Design details are in [docs/DESIGN.md](docs/DESIGN.md). The tool and file formats are in [docs/TOOLS_SPEC.md](docs/TOOLS_SPEC.md). **The evaluation results from the Khoury cluster (all 9 experiments pass) are in [docs/RESULTS.md](docs/RESULTS.md)**, with raw data and plots in `results/khoury-full/`.

---

## For graders: verify everything in about 10 minutes

Copy and paste these commands in order. They build the code on the Khoury cluster, deploy 9 servers on 9 different machines, and run all 9 experiments with their automatic correctness checks.

```bash
# 1. Copy the zip to Khoury, unzip it, and log in to a cluster machine.
#    That machine becomes the "driver" that runs the load generator and the checks.
scp shardkv.zip <user>@login.khoury.northeastern.edu:~/     # from your own computer
ssh <user>@login.khoury.northeastern.edu
unzip -o shardkv.zip          # creates ~/shardkv
ssh linux-085

# 2. Build the code (about 10 s, no warnings).
cd ~/shardkv
make -j4

# 3. One-time setup: passwordless ssh between cluster machines.
#    The home directory is shared, so one key works on every machine. Skip if you already have one.
ls ~/.ssh/id_ed25519.pub || ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
grep -qFf ~/.ssh/id_ed25519.pub ~/.ssh/authorized_keys 2>/dev/null || cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys

# 4. Check the cluster hosts and write the cluster config.
#    9 reachable machines from linux-075 ... linux-085 become servers, excluding this one.
bash scripts/khoury_setup.sh --no-build -o config/khoury.conf

# 5. Run all 9 experiments (quick mode, about 6 minutes), then read the PASS/FAIL table.
bash scripts/experiments/run_all.sh config/khoury.conf results/grader --quick
cat results/grader/SUMMARY.md
```

**Expected result:** every row of `SUMMARY.md` says **PASS**. Each experiment's raw data, checker output and server logs are in `results/grader/<experiment>/`. For comparison, the full results are in `results/khoury-full/SUMMARY.md` and [docs/RESULTS.md](docs/RESULTS.md).

**How long it takes** (measured on Khoury, quick mode): about 6 minutes in total.
* e1 failover 45 s, e2 replication 38 s, e3 durability 29 s
* e4 partition 25 s, e5 linearizability 25 s, e6 duplicates 21 s
* e7 performance 53 s, e8 scaling 85 s, e9 bank 54 s

**No time for the ssh setup?** Skip steps 3–4 and run everything on the one machine you are logged in to. All 9 servers then run locally on 127.0.0.1, so no ssh is needed. It runs the same experiments and checks in about 4.5 minutes:
```bash
bash scripts/experiments/run_all.sh config/local.conf results/local --quick
cat results/local/SUMMARY.md
```
This checks correctness only. The distributed numbers (failover times, scaling) come from the multi-machine run in step 5; those results are in `results/khoury-full/`. If step 4 cannot reach the other machines, it stops at once and prints these same two options.

**Optional runs:**
* **Full evaluation** (20 leader kills, 5 repeats per performance point, about 45 minutes): drop `--quick`.
* **A single experiment:** `bash scripts/experiments/e4_partition.sh config/khoury.conf results/e4`.

**Trying the system by hand** (all commands are in §6):
```bash
bash scripts/cluster.sh config/khoury.conf start
./bin/shardkv_ctl --config config/khoury.conf status              # who leads each shard
./bin/shardkv_ctl --config config/khoury.conf put alice 100
./bin/shardkv_ctl --config config/khoury.conf put bob 100
./bin/shardkv_ctl --config config/khoury.conf transfer alice bob 30   # cross-shard transaction
bash scripts/cluster.sh config/khoury.conf kill "$(./bin/shardkv_ctl --config config/khoury.conf leader --shard 0)"
./bin/shardkv_ctl --config config/khoury.conf get bob            # 130: shard 0 still works with 2 of 3 replicas
bash scripts/cluster.sh config/khoury.conf stop
bash scripts/cluster.sh config/khoury.conf wipe                  # clean up /tmp on all machines
```

**If something goes wrong:**
* **ssh errors:** redo step 3.
* **Port already in use:** add `--base-port 15000` to step 4 (the default port is derived from your uid).
* **A dropped ssh session stopped the run:** add `--resume` to step 5. Experiments that already passed are kept.

---

## 1. Code layout

```
Makefile                  builds everything into bin/
config/local.conf         3 shards x 3 replicas on 127.0.0.1 (single-machine testing)
src/                      the system (see docs/DESIGN.md for each module)
  common  config  net  protocol  fault  storage  raft  kv  server  client
  server_main.cpp         -> bin/shardkv_server   (one replica)
  tools/ctl.cpp           -> bin/shardkv_ctl      (admin / client CLI, fault injection)
  tools/bench.cpp         -> bin/shardkv_bench    (load generator + history recorder)
  tools/check.cpp         -> bin/shardkv_check    (offline correctness checker)
scripts/
  khoury_setup.sh         build + check ssh to Khoury hosts + write the cluster config (-o)
  gen_config.sh           generate a cluster config from a host list
  cluster.sh              start/stop/kill/restart/status/wipe/logs (local or over ssh)
  experiments/            e1..e9 experiment scripts + run_all.sh
  analyze/                python3 analysis (stdlib only; plots only if matplotlib exists)
docs/
  DESIGN.md               design, assumptions, limitations
  RESULTS.md              evaluation results on the Khoury cluster (numbers + discussion)
  TOOLS_SPEC.md           CLI flags, history/CSV formats, checker rules
results/khoury-full/      full cluster run: SUMMARY.md, per-experiment data and checks, plots/
```

## 2. Build from scratch

**Requirements:**
* `g++` ≥ 5 with C++11, GNU `make` and `bash`. Nothing else needs to be installed.
* For the analysis scripts: `python3` (3.6 or newer, standard library only). `matplotlib` is optional and only used for plots.

All of these are already on the Khoury Linux machines. The build was verified there with GCC 8.5.0 and Python 3.6.8 on RHEL 8.

**From scratch on the Khoury Linux cluster:**
```bash
scp shardkv.zip <user>@login.khoury.northeastern.edu:~/     # from your own computer
ssh <user>@login.khoury.northeastern.edu
unzip -o shardkv.zip                            # creates ~/shardkv
ssh linux-085                                   # any cluster machine (home dir is shared)
cd ~/shardkv
g++ --version                                   # g++ (GCC) 8.5.0 on Khoury
make -j4                                        # compiles src/ into build/, links bin/
ls bin/                                         # shardkv_bench  shardkv_check  shardkv_ctl  shardkv_server
```
A clean build prints no warnings (`-Wall -Wextra`) and takes under a minute.

* `make clean` removes `build/` and `bin/`.
* The home directory is NFS-shared, so building once makes the binaries available on every cluster machine.

## 3. Quick start on one machine (a laptop, WSL, or a single Khoury host)

```bash
make
bash scripts/cluster.sh config/local.conf start     # 9 servers on 127.0.0.1:7100-7108
bash scripts/cluster.sh config/local.conf status    # role/term/commit index of every node (leaders appear within ~1 s)

./bin/shardkv_ctl --config config/local.conf put alice 100
./bin/shardkv_ctl --config config/local.conf put bob 100
./bin/shardkv_ctl --config config/local.conf get alice
./bin/shardkv_ctl --config config/local.conf append alice XYZ
./bin/shardkv_ctl --config config/local.conf put carol 100
./bin/shardkv_ctl --config config/local.conf put dave 100
./bin/shardkv_ctl --config config/local.conf transfer carol dave 30    # COMMITTED (shards 1 -> 0): cross-shard 2PC
./bin/shardkv_ctl --config config/local.conf transfer carol dave 500   # ABORTED (not enough money)

# crash the leader of shard 0 and watch a new one take over
L=$(./bin/shardkv_ctl --config config/local.conf leader --shard 0)
bash scripts/cluster.sh config/local.conf kill $L
./bin/shardkv_ctl --config config/local.conf get dave         # 130: shard 0 still works (2 of 3 up)
bash scripts/cluster.sh config/local.conf restart $L
./bin/shardkv_ctl --config config/local.conf checklogs        # all replicas applied identical logs

# a short load test
./bin/shardkv_bench --config config/local.conf --workload perf --clients 16 --duration 5

bash scripts/cluster.sh config/local.conf stop
bash scripts/cluster.sh config/local.conf wipe                # delete data + logs
```

To run all experiments quickly on one machine, use `bash scripts/experiments/run_all.sh config/local.conf results/local --quick`. It takes about 5 minutes.

## 4. Running on the Khoury Linux cluster (distributed): line by line

The servers run on **9 different Khoury machines** (3 shards × 3 replicas), each storing its data on its own local disk (`/tmp`). The load generator, fault injection and checker run on a **10th machine**, the "driver". Your home directory is shared over NFS by every Khoury machine, so the code only needs to be built once.

**Step 1. Copy the code to Khoury and log in to the driver machine.**

From your own computer:
```bash
scp shardkv.zip <user>@login.khoury.northeastern.edu:~/
ssh <user>@login.khoury.northeastern.edu
unzip -o shardkv.zip            # creates ~/shardkv
ssh linux-085                   # the driver (bench + checks run here); any cluster machine works
cd ~/shardkv
```

**Step 2. Enable passwordless ssh between cluster machines.** Do this once. The home directory is shared, so a single key works on every machine.
```bash
ls ~/.ssh/id_ed25519.pub || ssh-keygen -t ed25519 -N "" -f ~/.ssh/id_ed25519
grep -qFf ~/.ssh/id_ed25519.pub ~/.ssh/authorized_keys 2>/dev/null || cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
```
Alternative, with no key stored on Khoury: if your laptop's key already logs you in, forward it instead. Run `ssh-add` on the laptop, then use `ssh -A <user>@login.khoury.northeastern.edu` and `ssh -A linux-085`. The run must then stay attached to that ssh session (do not use `nohup` and log out).

**Step 3. Build, check the hosts and write the cluster config.**
```bash
bash scripts/khoury_setup.sh -o config/khoury.conf
cat config/khoury.conf
```
This one command:
1. compiles with `make`;
2. tries ssh to `linux-075` … `linux-085` (the machines that exist as of Dec 2026);
3. writes a 3 shards × 3 replicas config that puts the servers on 9 reachable machines other than the driver.

Notes:
* **Other machines:** pass `--hosts "<host1> <host2> ..."` to choose them yourself.
* **Fewer than 9 reachable machines:** nodes share hosts round-robin. The 3 replicas of each shard still go on 3 different hosts whenever at least 3 are reachable.
* **Default base port:** `10000 + (uid % 200) * 100`. Each user gets 100 ports, and the range stays below the Linux ephemeral port range (32768–60999), so an outgoing connection can never take a server's port.
* **Port busy:** pass `--base-port P`.
* **Without `-o`,** the script prints the equivalent `scripts/gen_config.sh` command instead of running it.

**Step 4. Start the cluster and try it.**
```bash
bash scripts/cluster.sh config/khoury.conf start
bash scripts/cluster.sh config/khoury.conf status
./bin/shardkv_ctl --config config/khoury.conf put hello world
./bin/shardkv_ctl --config config/khoury.conf get hello
bash scripts/cluster.sh config/khoury.conf stop
```

**Step 5. Run the whole evaluation.** Each experiment starts from a clean cluster.
```bash
bash scripts/experiments/run_all.sh config/khoury.conf results/khoury           # full run, ~45 min
bash scripts/experiments/run_all.sh config/khoury.conf results/khoury-quick --quick   # ~6 min smoke run
cat results/khoury/SUMMARY.md
```
* The full run uses the settings from the project plan: 20 leader kills, 5 repeats per performance point (median reported), and so on.
* To run in the background and log out safely: `nohup bash scripts/experiments/run_all.sh config/khoury.conf results/khoury > runall.log 2>&1 &`.

**Step 6. Run a single experiment.** Each takes `CONFIG OUTDIR [--quick]`, plus the options in its header comment:
```bash
bash scripts/experiments/e1_failover.sh        config/khoury.conf results/e1
bash scripts/experiments/e2_replication.sh     config/khoury.conf results/e2
bash scripts/experiments/e3_durability.sh      config/khoury.conf results/e3
bash scripts/experiments/e4_partition.sh       config/khoury.conf results/e4
bash scripts/experiments/e5_linearizability.sh config/khoury.conf results/e5
bash scripts/experiments/e6_duplicates.sh      config/khoury.conf results/e6
bash scripts/experiments/e7_performance.sh     config/khoury.conf results/e7
bash scripts/experiments/e8_scaling.sh         config/khoury.conf results/e8
bash scripts/experiments/e9_bank.sh            config/khoury.conf results/e9
bash scripts/experiments/run_all.sh config/khoury.conf results/some --only "e1 e4"
bash scripts/experiments/run_all.sh config/khoury.conf results/khoury --resume   # rerun only what did not PASS (e.g. after a dropped ssh session)
```

**Step 7. Clean up.** Do this so no processes or files are left on shared machines.
```bash
bash scripts/cluster.sh config/khoury.conf stop
bash scripts/cluster.sh config/khoury.conf wipe
```
Experiments e7 and e8 also create configs in `config/generated/`. Wipe them the same way if a run was interrupted.

## 5. The experiments

Every experiment writes into its own directory:
* raw data: CSV files and histories
* `logs/`: every server's log, collected over ssh
* `check-*.txt`: checker output
* `summary.md`
* `status`: PASS or FAIL

`run_all.sh` combines all of these into `SUMMARY.md`.

| # | Plan item | What it does | Pass criterion / result |
|---|---|---|---|
| e1 | Leader election (G1) | Write-heavy load. The leader of shard 0 is killed with `kill -9` and restarted 20 times. | Failover time per kill (median/p90/max) from a 10 ms availability timeline; `shardkv_check leaders`: never two leaders in one term |
| e2 | Replication (G1) | Kill follower A, then follower B, restart B, then restart A. | Shard 0 keeps committing with 1 node down, stops with 2 down, resumes after the restart; logs match afterwards |
| e3 | Durability (G2) | Records every acknowledged write. Random nodes crash and restart, then all 3 nodes of shard 0 are killed at once. | `shardkv_check durability`: no acknowledged write is lost |
| e4 | Network split (G1) | The shard-0 leader is cut off from its followers by the fault module, then reconnected. | The isolated leader's commit index does not move; the majority elects a new leader (higher term) and keeps serving; all logs match after healing |
| e5 | Correct reads (G3) | One client writes 1, 2, 3, … to a key while others read it, during leader crashes and partitions. | `shardkv_check register`: no stale read, no read going back in time, no read from the future |
| e6 | No duplicates (G3) | Clients append unique tokens. Client requests are duplicated, the servers drop 30% of replies (forcing retries) and duplicate Raft messages, and leaders are killed. | `shardkv_check append`: every acknowledged token appears exactly once, in order |
| e7 | Performance | 1 shard; 1–64 clients; 95% and 50% reads; 5 repeats. | Throughput (ops/s), median and p99 latency |
| e8 | Scaling (G4) | 1, 2 and 3 shards; 8–128 clients. | Peak throughput per shard count |
| e9 | Transactions (S1) | Bank workload: random transfers between 10, 100 or 1000 accounts (about 70% cross-shard), with leader crashes during the run. | `shardkv_check bank`: total money never changes (periodic audits and a final one); abort rate and throughput per account count |

## 6. Tools reference

```bash
# cluster management (local or over ssh, decided by the host in the config)
bash scripts/cluster.sh CONFIG start [ID...] | stop | kill ID... | restart ID... | status | wipe | logs DIR

# admin / client CLI
./bin/shardkv_ctl --config CONFIG status
./bin/shardkv_ctl --config CONFIG leader --shard 0
./bin/shardkv_ctl --config CONFIG get K | put K V | append K V | del K
./bin/shardkv_ctl --config CONFIG transfer FROM TO AMOUNT
./bin/shardkv_ctl --config CONFIG partition --node 4          # cut node 4 off from its shard peers
./bin/shardkv_ctl --config CONFIG fault --node 4 --drop 0.1 --delay 20 --dup 0.1 --drop-reply 0.2
./bin/shardkv_ctl --config CONFIG heal                         # clear all injected faults
./bin/shardkv_ctl --config CONFIG checklogs                    # do all replicas have identical logs?

# load generator (workloads: perf register append durability-write durability-read bank)
./bin/shardkv_bench --config CONFIG --workload perf --clients 32 --duration 10 --read-ratio 0.5 \
    --summary out.csv --timeline timeline.csv
./bin/shardkv_bench --help

# checker
./bin/shardkv_check register|append|durability|bank HISTORY_FILE
./bin/shardkv_check leaders LOGFILE...
```

The server takes these parameters, set as `param` lines in the config:
* `heartbeat_ms` (50)
* `election_min_ms` / `election_max_ms` (150/300)
* `data_root` (`/tmp/shardkv-$USER`)
* `fsync` (1)
* `submit_timeout_ms` (1000)

## 7. Troubleshooting

* **`cluster.sh start` times out:** the node's log tail is printed. Usual causes are a port already in use (pick another `--base-port`) or ssh not working (rerun `scripts/khoury_setup.sh`).
* **`Permission denied (publickey)`:** redo the ssh key setup (grader step 3, or step 2 in §4).
* **Leftover processes after an interrupted run:** run `bash scripts/cluster.sh CONFIG stop`. It only kills servers started with that config.
* **Old data:** `bash scripts/cluster.sh CONFIG wipe` deletes `<data_root>/node*` and the logs on every host.
* **No plots:** matplotlib is not installed. The `.txt`/`.csv` results are still produced. Plots can be made on any machine with matplotlib: `python3 scripts/analyze/<script>.py ...`.
