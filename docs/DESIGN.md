# ShardKV design notes

These notes describe the design and implementation of ShardKV: its modules, protocols, assumptions and limitations.

## 1. Architecture

```
clients (shardkv_bench / shardkv_ctl / Clerk library)
   |  route by hash(key) mod S, send to that shard's leader (retry/redirect on failure)
   v
+-------------------- shard 0 --------------------+   shard 1 ...   shard S-1 ...
|  node 0 (leader)   node 1 (follower)   node 2   |
|    each node = one shardkv_server process      |
+------------------------------------------------+
```

* Fixed config file: `node <id> <shard> <host> <port>` lines, plus `param` lines.
* S shards. Each shard is an independent 3-replica Raft group.
* The client library computes `shard = FNV-1a(key) mod S` and sends the request to that shard's leader.

## 2. Modules (`src/`)

| File | Module | Responsibility |
|---|---|---|
| `common.*` | util | time, logging, FNV hash, thread-local RNG, binary `Encoder`/`Decoder` |
| `config.*` | config | parses the cluster config; `shard_of(key)` |
| `net.*` | net | length-prefixed TCP request/response RPC; one thread per server connection; client connection pool |
| `protocol.*` | protocol | message types, status codes, txn ops, fault/status encodings, Raft command types |
| `fault.*` | fault | runtime fault injection (partition, drop/delay/duplicate Raft messages, drop client replies) |
| `storage.*` | storage | durable Raft state: `meta` (term, vote; atomic replace + fsync) and an append-only `log` with per-record checksums; torn-tail recovery |
| `raft.*` | raft | election, replication, commit, persistence, applier |
| `kv.*` | kv | the deterministic replicated state machine: KV map, client sessions (dedup), 2PC participant locks/records, coordinator decisions |
| `server.*` | server | request handlers, propose-and-wait, 2PC coordinator, resolver of orphaned txns, admin RPCs |
| `client.*` | client | `ShardCaller` (leader discovery + retries), `Clerk` (Get/Put/Append/Delete/Txn) |
| `tools/ctl.cpp` | tools | admin CLI: status, leader, fault/partition/heal, checklogs, KV ops, transfer |
| `tools/bench.cpp` | tools | load generator and history recorder (perf, register, append, durability, bank) |
| `tools/check.cpp` | tools | offline checker for the recorded histories and leader uniqueness |

## 3. Raft details

* **Timers:** heartbeat every 50 ms. Election timeout is random in [150, 300] ms. Both are config params.
* **Votes:** a node votes only for a candidate whose log is at least as up to date as its own (last term, then last index). Term and vote are fsynced before the node replies.
* **Every new leader** appends a no-op entry. Entries from earlier terms get committed only indirectly, through it (Raft paper §5.4.2).
* **Replication:**
  * One replicator thread per peer, with at most one AppendEntries in flight.
  * A batch holds up to 1000 entries or about 4 MB.
  * Fast backtracking: the follower returns `conflict_term` and `conflict_index`, so the leader skips a whole conflicting term at once.
* **Durability, follower side:** a follower writes and fsyncs new entries before it replies success.
* **Durability, leader side:** the leader writes entries to its log file immediately. A *persister* thread fsyncs them in the background (group commit: one fsync covers every entry appended so far). The leader counts its own copy toward the majority only after that fsync. A commit therefore always means a majority holds the entry durably.
* **Commit rule:** commit index N is the highest index stored durably on a majority, and log[N].term must equal currentTerm.
* **Applier thread:** hands committed entries to the KV state machine in order. It also keeps a rolling hash of every applied entry; `shardkv_ctl checklogs` compares these hashes across replicas.
* **Check quorum:** a leader that has not heard from a majority for 2 × election_max steps down. Clients therefore stop waiting on a leader cut off by a partition.
* **Restart:** the node reloads its term, vote and log, then rebuilds the KV state by re-applying committed entries. There are no snapshots, by design (out of scope).

## 4. Client operations and linearizability

* **Every operation goes through the log, reads included.** The handler calls `propose(cmd)` and waits until that log index is applied. If the entry applied at that index has a different term, another leader's entry won, and the reply is `WRONG_LEADER`. This means a deposed or partitioned leader can never return a stale read.
* **Exactly-once:**
  * Each Clerk has a random 64-bit id and increments a sequence number for each request. Retries reuse the same number.
  * The state machine stores `(last seq, last reply)` per client, and a repeated seq returns the saved reply.
  * Clients have one outstanding request at a time, so the last seq per client is enough.
* **Client retry logic (`ShardCaller`):**
  * It follows leader hints and tries the next replica on timeouts or connection errors.
  * It backs off 10–50 ms after each full round of failures.
  * The deadline is per operation (30 s by default).

## 5. Cross-shard transactions (2PC over Raft groups)

* **Supported ops:** `TXN_GET` (read), `TXN_PUT` (write), and `TXN_ADD` (add a delta to an integer; the participant votes NO if the result would be below 0).
* **What a `TXN_GET` sees:** the value from before the transaction, read at prepare time while the key is locked. It does not see an earlier `TXN_PUT`/`TXN_ADD` of the same key in the same transaction. `TXN_ADD` checks do account for earlier ops in the transaction.
* **Bank transfer:** `[ADD a -x, ADD b +x]`.

### Flow

The txid is `client_id:seq`.

1. The client sends the transaction to the leader of the lowest-numbered shard involved, which acts as the **coordinator**.
2. **Prepare.** The coordinator sends PREPARE to the leader of every involved shard, in parallel and including its own. Each participant logs `CMD_PREPARE` through its own Raft group. When applied, it does one of two things:
   * Votes **NO**: if any key is locked by another transaction, or a check fails. It takes no locks, so there is no waiting and no deadlock.
   * Votes **YES**: locks the keys, stores the ops, and returns the read values.
3. **Decide.** The coordinator logs `CMD_DECISION(commit iff all YES)` through its own Raft group. **The first decision logged for a txid wins.** The coordinator reads the real outcome back from the apply result.
4. The coordinator sends DECIDE to every participant. Each one logs `CMD_DECIDE`, applies or discards the ops, and unlocks the keys. The coordinator then replies to the client.

### Failure handling

* **Coordinator crashes before deciding:**
  * The participants' prepared records are replicated.
  * After 3 s, a participant leader's *resolver* sends `MSG_QUERY` to the coordinator shard.
  * The coordinator shard logs `DECISION(abort)` there. That entry is ignored if a decision already exists, so the query returns the true outcome or guarantees an abort.
  * The participant then logs DECIDE.
* **Client retries with the same txid:** the coordinator re-runs prepare. Prepare is idempotent per txid, and first-decision-wins returns the original outcome.
* **Late PREPARE after DECIDE:** the participant remembers decided txids, so a late prepare never locks anything.
* **Single-key operation on a locked key:** it returns `LOCKED`, and the client retries. A client that saw "committed" therefore never reads the old value afterwards.

## 6. Fault injection (no root needed)

* **Set at runtime** with `shardkv_ctl fault|partition|heal`.
* **Partition:** the receiver drops Raft messages from blocked peers, and the sender never sends to them.
* **Drop, delay, duplicate:** applied to outgoing Raft messages.
* **drop-reply:** the server executes the client request but closes the connection instead of replying, which forces a retry.
* **Client-side duplication:** `--dup` sends each request twice.
* **Scope:** faults apply to Raft traffic and to client replies. 2PC messages between shards are not partitioned.

## 7. Assumptions

* **Crash-recovery failures:** a process can be killed (kill -9) and restarted with its local disk intact. There are no Byzantine nodes.
* **Majorities:** a shard is available while 2 of its 3 replicas are up and connected.
* **Network:** it can drop, delay, duplicate or reorder messages, and it can partition. Clocks are not synchronized. Raft uses only local timers.
* **Configuration:** fixed membership and a fixed number of shards. There is no resharding and no log compaction.
* **Clients:** each client has one outstanding request at a time.

## 8. Limitations and known trade-offs

* **No snapshots:** the log grows without bound. Restart time is proportional to log length.
* **Reads cost a full log round:** every read goes through the log, including an fsync. Lease-based or read-index reads would be faster.
* **No pre-vote:** a node rejoining after a partition with a higher term forces a new election.
* **Coordinator availability:** 2PC blocks keys only while the coordinator shard is unavailable, since the decision is itself replicated through Raft. This is the classic 2PC blocking problem, mitigated by replicating the coordinator.
* **Abort-on-conflict:** participants never wait for locks, so high contention (few accounts) leads to many aborts. This is measured in experiment e9.
* **Unbounded transaction metadata:** participant records (`txns_`) and coordinator decisions (`decisions_`) are never garbage-collected. Like the log, they grow with the number of transactions.
* **Audits lock every account:** an audit is an ordinary 2PC transaction that reads every account, so under load it rarely finds all accounts unlocked. Multi-version reads (snapshot isolation) would let read-only transactions run without locks.
* **2PC overhead:** the coordinator sends PREPARE/DECIDE to its own shard over a TCP RPC, like any other participant, and uses one thread per involved shard per phase. Short-circuiting the local shard and reusing threads would cut latency under contention.

## 9. Possible improvements (future work)

These are ordered by expected impact on the measured results (see [RESULTS.md](RESULTS.md)).

1. **Read-index or leader leases for `Get`:** reads would skip the log and the fsync. Today 95%-read and 50%-read workloads hit the same ~17–18k ops/s ceiling, because reads cost as much as writes.
2. **Log compaction (snapshots) and GC of transaction records:** bounds memory, disk and restart time.
3. **Snapshot reads (MVCC) for read-only transactions:** audits would no longer conflict with transfers.
4. **Pipelined AppendEntries** (several batches in flight per follower): would raise single-shard throughput.
5. **Several load-generator machines:** a single 4-core driver runs every client, which partly explains the 2.29× (rather than 3×) speed-up with 3 shards.
