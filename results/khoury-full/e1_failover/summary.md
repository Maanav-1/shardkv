- 20 leader kills of shard 0 under load (16 clients, 50% reads)
- failover time (ms): median 235, p90 291, max 460 (n=20)
- leader uniqueness: PASS: leaders: 23 leader events in 9 file(s), 23 (shard, term) pairs; elections per shard: shard 0: 21, shard 1: 1, shard 2: 1

Checks:
- leaders PASS
- checklogs PASS
