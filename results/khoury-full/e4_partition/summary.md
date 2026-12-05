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
