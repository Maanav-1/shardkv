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
