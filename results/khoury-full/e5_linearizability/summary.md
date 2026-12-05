- register workload, 8 clients, 30s: 29805 ok writes, 208636 ok reads, 0 timed-out ops
- faults injected on shard 1 (the register key's shard): 4 leader kills, 4 leader partitions
- register check: PASS: register /home/maanavchellani/shardkv/results/khoury-full/e5_linearizability/history.txt: 208636 ok reads, 29805 writes (29805 ok) checked

Checks:
- register PASS
- checklogs PASS
- leaders PASS
