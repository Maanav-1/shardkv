- append workload, 8 clients, 20s, client dup 0.2, server faults: --drop-reply 0.3 --dup 0.2, 2 leader kills
- 68027 acknowledged appends, 0 unknown-outcome appends
- append check: PASS: append /home/maanavchellani/shardkv/results/khoury-full/e6_duplicates/history.txt: 68027 appends (68027 ok), 5 final values checked

Checks:
- append PASS
- checklogs PASS
- leaders PASS
