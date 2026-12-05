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
