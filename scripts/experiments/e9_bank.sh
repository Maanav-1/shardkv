#!/usr/bin/env bash
# E9 - cross-shard transactions (bank transfers) under contention and crashes.
#
#   e9_bank.sh CONFIG OUTDIR [--quick] [--accounts "10 100 1000"] [--clients C] [--duration S]
#
# 3 shards (CONFIG itself if it has 3 shards, otherwise a generated 3-shard
# config on its hosts). For each number of accounts: fresh cluster, bank
# workload (16 clients, 20 s; --quick 10 s) during which the leader of a random
# shard is kill -9'ed twice (and restarted 2 s later). shardkv_check bank checks
# that every audit and the final total equal accounts * initial balance (money is
# neither created nor destroyed => transactions are atomic and isolated).
# Output: bank.csv (summary rows), history-<accounts>.txt, bank.txt [bank.png] logs-*/
set -euo pipefail
source "$(dirname "$0")/common.sh"
exp_init e9_bank "$@"

ACCOUNTS_LIST="10 100 1000"
CLIENTS=16
DURATION=20
[ "$QUICK" = 1 ] && DURATION=10
set -- "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --accounts) ACCOUNTS_LIST="$2"; shift 2 ;;
    --clients) CLIENTS="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
require_bins shardkv_server shardkv_ctl shardkv_bench shardkv_check
[ "$(num_shards)" = 3 ] || use_config "$(gen_derived_config 3)"
NS=$(num_shards)

rm -f "$OUT/bank.csv"
echo "time_ms,accounts,event,node" > "$OUT/events.csv"
for A in $ACCOUNTS_LIST; do
  fresh_cluster
  start_bench "bench-$A" --workload bank --accounts "$A" --clients "$CLIENTS" --duration "$DURATION" \
    --history "$OUT/history-$A.txt" --summary "$OUT/bank.csv" --label "e9 accounts=$A"
  wait_preload "$A" || true
  T0=$(now_ms)
  for i in 1 2; do
    sleep_until $((T0 + DURATION * 1000 * i / 3))
    S=$((RANDOM % NS))
    if L=$(leader_of "$S"); then
      echo "$(now_ms),$A,kill,$L" >> "$OUT/events.csv"
      log "accounts=$A: killing shard $S leader node $L"
      cluster kill "$L" >/dev/null
      sleep 2
      cluster start "$L" >/dev/null || log "WARNING: restart of node $L failed"
      echo "$(now_ms),$A,restart,$L" >> "$OUT/events.csv"
    fi
  done
  wait_bench "bench-$A" || log "WARNING: bench exited with an error"
  check "bank-$A" "$BIN/shardkv_check" bank "$OUT/history-$A.txt"
  check "checklogs-$A" ctl checklogs --wait-s 30
  collect_logs "$OUT/logs-$A"
  check "leaders-$A" "$BIN/shardkv_check" leaders "$OUT/logs-$A"/*.log
done
"$PY" "$ANALYZE/bank.py" "$OUT/bank.csv" --plot "$OUT/bank.png" > "$OUT/bank.txt" 2>&1 || true
cat "$OUT/bank.txt" >> "$OUT/run.log"
summary "- $NS shards, $CLIENTS clients, ${DURATION}s per run, 2 random leader kills per run"
summary ""
summary '```'
grep '^|' "$OUT/bank.txt" >> "$OUT/summary.md" || true
summary '```'
exp_finish
