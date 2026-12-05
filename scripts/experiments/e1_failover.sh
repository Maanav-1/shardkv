#!/usr/bin/env bash
# E1 - leader failover time.
#
#   e1_failover.sh CONFIG OUTDIR [--quick] [--kills N] [--interval S] [--clients C]
#
# Runs a write-heavy perf load (16 clients, 50% reads, 10 ms timeline buckets)
# and kill -9's the leader of shard 0 N times (default 20, --quick 5): find the
# leader, record the kill time, kill it, wait 2 s, restart it, wait for the
# rest of the interval (default 6 s). Afterwards:
#   - shardkv_check leaders on all server logs (never two leaders in one term)
#   - failover time per kill = availability gap of shard 0 in the timeline
#     (last successful bucket before the kill -> first successful bucket after)
# Output: timeline.csv kills.csv failover.csv failover.txt [failover.png] logs/
set -euo pipefail
source "$(dirname "$0")/common.sh"
exp_init e1_failover "$@"

KILLS=20
INTERVAL=6
CLIENTS=16
[ "$QUICK" = 1 ] && KILLS=5
set -- "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --kills) KILLS="$2"; shift 2 ;;
    --interval) INTERVAL="$2"; shift 2 ;;
    --clients) CLIENTS="$2"; shift 2 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
require_bins shardkv_server shardkv_ctl shardkv_bench shardkv_check

WARMUP=2   # seconds of steady load after the preload, before the first fault
DURATION=$((WARMUP + KILLS * INTERVAL + 4))
fresh_cluster
start_bench bench --workload perf --clients "$CLIENTS" --read-ratio 0.5 --duration "$DURATION" \
  --timeline "$OUT/timeline.csv" --bucket-ms 10 --summary "$OUT/perf.csv" --label e1_failover
wait_preload 1000 || true
T0=$(now_ms)
echo "kill,node,kill_ms,kill_done_ms,restart_ms" > "$OUT/kills.csv"
for k in $(seq 1 "$KILLS"); do
  sleep_until $((T0 + (WARMUP + (k - 1) * INTERVAL) * 1000))
  if ! kill -0 "$BENCH_PID" 2>/dev/null; then log "bench exited early"; break; fi
  L=$(leader_of 0) || { log "kill $k: no leader for shard 0 - skipping"; continue; }
  KMS=$(now_ms)
  cluster kill "$L" >/dev/null
  KDONE=$(now_ms)
  sleep 2
  RMS=$(now_ms)
  cluster restart "$L" >/dev/null || log "WARNING: restart of node $L failed"
  echo "$k,$L,$KMS,$KDONE,$RMS" >> "$OUT/kills.csv"
  log "kill $k/$KILLS: killed shard-0 leader node $L at $KMS, restarted at $RMS, new leader $(leader_of 0 || echo none)"
done
wait_bench bench || log "WARNING: bench exited with an error"
collect_logs

check leaders "$BIN/shardkv_check" leaders "$OUT"/logs/*.log
check checklogs ctl checklogs --wait-s 30

"$PY" "$ANALYZE/failover.py" "$OUT/timeline.csv" "$OUT/kills.csv" --shard 0 \
  --csv "$OUT/failover.csv" --plot "$OUT/failover.png" > "$OUT/failover.txt" 2>&1 || true
cat "$OUT/failover.txt" >> "$OUT/run.log"
get() { awk -v k="$1:" '$1 == k { print $2 }' "$OUT/failover.txt"; }
summary "- $(($(wc -l < "$OUT/kills.csv") - 1)) leader kills of shard 0 under load ($CLIENTS clients, 50% reads)"
summary "- failover time (ms): median $(get FAILOVER_MEDIAN_MS), p90 $(get FAILOVER_P90_MS), max $(get FAILOVER_MAX_MS) (n=$(get FAILOVER_N))"
summary "- leader uniqueness: $(grep -m1 -E '^(PASS|FAIL)' "$OUT/check-leaders.txt"); $(grep -m1 'elections per shard' "$OUT/check-leaders.txt")"
exp_finish
