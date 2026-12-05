#!/usr/bin/env bash
# E3 - durability of acknowledged writes across crashes.
#
#   e3_durability.sh CONFIG OUTDIR [--quick] [--duration S] [--clients C]
#
# durability-write load (each client writes its own keys) for 24 s (--quick 18 s) while random
# nodes are kill -9'ed and restarted one at a time; near the end all 3 replicas
# of shard 0 are killed at once (total shard crash) and restarted from disk.
# After the bench, dead nodes are restarted, durability-read reads back every
# key, and shardkv_check durability verifies that every acknowledged write
# survived (final value = last ok write or a later unknown-outcome write).
# Also: checklogs and the leaders check.
# Output: history.txt events.csv logs/
set -euo pipefail
source "$(dirname "$0")/common.sh"
exp_init e3_durability "$@"

DURATION=24
CLIENTS=8
[ "$QUICK" = 1 ] && DURATION=18
set -- "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --duration) DURATION="$2"; shift 2 ;;
    --clients) CLIENTS="$2"; shift 2 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
require_bins shardkv_server shardkv_ctl shardkv_bench shardkv_check
NN=$(num_nodes)

fresh_cluster
start_bench write --workload durability-write --clients "$CLIENTS" --keys 20 --duration "$DURATION" \
  --history "$OUT/history.txt"
T0=$(now_ms)
echo "time_ms,event,nodes" > "$OUT/events.csv"
event() { echo "$(now_ms),$1,$2" >> "$OUT/events.csv"; log "$1 $2"; }

# phase 1: random single-node crashes until ~8 s before the end
sleep 2
CRASHES=0
while [ $(( $(now_ms) - T0 )) -lt $(( (DURATION - 8) * 1000 )) ]; do
  N=$((RANDOM % NN))
  event kill "$N"
  cluster kill "$N" >/dev/null
  sleep 1
  cluster start "$N" >/dev/null || log "WARNING: restart of node $N failed"
  event restart "$N"
  CRASHES=$((CRASHES + 1))
  sleep 0.5
done
# phase 2: crash the whole of shard 0 at once, then restart it from disk
S0="$(shard_nodes 0 | tr '\n' ' ')"
event kill_shard0 "$S0"
cluster kill $S0 >/dev/null
sleep 2
cluster start $S0 >/dev/null || log "WARNING: restart of shard 0 failed"
event restart_shard0 "$S0"

wait_bench write || log "WARNING: write bench exited with an error"
cluster start >/dev/null || true   # make sure every node is up
run_bench read --workload durability-read --history "$OUT/history.txt" || log "WARNING: durability-read failed"

check durability "$BIN/shardkv_check" durability "$OUT/history.txt"
check checklogs ctl checklogs --wait-s 30
collect_logs
check leaders "$BIN/shardkv_check" leaders "$OUT"/logs/*.log

W_OK=$(grep -c '^W .* ok$' "$OUT/history.txt" || true)
W_FAIL=$(grep -c '^W .* fail$' "$OUT/history.txt" || true)
KEYS=$(grep -c '^F ' "$OUT/history.txt" || true)
summary "- $CLIENTS writers for ${DURATION}s: $W_OK acknowledged writes, $W_FAIL unknown-outcome writes, $KEYS keys read back"
summary "- $CRASHES random single-node crashes, then all of shard 0 (nodes $S0) crashed at once and restarted"
summary "- durability check: $(head -n 1 "$OUT/check-durability.txt" | head -c 200)"
exp_finish
