#!/usr/bin/env bash
# E5 - linearizability of a single register under leader crashes and partitions.
#
#   e5_linearizability.sh CONFIG OUTDIR [--quick] [--duration S] [--clients C]
#
# register workload (client 0 writes 1,2,3,... to one key; the other clients
# read it) while the script repeatedly kill -9's the leader of the register
# key's shard and restarts it, then partitions the (new) leader for 2 s and heals
# (the key's shard is computed with scripts/analyze/shard_of.py, the same hash
# as the servers). Then shardkv_check register verifies the history (no stale reads,
# reads never go backwards, no values from the future), plus checklogs/leaders.
# Output: history.txt events.csv logs/
set -euo pipefail
source "$(dirname "$0")/common.sh"
exp_init e5_linearizability "$@"

DURATION=30
CLIENTS=8
[ "$QUICK" = 1 ] && DURATION=16
set -- "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --duration) DURATION="$2"; shift 2 ;;
    --clients) CLIENTS="$2"; shift 2 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
require_bins shardkv_server shardkv_ctl shardkv_bench shardkv_check
NS=$(num_shards)
KEY=reg   # the bench's default register key
S=$("$PY" "$ANALYZE/shard_of.py" "$KEY" "$NS")
log "register key '$KEY' lives on shard $S"

fresh_cluster
start_bench register --workload register --clients "$CLIENTS" --duration "$DURATION" --history "$OUT/history.txt"
T0=$(now_ms)
echo "time_ms,event,node" > "$OUT/events.csv"
event() { echo "$(now_ms),$1,$2" >> "$OUT/events.csv"; log "$1 node $2"; }
sleep 2
ROUND=0
KILLS=0
PARTS=0
while [ $(( $(now_ms) - T0 )) -lt $(( (DURATION - 6) * 1000 )) ]; do
  if L=$(leader_of "$S"); then
    event "kill(shard $S leader)" "$L"
    cluster kill "$L" >/dev/null
    KILLS=$((KILLS + 1))
    sleep 1
    cluster start "$L" >/dev/null || log "WARNING: restart of node $L failed"
    event restart "$L"
  fi
  sleep 1
  if L=$(leader_of "$S"); then
    event "partition(shard $S leader)" "$L"
    ctl partition --node "$L" >/dev/null || true
    PARTS=$((PARTS + 1))
    sleep 2
    ctl heal >/dev/null || true
    event heal all
  fi
  sleep 1
  ROUND=$((ROUND + 1))
done
ctl heal >/dev/null || true
wait_bench register || log "WARNING: bench exited with an error"

check register "$BIN/shardkv_check" register "$OUT/history.txt"
check checklogs ctl checklogs --wait-s 30
collect_logs
check leaders "$BIN/shardkv_check" leaders "$OUT"/logs/*.log

W_OK=$(grep -c '^W .* ok$' "$OUT/history.txt" || true)
R_OK=$(grep -c '^R .* ok$' "$OUT/history.txt" || true)
FAILS=$(grep -c ' fail$' "$OUT/history.txt" || true)
summary "- register workload, $CLIENTS clients, ${DURATION}s: $W_OK ok writes, $R_OK ok reads, $FAILS timed-out ops"
summary "- faults injected on shard $S (the register key's shard): $KILLS leader kills, $PARTS leader partitions"
summary "- register check: $(head -n 1 "$OUT/check-register.txt" | head -c 200)"
exp_finish
