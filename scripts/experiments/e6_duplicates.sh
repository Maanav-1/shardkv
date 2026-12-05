#!/usr/bin/env bash
# E6 - exactly-once semantics under duplicated requests and lost replies.
#
#   e6_duplicates.sh CONFIG OUTDIR [--quick] [--duration S] [--clients C]
#
# append workload with client-side request duplication (--dup 0.2) while every
# server drops 30% of its replies and duplicates 20% of messages
# (shardkv_ctl fault --drop-reply 0.3 --dup 0.2), plus two leader crashes. The
# faults are healed shortly before the bench's final read phase.
# shardkv_check append then verifies every acknowledged append is present
# exactly once, nothing is applied twice, and per-client order is preserved.
# Output: history.txt events.csv logs/
set -euo pipefail
source "$(dirname "$0")/common.sh"
exp_init e6_duplicates "$@"

DURATION=20
CLIENTS=8
[ "$QUICK" = 1 ] && DURATION=12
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
NS=$(num_shards)
FAULT=(--drop-reply 0.3 --dup 0.2)

fresh_cluster
echo "time_ms,event,node" > "$OUT/events.csv"
event() { echo "$(now_ms),$1,$2" >> "$OUT/events.csv"; log "$1 node $2"; }
for n in $(seq 0 $((NN - 1))); do ctl fault --node "$n" "${FAULT[@]}" >/dev/null; done
event "fault ${FAULT[*]}" all

start_bench append --workload append --clients "$CLIENTS" --keys 5 --dup 0.2 --duration "$DURATION" \
  --history "$OUT/history.txt"
T0=$(now_ms)
for i in 1 2; do
  sleep_until $((T0 + DURATION * 1000 * i / 3 - 1000))
  S=$(( (i - 1) % NS ))
  if L=$(leader_of "$S"); then
    event "kill(shard $S leader)" "$L"
    cluster kill "$L" >/dev/null
    sleep 1.5
    cluster start "$L" >/dev/null || log "WARNING: restart of node $L failed"
    ctl fault --node "$L" "${FAULT[@]}" >/dev/null   # a restarted node starts without faults
    event restart+fault "$L"
  fi
done
sleep_until $((T0 + DURATION * 1000 - 1000))
ctl heal >/dev/null
event heal all
wait_bench append || log "WARNING: bench exited with an error"

check append "$BIN/shardkv_check" append "$OUT/history.txt"
check checklogs ctl checklogs --wait-s 30
collect_logs
check leaders "$BIN/shardkv_check" leaders "$OUT"/logs/*.log

A_OK=$(grep -c '^A .* ok$' "$OUT/history.txt" || true)
A_FAIL=$(grep -c '^A .* fail$' "$OUT/history.txt" || true)
summary "- append workload, $CLIENTS clients, ${DURATION}s, client dup 0.2, server faults: ${FAULT[*]}, 2 leader kills"
summary "- $A_OK acknowledged appends, $A_FAIL unknown-outcome appends"
summary "- append check: $(head -n 1 "$OUT/check-append.txt" | head -c 200)"
exp_finish
