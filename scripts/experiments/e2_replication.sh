#!/usr/bin/env bash
# E2 - replication / majority availability.
#
#   e2_replication.sh CONFIG OUTDIR [--quick] [--phase-s S] [--clients C]
#
# Light perf load (4 clients, 50% reads, 0.5 s client op timeout so clients that
# hit an unavailable shard give up and move on). Phases on shard 0:
#   all_up       all 3 replicas up
#   A_down       follower A killed      -> shard 0 still has a majority, writes continue
#   A_B_down     follower B killed too  -> no majority, shard 0 stops; other shards continue
#   B_back       B restarted            -> majority again, shard 0 resumes
#   all_back     A restarted
# Afterwards shardkv_ctl checklogs must report identical logs on all replicas.
# Output: timeline.csv phases.csv phases.txt [phases.png] logs/
set -euo pipefail
source "$(dirname "$0")/common.sh"
exp_init e2_replication "$@"

PHASE_S=8
CLIENTS=4
[ "$QUICK" = 1 ] && PHASE_S=5
set -- "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --phase-s) PHASE_S="$2"; shift 2 ;;
    --clients) CLIENTS="$2"; shift 2 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
require_bins shardkv_server shardkv_ctl shardkv_bench shardkv_check

WARMUP=2   # seconds of steady load after the preload, before the first fault
DURATION=$((WARMUP + 5 * PHASE_S + 1))
fresh_cluster
start_bench bench --workload perf --clients "$CLIENTS" --read-ratio 0.5 --duration "$DURATION" \
  --op-timeout-ms 500 --timeline "$OUT/timeline.csv" --bucket-ms 100 --summary "$OUT/perf.csv" --label e2_replication
wait_preload 1000 || true
T0=$(now_ms)
sleep_until $((T0 + WARMUP * 1000))
L=$(leader_of 0)
FOLLOWERS=($(shard_nodes 0 | grep -vx "$L"))
A=${FOLLOWERS[0]}
B=${FOLLOWERS[1]}
log "shard 0: leader $L, followers A=$A B=$B"
summary "- shard 0 leader node $L, follower A = node $A, follower B = node $B; $CLIENTS clients, ${PHASE_S}s per phase"

echo "phase,start_ms,end_ms" > "$OUT/phases.csv"
P=$(now_ms)
phase() {  # phase NAME: close the previous phase and start a new one now
  local t
  t=$(now_ms)
  [ -n "${PNAME:-}" ] && echo "$PNAME,$P,$t" >> "$OUT/phases.csv"
  PNAME="$1"
  P=$t
  log "phase $1 starts"
}
phase all_up
sleep "$PHASE_S"
# (a "down" phase is stamped right after its kill returns, a "back" phase right
#  before its start command, so no phase is credited with the other's ops;
#  phases.py also ignores the first 300 ms of every phase)
cluster kill "$A" >/dev/null
phase A_down
sleep "$PHASE_S"
cluster kill "$B" >/dev/null
phase A_B_down
sleep "$PHASE_S"
phase B_back
cluster start "$B" >/dev/null
sleep "$PHASE_S"
phase all_back
cluster start "$A" >/dev/null
sleep "$PHASE_S"
phase end
wait_bench bench || log "WARNING: bench exited with an error"

check checklogs ctl checklogs --wait-s 30
collect_logs
check leaders "$BIN/shardkv_check" leaders "$OUT"/logs/*.log

"$PY" "$ANALYZE/phases.py" "$OUT/timeline.csv" "$OUT/phases.csv" --shard 0 --plot "$OUT/phases.png" \
  > "$OUT/phases.txt" 2>&1 || true
cat "$OUT/phases.txt" >> "$OUT/run.log"
rate() { awk -v p="$1" -v k="$2" '$1 == "PHASE" && $2 == p { for (i = 3; i <= NF; i++) { split($i, kv, "="); if (kv[1] == k) print kv[2] } }' "$OUT/phases.txt"; }
S0_UP=$(rate all_up shard_ok_per_s)
S0_A=$(rate A_down shard_ok_per_s)
S0_AB=$(rate A_B_down shard_ok_per_s)
S0_B=$(rate B_back shard_ok_per_s)
OT_AB=$(rate A_B_down other_ok_per_s)
summary ""
summary '```'
grep '^|' "$OUT/phases.txt" >> "$OUT/summary.md" || true
summary '```'
# Expected behaviour (reported as checks): majority keeps the shard available,
# losing the majority stops it while other shards keep serving, and it recovers.
num() { [ -n "$1" ] && [ "$1" != "nan" ] && awk -v x="$1" -v y="$2" -v op="$3" 'BEGIN { exit !(op == ">" ? x > y : x < y) }'; }
ok=0; num "$S0_A" 0 ">" && ok=1
check_bool shard0_available_with_one_follower_down "$ok" "shard 0 ok/s: all_up=$S0_UP A_down=$S0_A"
ok=0; num "$S0_AB" "$(awk -v x="${S0_UP:-0}" 'BEGIN { print x * 0.05 + 1 }')" "<" && ok=1
check_bool shard0_unavailable_without_majority "$ok" "shard 0 ok/s with A and B down: $S0_AB"
ok=0; num "$OT_AB" 0 ">" && ok=1
check_bool other_shards_available "$ok" "other shards ok/s with A and B down: $OT_AB"
ok=0; num "$S0_B" 0 ">" && ok=1
check_bool shard0_recovers "$ok" "shard 0 ok/s after B restarted: $S0_B"
exp_finish
