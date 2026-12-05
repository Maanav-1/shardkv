#!/usr/bin/env bash
# E4 - leader partition (minority leader cannot commit; majority moves on).
#
#   e4_partition.sh CONFIG OUTDIR [--quick] [--partition-s S] [--clients C]
#
# Under perf load: find the shard-0 leader L, cut it off from its two peers
# (shardkv_ctl partition --node L), wait ~5 s and verify:
#   - L's commit index did not advance while partitioned,
#   - the other two replicas elected a new leader (id != L, higher term),
#   - shard-0 operations continued during the partition (timeline),
# then heal and verify that all replicas converge to identical logs (checklogs)
# and that no term ever had two leaders.
# Output: timeline.csv phases.csv phases.txt status-*.txt logs/
set -euo pipefail
source "$(dirname "$0")/common.sh"
exp_init e4_partition "$@"

PART_S=5
CLIENTS=8
set -- "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --partition-s) PART_S="$2"; shift 2 ;;
    --clients) CLIENTS="$2"; shift 2 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
require_bins shardkv_server shardkv_ctl shardkv_bench shardkv_check

WARMUP=2   # seconds of steady load after the preload, before the first fault
BEFORE=3
AFTER=5
DURATION=$((WARMUP + BEFORE + PART_S + AFTER))
fresh_cluster
start_bench bench --workload perf --clients "$CLIENTS" --read-ratio 0.5 --duration "$DURATION" \
  --timeline "$OUT/timeline.csv" --bucket-ms 100 --summary "$OUT/perf.csv" --label e4_partition
wait_preload 1000 || true
T0=$(now_ms)
sleep_until $((T0 + WARMUP * 1000))
P_BEFORE=$(now_ms)
sleep "$BEFORE"

L=$(leader_of 0)
TERM_L=$(status_field "$L" term)
COMMIT_PRE=$(status_field "$L" commit)
P_PART=$(now_ms)
ctl partition --node "$L" | tee -a "$OUT/run.log"
COMMIT_P0=$(status_field "$L" commit)
log "partitioned shard-0 leader node $L (term $TERM_L); commit before=$COMMIT_PRE right after=$COMMIT_P0"
ctl status > "$OUT/status-partitioned-start.txt" || true
sleep "$PART_S"
ctl status > "$OUT/status-partitioned-end.txt" || true
COMMIT_P1=$(status_field "$L" commit)
ROLE_L=$(status_field "$L" role)
NL=$(leader_of 0 3000 || echo none)
TERM_NL=$( [ "$NL" != none ] && status_field "$NL" term || echo 0)
log "after ${PART_S}s: node $L role=$ROLE_L commit=$COMMIT_P1; shard-0 leader now $NL (term $TERM_NL)"
P_HEAL=$(now_ms)
ctl heal | tee -a "$OUT/run.log"
log "healed"
{
  echo "phase,start_ms,end_ms"
  echo "before,$P_BEFORE,$P_PART"
  echo "partitioned,$P_PART,$P_HEAL"
  echo "healed,$P_HEAL,$((P_HEAL + AFTER * 1000 - 500))"
} > "$OUT/phases.csv"
wait_bench bench || log "WARNING: bench exited with an error"
ctl status > "$OUT/status-final.txt" || true

ok=0; [ -n "$COMMIT_P1" ] && [ "$COMMIT_P1" = "$COMMIT_P0" ] && ok=1
check_bool isolated_leader_commit_frozen "$ok" "node $L commit index right after partition=$COMMIT_P0, ${PART_S}s later=$COMMIT_P1"
ok=0; [ "$NL" != none ] && [ "$NL" != "$L" ] && [ "${TERM_NL:-0}" -gt "${TERM_L:-0}" ] && ok=1
check_bool majority_elected_new_leader "$ok" "old leader $L term $TERM_L, new leader $NL term $TERM_NL"

"$PY" "$ANALYZE/phases.py" "$OUT/timeline.csv" "$OUT/phases.csv" --shard 0 --trim-ms 1000 \
  --plot "$OUT/phases.png" > "$OUT/phases.txt" 2>&1 || true
cat "$OUT/phases.txt" >> "$OUT/run.log"
S0_PART=$(awk '$1 == "PHASE" && $2 == "partitioned" { split($3, kv, "="); print kv[2] }' "$OUT/phases.txt")
ok=0; [ -n "$S0_PART" ] && [ "$S0_PART" != nan ] && awk -v x="$S0_PART" 'BEGIN { exit !(x > 0) }' && ok=1
check_bool shard0_writes_continue "$ok" "shard 0 ok ops/s during partition (after the first 1 s): $S0_PART"

check checklogs ctl checklogs --wait-s 30
collect_logs
check leaders "$BIN/shardkv_check" leaders "$OUT"/logs/*.log

summary "- partitioned shard-0 leader node $L (term $TERM_L) for ${PART_S}s under load ($CLIENTS clients, 50% reads)"
summary "- isolated leader commit index: $COMMIT_P0 at partition, $COMMIT_P1 after ${PART_S}s (role then: $ROLE_L)"
summary "- new leader: node $NL in term $TERM_NL"
summary ""
summary '```'
grep '^|' "$OUT/phases.txt" >> "$OUT/summary.md" || true
summary '```'
exp_finish
