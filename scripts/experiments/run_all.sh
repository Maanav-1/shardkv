#!/usr/bin/env bash
# Run every experiment against a cluster config and write OUTDIR/SUMMARY.md.
#
#   scripts/experiments/run_all.sh CONFIG OUTDIR [--quick] [--only "e1 e4 ..."] [--resume]
#
# --resume keeps experiments that already PASSed in OUTDIR (e.g. after the
# driver's ssh session was interrupted) and reruns only the others.
# Each experiment gets a clean cluster (stop, wipe, start) and writes its raw
# data, server logs, checker output and summary into OUTDIR/<experiment>/.
# The bench (load generator) runs on this machine; the servers run on the hosts
# listed in CONFIG. A failing experiment does not stop the others.
# Exit status: 0 iff every experiment passed.
set -uo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
[ $# -ge 2 ] || { sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
CONFIG="$1"
OUTDIR="$2"
shift 2
QUICK=()
ONLY=""
RESUME=0
while [ $# -gt 0 ]; do
  case "$1" in
    --quick) QUICK=(--quick); shift ;;
    --only) ONLY="$2"; shift 2 ;;
    --resume) RESUME=1; shift ;;
    *) echo "run_all: unknown option $1" >&2; exit 2 ;;
  esac
done
mkdir -p "$OUTDIR"
OUTDIR="$(cd "$OUTDIR" && pwd)"

EXPS="e1_failover e2_replication e3_durability e4_partition e5_linearizability e6_duplicates e7_performance e8_scaling e9_bank"
declare -A DESC=(
  [e1_failover]="Leader failover time (repeated kill -9 of the shard-0 leader under load)"
  [e2_replication]="Majority availability (followers down one by one)"
  [e3_durability]="Durability of acknowledged writes across crashes (incl. whole-shard crash)"
  [e4_partition]="Partitioned leader cannot commit; majority elects a new leader"
  [e5_linearizability]="Linearizable register under leader crashes and partitions"
  [e6_duplicates]="Exactly-once appends under duplicated requests / dropped replies"
  [e7_performance]="Single-shard throughput and latency vs clients"
  [e8_scaling]="Throughput scaling with the number of shards"
  [e9_bank]="Cross-shard bank transactions (atomicity, abort rate)"
)

START=$(date +%s)
declare -A RESULT
for e in $EXPS; do
  if [ -n "$ONLY" ] && ! [[ " $ONLY " == *" ${e%%_*} "* || " $ONLY " == *" $e "* ]]; then continue; fi
  echo "=================== $e ===================" >&2
  t=$(date +%s)
  if [ "$RESUME" = 1 ] && [ "$(cat "$OUTDIR/$e/status" 2>/dev/null)" = PASS ]; then
    RESULT[$e]="PASS (kept from an earlier run)"
    echo "=================== $e: already passed, kept ===================" >&2
    continue
  fi
  bash "$DIR/$e.sh" "$CONFIG" "$OUTDIR/$e" "${QUICK[@]+"${QUICK[@]}"}" 2>&1 | tee "$OUTDIR/$e.console" >&2
  RESULT[$e]="$(cat "$OUTDIR/$e/status" 2>/dev/null || echo FAIL) ($(( $(date +%s) - t ))s)"
  echo "=================== $e: ${RESULT[$e]} ===================" >&2
done

{
  echo "# ShardKV experiment summary"
  echo
  echo "- date: $(date '+%Y-%m-%d %H:%M:%S'), driver host: $(hostname), mode: ${QUICK[*]:-full}"
  echo "- config: $CONFIG ($(awk '$1 == "node"' "$CONFIG" | wc -l) nodes on hosts: $(awk '$1 == "node" && !s[$4]++ { printf "%s ", $4 }' "$CONFIG"))"
  echo "- total time: $(( ($(date +%s) - START) / 60 )) min"
  echo
  echo "| experiment | result |"
  echo "|---|---|"
  for e in $EXPS; do [ -n "${RESULT[$e]:-}" ] && echo "| $e | ${RESULT[$e]} |"; done
  for e in $EXPS; do
    [ -n "${RESULT[$e]:-}" ] || continue
    echo
    echo "## $e - ${RESULT[$e]}"
    echo
    echo "${DESC[$e]}. Details: \`$e/\` (run.log, check-*.txt, raw CSV/history, logs/)."
    echo
    cat "$OUTDIR/$e/summary.md" 2>/dev/null
  done
} > "$OUTDIR/SUMMARY.md"
echo "wrote $OUTDIR/SUMMARY.md" >&2
cat "$OUTDIR/SUMMARY.md"
for e in "${!RESULT[@]}"; do [[ "${RESULT[$e]}" == PASS* ]] || exit 1; done
exit 0
