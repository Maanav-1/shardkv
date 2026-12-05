#!/usr/bin/env bash
# E8 - horizontal scaling with the number of shards.
#
#   e8_scaling.sh CONFIG OUTDIR [--quick] [--shards "1 2 3"] [--clients "8 16 ..."]
#                 [--read-ratios "0.95 0.5"] [--repeats N] [--duration S]
#
# For each shard count, generates a config on the hosts of CONFIG (same base
# port / data root), starts a fresh cluster and runs the perf workload for every
# client count x read ratio (default clients 8 16 32 64 128, 5 repeats of 10 s;
# --quick: clients 8 32 128, 1 repeat of 3 s). Reports the peak median
# throughput per shard count.
# Output: scaling.csv (bench summary rows), scaling.txt [scaling.png]
set -euo pipefail
source "$(dirname "$0")/common.sh"
exp_init e8_scaling "$@"

SHARDS_LIST="1 2 3"
CLIENTS_LIST="8 16 32 64 128"
RATIOS="0.95 0.5"
REPEATS=5
DURATION=10
[ "$QUICK" = 1 ] && { CLIENTS_LIST="8 32 128"; REPEATS=1; DURATION=3; }
set -- "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --shards) SHARDS_LIST="$2"; shift 2 ;;
    --clients) CLIENTS_LIST="$2"; shift 2 ;;
    --read-ratios) RATIOS="$2"; shift 2 ;;
    --repeats) REPEATS="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
require_bins shardkv_server shardkv_ctl shardkv_bench

rm -f "$OUT/scaling.csv"
FAILED_RUNS=0
for s in $SHARDS_LIST; do
  use_config "$(gen_derived_config "$s")"
  fresh_cluster
  for rr in $RATIOS; do
    for c in $CLIENTS_LIST; do
      for r in $(seq 1 "$REPEATS"); do
        run_bench "bench-s$s-rr$rr-c$c-r$r" --workload perf --clients "$c" --read-ratio "$rr" \
          --duration "$DURATION" --summary "$OUT/scaling.csv" --label "e8 rep=$r" || FAILED_RUNS=$((FAILED_RUNS + 1))
      done
    done
  done
  collect_logs "$OUT/logs-${s}shard"
  cluster stop >/dev/null
done
"$PY" "$ANALYZE/scaling.py" "$OUT/scaling.csv" --plot "$OUT/scaling.png" > "$OUT/scaling.txt" 2>&1 || true
cat "$OUT/scaling.txt" >> "$OUT/run.log"
ok=0; [ "$FAILED_RUNS" = 0 ] && [ -s "$OUT/scaling.csv" ] && ok=1
check_bool bench_runs "$ok" "$FAILED_RUNS failed bench runs"
summary "- shards {$SHARDS_LIST} x clients {$CLIENTS_LIST} x read ratio {$RATIOS}, $REPEATS repeat(s) of ${DURATION}s"
summary ""
summary '```'
sed -n '/^| shards | read ratio | peak/,/^$/p' "$OUT/scaling.txt" >> "$OUT/summary.md" || true
summary '```'
exp_finish
