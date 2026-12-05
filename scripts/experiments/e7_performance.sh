#!/usr/bin/env bash
# E7 - single-shard performance: throughput and latency vs. concurrency.
#
#   e7_performance.sh CONFIG OUTDIR [--quick] [--clients "1 2 4 ..."]
#                     [--read-ratios "0.95 0.5"] [--repeats N] [--duration S]
#
# Generates a 1-shard (3-replica) config on the hosts of CONFIG (same base port
# and data root) and runs the perf workload for every client count x read ratio,
# --repeats times each (default 5, --quick 1), 10 s each (--quick 3 s).
# Output: perf.csv (bench summary rows), perf.txt (median table) [perf-*.png]
set -euo pipefail
source "$(dirname "$0")/common.sh"
exp_init e7_performance "$@"

CLIENTS_LIST="1 2 4 8 16 32 64"
RATIOS="0.95 0.5"
REPEATS=5
DURATION=10
[ "$QUICK" = 1 ] && { REPEATS=1; DURATION=3; }
set -- "${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}"
while [ $# -gt 0 ]; do
  case "$1" in
    --clients) CLIENTS_LIST="$2"; shift 2 ;;
    --read-ratios) RATIOS="$2"; shift 2 ;;
    --repeats) REPEATS="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
require_bins shardkv_server shardkv_ctl shardkv_bench

use_config "$(gen_derived_config 1)"
fresh_cluster
rm -f "$OUT/perf.csv"
FAILED_RUNS=0
for rr in $RATIOS; do
  for c in $CLIENTS_LIST; do
    for r in $(seq 1 "$REPEATS"); do
      run_bench "bench-rr$rr-c$c-r$r" --workload perf --clients "$c" --read-ratio "$rr" --duration "$DURATION" \
        --summary "$OUT/perf.csv" --label "e7 rep=$r" || FAILED_RUNS=$((FAILED_RUNS + 1))
    done
  done
done
collect_logs
"$PY" "$ANALYZE/perf_table.py" "$OUT/perf.csv" --plot-prefix "$OUT/perf" > "$OUT/perf.txt" 2>&1 || true
cat "$OUT/perf.txt" >> "$OUT/run.log"
ok=0; [ "$FAILED_RUNS" = 0 ] && [ -s "$OUT/perf.csv" ] && ok=1
check_bool bench_runs "$ok" "$FAILED_RUNS failed bench runs"
summary "- 1 shard x 3 replicas, clients {$CLIENTS_LIST} x read ratio {$RATIOS}, $REPEATS repeat(s) of ${DURATION}s"
summary ""
summary '```'
grep -E '^(\||PEAK)' "$OUT/perf.txt" >> "$OUT/summary.md" || true
summary '```'
exp_finish
