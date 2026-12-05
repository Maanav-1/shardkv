# Shared helpers for the experiment scripts. Source it, then call exp_init "$@".
#
# Every experiment is invoked as   eN_xxx.sh CONFIG OUTDIR [--quick] [options]
# and leaves in OUTDIR: run.log (what happened), checks.txt (one "NAME PASS|FAIL"
# line per correctness check), summary.md (key results), status (PASS/FAIL),
# logs/ (server logs) and the raw bench CSV / history files.

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BIN="$ROOT/bin"
CLUSTER_SH="$ROOT/scripts/cluster.sh"
ANALYZE="$ROOT/scripts/analyze"
PY="${PYTHON:-python3}"

# Timestamps. The bench timeline is in wall-clock ms (taken once when its measured
# phase starts, then advanced with the monotonic clock). The wall clock can be
# stepped by time synchronisation (WSL does this by seconds), so the scripts also
# use the monotonic clock (/proc/uptime, 10 ms resolution) anchored to the wall
# clock by clock_sync, which is called right when a bench starts its measured
# phase. now_ms is therefore comparable with the bench timeline.
mono_ms() { local up; read -r up _ < /proc/uptime; echo $(( ${up%.*} * 1000 + 10#${up#*.} * 10 )); }
clock_sync() { CLOCK_OFFSET=$(( $(date +%s%3N) - $(mono_ms) )); }
CLOCK_OFFSET=0
clock_sync
now_ms() { echo $(( $(mono_ms) + CLOCK_OFFSET )); }

log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$OUT/run.log" >&2; }

# cluster CMD...   /   ctl CMD...   (act on the current config $CFG)
# cluster's output goes to run.log only (shown on the console if it fails).
cluster() {
  local rc=0 o
  o="$(bash "$CLUSTER_SH" "$CFG" "$@" 2>&1)" || rc=$?
  printf '%s\n' "$o" >> "$OUT/run.log"
  [ $rc -eq 0 ] || printf 'cluster.sh %s failed (exit %d):\n%s\n' "$*" $rc "$o" >&2
  return $rc
}
ctl() { "$BIN/shardkv_ctl" --config "$CFG" "$@"; }

# exp_init NAME "$@": parse CONFIG OUTDIR [--quick] [rest]; rest goes to EXTRA_ARGS.
exp_init() {
  EXP_NAME="$1"
  shift
  if [ $# -lt 2 ]; then
    echo "usage: $(basename "$0") CONFIG OUTDIR [--quick] [options]" >&2
    exit 2
  fi
  [ -f "$1" ] || { echo "$EXP_NAME: config '$1' not found" >&2; exit 2; }
  CFG="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
  BASE_CFG="$CFG"
  mkdir -p "$2"
  OUT="$(cd "$2" && pwd)"
  shift 2
  QUICK=0
  EXTRA_ARGS=()
  while [ $# -gt 0 ]; do
    case "$1" in
      --quick) QUICK=1 ;;
      *) EXTRA_ARGS+=("$1") ;;
    esac
    shift
  done
  : > "$OUT/run.log"
  : > "$OUT/checks.txt"
  : > "$OUT/summary.md"
  rm -f "$OUT/status"
  ACTIVE_CFGS=("$CFG")
  BG_PIDS=()
  trap exp_cleanup EXIT
  trap 'exit 130' INT TERM
  cp "$CFG" "$OUT/config.conf"
  log "$EXP_NAME: config=$CFG out=$OUT quick=$QUICK host=$(hostname)"
}

exp_cleanup() {
  local rc=$?
  local p c
  for p in "${BG_PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done
  for c in "${ACTIVE_CFGS[@]}"; do bash "$CLUSTER_SH" "$c" stop >/dev/null 2>&1 || true; done
  if [ ! -f "$OUT/status" ]; then
    echo "FAIL" > "$OUT/status"
    echo "- experiment aborted (exit code $rc); see run.log" >> "$OUT/summary.md"
  fi
}

# use_config FILE: switch the current config (e.g. a generated 1-shard config).
use_config() {
  CFG="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
  ACTIVE_CFGS+=("$CFG")
}

require_bins() {
  local b
  for b in "$@"; do
    if [ ! -x "$BIN/$b" ]; then
      log "ERROR: $BIN/$b is missing - run 'make' first"
      echo "FAIL" > "$OUT/status"
      echo "- not run: $BIN/$b missing" >> "$OUT/summary.md"
      exit 1
    fi
  done
}

# fresh_cluster: stop, wipe data + logs, start every node of $CFG.
fresh_cluster() {
  log "fresh cluster: stop, wipe, start ($(basename "$CFG"))"
  # A derived config (e7/e8/e9) reuses the base config's hosts, ports and data root:
  # make sure no server of the base config is still running on them.
  if [ "$CFG" != "$BASE_CFG" ]; then bash "$ROOT/scripts/cluster.sh" "$BASE_CFG" stop >/dev/null; fi
  cluster stop >/dev/null
  cluster wipe >/dev/null
  cluster start
  local s
  for s in $(seq 0 $(($(num_shards) - 1))); do
    leader_of "$s" >/dev/null || { log "ERROR: shard $s elected no leader"; return 1; }
  done
}

collect_logs() { cluster logs "${1:-$OUT/logs}" >/dev/null; }

num_shards() { awk '$1 == "node" { if ($3 + 1 > n) n = $3 + 1 } END { print n + 0 }' "$CFG"; }
num_nodes() { awk '$1 == "node" { n++ } END { print n + 0 }' "$CFG"; }
shard_nodes() { awk -v s="$1" '$1 == "node" && $3 == s { print $2 }' "$CFG"; }
shard_of_node() { awk -v id="$1" '$1 == "node" && $2 == id { print $3 }' "$CFG"; }
config_hosts() { awk '$1 == "node" && !seen[$4]++ { printf "%s ", $4 }' "$1"; }
config_base_port() { awk '$1 == "node" && (p == "" || $5 < p) { p = $5 } END { print p }' "$1"; }
config_data_root() { awk '$1 == "param" && $2 == "data_root" { print $3 }' "$1"; }

# leader_of SHARD [WAIT_MS]: prints the leader id (exit 1 if none)
leader_of() { ctl leader --shard "$1" --wait-ms "${2:-10000}" 2>/dev/null; }

# status_field ID COLUMN: one column of `shardkv_ctl status` for a node
# (columns: role term leader commit applied lastidx keys locks applied_hash)
status_field() {
  local col
  case "$2" in
    role) col=4 ;; term) col=5 ;; leader) col=6 ;; commit) col=7 ;; applied) col=8 ;;
    lastidx) col=9 ;; keys) col=10 ;; locks) col=11 ;; applied_hash) col=12 ;;
    *) echo "status_field: bad column $2" >&2; return 1 ;;
  esac
  ctl status 2>/dev/null | awk -v id="$1" -v c="$col" '$1 == id { print $c }'
}

# gen_derived_config SHARDS: config with SHARDS shards on the hosts of the base
# config (same base port and data root); prints its path. Written under
# config/generated/ so that it is on the shared file system.
gen_derived_config() {
  local shards="$1" name dr out
  name="$(basename "$BASE_CFG" .conf)"
  out="$ROOT/config/generated/$name-${shards}shard.conf"
  dr="$(config_data_root "$BASE_CFG")"
  bash "$ROOT/scripts/gen_config.sh" --shards "$shards" --replicas 3 --hosts "$(config_hosts "$BASE_CFG")" \
    --base-port "$(config_base_port "$BASE_CFG")" ${dr:+--data-root "$dr"} -o "$out" 2>>"$OUT/run.log"
  cp "$out" "$OUT/"
  echo "$out"
}

# check NAME CMD...: run a correctness check, save its output to OUT/check-NAME.txt
check() {
  local name="$1" rc=0
  shift
  "$@" > "$OUT/check-$name.txt" 2>&1 || rc=$?
  if [ $rc -eq 0 ]; then
    echo "$name PASS" >> "$OUT/checks.txt"
    log "check $name: PASS ($(grep -m1 -E 'PASS|MATCH' "$OUT/check-$name.txt" | head -c 200))"
  else
    echo "$name FAIL" >> "$OUT/checks.txt"
    log "check $name: FAIL (exit $rc), see check-$name.txt:"
    head -n 25 "$OUT/check-$name.txt" | tee -a "$OUT/run.log" >&2
  fi
  return 0
}

# record a check whose outcome the script computed itself
check_bool() {
  local name="$1" ok="$2" detail="$3"
  if [ "$ok" = 1 ]; then
    echo "$name PASS" >> "$OUT/checks.txt"
    log "check $name: PASS ($detail)"
  else
    echo "$name FAIL" >> "$OUT/checks.txt"
    log "check $name: FAIL ($detail)"
  fi
}

summary() { echo "$*" >> "$OUT/summary.md"; }

# start_bench NAME ARGS...: run shardkv_bench in the background (output in
# OUT/NAME.out); sets BENCH_PID.
start_bench() {
  local name="$1"
  shift
  log "bench $name: shardkv_bench --config $(basename "$CFG") $*"
  "$BIN/shardkv_bench" --config "$CFG" "$@" > "$OUT/$name.out" 2>&1 &
  BENCH_PID=$!
  clock_sync
  BG_PIDS+=("$BENCH_PID")
}

# wait_bench NAME: wait for the background bench; returns its exit code.
wait_bench() {
  local rc=0
  wait "$BENCH_PID" || rc=$?
  log "bench $1 finished (exit $rc): $(tail -n 1 "$OUT/$1.out")"
  return $rc
}

# run_bench NAME ARGS...: run shardkv_bench in the foreground.
run_bench() {
  local name="$1" rc=0
  shift
  log "bench $name: shardkv_bench --config $(basename "$CFG") $*"
  "$BIN/shardkv_bench" --config "$CFG" "$@" > "$OUT/$name.out" 2>&1 || rc=$?
  log "bench $name finished (exit $rc): $(tail -n 1 "$OUT/$name.out")"
  return $rc
}

# sleep_until MS: sleep until wall-clock ms (no-op if already past)
sleep_until() {
  local d=$(( $1 - $(now_ms) ))
  [ $d -gt 0 ] && sleep "$(printf '%d.%03d' $((d / 1000)) $((d % 1000)))"
  return 0
}

# exp_finish: compute overall status from checks.txt; exit code 0 iff PASS.
exp_finish() {
  local st=PASS
  grep -q " FAIL$" "$OUT/checks.txt" && st=FAIL
  {
    echo
    echo "Checks:"
    sed 's/^/- /' "$OUT/checks.txt"
  } >> "$OUT/summary.md"
  echo "$st" > "$OUT/status"
  log "$EXP_NAME: $st (results in $OUT)"
  [ "$st" = PASS ]
}

# wait_preload NKEYS [TIMEOUT_S]: wait until the cluster holds NKEYS keys (sum
# of the "keys" column over the shard leaders), i.e. the bench finished its
# untimed preload phase and the measured load is starting.
wait_preload() {
  local n="$1" deadline=$((SECONDS + ${2:-180})) have
  while :; do
    have=$(ctl status 2>/dev/null | awk '$4 == "leader" { s += $10 } END { print s + 0 }')
    if [ "$have" -ge "$n" ]; then clock_sync; log "preload done ($have keys)"; return 0; fi
    if ! kill -0 "$BENCH_PID" 2>/dev/null; then log "WARNING: bench exited during preload"; return 1; fi
    if [ $SECONDS -ge $deadline ]; then log "WARNING: preload not finished after ${2:-180}s ($have keys)"; return 1; fi
    sleep 0.3
  done
}
