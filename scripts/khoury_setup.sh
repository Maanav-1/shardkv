#!/usr/bin/env bash
# Prepare a ShardKV run on the Khoury Linux cluster.
#
#   scripts/khoury_setup.sh [--hosts "h1 h2 ..."] [--base-port P] [--servers N] [--no-build] [-o CONFIG]
#
#  1. checks g++ (C++11) and builds with make (skip with --no-build)
#  2. checks passwordless ssh to every host (default linux-075 .. linux-085
#     .khoury.northeastern.edu) and that the project is visible there at the
#     same path (shared NFS home directory)
#  3. picks the first N (default 9 = 3 shards x 3 replicas) reachable hosts other
#     than this one as servers. With -o CONFIG it writes the cluster config there
#     (e.g. -o config/khoury.conf); otherwise it prints the gen_config command.
#
# Run it on the machine that will drive the experiments (the bench runs there),
# ideally a cluster machine that is NOT one of the server hosts.
# Default base port: 10000 + (uid % 200) * 100 (below the Linux ephemeral range
# 32768-60999, so outgoing connections never grab a server port).
# If you have no ssh key yet:  ssh-keygen -t ed25519 && cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys
# (the home directory is shared, so this authorizes you on every machine).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOSTS=""
for i in $(seq 75 85); do HOSTS="$HOSTS linux-0$i.khoury.northeastern.edu"; done
BASE_PORT=$((10000 + ($(id -u) % 200) * 100))
SERVERS=9
BUILD=1
OUT_CONFIG=""
while [ $# -gt 0 ]; do
  case "$1" in
    --hosts) HOSTS="$2"; shift 2 ;;
    --base-port) BASE_PORT="$2"; shift 2 ;;
    --servers) SERVERS="$2"; shift 2 ;;
    --no-build) BUILD=0; shift ;;
    -o) OUT_CONFIG="$2"; shift 2 ;;
    -h|--help) sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done

echo "== this machine: $(hostname -f 2>/dev/null || hostname), user $(id -un), project $ROOT"

echo "== compiler"
if ! command -v g++ >/dev/null; then echo "ERROR: g++ not found"; exit 1; fi
g++ --version | head -n 1
GXX_MAJOR=$(g++ -dumpversion | cut -d. -f1)
if [ "$GXX_MAJOR" -lt 5 ]; then echo "WARNING: g++ $GXX_MAJOR is old; the code needs g++ >= 5"; fi

if [ "$BUILD" = 1 ]; then
  echo "== building (make -j4)"
  make -C "$ROOT" -j4
fi
for b in shardkv_server shardkv_ctl shardkv_bench shardkv_check; do
  if [ -x "$ROOT/bin/$b" ]; then echo "  ok  bin/$b"; else echo "  MISSING bin/$b"; fi
done

echo "== python"
if command -v python3 >/dev/null; then
  python3 --version
  if python3 -c 'import matplotlib' 2>/dev/null; then
    echo "  matplotlib available (plots will be produced)"
  else
    echo "  matplotlib not installed: plots are skipped (optional: python3 -m pip install --user matplotlib)"
  fi
else
  echo "WARNING: python3 not found - the analysis scripts need it"
fi

echo "== ssh to hosts (BatchMode, 5 s timeout)"
SELF_NAMES=" $(hostname) $(hostname -s 2>/dev/null || true) $(hostname -f 2>/dev/null || true) "
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
for h in $HOSTS; do
  (
    if out=$(ssh -n -o BatchMode=yes -o StrictHostKeyChecking=no -o ConnectTimeout=5 "$h" \
        "test -x '$ROOT/bin/shardkv_server' && echo shared || echo noproject" 2>&1); then
      echo "$out" > "$TMP/$h"
    else
      echo "unreachable: $(echo "$out" | tail -n 1)" > "$TMP/$h"
    fi
  ) &
done
wait
REACHABLE=()
for h in $HOSTS; do
  r=$(cat "$TMP/$h")
  case "$r" in
    shared) printf '  %-40s OK\n' "$h"; REACHABLE+=("$h") ;;
    noproject) printf '  %-40s reachable, but %s/bin/shardkv_server not visible there\n' "$h" "$ROOT" ;;
    *) printf '  %-40s %s\n' "$h" "$r" ;;
  esac
done

SERVER_HOSTS=()
for h in "${REACHABLE[@]+"${REACHABLE[@]}"}"; do
  short="${h%%.*}"
  case "$SELF_NAMES" in *" $h "*|*" $short "*) continue ;; esac
  [ ${#SERVER_HOSTS[@]} -lt "$SERVERS" ] && SERVER_HOSTS+=("$h")
done

echo
echo "== ${#REACHABLE[@]} reachable host(s); base port $BASE_PORT (override with --base-port)"
if [ ${#SERVER_HOSTS[@]} -lt 3 ]; then
  echo "Fewer than 3 usable server hosts: the replicas of a shard cannot be on different machines."
  echo
  echo "Most likely passwordless ssh between cluster machines is not set up yet. Run once:"
  echo "  ls ~/.ssh/id_ed25519.pub || ssh-keygen -t ed25519 -N \"\" -f ~/.ssh/id_ed25519"
  echo "  cat ~/.ssh/id_ed25519.pub >> ~/.ssh/authorized_keys; chmod 600 ~/.ssh/authorized_keys"
  echo "and run this script again (or pass --hosts with machines you can reach)."
  echo
  echo "No ssh at all? Run every experiment on this one machine instead (no ssh needed, ~6 min):"
  echo "  bash scripts/experiments/run_all.sh config/local.conf results/local --quick"
  exit 1
fi
if [ ${#SERVER_HOSTS[@]} -lt "$SERVERS" ]; then
  echo "NOTE: only ${#SERVER_HOSTS[@]} server hosts available (wanted $SERVERS); nodes will share hosts round-robin,"
  echo "      but the 3 replicas of each shard are still on 3 different machines."
fi
if [ -n "$OUT_CONFIG" ]; then
  bash "$ROOT/scripts/gen_config.sh" --shards 3 --replicas 3 --base-port "$BASE_PORT" \
    --hosts "${SERVER_HOSTS[*]}" -o "$OUT_CONFIG"
  cat <<EOF

Next steps (run from this machine, $(hostname -s 2>/dev/null || hostname), which drives the experiments):

  cd $ROOT
  bash scripts/cluster.sh $OUT_CONFIG start && bash scripts/cluster.sh $OUT_CONFIG status
  bash scripts/cluster.sh $OUT_CONFIG stop
  bash scripts/experiments/run_all.sh $OUT_CONFIG results/khoury --quick   # ~6 min smoke run
  bash scripts/experiments/run_all.sh $OUT_CONFIG results/khoury-full      # full run, ~45 min
EOF
  exit 0
fi
cat <<EOF

Suggested next steps (run from this machine, $(hostname -s 2>/dev/null || hostname), which acts as the client/bench driver):

  cd $ROOT
  bash scripts/gen_config.sh --shards 3 --replicas 3 --base-port $BASE_PORT \\
      --hosts "${SERVER_HOSTS[*]}" \\
      -o config/khoury.conf
  bash scripts/cluster.sh config/khoury.conf start && bash scripts/cluster.sh config/khoury.conf status
  bash scripts/cluster.sh config/khoury.conf stop
  bash scripts/experiments/run_all.sh config/khoury.conf results/khoury --quick   # ~6 min smoke run
  bash scripts/experiments/run_all.sh config/khoury.conf results/khoury-full      # full run, ~45 min
EOF
