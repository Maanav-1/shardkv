#!/usr/bin/env bash
# Control a ShardKV cluster described by a config file (local or distributed).
#
#   scripts/cluster.sh CONFIG start [ID...]   start nodes (default: all) and wait until they answer
#   scripts/cluster.sh CONFIG stop            stop every node of this config
#   scripts/cluster.sh CONFIG kill ID...      kill -9 the given node(s)
#   scripts/cluster.sh CONFIG restart ID...   kill -9 (if running) and start again
#   scripts/cluster.sh CONFIG status          shardkv_ctl status
#   scripts/cluster.sh CONFIG wipe            delete data dirs + logs of every node (nodes must be stopped)
#   scripts/cluster.sh CONFIG logs DIR        copy every node's log into DIR/node-<id>.log
#
# A node whose host is 127.0.0.1 / localhost / this machine's hostname is handled
# locally; every other node over "ssh -o BatchMode=yes <host>". The project
# directory must be at the same absolute path on every host (true on Khoury: the
# home directory is NFS-shared). Data lives in <param data_root>/node<id>
# (default /tmp/shardkv-$USER), logs in $SKV_LOG_ROOT/<config-name>/node-<id>.log
# (default SKV_LOG_ROOT=/tmp/shardkv-$USER-logs): both on the local disk of each host.
#
# Environment: SKV_START_TIMEOUT (seconds, default 30), SKV_LOG_LEVEL (default info).
set -euo pipefail

usage() { sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
[ $# -ge 2 ] || usage

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CTL="$ROOT/bin/shardkv_ctl"
SERVER="$ROOT/bin/shardkv_server"
[ -f "$1" ] || { echo "cluster.sh: config file '$1' not found" >&2; exit 2; }
CONFIG="$(cd "$(dirname "$1")" && pwd)/$(basename "$1")"
CMD="$2"
shift 2

USER_NAME="${USER:-$(id -un)}"
LOG_ROOT="${SKV_LOG_ROOT:-/tmp/shardkv-$USER_NAME-logs}"
CFG_NAME="$(basename "$CONFIG" .conf)"
LOGDIR="$LOG_ROOT/$CFG_NAME"
START_TIMEOUT="${SKV_START_TIMEOUT:-30}"
LOG_LEVEL="${SKV_LOG_LEVEL:-info}"

# ---- parse the config -------------------------------------------------------
declare -a NODE_HOST NODE_SHARD NODE_PORT
DATA_ROOT="/tmp/shardkv-$USER_NAME"
while read -r kind a b c d _; do
  case "$kind" in
    node) NODE_SHARD[$a]="$b"; NODE_HOST[$a]="$c"; NODE_PORT[$a]="$d" ;;
    param) [ "$a" = "data_root" ] && DATA_ROOT="$b" ;;
  esac
done < <(sed 's/#.*//' "$CONFIG")
NUM_NODES=${#NODE_HOST[@]}
[ "$NUM_NODES" -gt 0 ] || { echo "cluster.sh: no nodes in $CONFIG" >&2; exit 2; }
ALL_IDS=$(seq 0 $((NUM_NODES - 1)))

# ---- helpers ------------------------------------------------------------------
THIS_HOSTS=" 127.0.0.1 localhost $(hostname 2>/dev/null || true) $(hostname -s 2>/dev/null || true) $(hostname -f 2>/dev/null || true) "
is_local() { case "$THIS_HOSTS" in *" $1 "*) return 0 ;; *) return 1 ;; esac; }

# run_on HOST SCRIPT: run a bash script on HOST (locally or via ssh). The script
# is fed on stdin to "bash -s" so it works whatever the remote login shell is.
run_on() {
  local host="$1" script="$2"
  if is_local "$host"; then
    printf '%s\n' "$script" | bash -s
  else
    printf '%s\n' "$script" | ssh -o BatchMode=yes -o StrictHostKeyChecking=no -o ConnectTimeout=10 \
      "$host" bash -s
  fi
}

q() { printf '%q' "$1"; }

valid_id() {
  [[ "$1" =~ ^[0-9]+$ ]] && [ "$1" -lt "$NUM_NODES" ] || { echo "cluster.sh: bad node id '$1'" >&2; exit 2; }
}

# pgrep/pkill pattern for one node, or for all nodes of this config (id empty).
# The "[s]" keeps the pattern from matching the shell that runs pkill.
pattern() {
  if [ -n "${1:-}" ]; then
    echo "[s]hardkv_server --config $CONFIG --id $1 --log-level"
  else
    echo "[s]hardkv_server --config $CONFIG --id "
  fi
}

# distinct hosts of a list of ids, in order of first appearance
hosts_of() {
  local id seen=" " h
  for id in "$@"; do
    h="${NODE_HOST[$id]}"
    case "$seen" in *" $h "*) ;; *) seen="$seen$h "; echo "$h" ;; esac
  done
}

# ids (from the list) placed on a host
ids_on() {
  local host="$1" id
  shift
  for id in "$@"; do [ "${NODE_HOST[$id]}" = "$host" ] && echo "$id"; done
  return 0
}

# Prints the ids (from the list) that do not answer shardkv_ctl status.
down_ids() {
  local out
  out="$("$CTL" --config "$CONFIG" status 2>/dev/null || true)"
  local id
  for id in "$@"; do
    if ! printf '%s\n' "$out" | awk -v id="$id" '$1 == id && $4 != "DOWN" { ok = 1 } END { exit ok ? 0 : 1 }'; then
      echo "$id"
    fi
  done
}

# ---- commands -----------------------------------------------------------------
cmd_start() {
  local ids=("$@")
  [ ${#ids[@]} -gt 0 ] || ids=($ALL_IDS)
  local id host script
  for id in "${ids[@]}"; do valid_id "$id"; done
  [ -x "$SERVER" ] || { echo "cluster.sh: $SERVER not found - run make first" >&2; exit 1; }
  for host in $(hosts_of "${ids[@]}"); do
    # (the server is started as a simple background command so that no shell
    # lingers around it holding the ssh session's stdout/stderr open)
    script="mkdir -p $(q "$LOGDIR") && cd $(q "$ROOT") || exit 1"
    for id in $(ids_on "$host" "${ids[@]}"); do
      script="$script
if pgrep -f $(q "$(pattern "$id")") >/dev/null; then
  echo \"node $id already running on $host\"
else
  setsid nohup $(q "$SERVER") --config $(q "$CONFIG") --id $id --log-level $LOG_LEVEL >> $(q "$LOGDIR/node-$id.log") 2>&1 < /dev/null &
fi"
    done
    run_on "$host" "$script" || { echo "cluster.sh: failed to start nodes on $host" >&2; exit 1; }
  done
  # wait until every started node answers status
  local deadline=$((SECONDS + START_TIMEOUT)) down
  while :; do
    down="$(down_ids "${ids[@]}")"
    [ -z "$down" ] && break
    if [ $SECONDS -ge $deadline ]; then
      echo "cluster.sh: ERROR: node(s) $(echo $down) did not come up within ${START_TIMEOUT}s" >&2
      for id in $down; do
        echo "--- last lines of node $id log (${NODE_HOST[$id]}:$LOGDIR/node-$id.log):" >&2
        run_on "${NODE_HOST[$id]}" "tail -n 5 $(q "$LOGDIR/node-$id.log") 2>/dev/null" >&2 || true
      done
      exit 1
    fi
    sleep 0.3
  done
  echo "started node(s) $(echo "${ids[@]}") ($(basename "$CONFIG"))"
}

cmd_kill() {
  [ $# -gt 0 ] || { echo "cluster.sh: kill needs node id(s)" >&2; exit 2; }
  local id host script
  for id in "$@"; do valid_id "$id"; done
  for host in $(hosts_of "$@"); do
    script=""
    for id in $(ids_on "$host" "$@"); do
      script="$script
pkill -9 -f $(q "$(pattern "$id")") || true
for i in \$(seq 50); do pgrep -f $(q "$(pattern "$id")") >/dev/null || break; sleep 0.1; done"
    done
    run_on "$host" "$script"
  done
  echo "killed node(s) $*"
}

cmd_stop() {
  local host script
  script="pkill -TERM -f $(q "$(pattern)") || true
for i in 1 2 3 4 5 6 7 8 9 10; do pgrep -f $(q "$(pattern)") >/dev/null || exit 0; sleep 0.2; done
pkill -9 -f $(q "$(pattern)") || true"
  for host in $(hosts_of $ALL_IDS); do
    run_on "$host" "$script" || echo "cluster.sh: warning: could not stop nodes on $host" >&2
  done
  echo "stopped all nodes of $(basename "$CONFIG")"
}

cmd_wipe() {
  local host script id rc=0
  for host in $(hosts_of $ALL_IDS); do
    script="if pgrep -f $(q "$(pattern)") >/dev/null; then echo \"cluster.sh: nodes still running on $host - run stop first\" >&2; exit 1; fi"
    for id in $(ids_on "$host" $ALL_IDS); do
      script="$script
rm -rf $(q "$DATA_ROOT/node$id") $(q "$LOGDIR/node-$id.log")"
    done
    run_on "$host" "$script" || rc=1
  done
  [ $rc -eq 0 ] || exit 1
  echo "wiped data dirs ($DATA_ROOT/node*) and logs ($LOGDIR) of all nodes"
}

cmd_logs() {
  [ $# -eq 1 ] || { echo "cluster.sh: logs needs an output directory" >&2; exit 2; }
  local dir="$1" id rc=0
  mkdir -p "$dir"
  for id in $ALL_IDS; do
    if ! run_on "${NODE_HOST[$id]}" "cat $(q "$LOGDIR/node-$id.log")" > "$dir/node-$id.log" 2>/dev/null; then
      echo "cluster.sh: ERROR: could not collect the log of node $id from ${NODE_HOST[$id]}" >&2
      rm -f "$dir/node-$id.log"
      rc=1
    fi
  done
  echo "collected logs into $dir"
  return $rc
}

case "$CMD" in
  start) cmd_start "$@" ;;
  stop) cmd_stop ;;
  kill) cmd_kill "$@" ;;
  restart) cmd_kill "$@" >/dev/null; cmd_start "$@" ;;
  status) exec "$CTL" --config "$CONFIG" status ;;
  wipe) cmd_wipe ;;
  logs) cmd_logs "$@" ;;
  *) echo "cluster.sh: unknown command '$CMD'" >&2; usage ;;
esac
