#!/usr/bin/env bash
# Manage a local cluster of dedup chunk nodes.
#   scripts/cluster.sh start [i]   start all nodes, or only node i
#   scripts/cluster.sh stop [i]    stop gracefully (SIGTERM)
#   scripts/cluster.sh kill i      crash node i (SIGKILL)
#   scripts/cluster.sh status      show which nodes are running
#   scripts/cluster.sh reset       kill all nodes, delete all node data, start again
#   scripts/cluster.sh spec        print the node list for cluster-backup
set -euo pipefail

BIN="${BIN:-$HOME/dev/dedupstore/bin/dedup}"
BASE="${BASE:-$HOME/dedup-data/nodes}"
RUN="${RUN:-/tmp/dedup-cluster}"
N="${N:-5}"
PORT0="${PORT0:-7001}"

pidfile() { echo "$RUN/node$1.pid"; }

running() {
  local pf
  pf=$(pidfile "$1")
  [ -f "$pf" ] && kill -0 "$(cat "$pf")" 2>/dev/null
}

start_node() {
  local i=$1
  mkdir -p "$BASE/node$i" "$RUN"
  if running "$i"; then
    echo "node$i already running"
    return 0
  fi
  nohup "$BIN" node "node$i" "$BASE/node$i" "127.0.0.1:$((PORT0 + i))" >"$RUN/node$i.log" 2>&1 &
  echo $! >"$(pidfile "$i")"
  echo "node$i started (pid $!, port $((PORT0 + i)))"
}

signal_node() {
  local i=$1 sig=$2
  if running "$i"; then
    kill -"$sig" "$(cat "$(pidfile "$i")")"
    echo "node$i: sent $sig"
  else
    echo "node$i not running"
  fi
  rm -f "$(pidfile "$i")"
}

cmd=${1:-}
idx=${2:-}

case "$cmd" in
  start)
    if [ -n "$idx" ]; then
      start_node "$idx"
    else
      for ((i = 0; i < N; i++)); do start_node "$i"; done
    fi ;;
  stop)
    if [ -n "$idx" ]; then
      signal_node "$idx" TERM
    else
      for ((i = 0; i < N; i++)); do signal_node "$i" TERM; done
    fi ;;
  kill)
    [ -n "$idx" ] || { echo "usage: $0 kill <node-index>"; exit 1; }
    signal_node "$idx" KILL ;;
  status)
    for ((i = 0; i < N; i++)); do
      if running "$i"; then
        echo "node$i running (pid $(cat "$(pidfile "$i")"))"
      else
        echo "node$i stopped"
      fi
    done ;;
  reset)
    for ((i = 0; i < N; i++)); do signal_node "$i" KILL; done
    sleep 1
    rm -rf "$BASE"
    for ((i = 0; i < N; i++)); do start_node "$i"; done ;;
  spec)
    s=""
    for ((i = 0; i < N; i++)); do s+="${s:+,}node$i=127.0.0.1:$((PORT0 + i))"; done
    echo "$s" ;;
  *)
    sed -n '2,8p' "$0"
    exit 1 ;;
esac