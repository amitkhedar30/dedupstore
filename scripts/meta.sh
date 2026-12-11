#!/usr/bin/env bash
# Manage a local metadata group (replicated snapshot records) of 3 dedup meta nodes.
#   scripts/meta.sh start [i]   start all three, or only node i
#   scripts/meta.sh stop [i]    stop gracefully (SIGTERM)
#   scripts/meta.sh kill i      crash node i (SIGKILL)
#   scripts/meta.sh status      show which nodes are running
#   scripts/meta.sh reset       kill all, delete all meta data
#   scripts/meta.sh addrs       print the value for DEDUP_META
set -euo pipefail

BIN="${BIN:-$HOME/dev/dedupstore/bin/dedup}"
BASE="${BASE:-$HOME/dedup-data/meta}"
RUN="${RUN:-/tmp/dedup-meta}"
PORT0="${PORT0:-7101}"
N=3

addrs() {
  local out="" i
  for ((i = 0; i < N; i++)); do out+="${out:+,}127.0.0.1:$((PORT0 + i))"; done
  echo "$out"
}

pidfile() { echo "$RUN/meta$1.pid"; }

running() {
  local pf
  pf=$(pidfile "$1")
  [ -f "$pf" ] && kill -0 "$(cat "$pf")" 2>/dev/null
}

start_node() {
  local i=$1
  mkdir -p "$BASE/meta$i" "$RUN"
  if running "$i"; then
    echo "meta$i already running"
    return 0
  fi
  nohup "$BIN" meta "$i" "$BASE/meta$i" "$(addrs)" >"$RUN/meta$i.log" 2>&1 &
  echo $! >"$(pidfile "$i")"
  sleep 0.5
  if ! running "$i"; then
    echo "meta$i exited right after starting; its log ($RUN/meta$i.log):" >&2
    tail -5 "$RUN/meta$i.log" >&2
    echo "(is $BIN built from this source? run: make build)" >&2
    exit 1
  fi
  echo "meta$i started (pid $!, port $((PORT0 + i)))"
}

signal_node() {
  local i=$1 sig=$2
  if running "$i"; then
    kill -"$sig" "$(cat "$(pidfile "$i")")"
    echo "meta$i: sent $sig"
  else
    echo "meta$i not running"
  fi
  rm -f "$(pidfile "$i")"
}

cmd=${1:-}
idx=${2:-}

case "$cmd" in
  start)
    if [ -n "$idx" ]; then start_node "$idx"; else for ((i = 0; i < N; i++)); do start_node "$i"; done; fi ;;
  stop)
    if [ -n "$idx" ]; then signal_node "$idx" TERM; else for ((i = 0; i < N; i++)); do signal_node "$i" TERM; done; fi ;;
  kill)
    [ -n "$idx" ] || { echo "usage: $0 kill <i>"; exit 2; }
    running "$idx" || { echo "meta$idx is not running, so there is nothing to kill" >&2; exit 1; }
    signal_node "$idx" KILL ;;
  status)
    for ((i = 0; i < N; i++)); do
      if running "$i"; then echo "meta$i: running (pid $(cat "$(pidfile "$i")"))"; else echo "meta$i: stopped"; fi
    done ;;
  reset)
    for ((i = 0; i < N; i++)); do signal_node "$i" KILL >/dev/null; done
    rm -rf "$BASE"
    echo "meta data deleted" ;;
  addrs) addrs ;;
  *)
    echo "usage: $0 start [i] | stop [i] | kill i | status | reset | addrs"
    exit 2 ;;
esac
