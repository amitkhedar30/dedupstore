#!/usr/bin/env bash
# Demo: backups keep working while metadata nodes are killed.
# Needs the dedup binary (make build), scripts/cluster.sh and scripts/meta.sh.
#   scripts/demo-meta.sh [srcdir]
# Everything it does is printed; it stops at the first command that fails.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
BIN="${BIN:-$HOME/dev/dedupstore/bin/dedup}"
export BIN
SRC="${1:-$HOME/dev/dedupstore/internal}"
OUT="$(mktemp -d)"
REPO="$(mktemp -d)"   # only used for the local pieces; snapshot records live in the meta group

step() { printf '\n== %s\n' "$*"; }

"$HERE/cluster.sh" reset >/dev/null
"$HERE/meta.sh" reset >/dev/null
"$HERE/meta.sh" start
export DEDUP_META
DEDUP_META="$("$HERE/meta.sh" addrs)"
NODES="$("$HERE/cluster.sh" spec)"
sleep 1

step "backup 1, all metadata nodes up"
"$BIN" cluster-backup "$REPO" "$SRC" "$NODES"

step "crash metadata node 0 (SIGKILL), backup 2"
"$HERE/meta.sh" kill 0
"$BIN" cluster-backup "$REPO" "$SRC" "$NODES"

step "restart node 0, crash node 1, backup 3"
"$HERE/meta.sh" start 0
sleep 1
"$HERE/meta.sh" kill 1
"$BIN" cluster-backup "$REPO" "$SRC" "$NODES"

step "crash node 2 as well: no majority, the backup must say it does not know, not claim success"
"$HERE/meta.sh" kill 2
DEDUP_META_TIMEOUT=2s "$BIN" cluster-backup "$REPO" "$SRC" "$NODES" || echo "(exit $? as expected)"

step "restart all three from their logs and list"
"$HERE/meta.sh" start
sleep 2
"$BIN" list "$REPO"

step "restore the newest snapshot and compare"
ID="$("$BIN" list "$REPO" | tail -1)"
"$BIN" cluster-restore "$REPO" "$ID" "$OUT/restored" "$NODES"
diff -r "$SRC" "$OUT/restored" && echo "restored tree is identical to the source"

step "garbage-collection dry run over the replicated catalog"
"$BIN" gc "$REPO" "$NODES"
