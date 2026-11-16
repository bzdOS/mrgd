#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/pair-down.sh
# PURPOSE: Stop the copy node started by pair-up.sh: kills only the pid recorded in its own pidfile.
# DEPENDENCIES: sh, sudo, kill, ps
# PUBLIC_API: script (env: PAIR_DIR*, PAIR_PURGE=1 to also delete the copied data)
# END_AI_HEADER

# pair-down.sh — stop the copy node. PAIR_DIR is the same work dir as for pair-up.sh.
set -u
[ -n "${PAIR_DIR:-}" ] || { echo "pair-down: PAIR_DIR is required" >&2; exit 2; }
PF="$PAIR_DIR/pid"
[ -f "$PF" ] || [ -n "$(sudo ls "$PF" 2>/dev/null)" ] || { echo "pair-down: no pidfile, nothing to do"; exit 0; }
PID=$(sudo cat "$PF")
case $PID in ''|*[!0-9]*) echo "pair-down: bad pidfile" >&2; exit 2 ;; esac
# daemon(8) pidfile may hold the supervisor pid; kill that pid only (it forwards to its child)
sudo kill "$PID" 2>/dev/null
n=0
while ps -p "$PID" >/dev/null 2>&1 && [ $n -lt 20 ]; do sleep 1; n=$((n + 1)); done
ps -p "$PID" >/dev/null 2>&1 && sudo kill -9 "$PID"
sudo rm -f "$PF"
[ "${PAIR_PURGE:-0}" = 1 ] && sudo rm -rf "$PAIR_DIR/data" "$PAIR_DIR/node.env"
echo "pair-down: stopped pid=$PID"
