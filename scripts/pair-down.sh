#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/pair-down.sh
# PURPOSE: Stop the copy node(s) started by pair-up.sh: kills only the pids recorded in its own pidfiles.
#          Local pair mode (PAIR_LOCAL=1) stops node B first, then node A, and can purge both data copies.
# DEPENDENCIES: sh, sudo, kill, ps
# PUBLIC_API: script (env: PAIR_DIR*, PAIR_PURGE=1 to also delete the node data, PAIR_CLEAN=1 for the single clean node, PAIR_LOCAL=1 for
#             the two-node layout <PAIR_DIR>/a and <PAIR_DIR>/b)
# END_AI_HEADER

# pair-down.sh — stop the copy node. PAIR_DIR is the same work dir as for pair-up.sh.
set -u
[ -n "${PAIR_DIR:-}" ] || { echo "pair-down: PAIR_DIR is required" >&2; exit 2; }

# stop_one:start
#   purpose: stop the process named by one pidfile, kill -9 after 20 s, remove the pidfile
#   input:   $1 work dir holding the pidfile named pid
#   output:  one line on stdout; returns 2 on a malformed pidfile
#   sideEffects: signals exactly the pid in that pidfile
# stop_one:end
stop_one() {
	PF="$1/pid"
	[ -f "$PF" ] || [ -n "$(sudo ls "$PF" 2>/dev/null)" ] || { echo "pair-down: no pidfile in $1, nothing to do"; return 0; }
	PID=$(sudo cat "$PF")
	case $PID in ''|*[!0-9]*) echo "pair-down: bad pidfile" >&2; return 2 ;; esac
	# daemon(8) pidfile may hold the supervisor pid; kill that pid only (it forwards to its child)
	sudo kill "$PID" 2>/dev/null
	n=0
	while ps -p "$PID" >/dev/null 2>&1 && [ $n -lt 20 ]; do sleep 1; n=$((n + 1)); done
	ps -p "$PID" >/dev/null 2>&1 && sudo kill -9 "$PID"
	sudo rm -f "$PF"
	echo "pair-down: stopped pid=$PID"
}

if [ "${PAIR_LOCAL:-0}" = 1 ]; then
	RC=0
	for _n in b a; do stop_one "$PAIR_DIR/$_n" || RC=$?; done
	if [ "${PAIR_PURGE:-0}" = 1 ]; then
		sudo rm -rf "$PAIR_DIR/a/data" "$PAIR_DIR/b/data" "$PAIR_DIR/a/node.env" "$PAIR_DIR/b/node.env" "$PAIR_DIR/a/log" "$PAIR_DIR/b/log" "$PAIR_DIR/test.psk"
		echo "pair-down: purged node data and test keys"
	fi
	exit "$RC"
fi
if [ "${PAIR_CLEAN:-0}" = 1 ]; then
	# clean mode: the node runs as the calling user, no sudo; stops only the pid in its own pidfile
	PF="$PAIR_DIR/pid"
	if [ ! -f "$PF" ]; then echo "pair-down: no pidfile in $PAIR_DIR, nothing to do"; RC=0
	else
		PID=$(cat "$PF"); case $PID in ""|*[!0-9]*) echo "pair-down: bad pidfile" >&2; exit 2 ;; esac
		kill "$PID" 2>/dev/null; n=0
		while ps -p "$PID" >/dev/null 2>&1 && [ $n -lt 20 ]; do sleep 1; n=$((n + 1)); done
		ps -p "$PID" >/dev/null 2>&1 && kill -9 "$PID"
		rm -f "$PF"; echo "pair-down: stopped pid=$PID"; RC=0
	fi
	[ "${PAIR_PURGE:-0}" = 1 ] && { rm -rf "$PAIR_DIR/data" "$PAIR_DIR/node.env" "$PAIR_DIR/log"; echo "pair-down: purged node data"; }
	exit "$RC"
fi
stop_one "$PAIR_DIR"; RC=$?
[ "${PAIR_PURGE:-0}" = 1 ] && sudo rm -rf "$PAIR_DIR/data" "$PAIR_DIR/node.env"
exit "$RC"
