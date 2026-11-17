#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/pair-clean-selftest.sh
# PURPOSE: Self-test of PAIR_CLEAN mode of pair-up/pair-down. Makes a random test PSK file (0600) in a temp
#          dir, checks refusals (no file, mode 0644, wrong expected sha8, non-loopback listen), brings up
#          one clean node on loopback test ports, checks loopback-only listeners, env mode 0600, absence
#          of the PSK value in all output and logs, sha8 match, then stops only its own pid and cleans up.
# DEPENDENCIES: sh, curl, sockstat, sha256, grep, mktemp, od, base64, sibling pair-up.sh and pair-down.sh
# PUBLIC_API: script (env: PAIR_BIN matrix-hs binary, default $CARGO_TARGET_DIR/debug/matrix-hs);
#             one line "PAIRCLEAN verdict=PASS|FAIL ...", rc 0|1
# END_AI_HEADER

set -u
HERE=$(cd "$(dirname "$0")" && pwd)
BIN=${PAIR_BIN:-${CARGO_TARGET_DIR:-target}/debug/matrix-hs}
W=$(mktemp -d) || exit 1
FAILS=""

# cleanup:start
#   purpose: stop the node of this test (its own pidfile only) and remove the temp dir
#   input:   none
#   output:  none
#   sideEffects: signals the pid in $W/node/pid, deletes $W
# cleanup:end
cleanup() {
	if [ -f "$W/node/pid" ]; then
		PAIR_CLEAN=1 PAIR_DIR="$W/node" PAIR_PURGE=1 sh "$HERE/pair-down.sh" >/dev/null 2>&1
	fi
	rm -rf "$W"
}
trap cleanup EXIT

chk() { [ "$1" = 0 ] || FAILS="$FAILS $2"; }

# free_port:start
#   purpose: first TCP port at or above $1 with no listener
#   input:   $1 start port
#   output:  port on stdout
#   sideEffects: none
# free_port:end
free_port() {
	_p=$1
	while sockstat -4l | awk '{print $6}' | grep -q ":$_p\$"; do _p=$((_p + 1)); done
	echo "$_p"
}
HP=$(free_port 28450)
ZP=$(free_port $((HP + 1)))
[ "$ZP" != "$HP" ] || ZP=$((HP + 2))

umask 077
PSK=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
printf '%s\n' "$PSK" > "$W/psk"; chmod 600 "$W/psk"
printf '%s\n' "$PSK" > "$W/psk644"; chmod 644 "$W/psk644"
SHA8=$(printf '%s' "$PSK" | sha256 -q | cut -c1-8)

run() {
	PAIR_CLEAN=1 PAIR_DIR="$W/node" PAIR_BIN="$BIN" PAIR_SERVER_NAME=clean.test \
		PAIR_LISTEN="127.0.0.1:$HP" PAIR_ZENOH_LISTEN="127.0.0.1:$ZP" "$@" sh "$HERE/pair-up.sh"
}

# refusals: each must be rc 2 and leave no node data
run env PAIR_PSK_FILE="$W/absent" > "$W/o1" 2>&1; [ $? = 2 ]; chk $? refuse-nofile
run env PAIR_PSK_FILE="$W/psk644" > "$W/o2" 2>&1; [ $? = 2 ]; chk $? refuse-mode0644
run env PAIR_PSK_FILE="$W/psk" PAIR_PSK_EXPECT_SHA8=00000000 > "$W/o3" 2>&1; [ $? = 2 ]; chk $? refuse-sha8-mismatch
for BAD in "0.0.0.0:$HP" "[::]:$HP" "127.0.0.2:$HP"; do
	run env PAIR_PSK_FILE="$W/psk" PAIR_LISTEN="$BAD" > "$W/o4" 2>&1; [ $? = 2 ]; chk $? "refuse-listen-$BAD"
done
[ ! -e "$W/node/data" ]; chk $? no-data-after-refusals

# bring up
run env PAIR_PSK_FILE="$W/psk" PAIR_PSK_EXPECT_SHA8="$SHA8" > "$W/up" 2>&1; chk $? up
grep -q "^psk_sha8=$SHA8\$" "$W/up"; chk $? sha8-match
grep -q "ASSERT listeners-loopback-only: ok" "$W/up"; chk $? listeners-assert
PID=$(cat "$W/node/pid" 2>/dev/null)
CH=$(pgrep -P "$PID" | tr '\n' ' ')
BADL=$(sockstat -4l | awk -v ps=" $PID $CH " 'index(ps," "$3" ")>0 && $6 !~ /^127\.0\.0\.1:/{print $6}')
[ -z "$BADL" ]; chk $? listener-only-127
sockstat -4l | awk -v ps=" $PID $CH " 'index(ps," "$3" ")>0{print $6}' | grep -q "^127.0.0.1:$HP\$"; chk $? listener-http-present
[ "$(stat -f %Lp "$W/node/node.env")" = 600 ]; chk $? env-mode-0600
sleep 3
# the PSK value may only be in the 0600 env file and the test input files
LEAK=$(grep -rlF -- "$PSK" "$W" 2>/dev/null | grep -v -e "^$W/psk" -e "^$W/node/node.env\$" || true)
[ -z "$LEAK" ]; chk $? "psk-not-in-logs-or-output($(echo $LEAK | sed "s#$W/##g"))"
for f in "$W"/o* "$W/up"; do ! grep -qF -- "$PSK" "$f"; chk $? psk-not-in-output; done

# down: only its own pid
PAIR_CLEAN=1 PAIR_DIR="$W/node" PAIR_PURGE=1 sh "$HERE/pair-down.sh" > "$W/down" 2>&1; chk $? down
! kill -0 "$PID" 2>/dev/null; chk $? node-stopped
[ ! -e "$W/node/data" ]; chk $? purged

if [ -z "$FAILS" ]; then
	echo "PAIRCLEAN verdict=PASS refusals=6 loopback=ok env=0600 psk_leak=none sha8=$SHA8 http=$HP zenoh=$ZP"
	exit 0
fi
echo "PAIRCLEAN verdict=FAIL failed:$FAILS"
exit 1
