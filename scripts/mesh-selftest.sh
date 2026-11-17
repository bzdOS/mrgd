#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/mesh-selftest.sh
# PURPOSE: Self-test of mesh-up.sh and mesh-down.sh with fake binaries (no real node): forbidden listen
#          host rejected, pid-file-only kill, log-cap trip, verdict format.
# DEPENDENCIES: sh, sleep, mktemp, kill
# PUBLIC_API: script; exit 0 all checks pass, 1 otherwise
# END_AI_HEADER
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
T=$(mktemp -d "${TMPDIR:-/tmp}/meshtest.XXXXXX")
BYS=""
cleanup() { [ -z "$BYS" ] || kill "$BYS" 2>/dev/null; rm -rf "$T"; }
trap cleanup EXIT
FAILS=0
ok() { echo "ok   $1"; }
bad() { echo "FAIL $1"; FAILS=$((FAILS + 1)); }
FMT='^MESH (PASS|FAIL) [^ ].*$'

# fake nodes: one spams its log, one just sleeps
printf '#!/bin/sh\nwhile :; do echo xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx; done\n' > "$T/spam"
printf '#!/bin/sh\nexec sleep 300\n' > "$T/idle"
chmod 755 "$T/spam" "$T/idle"

# 1 forbidden listen host
for H in 0.0.0.0 ::; do
	OUT=$(MESH_BIN="$T/idle" MESH_HOST=$H MESH_ROOT="$T/r1" sh "$HERE/mesh-up.sh" 2>/dev/null); RC=$?
	[ "$OUT" = "MESH FAIL forbidden-listen-host" ] && [ $RC -eq 1 ] && [ ! -e "$T/r1" ] && ok "forbidden host $H rejected" || bad "forbidden host $H ($OUT rc=$RC)"
done

# 2 pid-file-only kill: a bystander and a fake node with a pid file
sleep 300 & BYS=$!
R="$T/r2"; mkdir -p "$R/a"; : > "$R/.mesh-marker"
sleep 300 & NODE=$!
echo $NODE > "$R/a/pid"
MESH_ROOT=$R sh "$HERE/mesh-down.sh" >/dev/null 2>&1; RC=$?
sleep 1
if [ $RC -eq 0 ] && ! kill -0 $NODE 2>/dev/null && kill -0 $BYS 2>/dev/null && [ ! -e "$R" ]; then ok "pid-file-only kill"; else bad "pid-file-only kill rc=$RC"; fi
kill $NODE 2>/dev/null
# refusal without marker
mkdir -p "$T/r2b"; MESH_ROOT="$T/r2b" sh "$HERE/mesh-down.sh" >/dev/null 2>&1; RC=$?
[ $RC -eq 2 ] && [ -d "$T/r2b" ] && ok "mesh-down refuses non-mesh dir" || bad "mesh-down marker refusal rc=$RC"

# 3 log cap trip (1 MB cap, spamming fake) and no leftover root
OUT=$(MESH_BIN="$T/spam" MESH_MAX_LOG_MB=1 MESH_N=2 MESH_ROOT="$T/r3" MESH_WAIT_S=60 sh "$HERE/mesh-up.sh" 2>/dev/null); RC=$?
[ "$OUT" = "MESH FAIL log-cap" ] && [ $RC -eq 1 ] && ok "log-cap trip" || bad "log-cap ($OUT rc=$RC)"
[ ! -e "$T/r3" ] && ok "root removed after FAIL" || bad "root left after FAIL"

# 4 verdict format: exactly one MESH line, matching the format, for failing runs
OUT=$(MESH_N=5 MESH_BIN="$T/idle" sh "$HERE/mesh-up.sh" 2>/dev/null)
[ "$(printf '%s\n' "$OUT" | grep -cE "$FMT")" -eq 1 ] && ok "verdict format (bad N)" || bad "verdict format ($OUT)"
OUT=$(env -u MESH_BIN sh "$HERE/mesh-up.sh" 2>/dev/null)
[ "$(printf '%s\n' "$OUT" | grep -cE "$FMT")" -eq 1 ] && ok "verdict format (no binary)" || bad "verdict format ($OUT)"
OUT=$(MESH_BIN="$T/idle" MESH_N=2 MESH_ROOT="$T/r4" MESH_WAIT_S=3 sh "$HERE/mesh-up.sh" 2>/dev/null)
[ "$(printf '%s\n' "$OUT" | grep -cE "$FMT")" -eq 1 ] && ok "verdict format (timeout: $OUT)" || bad "verdict format ($OUT)"

# 5 taken port is skipped: own 127.0.0.1 listener on 28400, node a must pick another port
if command -v nc >/dev/null 2>&1; then
	nc -l 127.0.0.1 28400 </dev/null >/dev/null 2>&1 & LP=$!
	sleep 1
	if sockstat -4l | awk -v p="$LP" '$3==p' | grep -q ":28400"; then
		OUT=$(MESH_BIN="$T/idle" MESH_N=2 MESH_ROOT="$T/r5" MESH_WAIT_S=2 MESH_KEEP=1 sh "$HERE/mesh-up.sh" 2>/dev/null)
		HA=$(sed -n "s/.*MATRIX_HS_LISTEN='127.0.0.1:\([0-9]*\)'.*/\1/p" "$T/r5/a/node.env")
		[ -n "$HA" ] && [ "$HA" != 28400 ] && ok "taken port 28400 skipped (a uses $HA)" || bad "taken port not skipped (a=$HA)"
		MESH_ROOT="$T/r5" sh "$HERE/mesh-down.sh" >/dev/null 2>&1
	else
		bad "test listener did not bind 28400"
	fi
	kill "$LP" 2>/dev/null
else
	bad "nc missing"
fi

[ $FAILS -eq 0 ] && { echo "SELFTEST PASS"; exit 0; }
echo "SELFTEST FAIL $FAILS"; exit 1
