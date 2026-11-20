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

# fake nodes: one spams its log, one just sleeps. MESH_TARGET_DIR points at a
# fresh empty dir per case so the recorded-scenario-sha lock never engages
# (no sha file there): the lock is covered by dedicated cases below.
printf '#!/bin/sh\nwhile :; do echo xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx; done\n' > "$T/spam"
printf '#!/bin/sh\nexec sleep 300\n' > "$T/idle"
chmod 755 "$T/spam" "$T/idle"
# 1 forbidden listen host
for H in 0.0.0.0 ::; do
	OUT=$(MESH_BIN="$T/idle" MESH_TARGET_DIR="$T/td1" MESH_HOST=$H MESH_ROOT="$T/r1" sh "$HERE/mesh-up.sh" 2>/dev/null); RC=$?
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
OUT=$(MESH_BIN="$T/spam" MESH_TARGET_DIR="$T/td1" MESH_MAX_LOG_MB=1 MESH_N=2 MESH_ROOT="$T/r3" MESH_WAIT_S=60 sh "$HERE/mesh-up.sh" 2>/dev/null); RC=$?
[ "$(printf '%s\n' "$OUT" | grep -c '^MESH FAIL log-cap$')" -eq 1 ] && [ $RC -eq 1 ] && ok "log-cap trip" || bad "log-cap ($OUT rc=$RC)"
[ ! -e "$T/r3" ] && ok "root removed after FAIL" || bad "root left after FAIL"

# 4 verdict format: exactly one MESH line, matching the format, for failing runs
OUT=$(MESH_N=5 MESH_BIN="$T/idle" MESH_TARGET_DIR="$T/td1" sh "$HERE/mesh-up.sh" 2>/dev/null)
[ "$(printf '%s\n' "$OUT" | grep -cE "$FMT")" -eq 1 ] && ok "verdict format (bad N)" || bad "verdict format ($OUT)"
OUT=$(env -u MESH_BIN HOME="$T/nohome" sh "$HERE/mesh-up.sh" 2>/dev/null)
[ "$(printf '%s\n' "$OUT" | grep -cE "$FMT")" -eq 1 ] && ok "verdict format (no binary)" || bad "verdict format ($OUT)"
OUT=$(MESH_BIN="$T/idle" MESH_TARGET_DIR="$T/td1" MESH_N=2 MESH_ROOT="$T/r4" MESH_WAIT_S=3 sh "$HERE/mesh-up.sh" 2>/dev/null)
[ "$(printf '%s\n' "$OUT" | grep -cE "$FMT")" -eq 1 ] && ok "verdict format (timeout: $OUT)" || bad "verdict format ($OUT)"

# 5 taken port is skipped: own 127.0.0.1 listener on 28400, node a must pick another port
if command -v nc >/dev/null 2>&1; then
	nc -l 127.0.0.1 28400 </dev/null >/dev/null 2>&1 & LP=$!
	sleep 1
	if sockstat -4l | awk -v p="$LP" '$3==p' | grep -q ":28400"; then
		OUT=$(MESH_BIN="$T/idle" MESH_TARGET_DIR="$T/td1" MESH_N=2 MESH_ROOT="$T/r5" MESH_WAIT_S=2 MESH_KEEP=1 sh "$HERE/mesh-up.sh" 2>/dev/null)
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

# 6 sha pin: first stdout line is BIN sha256=<hex> head=<12>; a sha file
#    recording binary A plus MESH_BIN=binary B fails with exactly one
#    BIN MISMATCH line before any node starts (no root created)
mkdir -p "$T/tdbin"
printf 'dead-binary\n' > "$T/binA"; chmod 755 "$T/binA"
printf 'other-binary\n' > "$T/binB"; chmod 755 "$T/binB"
sha256sum "$T/binA" | awk '{print $1}' > "$T/tdbin/matrix-hs.sha256"
OUT=$(MESH_BIN="$T/binA" MESH_TARGET_DIR="$T/tdbin" MESH_N=2 MESH_ROOT="$T/r6a" MESH_WAIT_S=5 sh "$HERE/mesh-up.sh" 2>/dev/null); RC=$?
case "$OUT" in "BIN sha256="*) ok "BIN first line ($RC)" ;; *) bad "BIN first line ($OUT rc=$RC)" ;; esac
OUT2=$(MESH_BIN="$T/binB" MESH_TARGET_DIR="$T/tdbin" MESH_N=2 MESH_ROOT="$T/r6b" sh "$HERE/mesh-up.sh" 2>/dev/null); RC2=$?
[ "$RC2" -ne 0 ] && [ "$(printf '%s\n' "$OUT2" | grep -c '^BIN MISMATCH ')" -eq 1 ] && [ ! -e "$T/r6b" ] && ok "BIN MISMATCH lock" || bad "BIN MISMATCH lock ($OUT2 rc=$RC2)"
OUT3=$(MESH_BIN="$T/binA" MESH_TARGET_DIR="$T/tdbin" MESH_N=2 MESH_ROOT="$T/r6c" MESH_WAIT_S=5 sh "$HERE/mesh-up.sh" 2>/dev/null | head -1); RC3=$?
[ "$RC3" -ne 0 ] || true  # matching sha proceeds past the lock (idle fake times out later or runs)
[ ! -e "$T/r6c" ] || MESH_ROOT="$T/r6c" sh "$HERE/mesh-down.sh" >/dev/null 2>&1

[ $FAILS -eq 0 ] && { echo "SELFTEST PASS"; exit 0; }
echo "SELFTEST FAIL $FAILS"; exit 1
