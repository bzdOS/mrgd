#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/dev-series-selftest.sh
# PURPOSE: Self-test of `dev.sh series <filter> <N>`, without cargo: the test command is replaced by a
#          stub through DEV_SERIES_CMD, everything lives in its own mktemp dir. Cases: all green (N journal
#          lines and a summary), red on run k (stop, summary with rc != 0), bad N (rc 2), empty filter (rc 2).
# DEPENDENCIES: sh, mktemp, grep, wc, sibling dev.sh
# PUBLIC_API: script, no arguments; last line "DEV-SERIES-SELFTEST verdict=PASS|FAIL ...", rc 0|1
# END_AI_HEADER
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
W=$(mktemp -d "${TMPDIR:-/tmp}/devseries-self.XXXXXX") || exit 2
trap 'rm -rf "$W"' EXIT
FAILS=""
chk() { [ "$1" = 0 ] || FAILS="$FAILS $2"; }
mkdir -p "$W/t" "$W/tmp"

# sr:start
#   purpose: run dev.sh series with a fresh log dir; output in $W/out, rc in $W/rc, journal in $W/log/series.log
#   input:   $1 stub command, rest = series arguments
# sr:end
sr() {
	sr_cmd="$1"
	shift
	rm -rf "$W/log" "$W/count"
	: > "$W/count"
	TMPDIR="$W/tmp" DEV_TARGET_ROOT="$W/t" DEV_LOCK_FILE="$W/lock" DEV_LOG_DIR="$W/log" \
		DEV_SERIES_CMD="$sr_cmd" SERIES_COUNT="$W/count" sh "$HERE/dev.sh" series "$@" > "$W/out" 2>&1
	echo $? > "$W/rc"
}
# stub: counts runs in the file; fails on run number $FAIL_AT (unset = never), with rc 3
OKSTUB='echo x >> "$SERIES_COUNT"'
REDSTUB='echo x >> "$SERIES_COUNT"; [ "$(wc -l < "$SERIES_COUNT" | tr -d " ")" -ne 3 ] || exit 3'

# all green
sr "$OKSTUB" fname 4
[ "$(cat "$W/rc")" = 0 ]; chk $? green-rc
[ "$(grep -c '^series fname run=[0-9]*/4 rc=0 secs=[0-9]*$' "$W/log/series.log")" = 4 ]; chk $? green-lines
[ "$(tail -n 1 "$W/out")" = "series fname: passed=4/4 rc=0" ]; chk $? green-summary
[ "$(wc -l < "$W/count" | tr -d ' ')" = 4 ]; chk $? green-ran-4

# red on the third run
sr "$REDSTUB" fname 5
[ "$(cat "$W/rc")" = 3 ]; chk $? red-rc
[ "$(grep -c '^series fname run=[0-9]*/5 rc=[0-9]* secs=[0-9]*$' "$W/log/series.log")" = 3 ]; chk $? red-lines
grep -q '^series fname run=3/5 rc=3 secs=[0-9]*$' "$W/log/series.log"; chk $? red-line-3
[ "$(tail -n 1 "$W/out")" = "series fname: passed=2/5 rc=3" ]; chk $? red-summary
[ "$(wc -l < "$W/count" | tr -d ' ')" = 3 ]; chk $? red-stopped

# bad N: rc 2, nothing run
for bad in 0 -1 abc 1.5 "" 12345678901; do
	sr "$OKSTUB" fname "$bad"
	[ "$(cat "$W/rc")" = 2 ]; chk $? "bad-n-rc[$bad]"
	grep -q 'N must be an integer >= 1' "$W/out"; chk $? "bad-n-msg[$bad]"
	[ ! -s "$W/count" ]; chk $? "bad-n-noruns[$bad]"
done
sr "$OKSTUB" fname
[ "$(cat "$W/rc")" = 2 ]; chk $? missing-n-rc

# empty filter: rc 2, nothing run
sr "$OKSTUB" "" 2
[ "$(cat "$W/rc")" = 2 ]; chk $? empty-filter-rc
grep -q 'filter must be non-empty' "$W/out"; chk $? empty-filter-msg
[ ! -s "$W/count" ]; chk $? empty-filter-noruns

if [ -z "$FAILS" ]; then echo "DEV-SERIES-SELFTEST verdict=PASS cases=green,red,bad-n,empty-filter"; exit 0; fi
echo "DEV-SERIES-SELFTEST verdict=FAIL failed:$FAILS"; cat "$W/out" >&2
exit 1
