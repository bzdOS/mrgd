#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/dev-selftest-selftest.sh
# PURPOSE: Self-test of `dev.sh selftest`, on fixtures in its own mktemp dir only:
#          fast runs only table-classified fast rows; full globs every *selftest.sh
#          under scripts/ and deploy/bsdos/scripts/; rc != 0 is a FAIL; the last
#          line is "SELFTEST PASS/FAIL <green>/<total> <secs>".
# DEPENDENCIES: sh, mktemp, grep, sibling dev.sh
# PUBLIC_API: script, no arguments; last line "DEV-SELFTEST-SELFTEST verdict=PASS|FAIL ...", rc 0|1
# END_AI_HEADER
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
W=$(mktemp -d "${TMPDIR:-/tmp}/devselftest-self.XXXXXX") || exit 2
trap 'rm -rf "$W"' EXIT
FAILS=""
chk() { [ "$1" = 0 ] || FAILS="$FAILS $2"; }

R="$W/root"
mkdir -p "$R/scripts" "$R/deploy/bsdos/scripts" "$W/t" "$W/log" "$W/tmp"
printf 'echo GOOD-LINE\n' > "$R/scripts/ok-selftest.sh"
printf 'echo GOOD-LINE\nexit 1\n' > "$R/scripts/rc-selftest.sh"
printf 'echo must not run in fast\nexit 1\n' > "$R/scripts/fullonly-selftest.sh"
printf 'echo GOOD-LINE\n' > "$R/deploy/bsdos/scripts/dep-selftest.sh"
printf 'echo must not run\nexit 1\n' > "$R/scripts/skipme-selftest.sh"

# sd:start
#   purpose: run dev.sh selftest with a fixture root and table; output in $W/out, rc in $W/rc
#   input:   $1 table file, $2 tier
# sd:end
sd() {
	TMPDIR="$W/tmp" DEV_TARGET_ROOT="$W/t" DEV_LOCK_FILE="$W/lock" DEV_LOG_DIR="$W/log" \
		DEV_SELFTEST_ROOT="$R" DEV_SELFTEST_TABLE="$1" sh "$HERE/dev.sh" selftest "$2" > "$W/out" 2>&1
	echo $? > "$W/rc"
}

cat > "$W/t.tab" <<'EOT'
fast|scripts/ok-selftest.sh|^GOOD-LINE$|
fast|scripts/rc-selftest.sh|^GOOD-LINE$|
full|scripts/fullonly-selftest.sh|^FULL-LINE$|
skip|scripts/skipme-selftest.sh||fixture skip reason
EOT

# fast: only table fast rows run (full rows and unlisted files are skipped)
sd "$W/t.tab" fast
[ "$(cat "$W/rc")" = 1 ]; chk $? fast-rc
grep -q 'FAIL scripts/rc-selftest.sh secs=[0-9]* rc=1' "$W/out"; chk $? fast-rc-fails
grep -q 'ok scripts/ok-selftest.sh' "$W/out"; chk $? fast-ok-listed
! grep -q fullonly "$W/out"; chk $? fast-skips-full-rows
! grep -q dep-selftest "$W/out"; chk $? fast-skips-untabled
tail -n 1 "$W/out" | grep -Eq '^SELFTEST FAIL 1/2 [0-9]+s$'; chk $? fast-summary

# full: globs both dirs (table ignored for the file set); deploy script runs;
# skip rows are honored (not run, not counted)
sd "$W/t.tab" full
[ "$(cat "$W/rc")" = 1 ]; chk $? full-rc
grep -q 'FAIL scripts/rc-selftest.sh secs=[0-9]* rc=1' "$W/out"; chk $? full-rc-fails
grep -q 'FAIL scripts/fullonly-selftest.sh secs=[0-9]* rc=1' "$W/out"; chk $? full-fullonly-fails
grep -q 'ok deploy/bsdos/scripts/dep-selftest.sh' "$W/out"; chk $? full-covers-deploy
grep -q 'skip scripts/skipme-selftest.sh' "$W/out"; chk $? full-honors-skip
! grep -q 'skipme.*rc=' "$W/out"; chk $? skip-not-run
tail -n 1 "$W/out" | grep -Eq '^SELFTEST FAIL 2/4 [0-9]+s$'; chk $? full-summary

# bad tier is rc 2
sd "$W/t.tab" medium
[ "$(cat "$W/rc")" = 2 ]; chk $? bad-tier-rc

# scratch dirs are gone after a run
[ -z "$(ls "$W/tmp" 2>/dev/null)" ] ; chk $? no-leftovers

if [ -z "$FAILS" ]; then echo "DEV-SELFTEST-SELFTEST verdict=PASS cases=fast,full-deploy,verdict,badtier"; exit 0; fi
echo "DEV-SELFTEST-SELFTEST verdict=FAIL failed:$FAILS"; cat "$W/out" >&2
exit 1
