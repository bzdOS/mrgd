#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/dev-selftest-selftest.sh
# PURPOSE: Self-test of `dev.sh selftest`, on fixtures in its own mktemp dir only: an unclassified
#          *selftest.sh is a FAIL, rc != 0 is a FAIL, rc 0 without the expected final line is a FAIL,
#          a skip row prints its reason, PARTIAL for full with a skip, fast ignores full rows.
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
mkdir -p "$R/scripts" "$W/t" "$W/log" "$W/tmp"
printf 'echo working\necho GOOD-LINE\n' > "$R/scripts/ok-selftest.sh"
printf 'echo GOOD-LINE\nexit 1\n' > "$R/scripts/rc-selftest.sh"
printf 'echo no final line here\n' > "$R/scripts/nolast-selftest.sh"
printf 'echo GOOD-LINE\n' > "$R/scripts/unlisted-selftest.sh"
printf 'echo must not run\nexit 1\n' > "$R/scripts/skipme-selftest.sh"
printf 'echo FULL-LINE\n' > "$R/scripts/fullonly-selftest.sh"

# sd:start
#   purpose: run dev.sh selftest with a fixture root and table; output in $W/out, rc in $W/rc
#   input:   $1 table file, $2 tier
# sd:end
sd() {
	TMPDIR="$W/tmp" DEV_TARGET_ROOT="$W/t" DEV_LOCK_FILE="$W/lock" DEV_LOG_DIR="$W/log" \
		DEV_SELFTEST_ROOT="$R" DEV_SELFTEST_TABLE="$1" sh "$HERE/dev.sh" selftest "$2" > "$W/out" 2>&1
	echo $? > "$W/rc"
}

# bad table: rc != 0, no final line, unlisted file, a skip row
cat > "$W/bad.tab" <<'EOT'
fast|scripts/ok-selftest.sh|^GOOD-LINE$|
fast|scripts/rc-selftest.sh|^GOOD-LINE$|
fast|scripts/nolast-selftest.sh|^GOOD-LINE$|
full|scripts/fullonly-selftest.sh|^FULL-LINE$|
skip|scripts/skipme-selftest.sh||fixture reason text
EOT
sd "$W/bad.tab" full
[ "$(cat "$W/rc")" = 1 ]; chk $? bad-rc
grep -q 'FAIL scripts/unlisted-selftest.sh: not classified' "$W/out"; chk $? unclassified-fails
grep -q 'FAIL scripts/rc-selftest.sh secs=[0-9]* (rc=1)' "$W/out"; chk $? rc-fails
grep -q 'FAIL scripts/nolast-selftest.sh .*no final line' "$W/out"; chk $? nolast-fails
grep -q 'skip scripts/skipme-selftest.sh: fixture reason text' "$W/out"; chk $? skip-printed
grep -q 'ok scripts/ok-selftest.sh' "$W/out"; chk $? ok-listed
[ "$(tail -n 1 "$W/out")" = "SELFTEST verdict=FAIL tier=full ran=4 fail=3 skip=1" ]; chk $? bad-summary

# good table (every file listed): full with a skip is PARTIAL, fast is PASS and does not run full rows
cat > "$W/good.tab" <<'EOT'
fast|scripts/ok-selftest.sh|^GOOD-LINE$|
fast|scripts/unlisted-selftest.sh|^GOOD-LINE$|
full|scripts/fullonly-selftest.sh|^FULL-LINE$|
skip|scripts/skipme-selftest.sh||fixture reason text
skip|scripts/rc-selftest.sh||another reason
skip|scripts/nolast-selftest.sh||third reason
EOT
sd "$W/good.tab" full
[ "$(cat "$W/rc")" = 0 ]; chk $? good-full-rc
[ "$(tail -n 1 "$W/out")" = "SELFTEST verdict=PARTIAL tier=full ran=3 fail=0 skip=3" ]; chk $? good-full-summary
sd "$W/good.tab" fast
[ "$(cat "$W/rc")" = 0 ]; chk $? good-fast-rc
[ "$(tail -n 1 "$W/out")" = "SELFTEST verdict=PASS tier=fast ran=2 fail=0 skip=3" ]; chk $? good-fast-summary
! grep -q fullonly "$W/out"; chk $? fast-skips-full-rows

# bad tier is rc 2
sd "$W/good.tab" medium
[ "$(cat "$W/rc")" = 2 ]; chk $? bad-tier-rc

# scratch dirs are gone after a run
[ -z "$(ls "$W/tmp" 2>/dev/null)" ] ; chk $? no-leftovers

if [ -z "$FAILS" ]; then echo "DEV-SELFTEST-SELFTEST verdict=PASS cases=unclassified,rc,nolast,skip,partial,fast"; exit 0; fi
echo "DEV-SELFTEST-SELFTEST verdict=FAIL failed:$FAILS"; cat "$W/out" >&2
exit 1
