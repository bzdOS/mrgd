#!/bin/sh
# START_AI_HEADER
# MODULE: deploy/bsdos/scripts/install-pf-filler-newsyslog-selftest.sh
# VERSION: 1
# PURPOSE: Selftest of install-pf-filler-newsyslog.sh in a scratch dir.
# INTENT: Prove dry-run, apply, idempotence and every refusal without touching the system.
#
# START_INVARIANTS
# - only ${NSINST_SCRATCH_BASE:-/var/tmp}/nsinst-selftest-<pid> is used (conf dir and log); removed at the end
# - last line: NSINST-SELFTEST verdict=PASS|FAIL
# END_INVARIANTS
#
# START_DEPENDENCIES
# - install-pf-filler-newsyslog.sh in the same directory
# END_DEPENDENCIES
#
# START_PUBLIC_API
# - sh install-pf-filler-newsyslog-selftest.sh  -> rc 0 PASS / 1 FAIL
# END_PUBLIC_API
# END_AI_HEADER
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
S="$HERE/install-pf-filler-newsyslog.sh"
SC=${NSINST_SCRATCH_BASE:-/var/tmp}/nsinst-selftest-$$
mkdir -p "$SC" || { echo "NSINST-SELFTEST verdict=FAIL note=mkdir"; exit 1; }
: > "$SC/pf.log"
T="$SC/pf-filler.conf"
FAILS=0
run() { NEWSYSLOG_CONF_DIR="$SC" PF_FILLER_LOG="${LOGP:-$SC/pf.log}" sh "$S" "$@" >"$SC/out" 2>&1; }
ck() {
  if [ "$2" -eq 0 ]; then echo "ok   $1"; else echo "FAIL $1"; FAILS=$((FAILS+1)); fi
}
mode_of() { stat -f %Lp "$1" 2>/dev/null || stat -c %a "$1"; }

run; rc=$?; ck "dry-run rc0" $rc
[ ! -e "$T" ]; ck "dry-run created nothing" $?
grep -q "$SC/pf.log" "$SC/out"; ck "dry-run shows substituted path" $?

run --apply; rc=$?; ck "apply rc0" $rc
[ -f "$T" ] && [ "$(mode_of "$T")" = 644 ]; ck "apply installed mode 644" $?
grep -q "^$SC/pf.log " "$T"; ck "installed file has real log path" $?
! grep -q "/var/log/pf-filler.log" "$T"; ck "generic path replaced" $?

cp "$T" "$SC/before"
run --apply; rc=$?; ck "apply again rc0" $rc
grep -q "note=already-installed" "$SC/out"; ck "apply again reports already installed" $?
cmp -s "$T" "$SC/before"; ck "apply again unchanged" $?

echo "# local edit" >> "$T"
cp "$T" "$SC/edited"
run --remove; rc=$?; [ $rc -ne 0 ]; ck "remove refuses changed content" $?
cmp -s "$T" "$SC/edited"; ck "changed file kept" $?
run --apply; rc=$?; [ $rc -ne 0 ]; ck "apply refuses differing file" $?
cmp -s "$T" "$SC/edited"; ck "differing file not overwritten" $?
cp "$SC/before" "$T"
echo keep > "$SC/other.conf"
run --remove; rc=$?; ck "remove rc0" $rc
[ ! -e "$T" ]; ck "own file deleted" $?
[ "$(cat "$SC/other.conf")" = keep ]; ck "other file untouched" $?
[ -f "$SC/pf.log" ]; ck "log untouched" $?

LOGP="$SC/nolog.log" run --apply; rc=$?; [ $rc -ne 0 ]; ck "missing log refuses" $?
[ ! -e "$T" ]; ck "missing log installed nothing" $?

rm -rf "$SC"
if [ "$FAILS" -eq 0 ]; then echo "NSINST-SELFTEST verdict=PASS"; exit 0; fi
echo "NSINST-SELFTEST verdict=FAIL fails=$FAILS"; exit 1
