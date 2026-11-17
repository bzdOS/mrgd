#!/bin/sh
# tests-line-selftest.sh: proves the "tests: N passed / M failed (lib rc=R failed=F)" line
# of dev.sh reports a failing --lib test (failed>0, rc!=0, non-zero exit) and stays green
# on a clean log. Feeds canned cargo logs to `dev.sh tests-line`; no cargo, no repo tests.
# Output: TESTSLINE-SELFTEST verdict=PASS|FAIL neg=FAIL|PASS pos=PASS|FAIL
REPO="$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)"
D=$(mktemp -d "${TMPDIR:-/tmp}/tlself.XXXXXX") || exit 2
trap 'rm -rf "$D"' EXIT
export DEV_LOG_DIR="$D/logs"

cat >"$D/all-ok.log" <<'L'
running 3 tests
test result: ok. 3 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out
L
cat >"$D/lib-ok.log" <<'L'
test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out
L
cat >"$D/lib-bad.log" <<'L'
test a::b ... FAILED
test result: FAILED. 4 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out
L

# Negative: a failing --lib test (rc=101) must turn the line and the exit red.
neg_out="$(sh "$REPO/scripts/dev.sh" tests-line "$D/all-ok.log" "$D/lib-bad.log" 0 101 2>/dev/null)"
neg_rc=$?
neg=PASS
case "$neg_out" in
    *"1 failed"*"lib rc=101 failed=1"*) [ "$neg_rc" -ne 0 ] && neg=FAIL ;;
esac
# Positive: clean logs must stay green.
pos_out="$(sh "$REPO/scripts/dev.sh" tests-line "$D/all-ok.log" "$D/lib-ok.log" 0 0 2>/dev/null)"
pos_rc=$?
pos=FAIL
case "$pos_out" in
    "tests: 3 passed / 0 failed (lib rc=0 failed=0)") [ "$pos_rc" -eq 0 ] && pos=PASS ;;
esac
verdict=FAIL
[ "$neg" = FAIL ] && [ "$pos" = PASS ] && verdict=PASS
rm -rf "$D"
echo "TESTSLINE-SELFTEST verdict=$verdict neg=$neg pos=$pos"
[ "$verdict" = PASS ]
