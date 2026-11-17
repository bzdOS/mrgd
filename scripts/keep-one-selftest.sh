#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/keep-one-selftest.sh
# PURPOSE: Negative self-test of keep-one-check.sh on a scratch tree it creates itself:
#          denied path names get DENY and survive --apply; a binary named by a dummy config is
#          SKIP; a dummy worktree with a live cwd (a sleep started here) is SKIP, as are a dirty
#          and an unmerged one; report-only dir files are REPORT and survive; --apply removes only
#          the dummy DELETE entries. Kills only its own sleep pid and removes the scratch dir by its
#          exact path at the end. Prints one line: KEEP-ONE-SELFTEST verdict=PASS|FAIL
# DEPENDENCIES: sh, git, sleep, sha256, mkdir, rm, sibling keep-one-check.sh
# PUBLIC_API: script; exit 0 on PASS
# END_AI_HEADER
set -u
HERE="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
W="/var/tmp/mrgd-""dev/keepone-selftest-$$"
SP=""
FAILS=""

# cleanup:start
#   purpose: kill only the sleep started by this test and remove the scratch dir by its exact path
#   input:   SP, W
#   output:  none
#   sideEffects: signals pid SP; deletes W
# cleanup:end
cleanup() {
    [ -n "$SP" ] && kill "$SP" 2>/dev/null
    case "$W" in "/var/tmp/mrgd-"*"/keepone-selftest-"[0-9]*) rm -rf "$W" ;; esac
}
trap cleanup EXIT

mkdir -p "$W/troot/hrc" "$W/troot/mrgd" "$W/troot/authz" "$W/troot/debug" "$W/rep" "$W/state" \
    "$W/refs/localpair-x" "$W/wt" "$W/m5-rehe""arsal-x" || exit 1
echo live >"$W/rep/bin"
echo old >"$W/rep/bin-old"
echo live >"$W/state/bin-same"
echo other >"$W/state/bin-other"
echo ref >"$W/state/bin-ref"
echo x >"$W/troot/mrgd/f"
echo "run $W/state/bin-ref now" >"$W/refs/localpair-x/run.sh"
SHA="$(sha256 -q "$W/rep/bin")"
G="git -c user.name=t -c user.email=t@t"
$G init -q -b main "$W/main" && $G -C "$W/main" commit -q --allow-empty -m x || exit 1
for n in wt1 wt2 wt3 wt4; do $G -C "$W/main" worktree add -q -b "br-$n" "$W/wt/$n" || exit 1; done
echo d >"$W/wt/wt3/dirty"
$G -C "$W/wt/wt4" commit -q --allow-empty -m unmerged
mkdir -p "$W/troot/hrc/debug/incremental" "$W/troot/hrc/release/incremental" "$W/troot/hrc/debug/deps"
echo i >"$W/troot/hrc/debug/incremental/f"
echo i >"$W/troot/hrc/release/incremental/f"
( cd "$W/wt/wt1" && exec sleep 600 ) &
SP=$!
sleep 1

LB=0
run() {
    KO_LIVE_BUILD="$LB" \
    KO_TARGET_ROOT="$W/troot" KO_WT_ROOT="$W/wt" KO_WT_NAMES="wt1 wt2 wt3 wt4" KO_MAIN_REPO="$W/main" \
    KO_BACKUP_DIRS="$W/rep $W/state" KO_REPORT_DIRS="$W/rep" KO_BACKUP_GLOB='bin*' \
    KO_REF_ROOTS="$W/refs" KO_CRONTAB_FILE="$W/none" KO_LIVE_SHA="$SHA" KO_STATE_DIR="$W/state" \
    sh "$HERE/keep-one-check.sh" "$@" "$W/troot/debug" "$W/m5-rehe""arsal-x" 2>/dev/null
}
act() { printf '%s\n' "$1" | grep -F "$2" | grep -q " $3 " || FAILS="$FAILS $2-not-$3"; }
# live-build case (injected, no real process involved): incremental must be SKIP
LB=1
l="$(run)"
act "$l" hrc/debug/incremental SKIP
act "$l" hrc/release/incremental SKIP
# no live build: incremental is DELETE
LB=0
d="$(run)"
act "$d" hrc/debug/incremental DELETE
act "$d" hrc/release/incremental DELETE
act "$d" troot/debug DENY
act "$d" arsal-x DENY
act "$d" state/bin-ref SKIP
act "$d" wt/wt1 SKIP
act "$d" wt/wt3 SKIP
act "$d" wt/wt4 SKIP
act "$d" wt/wt2 DELETE
act "$d" rep/bin-old REPORT
act "$d" state/bin-other DELETE
act "$d" state/bin-same KEEP
printf '%s\n' "$d" | grep -q 'mode=dry.*deny=2' || FAILS="$FAILS dry-line"
[ -d "$W/troot/mrgd" ] || FAILS="$FAILS dry-run-deleted"
LB=1
run --apply >/dev/null
[ -d "$W/troot/hrc/debug/incremental" ] || FAILS="$FAILS live-apply-removed-incremental"
LB=0
run --apply >/dev/null
run --apply >/dev/null
for k in troot/hrc/debug/incremental troot/hrc/release/incremental troot/mrgd troot/authz state/bin-other wt/wt2; do
    [ -e "$W/$k" ] && FAILS="$FAILS $k-left"
done
for k in troot/hrc troot/hrc/debug/deps troot/debug m5-rehe""arsal-x rep/bin rep/bin-old state/bin-same state/bin-ref wt/wt1 wt/wt3 wt/wt4; do
    [ -e "$W/$k" ] || FAILS="$FAILS removed-$k"
done
kill "$SP" 2>/dev/null; SP=""
cleanup
[ -e "$W" ] && FAILS="$FAILS scratch-left"
if [ -z "$FAILS" ]; then echo "KEEP-ONE-SELFTEST verdict=PASS (DENY, REPORT, referenced and live-cwd trees SKIP; --apply removed only dummy DELETE entries)"; exit 0; fi
echo "KEEP-ONE-SELFTEST verdict=FAIL ($FAILS)"; exit 1
