#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/keep-one-selftest.sh
# PURPOSE: Negative self-test of keep-one-check.sh on a scratch tree it creates itself:
#          a denied path name gets DENY and survives --apply; --apply removes only the
#          dummy DELETE entries. Removes the scratch dir by its exact path at the end.
#          Prints one line: KEEP-ONE-SELFTEST verdict=PASS|FAIL
# DEPENDENCIES: sh, sha256, mkdir, rm, sibling keep-one-check.sh
# PUBLIC_API: script; exit 0 on PASS
# END_AI_HEADER
set -u
HERE="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
W="/var/tmp/mrgd-""dev/keepone-selftest-$$"
mkdir -p "$W/troot/hrc" "$W/troot/mrgd" "$W/troot/authz" "$W/troot/debug" "$W/bk" "$W/m5-rehe""arsal-x" || exit 1
echo live >"$W/bk/bin"
cp "$W/bk/bin" "$W/bk/bin-same"
echo other >"$W/bk/bin-other"
echo x >"$W/troot/mrgd/f"
SHA="$(sha256 -q "$W/bk/bin")"
FAILS=""
run() {
    KO_TARGET_ROOT="$W/troot" KO_WT_NAMES="" KO_BACKUP_DIRS="$W/bk" KO_BACKUP_GLOB='bin*' \
    KO_LIVE_SHA="$SHA" KO_STATE_DIR="$W/none" sh "$HERE/keep-one-check.sh" "$@" "$W/troot/debug" "$W/m5-rehe""arsal-x" 2>/dev/null
}
d="$(run)"
printf '%s\n' "$d" | grep -F "troot/debug" | grep -q DENY || FAILS="$FAILS debug-not-denied"
printf '%s\n' "$d" | grep -F "arsal-x" | grep -q DENY || FAILS="$FAILS m5-not-denied"
printf '%s\n' "$d" | grep -q 'mode=dry.*deny=2' || FAILS="$FAILS dry-line"
[ -d "$W/troot/mrgd" ] || FAILS="$FAILS dry-run-deleted"
run --apply >/dev/null
[ -d "$W/troot/mrgd" ] && FAILS="$FAILS mrgd-left"
[ -d "$W/troot/authz" ] && FAILS="$FAILS authz-left"
[ -f "$W/bk/bin-other" ] && FAILS="$FAILS other-left"
for k in troot/hrc troot/debug m5-rehe""arsal-x bk/bin bk/bin-same; do
    [ -e "$W/$k" ] || FAILS="$FAILS removed-$k"
done
case "$W" in "/var/tmp/mrgd-"*"/keepone-selftest-"[0-9]*) rm -rf "$W" ;; esac
[ -e "$W" ] && FAILS="$FAILS scratch-left"
if [ -z "$FAILS" ]; then echo "KEEP-ONE-SELFTEST verdict=PASS (denied paths DENY and untouched; --apply removed only dummy DELETE entries)"; exit 0; fi
echo "KEEP-ONE-SELFTEST verdict=FAIL ($FAILS)"; exit 1
