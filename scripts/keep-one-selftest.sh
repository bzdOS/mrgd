#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/keep-one-selftest.sh
# PURPOSE: Negative self-test of keep-one-check.sh on a scratch tree it creates itself:
#          denied path names get DENY and survive --apply; a binary named by a dummy config is
#          SKIP; a dummy worktree with a live cwd (a sleep started here) is SKIP, as are a dirty
#          and an unmerged one; report-only dir files are REPORT and survive; --apply removes only
#          the dummy DELETE entries. Part B (mktemp -d) tests --auto: positive case, and one
#          negative case per condition (path outside the allow file, deny>0, live build,
#          service home hit, tree-local target outside the list, missing/loose/symlink/".."
#          allow file); the apply verdict is taken after the removal. Kills only its own sleep pid and removes the scratch dir by its
#          exact path at the end. Prints one line: KEEP-ONE-SELFTEST verdict=PASS|FAIL
#          Part C tests the over-cap rule on its own mktemp dir (cap lowered by env, small files):
#          over cap -> profile DELETE, under cap -> no row, live build or held lock -> SKIP,
#          the sibling dir outside the shared target is never listed; kills only its own sleep.
#          Part D: apply has no sudo (grep on its body); an unremovable path (chmod on its parent, mktemp
#          dir, no root) stays, line "apply: FAILED", verdict FAIL, rc != 0; "listed via sudo" shows only
#          on REPORT rows (stub sudo in PATH), and a DELETE-capable dir never reaches the stub.
# DEPENDENCIES: sh, git, sleep, sha256, mkdir, rm, sibling keep-one-check.sh
# PUBLIC_API: script; exit 0 on PASS
# END_AI_HEADER
set -u
HERE="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
W="/var/tmp/mrgd-""dev/keepone-selftest-$$"
SP=""
T=""
C=""
LP=""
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
    case "$T" in */ko-selftest.*) chmod -R u+rwx "$T" 2>/dev/null; rm -rf "$T" ;; esac
    [ -n "$LP" ] && kill "$LP" 2>/dev/null
    case "$C" in */ko-selftest.*) rm -rf "$C" ;; esac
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

# ---- Part B: --auto, on its own mktemp dir; hooks are honored only inside it ----
T="$(mktemp -d -t ko-selftest)" || exit 1
T="$(realpath "$T")"
mkdir -p "$T/bk" "$T/refs" "$T/wt" "$T/main"
: >"$T/none"
AL="$T/allow"
# fx: recreate the three removable dummies (old target, trunk-local target, worktree-local target)
fx() {
    mkdir -p "$T/troot/hrc" "$T/troot/mrgd" "$T/main/target" "$T/wt/w1/target"
    echo x >"$T/troot/mrgd/f"; echo x >"$T/main/target/f"; echo x >"$T/wt/w1/target/f"
}
# al: write the allow file with the given prefixes, mode 600
al() { rm -f "$AL"; : >"$AL"; for p in "$@"; do printf '%s\n' "$p" >>"$AL"; done; chmod 600 "$AL"; }
LB2=0
SVC=""
ALF="$AL"
ra() {
    KO_SELFTEST=1 KO_SELFTEST_ROOT="$T" KO_TEST_ALLOW_FILE="$ALF" KO_TEST_SVC_HOME="$SVC" KO_LIVE_BUILD="$LB2" \
    KO_TARGET_ROOT="$T/troot" KO_WT_ROOT="$T/wt" KO_WT_NAMES="" KO_MAIN_REPO="$T/main" \
    KO_BACKUP_DIRS="$T/bk" KO_REPORT_DIRS="" KO_BACKUP_GLOB='bin*' \
    KO_REF_ROOTS="$T/refs" KO_CRONTAB_FILE="$T/none" KO_LIVE_SHA=x KO_STATE_DIR="$T/bk" \
    sh "$HERE/keep-one-check.sh" "$@" 2>/dev/null
}
# left: all three dummies still present
left() { [ -d "$T/outside" ] || [ "$n" != outside ] || return 1; [ -d "$T/troot/mrgd" ] && [ -d "$T/main/target" ] && [ -d "$T/wt/w1/target" ]; }
# neg: a stop case. $1 name, $2 expected text, rest args to ra; nothing may be deleted
neg() {
    n="$1"; want="$2"; shift 2
    fx
    o="$(ra "$@")"; rc=$?
    printf '%s\n' "$o" | grep -qF "$want" || FAILS="$FAILS $n-msg"
    [ "$rc" -ne 0 ] || [ "$n" = live ] || FAILS="$FAILS $n-rc"
    left || FAILS="$FAILS $n-deleted"
    printf '%s\n' "$o" | grep -q 'mode=dry' || FAILS="$FAILS $n-notdry"
    printf '%s\n' "$o" | grep -F "$T/main/target" | grep -q ' DELETE .*tree-local target, policy: shared only' || [ "$n" = live ] || FAILS="$FAILS $n-nodryrow"
}
# dry-run without --auto: the tree-local rows are DELETE and nothing is removed
fx; al "$T"
o="$(ra)"
printf '%s\n' "$o" | grep -F "$T/main/target" | grep -q ' DELETE .*tree-local target, policy: shared only' || FAILS="$FAILS dry-trunk-target"
printf '%s\n' "$o" | grep -F "$T/wt/w1/target" | grep -q ' DELETE ' || FAILS="$FAILS dry-wt-target"
left || FAILS="$FAILS dry-deleted"
# negatives
mkdir -p "$T/outside"; al "$T/troot" "$T/wt" "$T/main";           neg outside "стоп, вне белого списка" --auto "$T/outside"
al "$T/troot" "$T/wt";                     neg treelocal "стоп, вне белого списка: $T/main/target" --auto
mkdir -p "$T/troot/debug"; al "$T/troot" "$T/wt" "$T/main"; neg deny "стоп, deny=" --auto "$T/troot/debug"
al "$T/troot" "$T/wt" "$T/main"; LB2=1;    neg live "пропуск, живая сборка" --auto; LB2=0
al "$T/troot" "$T/wt" "$T/main"; SVC="$T/wt"; neg svc "стоп, затронут каталог сервиса" --auto; SVC=""
ALF="$T/missing";                          neg nofile "стоп, нет белого списка" --auto
ALF="$AL"; al "$T/troot" "$T/wt" "$T/main"; chmod 666 "$AL"; neg loose "стоп, нет белого списка" --auto
al "$T/troot" "$T/wt" "$T/main"; ln -sf "$AL" "$T/link"; ALF="$T/link"; neg symlink "стоп, нет белого списка" --auto; ALF="$AL"
al "$T/troot/../main" "$T/wt" "$T/troot";  neg dotdot "стоп, нет белого списка" --auto
al;                                        neg empty "стоп, нет белого списка" --auto
# the hook must not reach outside the test root
ALF="/etc/passwd";                         neg hookout "стоп, нет белого списка" --auto; ALF="$AL"
# positive: everything inside the list, nothing denied, no live build
fx; al "$T/troot" "$T/wt" "$T/main"
o="$(ra --auto)"; rc=$?
[ "$rc" -eq 0 ] || FAILS="$FAILS pos-rc"
for k in troot/mrgd main/target wt/w1/target; do [ -e "$T/$k" ] && FAILS="$FAILS pos-$k-left"; done
[ -d "$T/troot/hrc" ] || FAILS="$FAILS pos-removed-keep"
printf '%s\n' "$o" | grep -F "$T/main/target" | grep -q ' DELETE ' || FAILS="$FAILS pos-table"
# verdict after the removal: fresh scan has nothing left to delete
printf '%s\n' "$o" | tail -n 1 | grep -q 'verdict=PASS mode=apply .*would_free_gb=0.0 deny=0 .*freed_gb=' || FAILS="$FAILS pos-after-line"

# ---- Part C: over-cap rule, on its own mktemp dir; the cap is lowered by env here only ----
C="$(mktemp -d -t ko-selftest)" || exit 1
C="$(realpath "$C")"
mkdir -p "$C/troot/hrc/debug/deps" "$C/troot/hrc/debug/incremental" "$C/troot/debug/deps" "$C/wt" "$C/bk" "$C/refs" "$C/state"
: >"$C/none"
dd if=/dev/zero of="$C/troot/hrc/debug/deps/big" bs=1024 count=2048 2>/dev/null
dd if=/dev/zero of="$C/troot/debug/deps/other" bs=1024 count=2048 2>/dev/null
echo i >"$C/troot/hrc/debug/incremental/f"
LB3=0
CAPV=0.001
rc3() {
    KEEP_ONE_CAP_GB="$CAPV" KO_LIVE_BUILD="$LB3" \
    KO_TARGET_ROOT="$C/troot" KO_WT_ROOT="$C/wt" KO_WT_NAMES="" KO_CAND_TARGETS="" KO_MAIN_REPO="$C/main" \
    KO_BACKUP_DIRS="$C/bk" KO_REPORT_DIRS="" KO_BACKUP_GLOB='bin*' \
    KO_REF_ROOTS="$C/refs" KO_CRONTAB_FILE="$C/none" KO_LIVE_SHA=x KO_STATE_DIR="$C/state" \
    sh "$HERE/keep-one-check.sh" "$@" 2>/dev/null
}
# over the cap: the profile is DELETE with the fixed reason; the sibling dir is not listed at all
o="$(rc3)"
printf '%s\n' "$o" | grep -F "$C/troot/hrc/debug" | grep -v incremental | grep -q ' DELETE .*over cap, rebuildable build profile' || FAILS="$FAILS cap-over-not-delete"
printf '%s\n' "$o" | grep -qF "$C/troot/debug" && FAILS="$FAILS cap-sibling-listed"
printf '%s\n' "$o" | grep -F "$C/troot/hrc/debug/incremental" | grep -q ' DELETE ' && FAILS="$FAILS cap-nested-double"
[ -d "$C/troot/hrc/debug" ] || FAILS="$FAILS cap-dry-deleted"
# under the cap: no profile row, nothing removed
CAPV=1
o="$(rc3)"
printf '%s\n' "$o" | grep -F "$C/troot/hrc/debug" | grep -v incremental | grep -q 'over cap' && FAILS="$FAILS cap-under-row"
# a live build (injected) or a held lock: SKIP, even over the cap
CAPV=0.001
LB3=1
o="$(rc3)"
printf '%s\n' "$o" | grep -F "$C/troot/hrc/debug" | grep -v incremental | grep -q ' SKIP .*over cap' || FAILS="$FAILS cap-live-not-skip"
LB3=0
: >"$C/state/accept.lock"
( exec sleep 600 ) <"$C/state/accept.lock" &
LP=$!
sleep 1
o="$(rc3)"
printf '%s\n' "$o" | grep -F "$C/troot/hrc/debug" | grep -v incremental | grep -q ' SKIP .*lock is held' || FAILS="$FAILS cap-lock-not-skip"
rc3 --apply >/dev/null
[ -d "$C/troot/hrc/debug" ] || FAILS="$FAILS cap-skip-applied"
kill "$LP" 2>/dev/null; wait "$LP" 2>/dev/null
# free again: apply removes the profile, the sibling survives, the verdict after the removal is PASS
o="$(rc3 --apply)"
[ -e "$C/troot/hrc/debug" ] && FAILS="$FAILS cap-apply-left"
[ -d "$C/troot/debug/deps" ] || FAILS="$FAILS cap-sibling-removed"
printf '%s\n' "$o" | tail -n 1 | grep -q 'verdict=PASS mode=apply' || FAILS="$FAILS cap-after-verdict"

# ---- Part D: no elevation in apply; a path the own user cannot remove is FAIL ----
# the apply function body has no sudo at all
b="$(awk '/^do_apply\(\) \{/{f=1} f{print} f&&/^\}/{exit}' "$HERE/keep-one-check.sh")"
[ -n "$b" ] || FAILS="$FAILS apply-body-missing"
printf '%s\n' "$b" | grep -qi sudo && FAILS="$FAILS apply-has-sudo"
# the mark text is built in one place only (definition + add_row), outside comments
[ "$(grep -v '^[[:space:]]*#' "$HERE/keep-one-check.sh" | grep -c 'SUDO_MARK')" = 2 ] || FAILS="$FAILS mark-spread"
if [ "$(id -u)" = 0 ]; then
    echo "keep-one-selftest: root, chmod-based cases skipped" >&2
else
    # unremovable path: parent without write permission, in the mktemp dir; rights restored after
    D="$T/d"
    mkdir -p "$D/ro"; echo x >"$D/ro/victim"; chmod 555 "$D/ro"
    o="$(ra --apply "$D/ro/victim")"; rc=$?
    chmod 755 "$D/ro"
    [ "$rc" -ne 0 ] || FAILS="$FAILS unremovable-rc"
    [ -e "$D/ro/victim" ] || FAILS="$FAILS unremovable-gone"
    printf '%s\n' "$o" | grep -qF "apply: FAILED $D/ro/victim" || FAILS="$FAILS unremovable-line"
    printf '%s\n' "$o" | tail -n 1 | grep -q 'verdict=FAIL mode=apply' || FAILS="$FAILS unremovable-verdict"
    # a plain removable path still works in the same mode
    echo y >"$D/ok"
    o="$(ra --apply "$D/ok")"; rc=$?
    [ -e "$D/ok" ] && FAILS="$FAILS removable-left"
    # "listed via sudo": a stub sudo (stand-in for elevation, same user) is put first in PATH. The
    # report-only dir is unreadable until the stub runs; the state dir is unreadable too, but a
    # DELETE-capable dir must never reach the stub.
    mkdir -p "$T/shim" "$T/srep" "$T/sst"
    echo a >"$T/srep/bin-a"; echo b >"$T/sst/bin-b"
    printf '%s\n' '#!/bin/sh' '[ "$1" = -n ] && shift' 'echo "$*" >>"$SHIMLOG"' \
        'case "$*" in *"$SHIMREP"*) chmod -R u+rwx "$SHIMREP" ;; esac' 'exec "$@"' >"$T/shim/sudo"
    chmod 755 "$T/shim/sudo"; : >"$T/shim/log"
    chmod 000 "$T/srep" "$T/sst"
    o="$(PATH="$T/shim:$PATH" SHIMLOG="$T/shim/log" SHIMREP="$T/srep" \
        KO_SELFTEST=1 KO_SELFTEST_ROOT="$T" KO_LIVE_BUILD=0 \
        KO_TARGET_ROOT="$T/troot" KO_WT_ROOT="$T/wt" KO_WT_NAMES="" KO_MAIN_REPO="$T/main" \
        KO_BACKUP_DIRS="$T/srep $T/sst" KO_REPORT_DIRS="$T/srep" KO_BACKUP_GLOB='bin*' \
        KO_REF_ROOTS="$T/refs" KO_CRONTAB_FILE="$T/none" KO_LIVE_SHA=x KO_STATE_DIR="$T/sst" \
        sh "$HERE/keep-one-check.sh" 2>/dev/null)"
    chmod 755 "$T/srep" "$T/sst"
    printf '%s\n' "$o" | grep -F "$T/srep/bin-a" | grep -q ' REPORT .*(listed via sudo)' || FAILS="$FAILS mark-missing-on-report"
    printf '%s\n' "$o" | grep -F '(listed via sudo)' | grep -qv ' REPORT ' && FAILS="$FAILS mark-on-nonreport"
    grep -qF "$T/sst" "$T/shim/log" && FAILS="$FAILS sudo-reached-delete-dir"
    [ -s "$T/shim/log" ] || FAILS="$FAILS stub-never-used"
    # without elevation (no stub) the mark never shows
    o="$(ra)"
    printf '%s\n' "$o" | grep -qF '(listed via sudo)' && FAILS="$FAILS mark-without-sudo"
fi

kill "$SP" 2>/dev/null; SP=""
cleanup
case "$C" in */ko-selftest.*) rm -rf "$C" ;; esac
[ -e "$C" ] && FAILS="$FAILS scratch-c-left"
[ -e "$T" ] && FAILS="$FAILS scratch-b-left"
[ -e "$W" ] && FAILS="$FAILS scratch-left"
if [ -z "$FAILS" ]; then echo "KEEP-ONE-SELFTEST verdict=PASS (DENY, REPORT, referenced and live-cwd trees SKIP; --apply removed only dummy DELETE entries; --auto stops on every violated condition, applies only inside the allow file)"; exit 0; fi
echo "KEEP-ONE-SELFTEST verdict=FAIL ($FAILS)"; exit 1
