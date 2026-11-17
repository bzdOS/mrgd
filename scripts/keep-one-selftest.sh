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
# DEPENDENCIES: sh, git, sleep, sha256, mkdir, rm, sibling keep-one-check.sh
# PUBLIC_API: script; exit 0 on PASS
# END_AI_HEADER
set -u
HERE="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
W="/var/tmp/mrgd-""dev/keepone-selftest-$$"
SP=""
T=""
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
    case "$T" in */ko-selftest.*) rm -rf "$T" ;; esac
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
kill "$SP" 2>/dev/null; SP=""
cleanup
[ -e "$T" ] && FAILS="$FAILS scratch-b-left"
[ -e "$W" ] && FAILS="$FAILS scratch-left"
if [ -z "$FAILS" ]; then echo "KEEP-ONE-SELFTEST verdict=PASS (DENY, REPORT, referenced and live-cwd trees SKIP; --apply removed only dummy DELETE entries; --auto stops on every violated condition, applies only inside the allow file)"; exit 0; fi
echo "KEEP-ONE-SELFTEST verdict=FAIL ($FAILS)"; exit 1
