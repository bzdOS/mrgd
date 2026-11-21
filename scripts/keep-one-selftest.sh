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
#          Part F: old worktrees under the worktree root, found without a name list, on a mktemp repo:
#          a clean merged tree (branch and detached) is a candidate of --wt-dry and is removed by
#          --apply; a dirty one, an unmerged one, the protected names and the tree running the script are not.
#          Part G: the protected-trees node file (override KO_PROTECTED_FILE; the selftest points it at its own
#          scratch file): file missing -> refusal in every mode, a listed name (also one from KO_WT_NAMES)
#          is SKIP "protected tree", an unlisted clean merged tree is a candidate, a held accept lock -> SKIP.
#          Part H: the sibling debug profile under the target root (mktemp dir): its incremental dir is
#          DELETE and is removed by --apply; a binary a live process runs from there (a copy of sleep) and
#          an idle matrix-hs-style file are SKIP and survive; deps gets no row and survives; a live build
#          or a live cwd inside incremental -> SKIP. Kills only its own sleeps.
#          Each case prints "ok <name>" or "FAIL <name>" before the verdict line.
# DEPENDENCIES: sh, git, sleep, sha256, mkdir, rm, sibling keep-one-check.sh
# PUBLIC_API: script; exit 0 on PASS
# END_AI_HEADER
set -u
HERE="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
W="$(mktemp -d -t keepone-selftest)" || exit 1
SP=""
T=""
C=""
LP=""
F=""
H=""
HP=""
HQ=""
FAILS=""

# cleanup:start
#   purpose: kill only the sleep started by this test and remove the scratch dir by its exact path
#   input:   SP, W
#   output:  none
#   sideEffects: signals pid SP; deletes W
# cleanup:end
cleanup() {
    [ -n "$SP" ] && kill "$SP" 2>/dev/null
    case "$W" in */keepone-selftest.*) rm -rf "$W" ;; esac
    case "$T" in */ko-selftest.*) chmod -R u+rwx "$T" 2>/dev/null; rm -rf "$T" ;; esac
    [ -n "$LP" ] && kill "$LP" 2>/dev/null
    case "$C" in */ko-selftest.*) rm -rf "$C" ;; esac
    case "$F" in */ko-selftest.*) rm -rf "$F" ;; esac
    [ -n "$HP" ] && kill "$HP" 2>/dev/null
    [ -n "$HQ" ] && kill "$HQ" 2>/dev/null
    case "$H" in */ko-selftest.*) rm -rf "$H" ;; esac
}
trap cleanup EXIT

KO_PROTECTED_FILE="$W/protected.conf"
export KO_PROTECTED_FILE
printf '%s\n' '# protected trees' selftest token-front-test privgate-file >"$KO_PROTECTED_FILE"
mkdir -p "$W/troot/hrc" "$W/troot/mrgd" "$W/troot/authz" "$W/troot/debug" "$W/rep" "$W/state" \
    "$W/refs/localpair-x" "$W/wt" "$W/denied-x" || exit 1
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
    KO_REF_ROOTS="$W/refs" KO_REF_NAMES="localpair" KO_DENY_NAMES="*denied-x*" KO_DENY_DIRS="" \
    KO_CAND_TARGETS="mrgd authz" KO_CRONTAB_FILE="$W/none" KO_LIVE_SHA="$SHA" KO_STATE_DIR="$W/state" \
    sh "$HERE/keep-one-check.sh" "$@" "$W/troot/debug" "$W/denied-x" 2>/dev/null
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
act "$d" denied-x DENY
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
for k in troot/hrc troot/hrc/debug/deps troot/debug denied-x rep/bin rep/bin-old state/bin-same state/bin-ref wt/wt1 wt/wt3 wt/wt4; do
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

# ---- Part E: elevated reads (header + mark), unreadable tables = busy, no environment reads, paths config ----
S2="$T/s2"; mkdir -p "$S2" "$T/bk"
printf '%s\n' '#!/bin/sh' '[ "$1" = -n ] && shift' '[ -e "$S2/sudo-ok" ] || exit 1' 'echo "$*" >>"$S2/sudo.log"' 'ELEV=1 exec "$@"' >"$S2/sudo"
printf '%s\n' '#!/bin/sh' 'echo "$*" >>"$S2/ps.log"' '[ -e "$S2/ps-plain" ] || [ "${ELEV:-}" = 1 ] || exit 1' \
    'case "$*" in "-f -a") printf "PID COMM FD T V FLAGS REF OFFSET PRO NAME\n"; [ -e "$S2/ps-fblind" ] || printf "1 init cwd v d r- - - - /\n" ;;' \
    '"-f 1") [ "${ELEV:-}" = 1 ] || exit 1; printf "PID COMM FD T V FLAGS REF OFFSET PRO NAME\n1 init cwd v d r- - - - /\n" ;;' \
    '"-b -a") printf "PID COMM PATH\n1 init /sbin/init\n" ;; *) exit 1 ;; esac' >"$S2/procstat"
printf '%s\n' '#!/bin/sh' '[ -e "$S2/fstat-ok" ] || exit 1' 'printf "USER CMD PID FD MOUNT INUM MODE SZ R/W\n"' >"$S2/fstat"
printf '%s\n' '#!/bin/sh' 'case "$(cat "$S2/ct-mode")" in' 'fail) echo "crontab: boom" >&2; exit 1 ;;' \
    'none) echo "crontab: no crontab for x" >&2; exit 1 ;;' '*) echo "# nothing" ;; esac' >"$S2/crontab"
printf '%s\n' '#!/bin/sh' 'exit 1' >"$S2/service"
chmod 755 "$S2/sudo" "$S2/procstat" "$S2/fstat" "$S2/crontab" "$S2/service"
echo e >"$T/bk/bin-e"
re() {
    fx
    PATH="$S2:$PATH" S2="$S2" KO_SELFTEST=1 KO_SELFTEST_ROOT="$T" KO_LIVE_BUILD=0 \
    KO_TARGET_ROOT="$T/troot" KO_WT_ROOT="$T/wt" KO_WT_NAMES="" KO_MAIN_REPO="$T/main" \
    KO_BACKUP_DIRS="$T/bk" KO_REPORT_DIRS="" KO_BACKUP_GLOB='bin-e' KO_CAND_TARGETS="" \
    KO_REF_ROOTS="$T/refs" KO_REF_NAMES="localpair" KO_DENY_NAMES="*denied-x*" KO_DENY_DIRS="" \
    KO_LIVE_SHA="${RE_SHA-x}" KO_STATE_DIR="$T/bk" \
    sh "$HERE/keep-one-check.sh" 2>/dev/null
}
: >"$S2/ps-plain"; : >"$S2/fstat-ok"; echo ok >"$S2/ct-mode"; rm -f "$S2/sudo-ok" "$S2/ps.log" "$S2/sudo.log"
# E1: everything readable without sudo: free path is DELETE, header says none, no mark
o="$(re)"
printf '%s\n' "$o" | grep -F "$T/bk/bin-e" | grep -q ' DELETE ' || FAILS="$FAILS e1-not-delete"
printf '%s\n' "$o" | grep -q '^keep-one: commands run with sudo -n (read-only): none$' || FAILS="$FAILS e1-header"
printf '%s\n' "$o" | grep -qF '(via sudo)' && FAILS="$FAILS e1-mark"
# E2: plain procstat -f -a is blind for pid 1 (other user): only procstat -f <pid> goes through sudo,
# the row is marked, the header names the commands once; procstat -b -a never goes through sudo
: >"$S2/ps-fblind"; : >"$S2/sudo-ok"
o="$(re)"
rm -f "$S2/ps-fblind"
printf '%s\n' "$o" | grep -F "$T/bk/bin-e" | grep -q ' DELETE .*(via sudo)$' || FAILS="$FAILS e2-mark-missing"
[ "$(printf '%s\n' "$o" | grep -c '^keep-one: commands run with sudo -n')" = 1 ] || FAILS="$FAILS e2-header-count"
printf '%s\n' "$o" | grep '^keep-one: commands run with sudo -n' | grep -qF 'procstat -f <pid>' || FAILS="$FAILS e2-header-cmds"
grep -qx 'procstat -f 1' "$S2/sudo.log" || FAILS="$FAILS e2-no-pid-sudo"
grep -q 'procstat -[bf] -a' "$S2/sudo.log" && FAILS="$FAILS e2-table-via-sudo"
printf '%s\n' "$o" | grep '^keep-one: commands run with sudo -n' | grep -qF 'crontab -l -u root' || FAILS="$FAILS e2-header-cron"
# (2) unreadable with and without sudo = busy: SKIP, never DELETE
rm -f "$S2/sudo-ok" "$S2/ps-plain"
o="$(re)"
printf '%s\n' "$o" | grep -F "$T/bk/bin-e" | grep -q ' SKIP .*process table unreadable' || FAILS="$FAILS e3-proc-not-skip"
printf '%s\n' "$o" | grep -F "$T/main/target" | grep -q ' SKIP ' || FAILS="$FAILS e3-target-not-skip"
printf '%s\n' "$o" | grep -F ' DELETE ' | grep -qE "bin-e|/target" && FAILS="$FAILS e3-delete-despite"
: >"$S2/ps-plain"; rm -f "$S2/fstat-ok"
o="$(re)"
printf '%s\n' "$o" | grep -F "$T/main/target" | grep -q ' SKIP .*fstat unreadable' || FAILS="$FAILS e4-fstat-not-skip"
: >"$S2/fstat-ok"; echo fail >"$S2/ct-mode"
o="$(re)"
printf '%s\n' "$o" | grep -F "$T/bk/bin-e" | grep -q ' SKIP .*crontab unreadable' || FAILS="$FAILS e5-cron-not-skip"
echo none >"$S2/ct-mode"
o="$(re)"
printf '%s\n' "$o" | grep -F "$T/bk/bin-e" | grep -q ' DELETE ' || FAILS="$FAILS e6-nocrontab-not-delete"
echo ok >"$S2/ct-mode"
RE_SHA=""
o="$(re)"
printf '%s\n' "$o" | grep -F "$T/bk/bin-e" | grep -q ' SKIP .*live sha unknown' || FAILS="$FAILS e7-service-not-skip"
RE_SHA=x
# (3) procstat only with -f / -b: every call the stubs saw, and every use in the script
[ -s "$S2/ps.log" ] || FAILS="$FAILS e8-no-procstat-calls"
grep -vE '^-[fb] ' "$S2/ps.log" | grep -q . && FAILS="$FAILS e8-procstat-other-flag"
KS="$(grep -v '^[[:space:]]*#' "$HERE/keep-one-check.sh")"
printf '%s\n' "$KS" | grep -E '(^|[^A-Za-z_-])procstat( |$)' | grep -qvE "procstat -[fb]" && FAILS="$FAILS e9-procstat-no-fb"
printf '%s\n' "$KS" | grep -E 'procstat[^|;]* -[a-zA-Z]*e' && FAILS="$FAILS e9-procstat-e"
printf '%s\n' "$KS" | grep -qiE 'environ|/proc/|ps +-[a-zA-Z]*[eE]|ps +e|procstat[^|;]* -e' && FAILS="$FAILS e9-env-read"
printf '%s\n' "$KS" | grep -E 'crontab' | grep -vE 'crontab -l( -u root)?( |$|")|crontab: no crontab|crontab unreadable|CRONTAB_FILE|"crontab"|cron_load|crontab text|crontab -l' | grep -q . && FAILS="$FAILS e9-crontab-other"
printf '%s\n' "$KS" | grep -F 'ROWS.ct' | grep -vE '>>?"\$ROWS\.ct"|grep -qE' | grep -q . && FAILS="$FAILS e9-crontab-printed"
# paths config: missing file and missing key are an explicit FAIL, a full file works on its own
XD="$T/xdg"; mkdir -p "$XD/mrgd"
o="$(XDG_CONFIG_HOME="$T/nocfg" sh "$HERE/keep-one-check.sh" 2>&1)"; rc=$?
[ "$rc" = 2 ] && printf '%s\n' "$o" | grep -q 'FAIL: node paths config missing' || FAILS="$FAILS cfg-missing"
printf '%s\n' "$o" | grep -q 'KEEP-ONE verdict' && FAILS="$FAILS cfg-missing-ran"
printf '%s\n' 'KO_TARGET_ROOT=/x' >"$XD/mrgd/paths.conf"
o="$(env -u KO_WT_ROOT -u KO_WT_NAMES -u KO_CAND_TARGETS -u KO_MAIN_REPO -u KO_STATE_DIR -u KO_REF_ROOTS -u KO_REF_NAMES -u KO_DENY_DIRS -u KO_DENY_NAMES XDG_CONFIG_HOME="$XD" sh "$HERE/keep-one-check.sh" 2>&1)"; rc=$?
[ "$rc" = 2 ] && printf '%s\n' "$o" | grep -q 'FAIL: key .* is not set' || FAILS="$FAILS cfg-key-missing"
{ echo "# placeholders"; echo "KO_TARGET_ROOT=$T/troot"; echo "KO_WT_ROOT=$T/wt"; echo "KO_WT_NAMES="; echo "KO_CAND_TARGETS="
  echo "KO_MAIN_REPO=$T/main"; echo "KO_STATE_DIR=$T/bk"; echo "KO_REF_ROOTS=$T/refs"; echo "KO_REF_NAMES=localpair"
  echo "KO_DENY_DIRS="; echo "KO_DENY_NAMES=*denied-x*"; } >"$XD/mrgd/paths.conf"
fx
o="$(env -u KO_WT_ROOT -u KO_WT_NAMES -u KO_CAND_TARGETS -u KO_MAIN_REPO -u KO_STATE_DIR -u KO_REF_ROOTS -u KO_REF_NAMES -u KO_DENY_DIRS -u KO_DENY_NAMES -u KO_TARGET_ROOT \
    PATH="$S2:$PATH" S2="$S2" KO_LIVE_BUILD=0 KO_LIVE_SHA=x KO_BACKUP_DIRS="$T/bk" KO_REPORT_DIRS="" KO_BACKUP_GLOB=bin-e KO_CRONTAB_FILE="$T/none" \
    XDG_CONFIG_HOME="$XD" sh "$HERE/keep-one-check.sh" 2>/dev/null)"
printf '%s\n' "$o" | grep -qF "$T/troot/hrc" || FAILS="$FAILS cfg-values-unused"
# the script itself carries no absolute node path of its own
grep -v '^[[:space:]]*#' "$HERE/keep-one-check.sh" | grep -E '"(/opt|/home|/srv|/usr/home|/var/tmp)|(^|[ =])/(opt|home|srv)/' | grep -q . && FAILS="$FAILS script-has-node-path"

# ---- Part F: old worktrees under the worktree root are picked up by name-less discovery ----
# fixture (own mktemp repo): main carries a copy of the script, so the tree "own" runs it. Clean merged
# trees (one on a branch, one detached) are candidates; dirty, unmerged, protected names, the own tree are not.
F="$(mktemp -d -t ko-selftest)" || exit 1
F="$(realpath "$F")"
mkdir -p "$F/wt" "$F/bk" "$F/refs" "$F/troot/hrc" "$F/s2"
: >"$F/none"
$G init -q -b main "$F/main" && mkdir -p "$F/main/scripts" && cp "$HERE/keep-one-check.sh" "$F/main/scripts/" || exit 1
$G -C "$F/main" add scripts/keep-one-check.sh && $G -C "$F/main" commit -q -m base || exit 1
for n in old-clean old-dirty old-unmerged selftest token-front-test privgate-file own; do
    $G -C "$F/main" worktree add -q -b "f-$n" "$F/wt/$n" || exit 1
done
$G -C "$F/main" worktree add -q --detach "$F/wt/old-detached" || exit 1
echo d >"$F/wt/old-dirty/dirty"
$G -C "$F/wt/old-unmerged" commit -q --allow-empty -m unmerged
printf '%s\n' '#!/bin/sh' 'case "$*" in "-f -a") printf "PID COMM FD T V FLAGS REF OFFSET PRO NAME\n1 init cwd v d r- - - - /\n" ;;' \
    '"-b -a") printf "PID COMM PATH\n1 init /sbin/init\n" ;; *) exit 1 ;; esac' >"$F/s2/procstat"
printf '%s\n' '#!/bin/sh' 'exit 1' >"$F/s2/sudo"
chmod 755 "$F/s2/procstat" "$F/s2/sudo"
rf() {
    PATH="$F/s2:$PATH" KO_LIVE_BUILD=0 KO_TARGET_ROOT="$F/troot" KO_WT_ROOT="$F/wt" KO_WT_NAMES="${RF_NAMES-}" KO_MAIN_REPO="$F/main" \
    KO_PROTECTED_FILE="${RF_PF-$KO_PROTECTED_FILE}" \
    KO_BACKUP_DIRS="$F/bk" KO_REPORT_DIRS="" KO_BACKUP_GLOB='bin*' KO_CAND_TARGETS="" KO_REF_ROOTS="$F/refs" KO_REF_NAMES="x" \
    KO_DENY_NAMES="" KO_DENY_DIRS="" KO_CRONTAB_FILE="$F/none" KO_LIVE_SHA=x KO_STATE_DIR="$F/bk" \
    ${RF_LK:+lockf -k "$F/bk/accept.lock"} sh "$F/wt/own/scripts/keep-one-check.sh" "$@" 2>/dev/null
}
o="$(rf --wt-dry)"
printf '%s\n' "$o" | grep -qx "candidate $F/wt/old-clean" || FAILS="$FAILS f-clean-not-candidate"
printf '%s\n' "$o" | grep -qx "candidate $F/wt/old-detached" || FAILS="$FAILS f-detached-not-candidate"
for n in old-dirty old-unmerged selftest token-front-test privgate-file own; do
    printf '%s\n' "$o" | grep -qF "$F/wt/$n" && FAILS="$FAILS f-$n-is-candidate"
done
printf '%s\n' "$o" | grep -qF "$F/main" && FAILS="$FAILS f-main-is-candidate"
# the dry-run changes nothing
[ -d "$F/wt/old-clean" ] && [ -d "$F/wt/old-detached" ] || FAILS="$FAILS f-dry-removed"
# apply removes only the candidates, through git worktree remove (no --force)
rf --apply >/dev/null
[ -e "$F/wt/old-clean" ] && FAILS="$FAILS f-clean-not-removed"
[ -e "$F/wt/old-detached" ] && FAILS="$FAILS f-detached-not-removed"
for n in old-dirty old-unmerged selftest token-front-test privgate-file own; do
    [ -d "$F/wt/$n" ] || FAILS="$FAILS f-$n-removed"
done

# ---- Part G: protected-trees node file (names from the file, missing file = refusal), held lock ----
ok_if() { if [ "$2" = 1 ]; then echo "ok $1"; else echo "FAIL $1"; FAILS="$FAILS $1"; fi; }
for n in g-clean g-prot g-named; do $G -C "$F/main" worktree add -q -b "f-$n" "$F/wt/$n" || exit 1; done
printf '%s\n' '# protected trees' selftest token-front-test privgate-file g-prot g-named >"$F/prot.conf"
# G1: no protected file: every mode refuses (rc != 0), nothing is removed
v=1
for m in --wt-dry --auto --apply; do
    RF_PF="$F/nofile" rf "$m" >"$F/g1.out"; rc=$?
    [ "$rc" -ne 0 ] || v=0
    grep -q 'KEEP-ONE verdict' "$F/g1.out" && v=0
done
for n in g-clean g-prot g-named; do [ -d "$F/wt/$n" ] || v=0; done
rm -f "$F/g1.out"
ok_if protected-file-missing-refuses "$v"
# G2: a name from the file is SKIP "protected tree", also when the tree is in KO_WT_NAMES
RF_PF="$F/prot.conf" RF_NAMES="g-named" rf >"$F/g2.out"
v=1
grep -F "$F/wt/g-prot" "$F/g2.out" | grep -q ' SKIP .*protected tree' || v=0
ok_if protected-name-skip "$v"
v=1
grep -F "$F/wt/g-named" "$F/g2.out" | grep -q ' SKIP .*protected tree' || v=0
ok_if protected-name-in-wt-names-skip "$v"
rm -f "$F/g2.out"
# G3: a name not in the file, clean and merged: candidate; the protected ones are not
RF_PF="$F/prot.conf" RF_NAMES="g-named" rf --wt-dry >"$F/g3.out"
v=1
grep -qx "candidate $F/wt/g-clean" "$F/g3.out" || v=0
grep -qF "$F/wt/g-prot" "$F/g3.out" && v=0
grep -qF "$F/wt/g-named" "$F/g3.out" && v=0
ok_if unlisted-clean-merged-candidate "$v"
rm -f "$F/g3.out"
# G4: the accept lock is held (same way as the over-cap case): the clean merged tree is SKIP
: >"$F/bk/accept.lock"
( exec sleep 600 ) <"$F/bk/accept.lock" &
LP=$!
sleep 1
RF_PF="$F/prot.conf" rf >"$F/g4.out"
v=1
grep -F "$F/wt/g-clean" "$F/g4.out" | grep -q ' SKIP .*lock is held' || v=0
RF_PF="$F/prot.conf" rf --wt-dry >"$F/g4.out"
grep -qF "$F/wt/g-clean" "$F/g4.out" && v=0
ok_if accept-lock-held-skip "$v"
rm -f "$F/g4.out"
kill "$LP" 2>/dev/null; wait "$LP" 2>/dev/null; LP=""
# G5: the lock is held by an ancestor of keep-one itself (lockf wraps it): own lock, not SKIP
RF_LK=1 RF_PF="$F/prot.conf" rf --wt-dry >"$F/g5.out"
v=1
grep -qx "candidate $F/wt/g-clean" "$F/g5.out" || v=0
ok_if accept-lock-own-not-skip "$v"
rm -f "$F/g5.out"
case "$F" in */ko-selftest.*) rm -rf "$F" ;; esac

# ---- Part H: sibling debug profile: incremental DELETE, live binary SKIP, deps untouched ----
H="$(mktemp -d -t ko-selftest)" || exit 1
H="$(realpath "$H")"
mkdir -p "$H/troot/hrc" "$H/troot/debug/incremental" "$H/troot/debug/deps" "$H/wt" "$H/bk" "$H/refs" "$H/state"
: >"$H/none"
echo i >"$H/troot/debug/incremental/f"
echo d >"$H/troot/debug/deps/d"
echo idle >"$H/troot/debug/bin-idle"
cp /bin/sleep "$H/troot/debug/bin-live" || FAILS="$FAILS dbg-setup"
"$H/troot/debug/bin-live" 600 &
HP=$!
sleep 1
LBH=0
rh() {
    KO_LIVE_BUILD="$LBH" KO_TARGET_ROOT="$H/troot" KO_WT_ROOT="$H/wt" KO_WT_NAMES="" KO_CAND_TARGETS="" \
    KO_MAIN_REPO="$W/main" KO_BACKUP_DIRS="$H/bk" KO_REPORT_DIRS="" KO_BACKUP_GLOB='bin*' \
    KO_REF_ROOTS="$H/refs" KO_REF_NAMES="" KO_DENY_NAMES="" KO_DENY_DIRS="" \
    KO_CRONTAB_FILE="$H/none" KO_LIVE_SHA=x KO_STATE_DIR="$H/state" \
    sh "$HERE/keep-one-check.sh" "$@" 2>/dev/null
}
o="$(rh)"
act "$o" troot/debug/incremental DELETE
act "$o" troot/debug/bin-live SKIP
act "$o" troot/debug/bin-idle SKIP
printf '%s\n' "$o" | grep -F troot/debug/bin-live | grep -q 'live process runs it as exe' || FAILS="$FAILS dbg-live-reason"
printf '%s\n' "$o" | grep -qF "troot/debug/deps" && FAILS="$FAILS dbg-deps-listed"
printf '%s\n' "$o" | grep -F troot/debug/ | grep -q ' DENY ' && FAILS="$FAILS dbg-deny-row"
LBH=1
o="$(rh)"
act "$o" troot/debug/incremental SKIP
LBH=0
( cd "$H/troot/debug/incremental" && exec sleep 600 ) &
HQ=$!
sleep 1
o="$(rh)"
act "$o" troot/debug/incremental SKIP
rh --apply >/dev/null
[ -d "$H/troot/debug/incremental" ] || FAILS="$FAILS dbg-live-cwd-removed-not"
kill "$HQ" 2>/dev/null; wait "$HQ" 2>/dev/null; HQ=""
rh --apply >/dev/null
[ -e "$H/troot/debug/incremental" ] && FAILS="$FAILS dbg-incremental-left"
for k in troot/debug/bin-live troot/debug/bin-idle troot/debug/deps/d; do
    [ -e "$H/$k" ] || FAILS="$FAILS dbg-removed-$k"
done
kill "$HP" 2>/dev/null; wait "$HP" 2>/dev/null; HP=""

# stand-lift.sh without STAND_HOME in env must stop with rc 2 before any write or launch
env -u STAND_HOME XDG_CONFIG_HOME="$T/no-such-cfg" sh "$HERE/stand-lift.sh" >/dev/null 2>&1; _rc=$?
[ "$_rc" = 2 ] || FAILS="$FAILS stand-lift-no-home-rc-$_rc"

kill "$SP" 2>/dev/null; SP=""
cleanup
case "$C" in */ko-selftest.*) rm -rf "$C" ;; esac
[ -e "$C" ] && FAILS="$FAILS scratch-c-left"
[ -e "$T" ] && FAILS="$FAILS scratch-b-left"
[ -e "$H" ] && FAILS="$FAILS scratch-h-left"
[ -e "$W" ] && FAILS="$FAILS scratch-left"
if [ -z "$FAILS" ]; then echo "KEEP-ONE-SELFTEST verdict=PASS (DENY, REPORT, referenced and live-cwd trees SKIP; --apply removed only dummy DELETE entries; --auto stops on every violated condition, applies only inside the allow file)"; exit 0; fi
echo "KEEP-ONE-SELFTEST verdict=FAIL ($FAILS)"; exit 1
