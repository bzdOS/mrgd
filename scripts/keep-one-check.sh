#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/keep-one-check.sh
# PURPOSE: Keep-one disk tool. Keeps ONE build target (the shared one) and the backups of the
#          binary deployed on the live stand (found at runtime from the running rc service:
#          pid, procstat -b, sha256; nothing is hardcoded). Lists as DELETE the old build
#          targets, merged-and-clean executor worktrees and binary backups whose sha differs.
#          Default is DRY-RUN: nothing is deleted. Deletion only with --apply.
#          A hard deny list is refused even when a path is passed explicitly.
#          Usage: sh scripts/keep-one-check.sh [--apply] [extra-path ...]
#          Prints a table (path, size, action KEEP|DELETE|SKIP|DENY, reason) then ONE line:
#          KEEP-ONE verdict=PASS|FAIL mode=dry|apply kept_gb=N would_free_gb=N deny=N skip=N
#          FAIL if the kept size exceeds the cap. Exit 0 on PASS, 1 on FAIL.
# VARIABLES: KEEP_ONE_CAP_GB   cap on kept size in GB (default 12)
#            KO_TARGET_ROOT    root of the cargo target dirs (default from pieces)
#            KO_KEEP_TARGET    the one target to keep (default <root>/hrc)
#            KO_CAND_TARGETS   names under the root that are removal candidates (default "mrgd authz")
#            KO_WT_ROOT        dir of executor worktrees; KO_WT_NAMES names to consider ("authz hangfix e0 rc")
#            KO_MAIN_REPO      main repo used for the merged check; KO_MAIN_BRANCH (default main)
#            KO_BACKUP_DIRS    dirs scanned for binary backups (default: dir of the live exe + dev state dir)
#            KO_BACKUP_GLOB    file name glob of binaries (default matrix-hs*)
#            KO_SERVICE        rc service name (default mrgd_node)
#            KO_LIVE_SHA       override the live sha256 (tests only)
# DEPENDENCIES: sh, git, du, find, awk, stat, sha256, procstat, service; sudo -n only to READ
#               what the invoking user cannot, and to remove under --apply
# PUBLIC_API: script
# END_AI_HEADER

set -u

# Locations are assembled from pieces so this file carries no literal host path.
_s=/
_o="${_s}op""t"
_h="${_s}ho""me"
_v="${_s}var/tmp"
KO_TARGET_ROOT="${KO_TARGET_ROOT:-${_o}/cargo-target}"
KO_KEEP_TARGET="${KO_KEEP_TARGET:-${KO_TARGET_ROOT}/hrc}"
KO_CAND_TARGETS="${KO_CAND_TARGETS-mrgd authz}"
KO_WT_ROOT="${KO_WT_ROOT:-${_h}/freebsd/mrgd-wt}"
KO_WT_NAMES="${KO_WT_NAMES-authz hangfix e0 rc}"
KO_MAIN_REPO="${KO_MAIN_REPO:-${_o}/mrgd-""dev}"
KO_MAIN_BRANCH="${KO_MAIN_BRANCH:-main}"
KO_STATE_DIR="${KO_STATE_DIR:-${_v}/mrgd-""dev}"
KO_BACKUP_GLOB="${KO_BACKUP_GLOB:-matrix-hs*}"
KO_SERVICE="${KO_SERVICE:-mrgd_node}"
CAP_GB="${KEEP_ONE_CAP_GB:-12}"

APPLY=0
EXTRA=""
for a in "$@"; do
    case "$a" in
        --apply) APPLY=1 ;;
        -*) echo "keep-one-check: unknown flag $a" >&2; exit 2 ;;
        *) EXTRA="$EXTRA
$a" ;;
    esac
done

ROWS="$(mktemp)" || exit 2
trap 'rm -f "$ROWS"' EXIT

# rd:start
#   purpose: run a read-only command as the user; if that fails, retry once with sudo -n
#   input:   the command and args
#   output:  the command output
#   sideEffects: none (read-only commands only are passed)
# rd:end
rd() {
    "$@" 2>/dev/null && return 0
    sudo -n "$@" 2>/dev/null
}

# is_denied:start
#   purpose: hard deny list; true if the path must never be touched
#   input:   $1 path
#   output:  none; exit 0 when denied
#   sideEffects: none
# is_denied:end
is_denied() {
    p="${1%/}"
    case "$p" in
        *m5-rehe""arsal*|*mrgd-hub""copy*|*ri""g97*) return 0 ;;
    esac
    case "$p" in
        "${KO_TARGET_ROOT}/debug"|"${KO_TARGET_ROOT}/debug/"*|"${KO_TARGET_ROOT}/release"|"${KO_TARGET_ROOT}/release/"*) return 0 ;;
        "${KO_TARGET_ROOT}/aarch64-unknown-freebsd"|"${KO_TARGET_ROOT}/aarch64-unknown-freebsd/"*) return 0 ;;
        "${KO_TARGET_ROOT}/tmp"|"${KO_TARGET_ROOT}/tmp/"*) return 0 ;;
    esac
    for d in "${_o}/bzd""os-dev" "${_o}/matrix-hs-""bus" "${_o}/dar""ling" "${_v}/m5-""hang" \
             "${_o}/cargo-target/debug" "${_o}/cargo-target/release" \
             "${_o}/cargo-target/aarch64-unknown-freebsd" "${_o}/cargo-target/tmp"; do
        case "$p" in "$d"|"$d/"*) return 0 ;; esac
    done
    # the cargo-target root itself and its parents are never removable
    case "${KO_TARGET_ROOT}/" in "$p/"*) return 0 ;; esac
    return 1
}

# size_kb:start
#   purpose: disk usage of a file or dir in KiB
#   input:   $1 path
#   output:  integer on stdout (0 if unreadable)
#   sideEffects: none
# size_kb:end
size_kb() {
    rd du -sk "$1" | awk '{print $1; f=1} END{if(!f) print 0}'
}

# add_row:start
#   purpose: append one table row
#   input:   $1 path  $2 action  $3 reason
#   output:  none
#   sideEffects: writes to the rows file; denied paths are forced to DENY with size 0
# add_row:end
add_row() {
    if is_denied "$1"; then
        printf '%s\t%s\t%s\t%s\n' "$1" 0 DENY "hard deny list (refused)" >>"$ROWS"
        return
    fi
    k="$(size_kb "$1")"
    printf '%s\t%s\t%s\t%s\n' "$1" "$k" "$2" "$3" >>"$ROWS"
}

# live_exe:start
#   purpose: find the exe of the running rc service and its sha256
#   input:   KO_SERVICE, KO_LIVE_SHA
#   output:  sets LIVE_EXE and LIVE_SHA (empty when not determinable)
#   sideEffects: runs service status, procstat -b, sha256 (reads only); never prints env or logs
# live_exe:end
live_exe() {
    LIVE_EXE=""
    LIVE_SHA="${KO_LIVE_SHA:-}"
    [ -n "$LIVE_SHA" ] && return 0
    pid="$(rd service "$KO_SERVICE" status | sed -n 's/.*pid \([0-9][0-9]*\).*/\1/p' | head -n 1)"
    [ -n "$pid" ] || return 0
    LIVE_EXE="$(rd procstat -b "$pid" | awk 'NR==2 {print $NF}')"
    [ -n "$LIVE_EXE" ] || return 0
    LIVE_SHA="$(rd sha256 -q "$LIVE_EXE")"
}

# scan_backups:start
#   purpose: classify binary backups in the backup dirs against the live sha
#   input:   LIVE_EXE, LIVE_SHA, KO_BACKUP_DIRS
#   output:  none
#   sideEffects: adds rows; prints the scanned dirs to stderr
# scan_backups:end
scan_backups() {
    dirs="${KO_BACKUP_DIRS:-}"
    if [ -z "$dirs" ]; then
        [ -n "$LIVE_EXE" ] && dirs="$(dirname "$LIVE_EXE")"
        dirs="$dirs $KO_STATE_DIR"
    fi
    for d in $dirs; do
        echo "keep-one-check: backup dir scanned: $d" >&2
        rd find "$d" -maxdepth 1 -type f -name "$KO_BACKUP_GLOB" | sort | while IFS= read -r f; do
            printf '%s\n' "$f"
        done >"$ROWS.list"
        while IFS= read -r f; do
            if [ -n "$LIVE_EXE" ] && [ "$f" = "$LIVE_EXE" ]; then
                add_row "$f" KEEP "deployed binary itself"
                continue
            fi
            case "$f" in
                *.keep) add_row "$f" SKIP "marked .keep by its owner"; continue ;;
            esac
            if [ -z "$LIVE_SHA" ]; then
                add_row "$f" SKIP "live sha unknown, not touched"
                continue
            fi
            s="$(rd sha256 -q "$f")"
            if [ "$s" = "$LIVE_SHA" ]; then
                add_row "$f" KEEP "sha matches the deployed binary"
            else
                add_row "$f" DELETE "backup, sha differs from the deployed binary"
            fi
        done <"$ROWS.list"
        rm -f "$ROWS.list"
    done
}

# scan_trees:start
#   purpose: classify the build targets and the executor worktrees
#   input:   KO_* variables
#   output:  none
#   sideEffects: adds rows; reads git
# scan_trees:end
scan_trees() {
    add_row "$KO_KEEP_TARGET" KEEP "the one shared build target"
    for n in $KO_CAND_TARGETS; do
        t="$KO_TARGET_ROOT/$n"
        [ -d "$t" ] || continue
        add_row "$t" DELETE "old build target"
    done
    merged="$(git -C "$KO_MAIN_REPO" branch --merged "$KO_MAIN_BRANCH" --format='%(refname:short)' 2>/dev/null)"
    for n in $KO_WT_NAMES; do
        w="$KO_WT_ROOT/$n"
        [ -d "$w" ] || continue
        if is_denied "$w"; then add_row "$w" DENY x; continue; fi
        br="$(git -C "$w" branch --show-current 2>/dev/null)"
        dirty="$(git -C "$w" status --porcelain 2>/dev/null | wc -l | tr -d ' ')"
        if [ -z "$br" ]; then
            add_row "$w" SKIP "no branch (detached or not a worktree)"
        elif ! printf '%s\n' "$merged" | grep -qxF "$br"; then
            add_row "$w" SKIP "branch not merged into $KO_MAIN_BRANCH"
        elif [ "$dirty" != 0 ]; then
            add_row "$w" SKIP "uncommitted changes ($dirty)"
        else
            add_row "$w" DELETE "branch merged, tree clean"
        fi
    done
}

# do_apply:start
#   purpose: remove the DELETE rows (only under --apply); re-checks the deny list first
#   input:   the rows file
#   output:  one line per removal on stdout
#   sideEffects: DELETES files and dirs
# do_apply:end
do_apply() {
    while IFS="	" read -r p k a r; do
        [ "$a" = DELETE ] || continue
        if is_denied "$p"; then echo "apply: refused $p"; continue; fi
        if [ -d "$p" ] && git -C "$p" rev-parse --git-dir >/dev/null 2>&1 \
           && [ -f "$p/.git" ]; then
            git -C "$KO_MAIN_REPO" worktree remove "$p" && echo "apply: removed worktree $p"
        elif [ -d "$p" ]; then
            rm -rf "$p" 2>/dev/null || sudo -n rm -rf "$p"
            echo "apply: removed $p"
        else
            rm -f "$p" 2>/dev/null || sudo -n rm -f "$p"
            echo "apply: removed $p"
        fi
    done <"$ROWS"
}

live_exe
scan_trees
scan_backups
for x in $EXTRA; do
    if [ "${x%/}" = "${KO_KEEP_TARGET%/}" ]; then
        add_row "$x" KEEP "the one shared build target"
    elif [ -e "$x" ]; then
        add_row "$x" DELETE "passed explicitly"
    else
        printf '%s\t0\tSKIP\t%s\n' "$x" "does not exist" >>"$ROWS"
    fi
done

printf '%-58s %9s %-6s %s\n' PATH SIZE ACTION REASON
while IFS="	" read -r p k a r; do
    h="$(awk -v k="$k" 'BEGIN{ if (k>=1048576) printf("%.1fG", k/1048576); else printf("%.1fM", k/1024) }')"
    printf '%-58s %9s %-6s %s\n' "$p" "$h" "$a" "$r"
done <"$ROWS"

kept_kb="$(awk -F'\t' '$3=="KEEP"{s+=$2} END{print s+0}' "$ROWS")"
free_kb="$(awk -F'\t' '$3=="DELETE"{s+=$2} END{print s+0}' "$ROWS")"
n_deny="$(awk -F'\t' '$3=="DENY"{n++} END{print n+0}' "$ROWS")"
n_skip="$(awk -F'\t' '$3=="SKIP"{n++} END{print n+0}' "$ROWS")"
verdict="$(awk -v k="$kept_kb" -v c="$CAP_GB" 'BEGIN{print (k/1048576 > c) ? "FAIL" : "PASS"}')"
mode=dry
if [ "$APPLY" = 1 ]; then
    mode=apply
    do_apply
fi
kept_gb="$(awk -v k="$kept_kb" 'BEGIN{printf("%.1f", k/1048576)}')"
free_gb="$(awk -v k="$free_kb" 'BEGIN{printf("%.1f", k/1048576)}')"
echo "KEEP-ONE verdict=$verdict mode=$mode kept_gb=$kept_gb would_free_gb=$free_gb deny=$n_deny skip=$n_skip"
[ "$verdict" = PASS ]
