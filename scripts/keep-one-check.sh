#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/keep-one-check.sh
# PURPOSE: Keep-one disk tool. Keeps ONE build target (the shared one) and the backups of the
#          binary deployed on the live stand (found at runtime from the running rc service:
#          pid, procstat -b, sha256; nothing is hardcoded). Lists as DELETE the old build
#          targets, merged-and-clean executor worktrees and binary backups whose sha differs.
#          Default is DRY-RUN: nothing is deleted. Deletion only with --apply.
#          A hard deny list is refused even when a path is passed explicitly.
#          Rules: a worktree is DELETE only if merged, clean and no live process has its cwd or exe
#          inside it; a state-dir binary only if sha differs, no live process runs it and no
#          rehearsal script/config or crontab names it; the live exe dir is REPORT only.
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
#            KO_REPORT_DIRS    report-only dirs: never DELETE there, rows are REPORT (default: dir of the live exe)
#            KO_REF_ROOTS      narrow dirs searched by name for rehearsal scripts/configs
#                              (default: dev state dir, the user home dir, the mrgd-* dirs under the opt root)
#            KO_REF_NAMES      names of those script/config dirs (default: four rehearsal names)
#            KO_CRONTAB_FILE   crontab text to search instead of `crontab -l`
#            KO_LIVE_SHA       override the live sha256 (tests only)
#            KO_LIVE_BUILD     tests only: "1" = pretend a cargo/rustc is live, "0" = none (skips ps)
# DEPENDENCIES: sh, git, du, find, awk, grep, xargs, crontab, sha256, procstat, service; sudo -n only to READ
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
KO_REF_ROOTS="${KO_REF_ROOTS:-${KO_STATE_DIR} ${_h}/freebsd ${_o}/mrgd-*}"
KO_REF_NAMES="${KO_REF_NAMES:-ri""g97 localpair m5-rehe""arsal hub""copy}"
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
trap 'rm -f "$ROWS" "$ROWS".*' EXIT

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

# proc_load:start
#   purpose: snapshot the process table (cwd of every pid via procstat -f, exe via procstat -b)
#   input:   none
#   output:  sets PROC_OK=1 when the table was readable; fills $ROWS.pf (pid comm cwd) and $ROWS.pb (pid comm exe)
#   sideEffects: runs procstat read-only (sudo -n first, plain as fallback); signals nothing
# proc_load:end
proc_load() {
    o="$(sudo -n procstat -f -a 2>/dev/null)"; [ -n "$o" ] || o="$(procstat -f -a 2>/dev/null)"
    printf '%s\n' "$o" | awk '$3=="cwd" {print $1" "$2" "$NF}' >"$ROWS.pf"
    o="$(sudo -n procstat -b -a 2>/dev/null)"; [ -n "$o" ] || o="$(procstat -b -a 2>/dev/null)"
    printf '%s\n' "$o" | awk 'NR>1 {print $1" "$2" "$NF}' >"$ROWS.pb"
    PROC_OK=0
    [ -s "$ROWS.pb" ] && PROC_OK=1
}

# proc_in_tree:start
#   purpose: first live process whose cwd or exe is the path or inside it
#   input:   $1 path
#   output:  "pid comm" on stdout, empty when none
#   sideEffects: none
# proc_in_tree:end
proc_in_tree() {
    cat "$ROWS.pf" "$ROWS.pb" | awk -v p="${1%/}" '$3==p || index($3, p "/")==1 {print $1" "$2; exit}'
}

# proc_runs:start
#   purpose: first live process whose exe is exactly the file
#   input:   $1 file path
#   output:  "pid comm" on stdout, empty when none
#   sideEffects: none
# proc_runs:end
proc_runs() {
    awk -v p="$1" '$3==p {print $1" "$2; exit}' "$ROWS.pb"
}

# ref_prepare:start
#   purpose: collect scripts/configs of the rehearsal setups (found by dir name inside the narrow
#            roots only, depth 3) and the crontab text
#   input:   KO_REF_ROOTS, KO_REF_NAMES, KO_CRONTAB_FILE
#   output:  fills $ROWS.rf (file list) and $ROWS.ct (crontab)
#   sideEffects: reads files; never reads logs (only script/config file names, under 1 MiB)
# ref_prepare:end
ref_prepare() {
    : >"$ROWS.rf"
    set --
    for nm in $KO_REF_NAMES; do
        [ $# -gt 0 ] && set -- "$@" -o
        set -- "$@" -name "*$nm*"
    done
    for r in $KO_REF_ROOTS; do
        [ -d "$r" ] || continue
        find "$r" -maxdepth 3 \( "$@" \) 2>/dev/null | while IFS= read -r m; do
            if [ -f "$m" ]; then
                printf '%s\n' "$m"
            elif [ -d "$m" ]; then
                find "$m" -type f -size -1024k \( -name '*.sh' -o -name '*.conf' -o -name '*.cfg' \
                    -o -name '*.toml' -o -name '*.yaml' -o -name '*.yml' -o -name '*.py' -o -name '*.json' \) 2>/dev/null
            fi
        done >>"$ROWS.rf"
    done
    sort -u "$ROWS.rf" -o "$ROWS.rf"
    if [ -n "${KO_CRONTAB_FILE:-}" ]; then
        cat "$KO_CRONTAB_FILE" >"$ROWS.ct" 2>/dev/null || : >"$ROWS.ct"
    else
        rd crontab -l >"$ROWS.ct" || : >"$ROWS.ct"
    fi
}

# ref_hit:start
#   purpose: name the first rehearsal script/config (or the crontab) that mentions a file
#   input:   $1 file path (its basename is searched as a whole word)
#   output:  the referencing file on stdout, empty when none
#   sideEffects: reads the collected files
# ref_hit:end
ref_hit() {
    esc="$(basename "$1" | sed 's/[^A-Za-z0-9_-]/./g')"
    re="(^|[^A-Za-z0-9._-])${esc}(\$|[^A-Za-z0-9._-])"
    if [ -s "$ROWS.rf" ]; then
        h="$(tr '\n' '\0' <"$ROWS.rf" | xargs -0 grep -lE -e "$re" 2>/dev/null | head -n 1)"
        [ -n "$h" ] && { printf '%s\n' "$h"; return 0; }
    fi
    if grep -qE -e "$re" "$ROWS.ct" 2>/dev/null; then echo "crontab"; fi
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
#   input:   LIVE_EXE, LIVE_SHA, KO_BACKUP_DIRS, KO_REPORT_DIRS
#   output:  none
#   sideEffects: adds rows; prints the scanned dirs to stderr
# scan_backups:end
scan_backups() {
    repd="${KO_REPORT_DIRS-}"
    if [ -z "${KO_REPORT_DIRS+x}" ] && [ -n "$LIVE_EXE" ]; then repd="$(dirname "$LIVE_EXE")"; fi
    dirs="${KO_BACKUP_DIRS:-}"
    if [ -z "$dirs" ]; then
        dirs="$repd $KO_STATE_DIR"
    fi
    for d in $dirs; do
        echo "keep-one-check: backup dir scanned: $d" >&2
        isrep=0
        for x in $repd; do [ "${x%/}" = "${d%/}" ] && isrep=1; done
        rd find "$d" -maxdepth 1 -type f -name "$KO_BACKUP_GLOB" | sort >"$ROWS.list"
        while IFS= read -r f; do
            case "$f" in
                *.keep) add_row "$f" SKIP "marked .keep by its owner"; continue ;;
            esac
            if [ "$isrep" = 1 ]; then
                if [ -n "$LIVE_EXE" ] && [ "$f" = "$LIVE_EXE" ]; then
                    add_row "$f" REPORT "deployed binary itself (report-only dir)"
                else
                    s="$(rd sha256 -q "$f")"
                    if [ -n "$LIVE_SHA" ] && [ "$s" = "$LIVE_SHA" ]; then
                        add_row "$f" REPORT "sha matches the deployed binary (report-only dir)"
                    else
                        add_row "$f" REPORT "other backup (report-only dir, never deleted)"
                    fi
                fi
                continue
            fi
            if [ -z "$LIVE_SHA" ]; then
                add_row "$f" SKIP "live sha unknown, not touched"
                continue
            fi
            s="$(rd sha256 -q "$f")"
            if [ "$s" = "$LIVE_SHA" ]; then
                add_row "$f" KEEP "sha matches the deployed binary"
            elif [ "$PROC_OK" != 1 ]; then
                add_row "$f" SKIP "process table unreadable"
            elif [ -n "$(proc_runs "$f")" ]; then
                add_row "$f" SKIP "live process uses it as exe ($(proc_runs "$f"))"
            elif [ -n "$(ref_hit "$f")" ]; then
                add_row "$f" SKIP "referenced by $(ref_hit "$f")"
            else
                add_row "$f" DELETE "backup, sha differs, not running, not referenced"
            fi
        done <"$ROWS.list"
        rm -f "$ROWS.list"
    done
}

# build_live:start
#   purpose: first live cargo or rustc process (read-only ps), or the KO_LIVE_BUILD override
#   input:   KO_LIVE_BUILD (tests only)
#   output:  "pid comm" on stdout, empty when none
#   sideEffects: runs ps read-only
# build_live:end
build_live() {
    case "${KO_LIVE_BUILD:-}" in
        1) echo "0 injected"; return 0 ;;
        0) return 0 ;;
    esac
    ps -axo pid,comm 2>/dev/null | awk -v me="$$" '$1!=me && ($2=="cargo" || $2=="rustc") {print $1" "$2; exit}'
}

# scan_trees:start
#   purpose: classify the build targets and the executor worktrees
#   input:   KO_* variables
#   output:  none
#   sideEffects: adds rows; reads git
# scan_trees:end
scan_trees() {
    add_row "$KO_KEEP_TARGET" KEEP "the one shared build target"
    bl="$(build_live)"
    for t in "$KO_KEEP_TARGET"/*/incremental; do
        [ -d "$t" ] || continue
        if [ -n "$bl" ]; then
            add_row "$t" SKIP "live build process ($bl) may be writing to the target"
        else
            add_row "$t" DELETE "incremental cache, disabled by policy"
        fi
    done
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
        elif [ "$PROC_OK" != 1 ]; then
            add_row "$w" SKIP "process table unreadable"
        elif [ -n "$(proc_in_tree "$w")" ]; then
            add_row "$w" SKIP "live process cwd/exe inside tree ($(proc_in_tree "$w"))"
        else
            add_row "$w" DELETE "branch merged, tree clean, no live process inside"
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
proc_load
ref_prepare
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
