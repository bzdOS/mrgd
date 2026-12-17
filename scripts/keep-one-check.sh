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
#          Other linked worktrees under KO_WT_ROOT (any name) are DELETE too when git status is empty and
#          HEAD is in main (also under --auto); never a tree named in the node file keep-one-protected.conf
#          (see protected_load; missing file = refusal, rc 2), the main repo, a tree with changes, a tree
#          while the accept/build lock is held, or the tree the script runs from. --wt-dry prints only those
#          candidates ("candidate <path>") and changes nothing.
#          Usage: sh scripts/keep-one-check.sh [--apply | --auto | --wt-dry] [extra-path ...]
#          --auto is the unattended mode (dev.sh postmerge). It deletes only when ALL hold:
#          the owner's allow file exists and is valid (see below), deny=0, every DELETE row lies
#          inside an allow-file prefix, none is inside (or above) the service user's home dir, and
#          no live cargo/rustc runs. Otherwise nothing is deleted and the dry-run is printed:
#          a stop prints "keep-one-auto: стоп, <reason>" (exit 1), a live build prints
#          "keep-one-auto: пропуск, живая сборка" (exit 0). In apply mode the verdict is computed
#          from a fresh scan AFTER the removal, so the cleanup never turns its own verdict red.
#          Allow file: ${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/keep-one.allow, one absolute
#          path prefix per line (blank lines and # comments ignored). Its location is not
#          overridable. It must be a regular file (not a symlink) owned by the current user or
#          root, without group/other write; lines must be absolute, without "..", not "/".
#          Comparison is by realpath with a directory boundary; a prefix itself is never removed.
#          Tree-local ./target (trunk and worktrees) is DELETE ("tree-local target, policy:
#          shared only"); SKIP while cargo/rustc is live or a live process uses the directory.
#          Prints a table (path, size, action KEEP|DELETE|SKIP|DENY, reason) then ONE line:
#          KEEP-ONE verdict=PASS|FAIL mode=dry|apply kept_gb=N would_free_gb=N deny=N skip=N
#          Over-cap rule: if the shared target stays above the cap after every other DELETE row
#          inside it is counted as removed, the whole <keep>/debug profile is DELETE ("over cap,
#          rebuildable build profile"); the cap is never raised and no file inside deps is guessed
#          at. SKIP while cargo/rustc is live or the accept lock is held open; REPORT in a
#          report-only dir or the service home. The sibling debug profile under the target root
#          stays denied as a whole, with two kinds of rows (scan_debug_root): its incremental dir
#          is DELETE (policy: incremental is disabled; SKIP while a build or a live process uses
#          it), its KO_BACKUP_GLOB files and any exe a live process runs from there are SKIP;
#          deps and the rest get no row. After a removal the fresh scan decides the verdict.
#          FAIL if the kept size exceeds the cap. Exit 0 on PASS, 1 on FAIL.
#          Elevated reads (sudo -n, read-only, never in apply): (1) a row decided from a table that was read
#          through sudo ends with "(via sudo)" like the report-dir listings ("listed via sudo"), and the
#          header line "keep-one: commands run with sudo -n" names those commands once; (2) when a table
#          (process table, fstat of a target or of the lock, service status, crontab) cannot be read with
#          sudo nor without, the path counts as BUSY: SKIP, never free; (3) procstat is run only with -f / -b
#          (never -e, no process environment is read anywhere); crontab -l is the own and root's table only
#          and its text is only grepped, never printed.
# VARIABLES: Node paths come ONLY from ${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/paths.conf (KEY=VALUE lines,
#            never sourced; a same-named env variable wins, used by the tests). No file or a missing key:
#            "FAIL" on stderr, exit 2, no built-in defaults. Example: scripts/paths.conf.example.
#            Required keys: KO_TARGET_ROOT KO_WT_ROOT KO_WT_NAMES KO_CAND_TARGETS KO_MAIN_REPO KO_STATE_DIR
#            KO_REF_ROOTS KO_REF_NAMES KO_DENY_DIRS KO_DENY_NAMES.
#            KEEP_ONE_CAP_GB   cap on kept size in GB (default 12)
#            KO_TARGET_ROOT    root of the cargo target dirs
#            KO_KEEP_TARGET    the one target to keep (default <root>/hrc)
#            KO_CAND_TARGETS   names under the root that are removal candidates
#            KO_WT_ROOT        dir of executor worktrees; KO_WT_NAMES names to consider
#            KO_MAIN_REPO      main repo used for the merged check; KO_MAIN_BRANCH (default main)
#            KO_DENY_DIRS      dirs that are never touched (space separated); KO_DENY_NAMES name globs likewise
#            KO_BACKUP_GLOB    file name glob of binaries (default matrix-hs*)
#            KO_SERVICE        rc service name (default mrgd_node)
#            KO_REPORT_DIRS    report-only dirs: never DELETE there, rows are REPORT (default: dir of the live exe)
#            KO_REF_ROOTS      narrow dirs (globs allowed) searched by name for rehearsal scripts/configs
#            KO_REF_NAMES      names of those script/config dirs
#            KO_REF_EXTRA      optional: explicit files or dirs (no globs) outside KO_REF_ROOTS that are live
#                              references; a file is read as is, a dir contributes its script/config files
#            KO_CLEANUP_PATHS   node copy paths (copy journal, copy catalog) tracked by keep-one;
#                              each existing path is kept and reported, never removed by hand
#            KO_CRONTAB_FILE   crontab text to search instead of the real tables
#            KO_LOCK_FILE      build/accept lock file (default <state dir>/accept.lock); busy = held open
#            KO_LIVE_SHA       override the live sha256 (tests only)
#            KO_SELFTEST, KO_SELFTEST_ROOT, KO_TEST_ALLOW_FILE, KO_TEST_SVC_HOME: test hooks, honored
#                              only when KO_SELFTEST=1 and the root is a ko-selftest.* dir made by mktemp,
#                              and (for the allow file) only with a path inside that root
#            KO_LIVE_BUILD     tests only: "1" = pretend a cargo/rustc is live, "0" = none (skips ps)
# DEPENDENCIES: sh, git, du, find, awk, grep, xargs, crontab, sha256, procstat, service; sudo -n only to READ
#               report-only dirs, procstat -f <pid> and the lock/cron tables (procstat -b -a and -f -a run
#               without sudo); never for a path that can be DELETE and never
#               to remove (a path the invoking user cannot remove is reported, verdict FAIL, rc != 0)
# PUBLIC_API: script
# END_AI_HEADER

set -u

# Node locations come from the owner's config, never from this file (nothing here carries a host
# path). Config: ${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/paths.conf, KEY=VALUE lines (blank lines and
# # comments ignored), parsed line by line and NEVER sourced. An environment variable of the same name
# wins (tests). No config file, or a required key without value anywhere: FAIL (exit 2), no defaults.
# The example with placeholders is scripts/paths.conf.example.
PATHS_CONF="${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/paths.conf"
PATHS_KEYS="KO_TARGET_ROOT KO_WT_ROOT KO_WT_NAMES KO_CAND_TARGETS KO_MAIN_REPO KO_STATE_DIR KO_REF_ROOTS KO_REF_NAMES KO_DENY_DIRS KO_DENY_NAMES"
# paths_load:start
#   purpose: read the required node path variables from the config (env wins), or FAIL
#   input:   PATHS_CONF, PATHS_KEYS, the environment
#   output:  sets and exports nothing but the KO_* variables; exits 2 with a message on any gap
#   sideEffects: reads the config file
# paths_load:end
paths_load() {
    if [ ! -f "$PATHS_CONF" ]; then
        echo "keep-one-check: FAIL: node paths config missing: $PATHS_CONF (copy scripts/paths.conf.example there and fill it in)" >&2
        exit 2
    fi
    while IFS= read -r pl_line || [ -n "$pl_line" ]; do
        case "$pl_line" in ""|"#"*) continue ;; esac
        pl_k="${pl_line%%=*}"
        pl_v="${pl_line#*=}"
        case "$pl_v" in \"*\") pl_v="${pl_v#\"}"; pl_v="${pl_v%\"}" ;; esac
        case " $PATHS_KEYS KO_REF_EXTRA KO_CLEANUP_PATHS " in *" $pl_k "*) ;; *) continue ;; esac
        eval "pl_set=\${$pl_k+x}"
        [ -n "$pl_set" ] && continue
        eval "$pl_k=\$pl_v"
    done <"$PATHS_CONF"
    for pl_k in $PATHS_KEYS; do
        eval "pl_set=\${$pl_k+x}"
        if [ -z "$pl_set" ]; then
            echo "keep-one-check: FAIL: key $pl_k is not set in $PATHS_CONF" >&2
            exit 2
        fi
    done
    for pl_k in KO_TARGET_ROOT KO_WT_ROOT KO_MAIN_REPO KO_STATE_DIR; do
        eval "pl_v=\$$pl_k"
        case "$pl_v" in /*) ;; *) echo "keep-one-check: FAIL: $pl_k must be an absolute path" >&2; exit 2 ;; esac
    done
}
paths_load
# protected_load:start
#   purpose: read the protected worktree names (one per line, # comments, blank lines ignored) from the
#            node file ${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/keep-one-protected.conf, or FAIL. Path
#            override: KO_PROTECTED_FILE (tests). No file or unreadable: exit 2, nothing is deleted
#            in any mode (--wt-dry, --auto, --apply).
#   input:   KO_PROTECTED_FILE
#   output:  sets KO_PROTECTED (space-separated names)
#   sideEffects: reads the file
# protected_load:end
protected_load() {
    KO_PROTECTED_FILE="${KO_PROTECTED_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/keep-one-protected.conf}"
    if [ ! -f "$KO_PROTECTED_FILE" ] || [ ! -r "$KO_PROTECTED_FILE" ]; then
        echo "keep-one-check: FAIL: protected trees file missing or unreadable: $KO_PROTECTED_FILE (one tree name per line); nothing deleted" >&2
        exit 2
    fi
    KO_PROTECTED=""
    while IFS= read -r pt_line || [ -n "$pt_line" ]; do
        pt_line="${pt_line%%#*}"
        pt_line="$(printf '%s' "$pt_line" | tr -d ' \t\r')"
        [ -n "$pt_line" ] || continue
        KO_PROTECTED="$KO_PROTECTED $pt_line"
    done <"$KO_PROTECTED_FILE"
    KO_PROTECTED="$KO_PROTECTED "
}
protected_load
is_protected() { case "$KO_PROTECTED" in *" $1 "*) return 0 ;; esac; return 1; }
KO_REF_EXTRA="${KO_REF_EXTRA:-}"
KO_KEEP_TARGET="${KO_KEEP_TARGET:-${KO_TARGET_ROOT}/hrc}"
KO_MAIN_BRANCH="${KO_MAIN_BRANCH:-main}"
KO_BACKUP_GLOB="${KO_BACKUP_GLOB:-matrix-hs*}"
KO_CLEANUP_PATHS="${KO_CLEANUP_PATHS:-}"
KO_SERVICE="${KO_SERVICE:-mrgd_node}"
CAP_GB="${KEEP_ONE_CAP_GB:-12}"

APPLY=0
AUTO=0
WTDRY=0
EXTRA=""
for a in "$@"; do
    case "$a" in
        --apply) APPLY=1 ;;
        --auto) AUTO=1 ;;
        --wt-dry) WTDRY=1 ;;
        -*) echo "keep-one-check: unknown flag $a" >&2; exit 2 ;;
        *) EXTRA="$EXTRA
$a" ;;
    esac
done

if [ "$AUTO" = 1 ] && [ "$APPLY" = 1 ]; then echo "keep-one-check: --auto and --apply are exclusive" >&2; exit 2; fi
if [ "$WTDRY" = 1 ] && { [ "$AUTO" = 1 ] || [ "$APPLY" = 1 ]; }; then echo "keep-one-check: --wt-dry excludes --auto and --apply" >&2; exit 2; fi
KO_SVC_USER="mrgd"

ROWS="$(mktemp)" || exit 2
trap 'rm -f "$ROWS" "$ROWS".*' EXIT

# st_check:start
#   purpose: decide whether the test hooks may be honored (selftest mode with a mktemp root only)
#   input:   KO_SELFTEST, KO_SELFTEST_ROOT
#   output:  sets ST_OK=1/0 and ST_ROOT (realpath of the root)
#   sideEffects: none
# st_check:end
ST_OK=0
ST_ROOT=""
st_check() {
    [ "${KO_SELFTEST:-}" = 1 ] && [ -n "${KO_SELFTEST_ROOT:-}" ] || return 0
    tb="$(realpath "$(dirname "$(mktemp -u)")" 2>/dev/null)" || return 0
    sr="$(realpath "$KO_SELFTEST_ROOT" 2>/dev/null)" || return 0
    case "$sr/" in "$tb"/ko-selftest.*) ST_OK=1; ST_ROOT="$sr" ;; esac
}
st_check
if [ "$AUTO" = 1 ] && [ "$ST_OK" != 1 ]; then
    unset KO_LIVE_BUILD KO_LIVE_SHA
fi

# allow_load:start
#   purpose: read and validate the owner's allow file (outside the repo)
#   input:   XDG_CONFIG_HOME or HOME; test hook KO_TEST_ALLOW_FILE (selftest mode only)
#   output:  fills ALLOW (one realpath prefix per line); returns 1 and sets ALLOW_ERR when unusable
#   sideEffects: reads the file
# allow_load:end
ALLOW=""
ALLOW_ERR=""
allow_load() {
    f="${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/keep-one.allow"
    if [ "$ST_OK" = 1 ] && [ -n "${KO_TEST_ALLOW_FILE:-}" ]; then
        d="$(realpath "$(dirname "$KO_TEST_ALLOW_FILE")" 2>/dev/null)"
        case "$d/" in "$ST_ROOT"/*) f="$KO_TEST_ALLOW_FILE" ;; *) ALLOW_ERR="allow file hook outside the test root"; return 1 ;; esac
    fi
    if [ -L "$f" ]; then ALLOW_ERR="allow file is a symlink"; return 1; fi
    if [ ! -f "$f" ]; then ALLOW_ERR="allow file missing"; return 1; fi
    own="$(stat -f %u "$f" 2>/dev/null)"
    if [ "$own" != "$(id -u)" ] && [ "$own" != 0 ]; then ALLOW_ERR="allow file owner not trusted"; return 1; fi
    pm="$(stat -f %Sp "$f" 2>/dev/null)"
    if [ "$(printf %s "$pm" | cut -c6)" != - ] || [ "$(printf %s "$pm" | cut -c9)" != - ]; then
        ALLOW_ERR="allow file writable by group/others"; return 1
    fi
    bad=""
    while IFS= read -r l; do
        case "$l" in
            ""|"#"*) continue ;;
            /) bad=1; continue ;;
            */..|*/../*) bad=1; continue ;;
            /*) ;;
            *) bad=1; continue ;;
        esac
        r="$(realpath "$l" 2>/dev/null)" || continue
        ALLOW="$ALLOW$r
"
    done <"$f"
    if [ -n "$bad" ]; then ALLOW=""; ALLOW_ERR="allow file has an invalid line"; return 1; fi
    if [ -z "$ALLOW" ]; then ALLOW_ERR="allow file empty"; return 1; fi
}

# in_allow:start
#   purpose: true if the path (by realpath) lies strictly inside an allow prefix
#   input:   $1 path; ALLOW
#   output:  none; exit 0 when inside
#   sideEffects: none
# in_allow:end
in_allow() {
    rp="$(realpath "$1" 2>/dev/null)" || return 1
    printf '%s' "$ALLOW" | {
        while IFS= read -r a; do
            [ -n "$a" ] || continue
            [ "$rp" = "$a" ] && continue
            case "$rp/" in "$a"/*) exit 0 ;; esac
        done
        exit 1
    }
}

# svc_overlap:start
#   purpose: true if the path is inside, or is a parent of, the service user's home dir
#   input:   $1 path; KO_SVC_USER; test hook KO_TEST_SVC_HOME (selftest mode only)
#   output:  none; exit 0 on overlap
#   sideEffects: none
# svc_overlap:end
svc_overlap() {
    if [ "$ST_OK" = 1 ] && [ -n "${KO_TEST_SVC_HOME:-}" ]; then h="$KO_TEST_SVC_HOME"
    else h="$(getent passwd "$KO_SVC_USER" 2>/dev/null | cut -d: -f6)"; fi
    [ -n "$h" ] || return 1
    h="$(realpath "$h" 2>/dev/null || echo "$h")"
    rp="$(realpath "$1" 2>/dev/null || echo "$1")"
    case "$rp/" in "$h"/*) return 0 ;; esac
    case "$h/" in "$rp"/*) return 0 ;; esac
    return 1
}

# rd_rep:start
#   purpose: read-only command on a REPORT-ONLY path: as the user, then once with sudo -n; a sudo
#            read leaves the flag file $ROWS.sudo so the row is marked "listed via sudo"
#   input:   the command and args (callers pass only report-only dir paths, never a DELETE candidate)
#   output:  the command output
#   sideEffects: may create the flag file
# rd_rep:end
rd_rep() {
    "$@" 2>/dev/null && return 0
    sudo -n "$@" 2>/dev/null && { : >"$ROWS.sudo"; vs_note rep "$1"; return 0; }
    return 1
}

# rd_tab:start
#   purpose: read a system table that holds no candidate path (service status, procstat of one pid,
#            fstat of one path): as the user, then once with sudo -n. A read that went through sudo
#            records its label in $ROWS.elev and leaves the flag $ROWS.vs.<tag>; rows decided from
#            that table get the mark. When neither way works: returns 1 (callers treat it as busy).
#   input:   $1 tag, $2 label (printed in the report header, no paths), then the command and args
#   output:  the command output
#   sideEffects: may create the flag and elevation-list files; never prints the environment
# rd_tab:end
rd_tab() {
    rt_tag="$1"; rt_label="$2"; shift 2
    "$@" 2>/dev/null && return 0
    if sudo -n "$@" 2>/dev/null; then vs_note "$rt_tag" "$rt_label"; return 0; fi
    return 1
}

# rd_elev:start
#   purpose: same as rd_tab but sudo -n first (a table that is only complete for root: all processes,
#            the owner of a lock file); falls back to the plain read. Empty output counts as failure.
#   input:   $1 tag, $2 label, then the command and args
#   output:  the command output
#   sideEffects: as rd_tab
# rd_elev:end
rd_elev() {
    re_tag="$1"; re_label="$2"; shift 2
    re_o="$(sudo -n "$@" 2>/dev/null)"
    if [ -n "$re_o" ]; then vs_note "$re_tag" "$re_label"; printf '%s\n' "$re_o"; return 0; fi
    re_o="$("$@" 2>/dev/null)"
    [ -n "$re_o" ] || return 1
    printf '%s\n' "$re_o"
}

# vs_note:start
#   purpose: remember that a table was read through sudo (flag per tag, label once in the list)
#   input:   $1 tag, $2 label
#   output:  none
#   sideEffects: writes $ROWS.vs.<tag> and appends to $ROWS.elev
# vs_note:end
vs_note() {
    : >"$ROWS.vs.$1"
    grep -qxF "$2" "$ROWS.elev" 2>/dev/null || printf '%s\n' "$2" >>"$ROWS.elev"
}

# vs_mark:start
#   purpose: the text " (via sudo)" when any of the given tables was read through sudo
#   input:   tags
#   output:  the mark or nothing
#   sideEffects: none
# vs_mark:end
VS_MARK="(via sudo)"
vs_mark() {
    for vm_t in "$@"; do
        [ -e "$ROWS.vs.$vm_t" ] && { printf ' %s' "$VS_MARK"; return 0; }
    done
    return 0
}

SUDO_MARK="(listed via sudo)"
LSUDO=0

# is_denied:start
#   purpose: hard deny list; true if the path must never be touched
#   input:   $1 path
#   output:  none; exit 0 when denied
#   sideEffects: none
# is_denied:end
is_denied() {
    p="${1%/}"
    set -f
    for pat in $KO_DENY_NAMES; do
        case "$p" in $pat) set +f; return 0 ;; esac
    done
    set +f
    case "$p" in
        # the one carve-out: the incremental cache dir of the sibling debug profile (scan_debug_root)
        "${KO_TARGET_ROOT}/debug/incremental") ;;
        "${KO_TARGET_ROOT}/debug"|"${KO_TARGET_ROOT}/debug/"*|"${KO_TARGET_ROOT}/release"|"${KO_TARGET_ROOT}/release/"*) return 0 ;;
        "${KO_TARGET_ROOT}/aarch64-unknown-freebsd"|"${KO_TARGET_ROOT}/aarch64-unknown-freebsd/"*) return 0 ;;
        "${KO_TARGET_ROOT}/tmp"|"${KO_TARGET_ROOT}/tmp/"*) return 0 ;;
    esac
    for d in $KO_DENY_DIRS; do
        d="${d%/}"; [ -n "$d" ] || continue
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
#   sideEffects: runs procstat -f / -b read-only (plain; sudo -n only for procstat -f <pid>, see below); never -e, never
#                reads process environments; signals nothing
# proc_load:end
proc_load() {
    : >"$ROWS.pf"; : >"$ROWS.pb"
    PROC_OK=0
    # Measured once (same host, plain user vs sudo -n):
    #   procstat -b -a: 230 pids / 231 rows plain vs 231 pids / 232 rows with sudo (the difference is
    #                   only the short-lived sudo/procstat processes themselves), 196 vs 197 rows with an
    #                   exe path -> the same table, so it is read without sudo.
    #   procstat -f -a: 112 cwd rows (123 pids) plain vs 200 cwd rows (200 pids) with sudo -> sees less
    #                   (other users' processes). So sudo -n stays ONLY for procstat -f <pid>, one pid at
    #                   a time, for the pids of the exe table that the plain -f -a did not list at all.
    pf_all="$(procstat -f -a 2>/dev/null)"
    printf '%s\n' "$pf_all" | awk '$3=="cwd" {print $1" "$2" "$NF}' >"$ROWS.pf"
    o="$(procstat -b -a 2>/dev/null)"
    printf '%s\n' "$o" | awk 'NR>1 {print $1" "$2" "$NF}' >"$ROWS.pb"
    printf '%s\n' "$pf_all" | awk 'NR>1 {print $1}' | sort -u >"$ROWS.seen"
    awk 'FILENAME==ARGV[1] {s[$1]=1; next} !($1 in s) {print $1}' "$ROWS.seen" "$ROWS.pb" >"$ROWS.miss"
    if [ -s "$ROWS.miss" ]; then
        vs_note proc 'procstat -f <pid>'
        while read -r mp; do
            case "$mp" in ''|*[!0-9]*) continue ;; esac
            sudo -n procstat -f "$mp" 2>/dev/null | awk '$3=="cwd" {print $1" "$2" "$NF}' >>"$ROWS.pf"
        done <"$ROWS.miss"
    fi
    [ -s "$ROWS.pf" ] && [ -s "$ROWS.pb" ] && PROC_OK=1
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

# cron_load:start
#   purpose: read the crontab text into $ROWS.ct: the invoking user's own and root's only. "no crontab
#            for ..." is an empty table, not an error. CT_OK=0 when neither could be read (no way to
#            say "not referenced" then). The content is only grepped, never printed.
#   input:   none
#   output:  fills $ROWS.ct, sets CT_OK
#   sideEffects: runs crontab -l (own) and sudo -n crontab -l -u root
# cron_load:end
CT_OK=1
cron_load() {
    : >"$ROWS.ct"; CT_OK=0
    co="$(crontab -l 2>"$ROWS.cerr")"; cr=$?
    if [ "$cr" = 0 ]; then CT_OK=1; printf '%s\n' "$co" >>"$ROWS.ct"
    elif grep -q '^crontab: no crontab for' "$ROWS.cerr" 2>/dev/null; then CT_OK=1; fi
    co="$(sudo -n crontab -l -u root 2>"$ROWS.cerr")"; cr=$?
    if [ "$cr" = 0 ]; then CT_OK=1; printf '%s\n' "$co" >>"$ROWS.ct"; vs_note cron 'crontab -l -u root'
    elif grep -q '^crontab: no crontab for' "$ROWS.cerr" 2>/dev/null; then CT_OK=1; vs_note cron 'crontab -l -u root'; fi
    rm -f "$ROWS.cerr"
    return 0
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
    for r in $KO_REF_EXTRA; do
        if [ -f "$r" ]; then
            printf '%s\n' "$r" >>"$ROWS.rf"
        elif [ -d "$r" ]; then
            find "$r" -maxdepth 3 -type f -size -1024k \( -name '*.sh' -o -name '*.conf' -o -name '*.cfg' \
                -o -name '*.toml' -o -name '*.yaml' -o -name '*.yml' -o -name '*.py' -o -name '*.json' \) 2>/dev/null >>"$ROWS.rf"
        fi
    done
    sort -u "$ROWS.rf" -o "$ROWS.rf"
    if [ -n "${KO_CRONTAB_FILE:-}" ]; then
        cat "$KO_CRONTAB_FILE" >"$ROWS.ct" 2>/dev/null || : >"$ROWS.ct"
    else
        cron_load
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
#   purpose: disk usage of a file or dir in KiB; sudo only for a REPORT row
#   input:   $1 path  $2 action
#   output:  integer on stdout (0 if unreadable)
#   sideEffects: none
# size_kb:end
size_kb() {
    if [ "${2:-}" = REPORT ]; then rd_rep du -sk "$1"; else du -sk "$1" 2>/dev/null; fi | awk '{print $1; f=1} END{if(!f) print 0}'
}

# add_row:start
#   purpose: append one table row
#   input:   $1 path  $2 action  $3 reason  $4 optional space-separated table tags the decision used;
#            when one of those tables was read through sudo the reason gets the mark "(via sudo)"
#   output:  none
#   sideEffects: writes to the rows file; denied paths are forced to DENY with size 0
# add_row:end
add_row() {
    if is_denied "$1"; then
        printf '%s\t%s\t%s\t%s\n' "$1" 0 DENY "hard deny list (refused)" >>"$ROWS"
        return
    fi
    rm -f "$ROWS.sudo"
    k="$(size_kb "$1" "$2")"
    r="$3"
    # shellcheck disable=SC2086
    [ -n "${4:-}" ] && r="$r$(vs_mark $4)"
    if [ "$2" = REPORT ] && { [ "$LSUDO" = 1 ] || [ -e "$ROWS.sudo" ]; }; then r="$r $SUDO_MARK"; fi
    printf '%s\t%s\t%s\t%s\n' "$1" "$k" "$2" "$r" >>"$ROWS"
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
    pid="$(rd_tab svc 'service status' service "$KO_SERVICE" status | sed -n 's/.*pid \([0-9][0-9]*\).*/\1/p' | head -n 1)"
    [ -n "$pid" ] || return 0
    LIVE_EXE="$(rd_tab svc 'procstat -b <pid>' procstat -b "$pid" | awk 'NR==2 {print $NF}')"
    [ -n "$LIVE_EXE" ] || return 0
    if [ -z "${KO_REPORT_DIRS+x}" ] || report_only "$LIVE_EXE"; then
        LIVE_SHA="$(rd_rep sha256 -q "$LIVE_EXE")"
    else
        LIVE_SHA="$(sha256 -q "$LIVE_EXE" 2>/dev/null)"
    fi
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
        rm -f "$ROWS.sudo"
        if [ "$isrep" = 1 ]; then
            rd_rep find "$d" -maxdepth 1 -type f -name "$KO_BACKUP_GLOB" | sort >"$ROWS.list"
        else
            find "$d" -maxdepth 1 -type f -name "$KO_BACKUP_GLOB" 2>/dev/null | sort >"$ROWS.list"
        fi
        dsudo=0; [ -e "$ROWS.sudo" ] && dsudo=1
        while IFS= read -r f; do
            case "$f" in
                *.keep) add_row "$f" SKIP "marked .keep by its owner"; continue ;;
            esac
            if [ "$isrep" = 1 ]; then
                if [ -n "$LIVE_EXE" ] && [ "$f" = "$LIVE_EXE" ]; then
                    LSUDO=$dsudo
                    add_row "$f" REPORT "deployed binary itself (report-only dir)"
                else
                    rm -f "$ROWS.sudo"
                    s="$(rd_rep sha256 -q "$f")"
                    LSUDO=$dsudo; [ -e "$ROWS.sudo" ] && LSUDO=1
                    if [ -n "$LIVE_SHA" ] && [ "$s" = "$LIVE_SHA" ]; then
                        add_row "$f" REPORT "sha matches the deployed binary (report-only dir)"
                    else
                        add_row "$f" REPORT "other backup (report-only dir, never deleted)"
                    fi
                fi
                continue
            fi
            bt="svc proc cron"
            if [ -z "$LIVE_SHA" ]; then
                add_row "$f" SKIP "live sha unknown, not touched" "$bt"
                continue
            fi
            s="$(sha256 -q "$f" 2>/dev/null)"
            if [ "$s" = "$LIVE_SHA" ]; then
                add_row "$f" KEEP "sha matches the deployed binary" "$bt"
            elif [ "$PROC_OK" != 1 ]; then
                add_row "$f" SKIP "process table unreadable" "$bt"
            elif [ -n "$(proc_runs "$f")" ]; then
                add_row "$f" SKIP "live process uses it as exe ($(proc_runs "$f"))" "$bt"
            elif [ "$CT_OK" != 1 ]; then
                add_row "$f" SKIP "crontab unreadable" "$bt"
            elif [ -n "$(ref_hit "$f")" ]; then
                add_row "$f" SKIP "referenced by $(ref_hit "$f")" "$bt"
            else
                add_row "$f" DELETE "backup, sha differs, not running, not referenced" "$bt"
            fi
        done <"$ROWS.list"
        LSUDO=0
        rm -f "$ROWS.list"
    done
}

# scan_cleanup_paths:start
#   purpose: node-managed copy paths (copy journal and copy catalog) tracked by
#            keep-one: each existing path is kept and reported in the plan.
#            Deletions happen only through --apply of the committed keep-one,
#            never by hand. A denied path is reported DENY by add_row.
#   input:   KO_CLEANUP_PATHS (space-separated node paths; optional, read from the
#            node paths config). Honors the hard deny list.
#   output:  none
#   sideEffects: adds KEEP/DENY/SKIP rows
# scan_cleanup_paths:end
scan_cleanup_paths() {
    for x in $KO_CLEANUP_PATHS; do
        case "$x" in "") continue ;; esac
        if [ -e "$x" ]; then
            add_row "$x" KEEP "node copy, live (keep-one managed)"
        else
            printf '%s\t0\tSKIP\t%s\n' "$x" "does not exist" >>"$ROWS"
        fi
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

# scan_local_targets:start
#   purpose: tree-local ./target in the trunk and in every worktree: DELETE by policy, SKIP while
#            a build is live or a live process (procstat cwd/exe, fstat) uses the directory
#   input:   $1 live build "pid comm" or empty
#   output:  none
#   sideEffects: adds rows; runs fstat read-only
# scan_local_targets:end
scan_local_targets() {
    for w in "$KO_MAIN_REPO" "$KO_WT_ROOT"/*; do
        t="${w%/}/target"
        [ -d "$t" ] || continue
        if [ -n "$1" ]; then
            add_row "$t" SKIP "live build process ($1) may be using the target"
        elif [ "$PROC_OK" != 1 ]; then
            add_row "$t" SKIP "process table unreadable" proc
        elif [ -n "$(proc_in_tree "$t")" ]; then
            add_row "$t" SKIP "live process cwd/exe inside ($(proc_in_tree "$t"))" proc
        elif ! fo="$(rd_tab fstat 'fstat' fstat "$t")"; then
            add_row "$t" SKIP "fstat unreadable, treated as in use" proc fstat
        elif [ -n "$(printf '%s\n' "$fo" | awk 'NR>1 {print $2; exit}')" ]; then
            add_row "$t" SKIP "live process has the directory open (fstat)" proc fstat
        else
            add_row "$t" DELETE "tree-local target, policy: shared only" proc fstat
        fi
    done
}

# scan_debug_root:start
#   purpose: the sibling debug profile <KO_TARGET_ROOT>/debug, which stays on the hard deny list as a
#            whole. Only two kinds of rows are made there: <debug>/incremental is DELETE ("incremental
#            cache, disabled by policy"; SKIP while a build is live, the process table or fstat is
#            unreadable, or a live process has its cwd/exe inside or the dir open), and the files
#            named by KO_BACKUP_GLOB plus every file directly inside that a live process runs as exe
#            are SKIP (never removed). deps and everything else get no row.
#   input:   $1 live build "pid comm" or empty; KO_TARGET_ROOT, KO_BACKUP_GLOB
#   output:  none
#   sideEffects: adds rows (SKIP rows are written directly, the dir is denied for add_row); runs fstat read-only
# scan_debug_root:end
scan_debug_root() {
    sd="${KO_TARGET_ROOT%/}/debug"
    [ -d "$sd" ] || return 0
    t="$sd/incremental"
    if [ -d "$t" ] && [ ! -L "$t" ]; then
        if [ -n "$1" ]; then
            add_row "$t" SKIP "live build process ($1) may be writing to the target"
        elif [ "$PROC_OK" != 1 ]; then
            add_row "$t" SKIP "process table unreadable" proc
        elif [ -n "$(proc_in_tree "$t")" ]; then
            add_row "$t" SKIP "live process cwd/exe inside ($(proc_in_tree "$t"))" proc
        elif ! fo="$(rd_tab fstat 'fstat' fstat "$t")"; then
            add_row "$t" SKIP "fstat unreadable, treated as in use" proc fstat
        elif [ -n "$(printf '%s\n' "$fo" | awk 'NR>1 {print $2; exit}')" ]; then
            add_row "$t" SKIP "live process has the directory open (fstat)" proc fstat
        else
            add_row "$t" DELETE "incremental cache, disabled by policy" proc fstat
        fi
    fi
    {
        set -f
        for g in $KO_BACKUP_GLOB; do
            find "$sd" -maxdepth 1 -type f -name "$g" 2>/dev/null
        done
        set +f
        awk -v d="$sd/" 'index($3, d)==1 && index(substr($3, length(d)+1), "/")==0 {print $3}' "$ROWS.pb"
    } | sort -u >"$ROWS.dbg"
    while IFS= read -r f; do
        [ -f "$f" ] || continue
        if [ "$PROC_OK" = 1 ] && [ -n "$(proc_runs "$f")" ]; then
            r="live process runs it as exe ($(proc_runs "$f")), not touched"
        else
            r="debug profile binary, not touched"
        fi
        printf '%s\t%s\tSKIP\t%s\n' "$f" "$(size_kb "$f" SKIP)" "$r" >>"$ROWS"
    done <"$ROWS.dbg"
    rm -f "$ROWS.dbg"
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
    scan_local_targets "$bl"
    scan_debug_root "$bl"
    lkb="$(lock_busy)"
    merged="$(git -C "$KO_MAIN_REPO" branch --merged "$KO_MAIN_BRANCH" --format='%(refname:short)' 2>/dev/null)"
    for n in $KO_WT_NAMES; do
        w="$KO_WT_ROOT/$n"
        [ -d "$w" ] || continue
        if is_protected "$n"; then add_row "$w" SKIP "protected tree"; continue; fi
        if is_denied "$w"; then add_row "$w" DENY x; continue; fi
        br="$(git -C "$w" branch --show-current 2>/dev/null)"
        dirty="$(git -C "$w" status --porcelain 2>/dev/null | wc -l | tr -d ' ')"
        if [ -z "$br" ]; then
            add_row "$w" SKIP "no branch (detached or not a worktree)"
        elif ! printf '%s\n' "$merged" | grep -qxF "$br"; then
            add_row "$w" SKIP "branch not merged into $KO_MAIN_BRANCH"
        elif [ "$dirty" != 0 ]; then
            add_row "$w" SKIP "uncommitted changes ($dirty)"
        elif [ -n "$lkb" ]; then
            add_row "$w" SKIP "accept/build lock is held ($lkb), a run may be using this tree" lock
        elif [ "$PROC_OK" != 1 ]; then
            add_row "$w" SKIP "process table unreadable" proc
        elif [ -n "$(proc_in_tree "$w")" ]; then
            add_row "$w" SKIP "live process cwd/exe inside tree ($(proc_in_tree "$w"))" proc
        else
            add_row "$w" DELETE "branch merged, tree clean, no live process inside" proc
        fi
    done
    scan_old_trees
}

# scan_old_trees:start
#   purpose: every other linked worktree under KO_WT_ROOT (any name not in KO_WT_NAMES): DELETE only when
#            git status is empty and HEAD is contained in the main branch (detached trees count). Never:
#            the main repo, a tree with changes, the trees named in the protected file, any tree while the
#            accept/build lock is held (see lock_busy), the tree this script runs from. Removal is by "git worktree remove" without --force (do_apply).
#   input:   KO_WT_ROOT, KO_WT_NAMES, KO_MAIN_REPO, KO_MAIN_BRANCH
#   output:  none
#   sideEffects: adds rows; reads git
# scan_old_trees:end
scan_old_trees() {
    lkb="$(lock_busy)"
    own="$(git -C "$(dirname "$0")" rev-parse --show-toplevel 2>/dev/null)"
    own="$(realpath "$own" 2>/dev/null || echo "$own")"
    mainrp="$(realpath "$KO_MAIN_REPO" 2>/dev/null || echo "$KO_MAIN_REPO")"
    for w in "$KO_WT_ROOT"/*; do
        # a linked worktree has a .git FILE; the main repo (a .git dir) and plain dirs are not listed
        [ -d "$w" ] && [ ! -L "$w" ] && [ -f "$w/.git" ] || continue
        n="$(basename "$w")"
        case " $KO_WT_NAMES " in *" $n "*) continue ;; esac
        wrp="$(realpath "$w" 2>/dev/null || echo "$w")"
        [ "$wrp" = "$mainrp" ] && continue
        if is_protected "$n"; then add_row "$w" SKIP "protected tree"; continue; fi
        if [ "$wrp" = "$own" ]; then add_row "$w" SKIP "tree this script runs from"; continue; fi
        if is_denied "$w"; then add_row "$w" DENY x; continue; fi
        hd="$(git -C "$w" rev-parse --verify -q HEAD 2>/dev/null)"
        dirty="$(git -C "$w" status --porcelain 2>/dev/null | wc -l | tr -d ' ')"
        if [ -z "$hd" ]; then
            add_row "$w" SKIP "no HEAD (not a usable worktree)"
        elif ! git -C "$KO_MAIN_REPO" merge-base --is-ancestor "$hd" "$KO_MAIN_BRANCH" 2>/dev/null; then
            add_row "$w" SKIP "HEAD not in $KO_MAIN_BRANCH"
        elif [ "$dirty" != 0 ]; then
            add_row "$w" SKIP "uncommitted changes ($dirty)"
        elif [ -n "$lkb" ]; then
            add_row "$w" SKIP "accept/build lock is held ($lkb), a run may be using this tree" lock
        elif [ "$PROC_OK" != 1 ]; then
            add_row "$w" SKIP "process table unreadable" proc
        elif [ -n "$(proc_in_tree "$w")" ]; then
            add_row "$w" SKIP "live process cwd/exe inside tree ($(proc_in_tree "$w"))" proc
        else
            add_row "$w" DELETE "HEAD in $KO_MAIN_BRANCH, tree clean, no live process inside" proc
        fi
    done
}

# lock_busy:start
#   purpose: true when some process holds the build/accept lock file open (fstat, read-only)
#   input:   KO_LOCK_FILE (default <state dir>/accept.lock)
#   output:  "pid" on stdout when busy, "unreadable" when the table cannot be read (counts as busy),
#            empty when free or the file does not exist
#   sideEffects: runs fstat read-only; never takes the lock itself
# lock_busy:end
lock_busy() {
    lf="${KO_LOCK_FILE:-$KO_STATE_DIR/accept.lock}"
    [ -e "$lf" ] || return 0
    o="$(rd_elev lock 'fstat <lock file>' fstat "$lf")" || { echo "unreadable"; return 0; }
    # a holder that is an ancestor of this process (lockf/dev.sh wrapping us) is our own lock, not a foreign run
    ch=" "; p=$$; n=0
    while [ -n "$p" ] && [ "$p" -gt 1 ] 2>/dev/null && [ "$n" -lt 64 ]; do
        ch="$ch$p "; n=$((n + 1))
        p="$(ps -o ppid= -p "$p" 2>/dev/null | tr -d ' ')"
    done
    printf '%s\n' "$o" | awk -v ch="$ch" 'NR>1 && $3 ~ /^[0-9]+$/ && index(ch, " " $3 " ") == 0 {print $3; exit}'
}

# report_only:start
#   purpose: true when the path is inside (or above) a report-only dir or the service user's home
#   input:   $1 path; KO_REPORT_DIRS, KO_SVC_USER
#   output:  none; exit 0 when report-only
#   sideEffects: none (string comparison only, nothing under those dirs is touched)
# report_only:end
report_only() {
    rpd="${KO_REPORT_DIRS-}"
    h="$(getent passwd "$KO_SVC_USER" 2>/dev/null | cut -d: -f6)"
    [ -n "$h" ] && rpd="$rpd $h"
    for x in $rpd; do
        x="${x%/}"; [ -n "$x" ] || continue
        case "${1%/}/" in "$x"/*) return 0 ;; esac
        case "$x/" in "${1%/}"/*) return 0 ;; esac
    done
    return 1
}

# scan_cap:start
#   purpose: over-cap rule. When the shared target is still above the cap after every other
#            DELETE row inside it is counted as removed, the whole build profile <keep>/debug is
#            DELETE ("over cap, rebuildable build profile"). Nothing else in the target is
#            guessed at. SKIP while cargo/rustc is live or the build lock is held; REPORT in a
#            report-only dir. Under the cap, or without a profile dir, no row is added.
#   input:   $ROWS, CAP_GB, KO_KEEP_TARGET
#   output:  none
#   sideEffects: adds one row; drops the DELETE rows nested in the profile (they go with it)
# scan_cap:end
scan_cap() {
    cdir="${KO_KEEP_TARGET%/}/debug"
    [ -d "$cdir" ] || return 0
    is_denied "$cdir" && return 0
    over="$(awk -F'\t' -v k="${KO_KEEP_TARGET%/}" -v c="$CAP_GB" '
        $1==k && $3=="KEEP" {tot=$2}
        $3=="DELETE" && index($1, k "/")==1 {gone+=$2}
        END {print ((tot-gone)/1048576 > c) ? 1 : 0}' "$ROWS")"
    [ "$over" = 1 ] || return 0
    bl="$(build_live)"
    lb="$(lock_busy)"
    if [ -n "$bl" ]; then
        add_row "$cdir" SKIP "over cap, but a live build process ($bl) runs"
    elif [ -n "$lb" ]; then
        add_row "$cdir" SKIP "over cap, but the build lock is held (pid $lb)" lock
    elif report_only "$cdir"; then
        add_row "$cdir" REPORT "over cap, report-only dir (never deleted)"
    elif [ "$PROC_OK" != 1 ]; then
        add_row "$cdir" SKIP "over cap, process table unreadable" proc lock
    elif [ -n "$(proc_in_tree "$cdir")" ]; then
        add_row "$cdir" SKIP "over cap, live process cwd/exe inside ($(proc_in_tree "$cdir"))" proc lock
    else
        awk -F'\t' -v d="$cdir" '!($3=="DELETE" && index($1, d "/")==1)' "$ROWS" >"$ROWS.cap" && cat "$ROWS.cap" >"$ROWS"
        add_row "$cdir" DELETE "over cap, rebuildable build profile" proc lock
    fi
}

# do_apply:start
#   purpose: remove the DELETE rows (only under --apply) as the invoking user only; re-checks the
#            deny list first; a path that stays is reported and turns the verdict FAIL (no retry)
#   input:   the rows file
#   output:  one line per removal on stdout; "apply: FAILED <path>: <reason>" per path that stayed
#   sideEffects: DELETES files and dirs; sets APPLY_FAILS
# do_apply:end
do_apply() {
    APPLY_FAILS=0
    while IFS="	" read -r p k a r; do
        [ "$a" = DELETE ] || continue
        if is_denied "$p"; then echo "apply: refused $p"; continue; fi
        why=""
        if [ -d "$p" ] && git -C "$p" rev-parse --git-dir >/dev/null 2>&1 \
           && [ -f "$p/.git" ]; then
            why="$(git -C "$KO_MAIN_REPO" worktree remove "$p" 2>&1 | head -n 1)"
            if [ -e "$p" ]; then
                echo "apply: FAILED $p: ${why:-worktree remove failed}"; APPLY_FAILS=$((APPLY_FAILS + 1))
            else echo "apply: removed worktree $p"; fi
        else
            if [ -d "$p" ] && [ ! -L "$p" ]; then why="$(rm -rf "$p" 2>&1 | head -n 1)"
            else why="$(rm -f "$p" 2>&1 | head -n 1)"; fi
            if [ -e "$p" ] || [ -L "$p" ]; then
                echo "apply: FAILED $p: ${why:-not removed by the invoking user}"; APPLY_FAILS=$((APPLY_FAILS + 1))
            else echo "apply: removed $p"; fi
        fi
    done <"$ROWS"
}

# scan_all:start
#   purpose: (re)build the rows file from scratch using a fresh process table
#   input:   KO_* variables, EXTRA
#   output:  none
#   sideEffects: rewrites $ROWS
# scan_all:end
scan_all() {
    : >"$ROWS"
    proc_load
    scan_trees
    scan_backups
    scan_cleanup_paths
    for x in $EXTRA; do
        if [ "${x%/}" = "${KO_KEEP_TARGET%/}" ]; then
            add_row "$x" KEEP "the one shared build target"
        elif is_protected "$(basename "$x")"; then
            add_row "$x" SKIP "protected tree"
        elif [ -e "$x" ]; then
            add_row "$x" DELETE "passed explicitly"
        else
            printf '%s\t0\tSKIP\t%s\n' "$x" "does not exist" >>"$ROWS"
        fi
    done
    scan_cap
}

# summarize:start
#   purpose: compute the totals and the verdict from the current rows
#   input:   $ROWS, CAP_GB
#   output:  sets kept_kb free_kb n_deny n_skip verdict
#   sideEffects: none
# summarize:end
summarize() {
    kept_kb="$(awk -F'\t' '$3=="KEEP"{s+=$2} END{print s+0}' "$ROWS")"
    free_kb="$(awk -F'\t' '$3=="DELETE"{s+=$2} END{print s+0}' "$ROWS")"
    n_deny="$(awk -F'\t' '$3=="DENY"{n++} END{print n+0}' "$ROWS")"
    n_skip="$(awk -F'\t' '$3=="SKIP"{n++} END{print n+0}' "$ROWS")"
    verdict="$(awk -v k="$kept_kb" -v c="$CAP_GB" 'BEGIN{print (k/1048576 > c) ? "FAIL" : "PASS"}')"
}

# final_line:start
#   purpose: print the one KEEP-ONE line for the current totals
#   input:   $1 mode; $2 optional freed_kb (apply mode)
#   output:  the line
#   sideEffects: none
# final_line:end
final_line() {
    kept_gb="$(awk -v k="$kept_kb" 'BEGIN{printf("%.1f", k/1048576)}')"
    free_gb="$(awk -v k="$free_kb" 'BEGIN{printf("%.1f", k/1048576)}')"
    extra=""
    if [ -n "${2:-}" ]; then extra=" freed_gb=$(awk -v k="$2" 'BEGIN{printf("%.1f", k/1048576)}')"; fi
    echo "KEEP-ONE verdict=$verdict mode=$1 kept_gb=$kept_gb would_free_gb=$free_gb deny=$n_deny skip=$n_skip$extra"
}

# auto_gate:start
#   purpose: decide whether the unattended apply may run; checks every condition on the rows
#   input:   $ROWS, the allow file
#   output:  sets GATE_MSG; returns 0 = apply, 1 = stop, 2 = skip (live build)
#   sideEffects: none
# auto_gate:end
auto_gate() {
    GATE_MSG=""
    if ! allow_load; then GATE_MSG="стоп, нет белого списка ($ALLOW_ERR)"; return 1; fi
    if [ "$n_deny" != 0 ]; then GATE_MSG="стоп, deny=$n_deny"; return 1; fi
    while IFS="	" read -r p k a r; do
        [ "$a" = DELETE ] || continue
        if svc_overlap "$p"; then GATE_MSG="стоп, затронут каталог сервиса: $p"; return 1; fi
        if ! in_allow "$p"; then GATE_MSG="стоп, вне белого списка: $p"; return 1; fi
    done <"$ROWS"
    bl="$(build_live)"
    if [ -n "$bl" ]; then GATE_MSG="пропуск, живая сборка ($bl)"; return 2; fi
    return 0
}

if [ "$WTDRY" = 1 ]; then
    # dry-run of the old-worktree pickup only: print the candidates, change nothing
    : >"$ROWS"; proc_load; scan_old_trees
    awk -F'\t' '$3=="DELETE" {n++; print "candidate " $1} END {if (!n) print "no candidates"}' "$ROWS"
    exit 0
fi
live_exe
ref_prepare
scan_all

# header: the commands that went through sudo -n, listed once (rows decided from them say "(via sudo)")
if [ -s "$ROWS.elev" ]; then
    echo "keep-one: commands run with sudo -n (read-only): $(sort -u "$ROWS.elev" | tr '\n' ',' | sed 's/,$//; s/,/, /g')"
else
    echo "keep-one: commands run with sudo -n (read-only): none"
fi
printf '%-58s %9s %-6s %s\n' PATH SIZE ACTION REASON
while IFS="	" read -r p k a r; do
    h="$(awk -v k="$k" 'BEGIN{ if (k>=1048576) printf("%.1fG", k/1048576); else printf("%.1fM", k/1024) }')"
    printf '%-58s %9s %-6s %s\n' "$p" "$h" "$a" "$r"
done <"$ROWS"

summarize
if [ "$AUTO" = 1 ]; then
    auto_gate
    g=$?
    echo "keep-one-auto: ${GATE_MSG:-условия выполнены, удаление}"
    case "$g" in
        0) APPLY=1 ;;
        *) final_line dry; [ "$g" = 2 ] && [ "$verdict" = PASS ]; exit $? ;;
    esac
fi
if [ "$APPLY" = 1 ]; then
    freed_kb="$free_kb"
    do_apply
    # the verdict is taken AFTER the removal, from a fresh scan; a path that stayed forces FAIL
    scan_all
    summarize
    [ "$APPLY_FAILS" = 0 ] || verdict=FAIL
    final_line apply "$freed_kb"
else
    final_line dry
fi
[ "$verdict" = PASS ]
