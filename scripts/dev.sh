#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/dev.sh
# PURPOSE: Single entry point for the track's commands. Every command prints its
#          detail to a log file and ends with exactly ONE summary line on stdout.
#          Commands: build | test | sema | privgate | pskunit | psklog | accept | converge | barecargo | keepone | postmerge | check | release-size | selftest [fast|full] | series <filter> <N>.
#          series = run the test command with a filter up to N times under the build lock, journal
#          each run in DEV_LOG_DIR/series.log, stop at the first red run (bad arguments: rc 2).
#          postmerge = the step run after every accepted merge: keep-one in --auto mode.
#          Every command that calls cargo takes the shared build lock itself (see
#          DEV_LOCK_FILE) so two trees never build into the shared target at once.
#          Usage: sh scripts/dev.sh <command>
#          No host addresses or host paths are written here: every location comes
#          from a KO_* key of paths.conf or from env (see the VARIABLES block).
# VARIABLES: CARGO_TARGET_DIR  build/test output dir. ONE fixed dir: the default
#                              is <DEV_TARGET_ROOT>/hrc, overridable by env only.
#                              Never a hash- or date-named dir: the newest build
#                              replaces the previous one in place.
#            DEV_TARGET_ROOT   root of the cargo target dirs (default: KO_TARGET_ROOT of paths.conf)
#            DEV_LOG_DIR       where per-command logs go (default: outbox/dev-logs
#                              in the repo; override via env, e.g. a tmp dir)
#            DEV_BASE_REF      ref the privacy diff is taken against (default origin/main:
#                              the published base; a bare "main" can be behind origin/main
#                              in a slot and then the diff shows already-pushed lines)
#            DEV_TEST_FILTER   optional cargo test filter for the test command (unset = full run)
#            DEV_JOBS          cargo -j value for build (default 6)
#            DEV_SERIES_CMD    series only: a shell command run instead of the test command (it sees the
#                              filter in DEV_TEST_FILTER); for the self-test, unset = the real test command
#            DEV_LOCK_FILE     the build/accept lock file (lockf -k). Default is
#                              KO_STATE_DIR/accept.lock of paths.conf. Re-entrant: DEVSH_LOCK_HELD=1 is
#                              set inside, a nested call does not block. A caller that
#                              already holds that lock by other means sets it too.
#            SEMA_CHECK        shared anchor-pair checker run by the sema command
#                              (env, else the SEMA_CHECK key of paths.conf; no default, missing = FAIL rc 2)
# DEPENDENCIES: cargo, git, lockf, fstat, python3, awk, grep, sockstat or nc (converge only);
#               the shared checker script named by SEMA_CHECK (sema only)
# PUBLIC_API: cmd_build, cmd_test, cmd_sema, cmd_privgate, cmd_pskunit, cmd_psklog, cmd_accept, cmd_converge, cmd_barecargo, cmd_keepone, cmd_postmerge, cmd_check, cmd_release_size, cmd_targetcheck, stale_verify, stale_gate
# END_AI_HEADER

set -u

# VARIABLES block: node paths come from the same source as keep-one-check.sh: the keys
# KO_TARGET_ROOT and KO_STATE_DIR of paths.conf (a same-named env variable wins). No built-in
# path defaults: a missing file or key is FAIL (exit 2) when the value is needed.
PATHS_CONF="${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/paths.conf"
# paths_need:start
#   purpose: make sure one KO_* key is set (env, else paths.conf), or FAIL
#   input:   $1 key name; PATHS_CONF
#   output:  sets that variable; exits 2 with a message when it cannot
#   sideEffects: reads the config file
# paths_need:end
paths_need() {
    pn_k="$1"
    eval "pn_set=\${$pn_k+x}"
    if [ -n "$pn_set" ]; then
        eval "pn_val=\${$pn_k}"
        [ -n "$pn_val" ] && return 0
    fi
    if [ ! -f "$PATHS_CONF" ]; then
        echo "dev.sh: FAIL: node paths config missing: $PATHS_CONF (see scripts/paths.conf.example)" >&2
        exit 2
    fi
    while IFS= read -r pn_line || [ -n "$pn_line" ]; do
        case "$pn_line" in "$pn_k="*) pn_v="${pn_line#*=}"; case "$pn_v" in \"*\") pn_v="${pn_v#\"}"; pn_v="${pn_v%\"}" ;; esac; eval "$pn_k=\$pn_v"; break ;; esac
    done <"$PATHS_CONF"
    eval "pn_set=\${$pn_k+x}"
    if [ -n "$pn_set" ]; then
        eval "pn_val=\${$pn_k}"
        [ -n "$pn_val" ] || { echo "dev.sh: FAIL: key $pn_k is not set in $PATHS_CONF" >&2; exit 2; }
    else
        echo "dev.sh: FAIL: key $pn_k is not set in $PATHS_CONF" >&2
        exit 2
    fi
}
if [ -z "${DEV_TARGET_ROOT:-}" ]; then paths_need KO_TARGET_ROOT; DEV_TARGET_ROOT="$KO_TARGET_ROOT"; fi
# BUILD-ONE: single fixed target dir, no per-sha / per-date dirs.
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-${DEV_TARGET_ROOT}/hrc}"
SHARED_TARGET_DIR="${DEV_TARGET_ROOT}/hrc"
# SEMA_CHECK: env, else the SEMA_CHECK key of paths.conf, read in cmd_sema (no default).
export CARGO_TARGET_DIR
# Incremental caches are disabled by policy: they only grow the shared target.
export CARGO_INCREMENTAL=0
# No downloads, ever: the vendored/locked tree must build from what is present.
CARGO_NET_OFFLINE="${CARGO_NET_OFFLINE:-true}"
export CARGO_NET_OFFLINE
DEV_BASE_REF="${DEV_BASE_REF:-origin/main}"
DEV_JOBS="${DEV_JOBS:-6}"

REPO="$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)"
cd "$REPO" || exit 2
. "$REPO/scripts/harness-guard.sh"
# Default log dir lives in the repo (outbox/dev-logs) so long/background runs
# survive ephemeral tmp cleanup across turns; DEV_LOG_DIR env still overrides.
DEV_LOG_DIR="${DEV_LOG_DIR:-$REPO/outbox/dev-logs}"
mkdir -p "$DEV_LOG_DIR"

# LOCK block: every cargo-calling command re-executes itself once under lockf -k.
# Before blocking it names the holder (pid file written under the lock, plus fstat).
if [ -z "${DEV_LOCK_FILE:-}" ]; then paths_need KO_STATE_DIR; DEV_LOCK_FILE="$KO_STATE_DIR/accept.lock"; fi
# series_args_ok:start
#   purpose: validate the arguments of `series` before anything is locked or run
#   input:   $1 filter (non-empty), $2 N (integer >= 1, at most 9 digits)
#   output:  message on stderr; return 0 when valid, 2 otherwise
#   sideEffects: none
# series_args_ok:end
series_args_ok() {
    if [ -z "${1:-}" ]; then
        echo "dev.sh: series: the filter must be non-empty (usage: series <filter> <N>)" >&2
        return 2
    fi
    case "${2:-}" in
        ''|*[!0-9]*|??????????*)
            echo "dev.sh: series: N must be an integer >= 1, got '${2:-}' (usage: series <filter> <N>)" >&2
            return 2 ;;
    esac
    if [ "$2" -lt 1 ]; then
        echo "dev.sh: series: N must be an integer >= 1, got '$2' (usage: series <filter> <N>)" >&2
        return 2
    fi
    if [ "$#" -ne 2 ]; then
        echo "dev.sh: series: exactly two arguments expected (usage: series <filter> <N>)" >&2
        return 2
    fi
}
case "${1:-}" in
    series) shift; series_args_ok "$@" || exit 2; set -- series "$@" ;;
esac
case "${1:-}" in
    build|test|pskunit|psklog|accept|converge|check|release-size|postmerge|series) _needs_lock=1 ;;
    *) _needs_lock=0 ;;
esac
if [ "$_needs_lock" = 1 ] && [ "${DEVSH_LOCK_HELD:-}" != 1 ]; then
    mkdir -p "$(dirname "$DEV_LOCK_FILE")"
    _holder="$DEV_LOCK_FILE.holder"
    if [ -s "$_holder" ]; then
        _hpid="$(awk '{print $1}' "$_holder")"
        if kill -0 "$_hpid" 2>/dev/null; then
            echo "dev.sh: waiting for build lock $DEV_LOCK_FILE; holder: $(cat "$_holder")" >&2
        fi
    fi
    _fs="$(fstat "$DEV_LOCK_FILE" 2>/dev/null | tail -n +2)"
    [ -n "$_fs" ] && printf 'dev.sh: lock file open by:\n%s\n' "$_fs" >&2
    DEVSH_LOCK_HELD=1 DEVSH_LOCK_WRAPPED=1 exec lockf -k "$DEV_LOCK_FILE" sh "$REPO/scripts/dev.sh" "$@"
fi
if [ -n "${DEVSH_LOCK_WRAPPED:-}" ]; then
    unset DEVSH_LOCK_WRAPPED
    _holder="$DEV_LOCK_FILE.holder"
    printf '%s sh scripts/dev.sh %s (%s)\n' "$$" "$*" "$REPO" >"$_holder"
    trap 'rm -f "$_holder"' EXIT
fi

# stale_verify:start
#   purpose: stale shared-target artifact gate. The shared target dir is used by every
#            worktree; cargo's unit hash ignores the tree path and judges freshness by
#            source mtime, so a tree with older sources can link an artifact another tree
#            built, even one newer than this tree's sources. So the criterion is time T0,
#            taken before the build: sources are touched after T0, the build runs, and
#            every artifact of THIS tree's crate (compiler-artifact messages whose source
#            is under src/, tests/ or build.rs: the `executable` of test and bin targets
#            and the .rlib files) must have mtime >= T0. Dependencies are not checked.
#   input:   $1 tree dir, $2 file with `cargo ... --message-format=json` stdout, $3 T0
#            (epoch seconds)
#   output:  "STALE-GATE OK artifacts=N t0=..." or one "FAIL stale shared-target artifact ..."
#            line per old file with its path, its mtime and T0; exit 0/1
#   sideEffects: reads file mtimes
# stale_verify:end
stale_verify() {
    python3 -I -c '
import sys, os, json, time
repo = os.path.realpath(sys.argv[1]); jf = sys.argv[2]; t0 = int(sys.argv[3])
def iso(t):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(t))
roots = [os.path.join(repo, "src") + os.sep, os.path.join(repo, "tests") + os.sep, os.path.join(repo, "build.rs")]
arts = set()
for line in open(jf, errors="replace"):
    try:
        m = json.loads(line)
    except ValueError:
        continue
    if m.get("reason") != "compiler-artifact":
        continue
    src = os.path.realpath(m.get("target", {}).get("src_path", ""))
    if not any(src.startswith(r) or src == r for r in roots):
        continue
    if m.get("executable"):
        arts.add(m["executable"])
    for fn in m.get("filenames", []):
        if fn.endswith(".rlib"):
            arts.add(fn)
bad = 0
for a in sorted(arts):
    try:
        mt = os.stat(a).st_mtime
    except OSError:
        print("FAIL stale shared-target artifact missing path=" + a)
        bad += 1
        continue
    if int(mt) < t0:
        print("FAIL stale shared-target artifact path=%s mtime=%s t0=%s" % (a, iso(mt), iso(t0)))
        bad += 1
if not arts:
    print("FAIL stale shared-target artifact check found no artifact of this tree in " + jf)
    bad += 1
if bad:
    sys.exit(1)
print("STALE-GATE OK artifacts=%d t0=%s" % (len(arts), iso(t0)))
' "$1" "$2" "$3"
}

# stale_gate:start
#   purpose: touch the tree's tracked sources once per target dir, run a cargo command
#            with JSON messages, then stale_verify its artifacts against T0. T0 and the
#            touch fact live in a marker file inside the target dir; a later run reads
#            T0 from the marker and does not touch the tree again. DEV_STALE_TOUCHED
#            remains a manual bypass (when set, the touch is skipped). stale_verify
#            compares against T0 from the marker so stale-artifact detection is kept.
#   input:   $1 label, rest = cargo arguments (without --message-format)
#   output:  the stale_verify lines, or "stale-gate: cargo FAIL (...)"; exit 0/1
#   sideEffects: may touch sources once, runs cargo, writes stale-<label>.json and
#                .err in DEV_LOG_DIR and the marker file in CARGO_TARGET_DIR
# stale_gate:end
stale_gate() {
    _label="$1"
    shift
    _marker="$CARGO_TARGET_DIR/.dev-stale-marker"
    if [ -f "$_marker" ]; then
        _t0="$(cat "$_marker" 2>/dev/null)"
        case "$_t0" in ''|*[!0-9]*) _t0="$(date +%s)" ;; esac
    else
        _t0="${DEV_STALE_T0:-$(date +%s)}"
        case "$_t0" in ''|*[!0-9]*) _t0="$(date +%s)" ;; esac
        if [ -z "${DEV_STALE_TOUCHED:-}" ]; then
            git ls-files -z -- src tests build.rs Cargo.toml Cargo.lock | xargs -0 touch
            DEV_STALE_TOUCHED=1
            export DEV_STALE_TOUCHED
        fi
        mkdir -p "$(dirname "$_marker")"
        printf '%s\n' "$_t0" >"$_marker"
    fi
    DEV_STALE_T0="$_t0"
    export DEV_STALE_T0
    _jf="$DEV_LOG_DIR/stale-$_label.json"
    _el="$DEV_LOG_DIR/stale-$_label.err"
    if ! cargo "$@" --message-format=json >"$_jf" 2>"$_el"; then
        echo "stale-gate: cargo FAIL ($_label, see $_el and $_jf)"
        return 1
    fi
    stale_verify "$REPO" "$_jf" "$_t0"
}

# cmd_build:start
#   purpose: release build of the whole crate with the cluster feature
#   input:   CARGO_TARGET_DIR, DEV_JOBS
#   output:  one line "build: OK" or "build: FAIL (log path)"; exit 0/1
#   sideEffects: writes build products under CARGO_TARGET_DIR, a log file
# cmd_build:end
cmd_build() {
    log="$DEV_LOG_DIR/build.log"
    if cargo build --release --features cluster -j "$DEV_JOBS" >"$log" 2>&1; then
        echo "build: OK (release, features cluster, target $CARGO_TARGET_DIR)"
    else
        echo "build: FAIL (see $log)"
        return 1
    fi
}

# test_run:start
#   purpose: one cargo test invocation under the orphan guard: timeout(1) bounds a hung run
#            and a ps scan of $CARGO_TARGET_DIR/debug turns a leaked child process red.
#   input:   the cargo test arguments; DEV_TEST_TIMEOUT (default 3600 s), CARGO_TARGET_DIR
#   output:  cargo's exit code, or 1 when a target process survived the run
#   sideEffects: runs the tests; writes their output to the caller's log
# test_run:end
test_run() {
    "$REPO/scripts/no-orphan-tests.sh" --target "$CARGO_TARGET_DIR" --timeout "${DEV_TEST_TIMEOUT:-3600}" -- "$@"
}

# cmd_test:start
#   purpose: run cargo test --no-fail-fast with the cluster feature, then the --lib set,
#            and total the "test result" lines of the full run plus the --lib failures
#   input:   CARGO_TARGET_DIR; optional DEV_TEST_FILTER (a cargo test name filter: when
#            set, only `cargo test --features cluster <filter>` runs and --lib is skipped)
#   output:  one line "tests: N passed / M failed (lib rc=R failed=F)"; exit 0 only if M is 0 and both
#            cargo invocations exited 0
#   sideEffects: builds test binaries under CARGO_TARGET_DIR, writes two logs
# cmd_test:end
cmd_test() {
    log_all="$DEV_LOG_DIR/test-all.log"
    log_lib="$DEV_LOG_DIR/test-lib.log"
    rc_all=0
    rc_lib=0
    : >"$log_lib"
    if [ -z "${DEV_STALE_DONE:-}" ]; then
        DEV_STALE_T0="${DEV_STALE_T0:-$(date +%s)}"
        export DEV_STALE_T0
        stale_gate test-bin test --features cluster --no-run || return 1
        if [ -z "${DEV_TEST_FILTER:-}" ]; then
            stale_gate test-lib test --lib --no-run || return 1
        fi
    fi
    if [ -n "${DEV_TEST_FILTER:-}" ]; then
        test_run cargo test --no-fail-fast --features cluster "$DEV_TEST_FILTER" >"$log_all" 2>&1 || rc_all=$?
    else
        test_run cargo test --no-fail-fast --features cluster >"$log_all" 2>&1 || rc_all=$?
        test_run cargo test --no-fail-fast --lib >"$log_lib" 2>&1 || rc_lib=$?
    fi
    summarize_tests "$log_all" "$log_lib" "$rc_all" "$rc_lib"
}

# summarize_tests:start
#   purpose: turn the two cargo logs plus their exit codes into the "tests:" line and a
#            verdict; split out of cmd_test so a canned log can be fed to it
#   input:   $1 full-run log, $2 --lib log, $3 full-run rc, $4 --lib rc
#   output:  one line "tests: N passed / M failed (lib rc=R failed=F)"; return 1 unless
#            M is 0 and both rcs are 0
#   sideEffects: none
# summarize_tests:end
summarize_tests() {
    log_all="$1"
    log_lib="$2"
    rc_all="$3"
    rc_lib="$4"
    # Sum of "test result" lines of one log: "passed failed".
    _sum='/^test result:/ {
            for (i = 1; i <= NF; i++) {
                if ($i == "passed;") p += $(i - 1)
                if ($i == "failed;") f += $(i - 1)
            }
        } END { printf("%d %d", p, f) }'
    totals="$(awk "$_sum" "$log_all")"
    n_passed="${totals% *}"
    n_failed="${totals#* }"
    # The --lib run is counted too: its failures add to the failed count, and a lib run
    # that exited non-zero without any parsable failure (build error, crash) counts as 1,
    # so the line can never say "0 failed" while the lib run failed.
    ltotals="$(awk "$_sum" "$log_lib")"
    l_failed="${ltotals#* }"
    if [ "$rc_lib" -ne 0 ] && [ "$l_failed" -eq 0 ]; then
        l_failed=1
    fi
    n_failed=$((n_failed + l_failed))
    echo "tests: $n_passed passed / $n_failed failed (lib rc=$rc_lib failed=$l_failed)"
    if [ "$rc_all" -ne 0 ] || [ "$rc_lib" -ne 0 ] || [ "$n_failed" -ne 0 ]; then
        echo "tests: cargo exit full=$rc_all lib=$rc_lib (logs: $log_all $log_lib)" >&2
        return 1
    fi
}

# cmd_sema:start
#   purpose: anchor-pair check over the repo tree, done by the shared checker
#            script (no checker is kept in this repo)
#   input:   SEMA_CHECK (checker script path); the repo root is passed to it
#   output:  the last line of the checker output; exit status of the checker
#   sideEffects: none
# cmd_sema:end
cmd_sema() {
    paths_need SEMA_CHECK
    out="$(sh "$SEMA_CHECK" "$REPO" 2>&1)"
    rc=$?
    printf '%s\n' "$out" | tail -n 1
    return "$rc"
}

# cmd_privgate:start
#   purpose: privacy gate: scripts/check_no_private.py plus a grep of the lines
#            this branch adds against DEV_BASE_REF for deployment-specific tokens
#   input:   DEV_BASE_REF
#   output:  one line "privgate: OK" or "privgate: FAIL (...)"; exit 0/1
#   sideEffects: reads git; writes a log with the offending lines
# cmd_privgate:end
cmd_privgate() {
    log="$DEV_LOG_DIR/privgate.log"
    : >"$log"
    bad=""
    # The private names and the named exceptions come from one node file; no list and no
    # exception is written in this repo, and no environment variable overrides them.
    # Missing or unreadable file = refusal (fail-closed).
    names="${MRGD_PRIVATE_NAMES:-${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/private-names.conf}"
    if [ ! -f "$names" ] || [ ! -r "$names" ]; then
        echo "privgate: FAIL (private-names file missing or unreadable: $names)"
        return 1
    fi
    MRGD_PRIVATE_NAMES="$names"
    export MRGD_PRIVATE_NAMES
    raw="$DEV_LOG_DIR/privgate-raw.log"
    python3 "$REPO/scripts/check_no_private.py" >"$raw" 2>&1
    rc_py=$?
    cat "$raw" >>"$log"
    new="$(grep -E '^[^ ]+( \(commit message\))?:[0-9]+: ' "$raw" || true)"
    if [ "$rc_py" -ge 2 ]; then
        bad="check_no_private.py could not run"
    elif [ -n "$new" ]; then
        bad="check_no_private.py: $(printf '%s\n' "$new" | wc -l | tr -d ' ') new finding(s)"
    fi
    pat="$(awk -F'\t' '$1 == "grep" && NF == 2 { p = p (p ? "|" : "") $2 } END { print p }' "$names")"
    if [ -z "$pat" ]; then
        echo "privgate: FAIL (no grep lines in the private-names file)"
        return 1
    fi
    # Added lines only, committed and uncommitted, tracked files.
    hits="$(git diff "$DEV_BASE_REF" -- . ':!vendor' | grep -E '^\+' | grep -vE '^\+\+\+' | grep -E "$pat" || true)"
    n=0
    if [ -n "$hits" ]; then
        n="$(printf '%s\n' "$hits" | wc -l | tr -d ' ')"
        printf '%s\n' "$hits" >>"$log"
        bad="${bad:+$bad, }diff-grep $n line(s)"
    fi
    if [ -n "$bad" ]; then
        echo "privgate: FAIL ($bad; see $log)"
        return 1
    fi
    echo "privgate: OK"
}

# cmd_pskunit:start
#   purpose: accept gate: run the unit tests that assert a known TEST PSK never appears
#            in any string the node logs at startup or on a refused connect (the
#            cluster-env site functions plus the captured zenoh locator trace), with the
#            cluster feature so the real-zenoh case runs too. One line "PSKUNIT verdict=PASS"
#            or "PSKUNIT verdict=FAIL (see log)"; exit 0/1. Prints no PSK value.
#   input:   CARGO_TARGET_DIR
#   output:  one line "PSKUNIT verdict=..."
#   sideEffects: builds/uses test binaries under CARGO_TARGET_DIR, writes one log
# cmd_pskunit:end
cmd_pskunit() {
    log="$DEV_LOG_DIR/pskunit.log"
    if cargo test --no-fail-fast --features cluster --lib --bins psk >"$log" 2>&1 \
        && grep -q '^test .*psk.* ok' "$log" \
        && ! grep -q 'test result: FAILED' "$log"; then
        echo "PSKUNIT verdict=PASS"
    else
        echo "PSKUNIT verdict=FAIL (see $log)"
        return 1
    fi
}

# cmd_psklog:start
#   purpose: accept gate: start a node on loopback with a generated test PSK in its
#            listen locator, then search its log for the PSK value; fail if found
#   input:   CARGO_TARGET_DIR, DEV_JOBS, DEV_LOG_DIR
#   output:  one line "PSKLOG verdict=PASS" or "PSKLOG verdict=FAIL (reason)"; exit 0/1.
#            The PSK value is never printed and never written outside a mode-600 temp file
#   sideEffects: builds the node binary, listens on 127.0.0.1 only, runs one process
#                (stopped by pid), removes its own temp dir
# cmd_psklog:end
cmd_psklog() {
    log="$DEV_LOG_DIR/psklog-node.log"
    blog="$DEV_LOG_DIR/psklog-build.log"
    DEV_STALE_T0="${DEV_STALE_T0:-$(date +%s)}"
    export DEV_STALE_T0
    if ! stale_gate psklog build --release --features cluster --bin matrix-hs -j "$DEV_JOBS" >"$blog" 2>&1; then
        echo "PSKLOG verdict=FAIL (build or stale shared-target artifact, see $blog)"
        tail -n 3 "$blog"
        return 1
    fi
    base="$(free_port_base)" || { echo "PSKLOG verdict=FAIL (no free port)"; return 1; }
    tmp="$(mktemp -d "${TMPDIR:-/tmp}/psklog.XXXXXX")" || { echo "PSKLOG verdict=FAIL (mktemp)"; return 1; }
    mkdir -p "$tmp/data"
    umask 077
    psk="$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' | head -c 32 | python3 -c 'import sys,base64;print(base64.b64encode(sys.stdin.read().encode()).decode())')"
    printf '%s\n' "$psk" >"$tmp/needle"
    : >"$log"
    MATRIX_HS_LISTEN="127.0.0.1:$((base + 1))" \
    MATRIX_HS_ZENOH_LISTEN="obfs/127.0.0.1:${base}#obfs_psk_base64=${psk}" \
    MATRIX_HS_KEYS_PSK="$psk" MATRIX_HS_ZENOH_SCOUTING=off MATRIX_HS_DATA_DIR="$tmp/data" \
        sh -c '. "$1" && shift && mrgd_harness_guard && exec "$0"' "$CARGO_TARGET_DIR/release/matrix-hs" "$REPO/scripts/harness-guard.sh" >"$log" 2>&1 &
    pid=$!
    sleep 4
    kill "$pid" 2>/dev/null
    wait "$pid" 2>/dev/null
    verdict=PASS
    reason=""
    if ! grep -q 'cluster mode:' "$log"; then
        verdict=FAIL
        reason=" (node did not reach its cluster line, see $log)"
    elif grep -qF -f "$tmp/needle" "$log"; then
        verdict=FAIL
        reason=" (the PSK value is present in the node log $log)"
    fi
    rm -f "$tmp/needle"
    rmdir "$tmp" 2>/dev/null
    echo "PSKLOG verdict=${verdict}${reason}"
    [ "$verdict" = PASS ]
}

# tree_id:start
#   purpose: identify the tree under test: HEAD sha plus +dirty when tracked files differ
#   input:   none (cwd is the repo)
#   output:  "<sha>" or "<sha>+dirty" on stdout
#   sideEffects: reads git
# tree_id:end
tree_id() {
    _h="$(git rev-parse HEAD 2>/dev/null || echo unknown)"
    if [ -n "$(git status --porcelain --untracked-files=no 2>/dev/null)" ]; then
        echo "${_h}+dirty"
    else
        echo "$_h"
    fi
}

# tree_sha:start
#   purpose: git tree object of HEAD (what the commit contains, independent of history)
#   output:  "<tree sha>" on stdout
# tree_sha:end
tree_sha() {
    git rev-parse 'HEAD^{tree}' 2>/dev/null || echo unknown
}

# cmd_barecargo:start
#   purpose: gate: no direct cargo build|test|check|run call in repo scripts outside
#            dev.sh (see scripts/bare-cargo-check.sh for the marker rule)
#   input:   none
#   output:  the "BARE-CARGO verdict=..." line; exit status of the checker
#   sideEffects: reads files
# cmd_barecargo:end
cmd_barecargo() {
    sh "$REPO/scripts/bare-cargo-check.sh" "$REPO"
}

# cmd_keepone:start
#   purpose: keep-one disk check in DRY-RUN mode (scripts/keep-one-check.sh); never deletes
#   input:   KEEP_ONE_CAP_GB (default 12)
#   output:  the table and the "KEEP-ONE verdict=..." line; exit 1 only if the cap is exceeded
#   sideEffects: reads the disk; deletion needs --apply on the script itself, never done here
# cmd_keepone:end
cmd_keepone() {
    sh "$REPO/scripts/keep-one-check.sh" 2>/dev/null
}

# cmd_postmerge:start
#   purpose: step after every accepted merge: keep-one-check.sh --auto (runs under the build lock).
#            Removes the keep-one DELETE rows only when every condition holds (owner's allow file
#            valid, deny=0, all rows inside the allow file, no live cargo/rustc); otherwise it
#            deletes nothing and prints the dry-run. The allow file lives outside the repo.
#   input:   none
#   output:  the table, a "keep-one-auto: ..." line and the "KEEP-ONE verdict=..." line
#   sideEffects: may delete (see above); never touches anything outside the allow file
# cmd_postmerge:end
cmd_postmerge() {
    sh "$REPO/scripts/keep-one-check.sh" --auto 2>/dev/null
}

# cmd_targetcheck:start
#   purpose: gate: every tree builds into the one shared target; a tree-local target dir, a
#            CARGO_TARGET_DIR that points elsewhere, or CARGO_INCREMENTAL other than 0 fails
#   input:   CARGO_TARGET_DIR, SHARED_TARGET_DIR, the repo root
#   output:  one line "targetcheck: OK" or "targetcheck: FAIL (reason)"; exit 0/1
#   sideEffects: none
# cmd_targetcheck:end
cmd_targetcheck() {
    if [ "${CARGO_TARGET_DIR%/}" != "${SHARED_TARGET_DIR%/}" ]; then
        echo "targetcheck: FAIL (CARGO_TARGET_DIR=$CARGO_TARGET_DIR is not the shared target $SHARED_TARGET_DIR)"
        return 1
    fi
    if [ "${CARGO_INCREMENTAL:-}" != 0 ]; then
        echo "targetcheck: FAIL (CARGO_INCREMENTAL=${CARGO_INCREMENTAL:-unset}, policy requires 0)"
        return 1
    fi
    if [ -e "$REPO/target" ]; then
        echo "targetcheck: FAIL (tree-local $REPO/target exists: trees must build into the shared target only)"
        return 1
    fi
    echo "targetcheck: OK"
}

# cmd_accept:start
#   purpose: the acceptance command (runs under the build lock): sema, privgate, bare-cargo
#            gate, test binaries rebuilt right before they run, tests, psklog gate; all
#            always run so one report names everything that failed. Records the tree
#            (HEAD + dirty flag) at start and end and fails if it changed.
#   input:   none
#   output:  one line "ACCEPT-CHECK OK commit=<sha>[+dirty] tree=<git tree sha>" or
#            "ACCEPT-CHECK FAIL (what failed) commit=... tree=..."; exit 0/1.
#            Compat: before, tree= held the commit sha (+dirty); that value is now commit=.
#            A parser of the old format reads commit= (same value, same +dirty suffix).
#   sideEffects: whatever the sub-commands do
# cmd_accept:end
cmd_accept() {
    failed=""
    tree_start="$(tree_id)"
    DEV_STALE_T0="$(date +%s)"
    export DEV_STALE_T0
    # Accept re-establishes the fresh full-rebuild gate: drop any marker left by an
    # earlier run so the gates below take T0 from this forced value and touch the
    # tree once; later gates in this run (psklog) reuse the freshly stamped marker.
    rm -f "$CARGO_TARGET_DIR/.dev-stale-marker"
    cmd_sema || failed="sema"
    cmd_privgate || failed="${failed:+$failed, }privgate"
    cmd_barecargo || failed="${failed:+$failed, }bare-cargo"
    cmd_targetcheck || failed="${failed:+$failed, }targetcheck"
    # Rebuild the test binaries now, under the lock, immediately before running them, and
    # verify that every artifact of this run is newer than the tree's sources and HEAD.
    if stale_gate test-bin test --features cluster --no-run && stale_gate test-lib test --lib --no-run; then
        DEV_STALE_DONE=1 cmd_test || failed="${failed:+$failed, }test"
    else
        failed="${failed:+$failed, }stale-artifact"
    fi
    cmd_pskunit || failed="${failed:+$failed, }pskunit"
    cmd_psklog || failed="${failed:+$failed, }psklog"
    # Disk verdict line (dry-run only); fails accept only when the cap is exceeded.
    ko_out="$(cmd_keepone)" || failed="${failed:+$failed, }keep-one"
    printf '%s\n' "$ko_out" | tail -n 1
    # Fast self-test tier; a FAIL here fails accept.
    st_out="$(cmd_selftest fast)" || failed="${failed:+$failed, }selftest"
    printf '%s\n' "$st_out" | tail -n 1
    tree_end="$(tree_id)"
    if [ "$tree_end" != "$tree_start" ]; then
        failed="${failed:+$failed, }tree changed during run: $tree_start -> $tree_end"
    fi
    if [ -n "$failed" ]; then
        echo "ACCEPT-CHECK FAIL ($failed) commit=$tree_start tree=$(tree_sha)"
        return 1
    fi
    echo "ACCEPT-CHECK OK commit=$tree_start tree=$(tree_sha)"
}

# free_port_base:start
#   purpose: pick a base port in 28000..28990 such that the ten ports from it are
#            all free on loopback
#   input:   none
#   output:  port number on stdout; non-zero if none found
#   sideEffects: reads the socket table
# free_port_base:end
free_port_base() {
    p=28000
    while [ "$p" -le 28990 ]; do
        busy=0
        i=0
        while [ "$i" -lt 10 ]; do
            q=$((p + i))
            if sockstat -l 2>/dev/null | awk -v q="$q" '{n = split($6, a, ":"); if (a[n] == q) f = 1} END {exit !f}'; then
                busy=1
                break
            fi
            i=$((i + 1))
        done
        if [ "$busy" -eq 0 ]; then
            echo "$p"
            return 0
        fi
        p=$((p + 20))
    done
    return 1
}

# cmd_converge:start
#   purpose: battle-volume growset convergence run (2000 claims per replica) on a
#            loopback Zenoh mesh
#   input:   CARGO_TARGET_DIR; optional MRGD_CONVERGE_* overrides
#   output:  the RESULT line of the harness; exit status of the harness
#   sideEffects: builds the binary, listens on 127.0.0.1 ports from a free 28xxx
#                block, writes under the system temp dir, writes a log
# cmd_converge:end
cmd_converge() {
    log="$DEV_LOG_DIR/converge.log"
    base="$(free_port_base)" || { echo "converge: FAIL (no free port block in 28000-28999)"; return 1; }
    if ! cargo build --release --features cluster --bin matrix-hs -j "$DEV_JOBS" >"$log" 2>&1; then
        echo "converge: FAIL (build, see $log)"
        return 1
    fi
    rc=0
    MRGD_CONVERGE_CLAIMS=2000 MRGD_CONVERGE_BASE_PORT="$base" \
        "$CARGO_TARGET_DIR/release/matrix-hs" probe growset_converge >>"$log" 2>&1 || rc=$?
    line="$(grep 'RESULT' "$log" | tail -n 1)"
    echo "${line:-RESULT: none (harness exit $rc, see $log)} [base port $base]"
    return "$rc"
}

# cmd_check:start
#   purpose: cargo check of one feature set: default (all targets, default features)
#            or minimal (library only, no default features)
#   input:   $1: default (the default when omitted) or minimal; CARGO_TARGET_DIR
#   output:  one line "check <mode>: OK" or "check <mode>: FAIL (log path)"; exit 0/1,
#            2 for an unknown mode
#   sideEffects: writes check products under CARGO_TARGET_DIR, a log file
# cmd_check:end
cmd_check() {
    mode="${1:-default}"
    log="$DEV_LOG_DIR/check-$mode.log"
    case "$mode" in
        default) cargo check --all-targets -j "$DEV_JOBS" >"$log" 2>&1 ;;
        minimal) cargo check --no-default-features --lib -j "$DEV_JOBS" >"$log" 2>&1 ;;
        *) echo "check: unknown mode $mode (default|minimal)" >&2; return 2 ;;
    esac
    # shellcheck disable=SC2181
    if [ $? -eq 0 ]; then
        echo "check $mode: OK"
    else
        echo "check $mode: FAIL (see $log)"
        return 1
    fi
}

# cmd_release_size:start
#   purpose: release build with default features, then size of a stripped COPY of the
#            matrix-hs binary (the built file is left untouched)
#   input:   CARGO_TARGET_DIR, DEV_JOBS
#   output:  one line "release-size: <bytes> bytes (stripped, default features)" or
#            "release-size: FAIL (...)"; exit 0/1
#   sideEffects: writes release products under CARGO_TARGET_DIR, a log, a temp dir
#                that is removed again
# cmd_release_size:end
cmd_release_size() {
    log="$DEV_LOG_DIR/release-size.log"
    if ! cargo build --release --bin matrix-hs -j "$DEV_JOBS" >"$log" 2>&1; then
        echo "release-size: FAIL (build, see $log)"
        return 1
    fi
    tmp="$(mktemp -d "${TMPDIR:-/tmp}/relsize.XXXXXX")" || { echo "release-size: FAIL (mktemp)"; return 1; }
    cp "$CARGO_TARGET_DIR/release/matrix-hs" "$tmp/matrix-hs" && strip "$tmp/matrix-hs"
    rc=$?
    bytes="$(wc -c <"$tmp/matrix-hs" | tr -d  )"
    rm -rf "$tmp"
    if [ "$rc" -ne 0 ]; then
        echo "release-size: FAIL (copy or strip)"
        return 1
    fi
    echo "release-size: $bytes bytes (stripped, default features)"
}

# cmd_series:start
#   purpose: run the test command with a filter up to N times in a row (under the build lock the
#            wrapper took), stop at the first red run
#   input:   $1 filter, $2 N (validated before the lock); optional DEV_SERIES_CMD (see VARIABLES)
#   output:  journal lines appended to DEV_LOG_DIR/series.log, one per run:
#            "series <filter> run=<i>/<N> rc=<rc> secs=<s>"; stdout gets one final line
#            "series <filter>: passed=<k>/<N> rc=<rc>" (also appended to the journal); exit 0 if
#            all N runs were green, else the rc of the first red run
#   sideEffects: as the test command; run output goes to DEV_LOG_DIR/series-run.log
# cmd_series:end
cmd_series() {
    se_f="$1"
    se_n="$2"
    se_journal="$DEV_LOG_DIR/series.log"
    se_run="$DEV_LOG_DIR/series-run.log"
    se_i=0
    se_ok=0
    se_rc=0
    while [ "$se_i" -lt "$se_n" ]; do
        se_i=$((se_i + 1))
        se_t0="$(date +%s)"
        if [ -n "${DEV_SERIES_CMD:-}" ]; then
            ( DEV_TEST_FILTER="$se_f"; export DEV_TEST_FILTER; sh -c "$DEV_SERIES_CMD" ) >>"$se_run" 2>&1
        else
            ( DEV_TEST_FILTER="$se_f"; export DEV_TEST_FILTER; cmd_test ) >>"$se_run" 2>&1
        fi
        se_rc=$?
        printf 'series %s run=%d/%d rc=%d secs=%d\n' "$se_f" "$se_i" "$se_n" "$se_rc" "$(( $(date +%s) - se_t0 ))" >>"$se_journal"
        [ "$se_rc" -ne 0 ] && break
        se_ok=$((se_ok + 1))
    done
    se_line="series $se_f: passed=$se_ok/$se_n rc=$se_rc"
    printf '%s\n' "$se_line" >>"$se_journal"
    printf '%s\n' "$se_line"
    return "$se_rc"
}

# selftest_table:start
#   purpose: the explicit classification of every *selftest.sh script (no glob: a script that
#            is not listed here is a FAIL). One row per script: tier|path|pattern|extra.
#            tier fast|full = run (fast is also part of full); skip = never run here.
#            pattern = ERE the LAST non-empty output line must match (rc 0 alone is not enough).
#            extra   = for a run row, the name of an env variable that also gets the scratch dir
#                      (empty = TMPDIR only); for a skip row, the reason.
#   input:   DEV_SELFTEST_TABLE (a file in the same format) replaces the list; for the self-test of this step
#   output:  the rows on stdout
#   sideEffects: none
# selftest_table:end
selftest_table() {
    if [ -n "${DEV_SELFTEST_TABLE:-}" ]; then cat "$DEV_SELFTEST_TABLE"; return; fi
    cat <<'EOT'
fast|scripts/build-one-check-selftest.sh|^BUILD-ONE-SELFTEST verdict=PASS|
fast|scripts/dev-stale-selftest.sh|^STALE-SELFTEST verdict=PASS|
fast|scripts/growset-converge-check-selftest.sh|^SELFTEST OK$|
fast|scripts/tests-line-selftest.sh|^TESTSLINE-SELFTEST verdict=PASS|
fast|scripts/rehearse-env-selftest.sh|^rehearse-env-selftest: PASS$|
fast|scripts/e2e-target-selftest.sh|^e2e-target-selftest: PASS$|
fast|scripts/dev-selftest-selftest.sh|^DEV-SELFTEST-SELFTEST verdict=PASS|
fast|scripts/dev-series-selftest.sh|^DEV-SERIES-SELFTEST verdict=PASS|
full|scripts/keep-one-selftest.sh|^KEEP-ONE-SELFTEST verdict=PASS|
full|scripts/soak-monitor-selftest.sh|^RESULT: PASS \(all checks\)$|
full|scripts/stand-soak-watch-selftest.sh|^SELFTEST stand-soak-watch result=ok$|
full|scripts/mesh-selftest.sh|^SELFTEST PASS$|
full|scripts/localpair-rehearse-selftest.sh|^SELFTEST localpair-rehearse result=ok$|
full|scripts/stand-checks-selftest.sh|^SELFTEST stand-checks result=ok$|
full|deploy/bsdos/scripts/install-pf-filler-newsyslog-selftest.sh|^NSINST-SELFTEST verdict=PASS|NSINST_SCRATCH_BASE
full|deploy/bsdos/scripts/mrgd_node-gate-selftest.sh|^OK: all gate cases as expected$|
skip|scripts/stand-lift-selftest.sh||starts a stand, runs for minutes, STAND_HOME comes only from env
skip|scripts/cut-verify-selftest.sh||writes into the shared state dir, not TMPDIR (backlog: move to mktemp)
skip|scripts/pair-clean-selftest.sh||runs a real node from the shared target binary (needs a built matrix-hs and the shared target dir)
EOT
}

# cmd_selftest:start
#   purpose: run the self-test scripts, each with its own scratch TMPDIR.
#            fast tier: only fast-classified scripts (via selftest_table).
#            full tier (default): ALL *selftest.sh under scripts/ and
#            deploy/bsdos/scripts/, one by one,
#            collecting rc and duration of each; known reds are counted,
#            not fixed. Ends with one verdict line:
#            "SELFTEST PASS/FAIL <зелёных>/<всего> <общее время>".
#   input:   $1 fast|full (default full); CARGO_TARGET_DIR is set to a
#            separate dir (shared target clobbers cargo test — law)
#   output:  per-script lines, then the verdict line; exit 0 for PASS,
#            1 for FAIL, 2 for a bad tier
# cmd_selftest:end
cmd_selftest() {
    st_tier="${1:-full}"
    case "$st_tier" in fast|full) ;; *) echo "selftest: unknown tier $st_tier (fast|full)" >&2; return 2 ;; esac
    # Separate CARGO_TARGET_DIR for builds under this step: shared target clobbers cargo test — law.
    export CARGO_TARGET_DIR="${DEV_TARGET_ROOT}/selftest"
    st_root="${DEV_SELFTEST_ROOT:-$REPO}"
    st_log="$DEV_LOG_DIR/selftest.log"
    : >"$st_log"
    st_ran=0; st_fail=0; st_total_secs=0
    if [ "$st_tier" = fast ]; then
        st_wd="$(mktemp -d "${TMPDIR:-/tmp}/devselftest.XXXXXX")" || { echo "SELFTEST FAIL 0/0 0s"; return 1; }
        selftest_table >"$st_wd/table"
        st_list=""
        while IFS='|' read -r st_t st_rel st_pat st_extra; do
            case "$st_t" in ''|'#'*) continue ;; esac
            [ "$st_t" = fast ] && st_list="$st_list $st_rel"
        done <"$st_wd/table"
        rm -rf "$st_wd"
    else
        st_list=""
        st_wd="$(mktemp -d "${TMPDIR:-/tmp}/devselftest.XXXXXX")" || { echo "SELFTEST FAIL 0/0 0s"; return 1; }
        selftest_table >"$st_wd/table"
        for st_f in "$st_root"/scripts/*selftest.sh "$st_root"/deploy/bsdos/scripts/*selftest.sh; do
            [ -f "$st_f" ] || continue
            st_rel="${st_f#"$st_root"/}"
            if awk -F'|' -v r="$st_rel" '$1 == "skip" && $2 == r { f = 1 } END { exit !f }' "$st_wd/table"; then
                echo "selftest skip $st_rel: table-classified skip"
                echo "SKIP $st_rel: table-classified skip" >>"$st_log"
                continue
            fi
            st_list="$st_list $st_rel"
        done
        rm -rf "$st_wd"
    fi
    for st_rel in $st_list; do
        st_f="$st_root/$st_rel"
        [ -f "$st_f" ] || { echo "selftest FAIL $st_rel: missing"; echo "FAIL $st_rel: missing" >>"$st_log"; st_ran=$((st_ran + 1)); st_fail=$((st_fail + 1)); continue; }
        st_t0="$(date +%s)"
        st_dir="$(mktemp -d "${TMPDIR:-/tmp}/devselftest.XXXXXX")" || { st_ran=$((st_ran + 1)); st_fail=$((st_fail + 1)); continue; }
        st_out="$st_dir.out"
        ( cd "$st_root" && env TMPDIR="$st_dir" timeout 600 sh "$st_rel" ) </dev/null >"$st_out" 2>&1
        st_rc=$?
        st_last="$(grep -v '^[[:space:]]*$' "$st_out" | tail -n 1)"
        st_secs=$(( $(date +%s) - st_t0 ))
        st_total_secs=$((st_total_secs + st_secs))
        st_ran=$((st_ran + 1))
        if [ "$st_rc" -ne 0 ]; then
            st_res="FAIL"
        elif [ -z "$st_last" ]; then
            st_res="FAIL"
        else
            st_res="ok"
        fi
        [ "$st_res" = FAIL ] && st_fail=$((st_fail + 1))
        echo "selftest $st_res $st_rel secs=$st_secs rc=$st_rc last='$st_last'"
        { echo "== $st_res $st_rel secs=$st_secs rc=$st_rc"; cat "$st_out"; } >>"$st_log"
        rm -rf "$st_dir" "$st_out"
    done
    st_green=$((st_ran - st_fail))
    if [ "$st_fail" -eq 0 ]; then st_v=PASS; else st_v=FAIL; fi
    echo "SELFTEST $st_v $st_green/$st_ran ${st_total_secs}s"
    [ "$st_v" = PASS ]
}

# main:start
#   purpose: dispatch the first argument to its cmd_ function
#   input:   $1: build | test | sema | privgate | accept | converge
#   output:  exit status of the command; usage on stderr with status 2
#   sideEffects: as the command
# main:end
case "${1:-}" in
    build) cmd_build ;;
    test) cmd_test ;;
    sema) cmd_sema ;;
    privgate) cmd_privgate ;;
    pskunit) cmd_pskunit ;;
    psklog) cmd_psklog ;;
    accept) cmd_accept ;;
    converge) cmd_converge ;;
    barecargo) cmd_barecargo ;;
    keepone) cmd_keepone ;;
    postmerge) cmd_postmerge ;;
    targetcheck) cmd_targetcheck ;;
    check) shift; cmd_check "$@" ;;
    release-size) cmd_release_size ;;
    selftest) shift; cmd_selftest "$@" ;;
    series) shift; cmd_series "$@" ;;
    stale-verify) shift; stale_verify "$@" ;;
    tests-line) shift; summarize_tests "$@" ;;
    *) echo "usage: sh scripts/dev.sh build|test|sema|privgate|psklog|accept|converge|barecargo|keepone|postmerge|check|release-size|targetcheck|tests-line|stale-verify|selftest|series <filter> <N>" >&2; exit 2 ;;
esac
