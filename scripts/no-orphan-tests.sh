#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/no-orphan-tests.sh
# PURPOSE: Run a test command under timeout(1) and turn the run red when any process
#          executing a binary from <target>/debug survives it. A test that spawns the
#          server (or another target binary) without a guaranteed kill leaks it on a
#          failed assertion or a hang; a ps snapshot of <target>/debug processes is
#          taken before and after, and every pid that appeared and is still alive is
#          printed with its command line.
# DEPENDENCIES: sh, ps, grep, awk, sort, comm, timeout, mktemp
# PUBLIC_API: script; usage: no-orphan-tests.sh [--target DIR] [--timeout SECS] -- command [args...]
#             exit 0 only when the command exited 0 and no target process survived
# END_AI_HEADER
set -u

TARGET="${CARGO_TARGET_DIR:-target}"
TIMEOUT=3600
while [ $# -gt 0 ]; do
    case "$1" in
        --target)
            TARGET="$2"
            shift 2
            ;;
        --timeout)
            TIMEOUT="$2"
            shift 2
            ;;
        --)
            shift
            break
            ;;
        *)
            break
            ;;
    esac
done
if [ $# -eq 0 ]; then
    echo "usage: $0 [--target DIR] [--timeout SECS] -- command [args...]" >&2
    exit 2
fi

# START_NO_ORPHAN_SCAN
# CONTRACT: ps is written to a file first and matched afterwards, so the grep/awk
#           doing the matching can never list itself. A pid present after the run
#           but not before is a process the run started and did not reap.
case "$TARGET" in
    /*) ;;
    *) TARGET="$(pwd)/$TARGET" ;;
esac
MATCH="$TARGET/debug/"

tmp_before="$(mktemp)" || exit 2
tmp_after="$(mktemp)" || exit 2
tmp_before_pids="$tmp_before.pids"
tmp_after_pids="$tmp_after.pids"
trap 'rm -f "$tmp_before" "$tmp_after" "$tmp_before_pids" "$tmp_after_pids"' EXIT

ps -wwaxo pid=,args= >"$tmp_before"

timeout -k 30 "$TIMEOUT" "$@"
rc=$?

ps -wwaxo pid=,args= >"$tmp_after"

pids() {
    grep -F "$MATCH" "$1" | awk '{print $1}' | sort -u
}
pids "$tmp_before" >"$tmp_before_pids"
pids "$tmp_after" >"$tmp_after_pids"
new="$(comm -13 "$tmp_before_pids" "$tmp_after_pids")"

if [ -n "$new" ]; then
    echo "ORPHANS: $(printf '%s\n' "$new" | wc -l | tr -d ' ') target process(es) survived the run:" >&2
    grep -F "$MATCH" "$tmp_after" \
        | awk -v ids="$new" 'BEGIN { n = split(ids, a, " "); for (i = 1; i <= n; i++) keep[a[i]] = 1 } keep[$1]' >&2
    exit 1
fi
if [ "$rc" -eq 124 ]; then
    echo "TIMEOUT: the run exceeded ${TIMEOUT}s (timeout rc=124)" >&2
fi
echo "ORPHANS: 0"
exit "$rc"
# END_NO_ORPHAN_SCAN
