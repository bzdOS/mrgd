#!/bin/sh
# Cargo's runner for test programs (.cargo/config.toml): each program gets an
# empty TMPDIR of its own and fails when it leaves anything there. What it left
# stays where it is, as the evidence.
case "$1" in
    */deps/*) ;;
    *) exec "$@" ;;
esac
d=$(mktemp -d "${TMPDIR:-/tmp}/tr.XXXXXX") || exit 70
TMPDIR=$d "$@"
rc=$?
if ! rmdir "$d" 2>/dev/null; then
    echo "test-runner: $1 left files in $d:" >&2
    ls -A "$d" | head -n 20 >&2
    [ "$rc" -ne 0 ] || rc=1
fi
exit "$rc"
