#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/growset-converge-check-selftest.sh
# PURPOSE: Self-test of growset-converge-check.sh on synthetic dirs (equal, reordered, diverged, missing file).
# DEPENDENCIES: sh, mktemp
# PUBLIC_API: script; prints SELFTEST OK or SELFTEST FAIL, rc 0/1
# END_AI_HEADER
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
mkdir -p "$T/a/rooms" "$T/b/rooms"
printf '{"e":1}\n{"e":2}\n' >"$T/a/rooms/r1"; printf '{"e":2}\n{"e":1}\n' >"$T/b/rooms/r1"
printf 'secret-a\n' >"$T/a/node.key"; printf 'secret-b\n' >"$T/b/node.key"
ok=1
sh "$HERE/growset-converge-check.sh" "$T/a" "$T/b" >"$T/o1"; r1=$?
printf '{"e":3}\n' >>"$T/b/rooms/r1"
sh "$HERE/growset-converge-check.sh" "$T/a" "$T/b" >"$T/o2"; r2=$?
printf '{"e":3}\n' >>"$T/a/rooms/r1"; printf 'x\n' >"$T/a/rooms/r2"
sh "$HERE/growset-converge-check.sh" "$T/a" "$T/b" >"$T/o3"; r3=$?
[ $r1 -eq 0 ] && grep -q '^CONVERGE PASS' "$T/o1" || ok=0
[ $r2 -eq 1 ] && grep -q '^CONVERGE FAIL' "$T/o2" || ok=0
[ $r3 -eq 1 ] || ok=0
[ "$(cat "$T/o1" "$T/o2" "$T/o3" | wc -l | tr -d ' ')" = 3 ] || ok=0
if [ $ok -eq 1 ]; then echo "SELFTEST OK"; exit 0; fi
echo "SELFTEST FAIL"; exit 1
