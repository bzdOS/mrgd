#!/bin/sh
# dev-stale-selftest.sh: proves the stale shared-target artifact gate of dev.sh.
# Builds a throwaway tree in a temp dir (base: TMPDIR, required, no default) with fake
# artifacts and a fake cargo JSON, then runs `dev.sh stale-verify <tree> <json> <T0>`.
# Three cases, all with touch -t on temp copies only (no cargo, no real target dir):
#   old:  artifact older than T0 -> FAIL
#   new:  artifact newer than T0 -> PASS
#   hole: artifact newer than the tree's sources but older than T0 (built by another
#         tree) -> FAIL
# Output: STALE-SELFTEST verdict=PASS|FAIL old=FAIL|PASS new=PASS|FAIL hole=FAIL|PASS
REPO="$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)"
if [ -z "${TMPDIR:-}" ]; then
    echo "STALE-SELFTEST verdict=FAIL (TMPDIR must be set to a scratch directory)"
    exit 2
fi
mkdir -p "$TMPDIR" || exit 2
D=$(mktemp -d "$TMPDIR/stale-selftest.XXXXXX") || exit 2
trap 'rm -rf "$D"' EXIT
export DEV_LOG_DIR="$D/logs"
T="$D/tree"
mkdir -p "$T/src" "$T/tests" "$D/target/deps"
echo 'fn main(){}' >"$T/src/main.rs"
echo 'fn x(){}' >"$T/tests/t.rs"
EXE="$D/target/deps/t-1234"
RLIB="$D/target/deps/libx-1234.rlib"
DEP="$D/target/deps/libdep-1.rlib"
: >"$EXE"; : >"$RLIB"; : >"$DEP"
J="$D/cargo.json"
printf '%s\n' \
  "{\"reason\":\"compiler-artifact\",\"target\":{\"src_path\":\"$T/tests/t.rs\"},\"executable\":\"$EXE\",\"filenames\":[\"$EXE\"]}" \
  "{\"reason\":\"compiler-artifact\",\"target\":{\"src_path\":\"$T/src/lib.rs\"},\"executable\":null,\"filenames\":[\"$RLIB\"]}" \
  "{\"reason\":\"compiler-artifact\",\"target\":{\"src_path\":\"$T/vendor/dep/src/lib.rs\"},\"executable\":null,\"filenames\":[\"$DEP\"]}" \
  >"$J"
# Timeline: sources 2025-01-01, hole artifact 2025-06-01, T0 2026-01-01 (epoch below), new 2026-06-01.
T0=$(date -j -f %Y%m%d%H%M%S 20260101000000 +%s 2>/dev/null || date -d 2026-01-01 +%s)
touch -t 202501010000 "$T/src/main.rs" "$T/tests/t.rs"
run() { sh "$REPO/scripts/dev.sh" stale-verify "$T" "$J" "$T0"; }

touch -t 202412010000 "$EXE" "$RLIB"; touch -t 202412010000 "$DEP"
echo "--- old (older than T0 and than sources):"
o="$(run)"; rc=$?; echo "$o"
old=PASS; [ "$rc" -ne 0 ] && old=FAIL
touch -t 202506010000 "$EXE" "$RLIB"
echo "--- hole (newer than sources, older than T0; the dependency stays old and is ignored):"
h="$(run)"; rc=$?; echo "$h"
hole=PASS; [ "$rc" -ne 0 ] && hole=FAIL
touch -t 202606010000 "$EXE" "$RLIB"
echo "--- new (newer than T0):"
n="$(run)"; rc=$?; echo "$n"
new=FAIL; [ "$rc" -eq 0 ] && new=PASS
case "$o" in *"stale shared-target artifact path=$EXE mtime="*"t0="*) ;; *) old=PASS ;; esac
verdict=FAIL
[ "$old" = FAIL ] && [ "$hole" = FAIL ] && [ "$new" = PASS ] && verdict=PASS
rm -rf "$D"
echo "STALE-SELFTEST verdict=$verdict old=$old new=$new hole=$hole"
[ "$verdict" = PASS ]
