#!/bin/sh
# dev-stale-selftest.sh: proves the stale shared-target artifact gate of dev.sh.
# Builds a throwaway git tree in a temp dir with fake artifacts and a fake cargo JSON, then
# runs `dev.sh stale-verify`. An artifact older than the sources (or HEAD) must FAIL, a
# fresh one must PASS. Uses touch -t on the temp copies only; no cargo, no real target dir.
# Output: STALE-SELFTEST verdict=PASS|FAIL stale_exe=FAIL|PASS stale_rlib=FAIL|PASS fresh=PASS|FAIL
REPO="$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)"
base="${SELFTEST_TMP_ROOT:-/var/tmp/mrgd-dev}"
mkdir -p "$base" || exit 2
D=$(mktemp -d "$base/stale-selftest.XXXXXX") || exit 2
trap 'rm -rf "$D"' EXIT
export DEV_LOG_DIR="$D/logs"
T="$D/tree"
mkdir -p "$T/src" "$T/tests" "$D/target/debug/deps"
(
    cd "$T" || exit 2
    git init -q . && git config user.email t@example.invalid && git config user.name t
    echo 'fn main(){}' >src/main.rs
    echo 'fn x(){}' >tests/t.rs
    printf '[package]\nname="x"\n' >Cargo.toml
    : >Cargo.lock
    git add -A && git commit -q -m init
) || exit 2
EXE="$D/target/debug/deps/t-1234"
RLIB="$D/target/debug/deps/libx-1234.rlib"
: >"$EXE"
: >"$RLIB"
J="$D/cargo.json"
printf '%s\n' \
  "{\"reason\":\"compiler-artifact\",\"target\":{\"src_path\":\"$T/tests/t.rs\"},\"executable\":\"$EXE\",\"filenames\":[\"$EXE\"]}" \
  "{\"reason\":\"compiler-artifact\",\"target\":{\"src_path\":\"$T/src/lib.rs\"},\"executable\":null,\"filenames\":[\"$RLIB\",\"${RLIB%.rlib}.rmeta\"]}" \
  "{\"reason\":\"compiler-artifact\",\"target\":{\"src_path\":\"$D/elsewhere/dep/src/lib.rs\"},\"executable\":null,\"filenames\":[\"$D/missing-dep.rlib\"]}" \
  >"$J"
run() { sh "$REPO/scripts/dev.sh" stale-verify "$T" "$J"; }

# Sources: now. Commit: now. Artifacts: a year old (as if built by an older tree).
touch -t 202501010000 "$EXE" "$RLIB"
echo "--- stale executable and rlib:"
sx="$(run)"; rc=$?
echo "$sx"
stale_exe=PASS; [ "$rc" -ne 0 ] && stale_exe=FAIL
# Only the rlib stale, the executable fresh.
touch "$EXE"
echo "--- stale rlib only:"
sr="$(run)"; rc=$?
echo "$sr"
stale_rlib=PASS; [ "$rc" -ne 0 ] && stale_rlib=FAIL
# Both fresh.
touch "$RLIB"
echo "--- fresh:"
fr="$(run)"; rc=$?
echo "$fr"
fresh=FAIL; [ "$rc" -eq 0 ] && fresh=PASS
# The path and both times must be on the FAIL line.
case "$sx" in *"stale shared-target artifact path=$EXE"*"newest_source="*"head_time="*) ;; *) stale_exe=PASS ;; esac
verdict=FAIL
[ "$stale_exe" = FAIL ] && [ "$stale_rlib" = FAIL ] && [ "$fresh" = PASS ] && verdict=PASS
rm -rf "$D"
echo "STALE-SELFTEST verdict=$verdict stale_exe=$stale_exe stale_rlib=$stale_rlib fresh=$fresh"
[ "$verdict" = PASS ]
