#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/shared-target-race-test.sh
# PURPOSE: Red/green proof that two trees building into one shared cargo target can
#          clobber each other's test binary, and that scripts/dev.sh with the build
#          lock prevents it. Uses a MINIMAL scratch crate (not the whole repo) in a
#          scratch git repo with two worktrees from the same commit, a SEPARATE scratch
#          target dir and a scratch lock file, so real targets and locks are untouched.
#          Tree B adds one panicking test. A's test run has a delay between build and
#          exec (cargo runner) that models the window; B builds during that window.
#          Red: bare cargo; A's results must show B's failing test. Green: both via
#          dev.sh with the lock; A's results must not.
#          Usage: sh scripts/shared-target-race-test.sh
# OUTPUT:  "RACE verdict=REPRODUCED|NOT-REPRODUCED locked=PASS|FAIL"; exit 0 when
#          REPRODUCED and locked=PASS, else 1.
# VARIABLES: RACE_ROOT   scratch root (default under the shared dev state dir); must not
#                        exist; only paths created here are removed at the end
#            RACE_TARGET scratch target dir (default <RACE_ROOT>-target)
#            RACE_GAP    seconds between A's build and A's test exec (default 8)
# DEPENDENCIES: cargo, git, sha256, lockf
# END_AI_HEADER
set -u
SRC_REPO="$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)"
# RACE_ROOT: env, else $KO_STATE_DIR/locktest; KO_STATE_DIR: env, else paths.conf. No defaults.
if [ -z "${RACE_ROOT:-}" ]; then
    if [ -z "${KO_STATE_DIR+x}" ]; then
        _pc="${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/paths.conf"
        if [ ! -f "$_pc" ]; then
            echo "race: FAIL: RACE_ROOT/KO_STATE_DIR unset and node paths config missing: $_pc" >&2
            exit 2
        fi
        while IFS= read -r _l || [ -n "$_l" ]; do
            case "$_l" in KO_STATE_DIR=*) _v="${_l#*=}"; case "$_v" in \"*\") _v="${_v#\"}"; _v="${_v%\"}" ;; esac; KO_STATE_DIR="$_v"; break ;; esac
        done <"$_pc"
        if [ -z "${KO_STATE_DIR+x}" ]; then
            echo "race: FAIL: key KO_STATE_DIR is not set in $_pc" >&2
            exit 2
        fi
    fi
    RACE_ROOT="$KO_STATE_DIR/locktest"
fi
RACE_TARGET="${RACE_TARGET:-${RACE_ROOT}-target}"
RACE_GAP="${RACE_GAP:-8}"
[ -e "$RACE_ROOT" ] || [ -e "$RACE_TARGET" ] && { echo "race: scratch path exists, refusing: $RACE_ROOT $RACE_TARGET" >&2; exit 2; }
REPO="$RACE_ROOT/repo"; WA="$RACE_ROOT/wt-a"; WB="$RACE_ROOT/wt-b"
LOCK="$RACE_ROOT/race.lock"
mkdir -p "$RACE_ROOT" "$RACE_TARGET" "$REPO/src" "$REPO/scripts" || exit 2

cleanup() {
    git -C "$REPO" worktree remove --force "$WA" 2>/dev/null
    git -C "$REPO" worktree remove --force "$WB" 2>/dev/null
    rm -rf "$RACE_ROOT" "$RACE_TARGET"
}
[ -n "${RACE_KEEP:-}" ] || trap cleanup EXIT

cat >"$REPO/Cargo.toml" <<TOML
[package]
name = "racecrate"
version = "0.0.0"
edition = "2021"
[features]
cluster = []
TOML
cat >"$REPO/src/lib.rs" <<'RS'
#[cfg(test)]
mod tests {
    #[test]
    fn a_ok() {}
}
RS
cp "$SRC_REPO/scripts/dev.sh" "$REPO/scripts/dev.sh"
echo target >"$REPO/.gitignore"; echo outbox >>"$REPO/.gitignore"
git -C "$REPO" init -q -b main && git -C "$REPO" add -A &&
    git -C "$REPO" -c user.name=race -c user.email=race@localhost commit -q -m base || exit 2
git -C "$REPO" worktree add -q "$WA" -b tree-a main || exit 2
git -C "$REPO" worktree add -q "$WB" -b tree-b main || exit 2
cat >>"$WB/src/lib.rs" <<'RS'
#[cfg(test)]
mod b_tests {
    #[test]
    fn b_panics() { panic!("tree B binary"); }
}
RS

# Runner models the gap between A's build and A's exec.
cat >"$RACE_ROOT/gap-runner.sh" <<'SH'
#!/bin/sh
sleep "${RACE_GAP_NOW:-0}"
exec "$@"
SH
host="$(rustc -vV | awk '/^host:/ {print $2}')"
runner_var="CARGO_TARGET_$(echo "$host" | tr 'a-z-' 'A-Z_')_RUNNER"
export CARGO_TARGET_DIR="$RACE_TARGET" CARGO_NET_OFFLINE=true
export "$runner_var=sh $RACE_ROOT/gap-runner.sh"

bin_hash() { sha256 -q $(ls -t "$RACE_TARGET"/debug/deps/racecrate-* 2>/dev/null | grep -v '\.d$' | head -n 1) 2>/dev/null; }

run_scenario() { # $1 = label, $2 = "bare" | "locked"
    label="$1"; mode="$2"
    rm -rf "$RACE_TARGET"/debug "$RACE_ROOT/$label"; mkdir -p "$RACE_ROOT/$label"
    # Warm the target with A's binary so A's build step is instant.
    # bare-cargo-ok: deliberate bare call into the scratch target (red case)
    (cd "$WA" && cargo test --features cluster --no-run >/dev/null 2>&1)
    h0="$(bin_hash)"
    touch "$WB/src/lib.rs"   # B edited after the last build: cargo sees it as stale
    if [ "$mode" = bare ]; then
        # bare-cargo-ok: deliberate bare call into the scratch target (red case)
        (cd "$WA" && RACE_GAP_NOW="$RACE_GAP" cargo test --features cluster >"$RACE_ROOT/$label/a.log" 2>&1) &
        pa=$!
        sleep 3
        # bare-cargo-ok: deliberate bare call into the scratch target (red case)
        (cd "$WB" && cargo test --features cluster --no-run >"$RACE_ROOT/$label/b.log" 2>&1)
    else
        (RACE_GAP_NOW="$RACE_GAP" DEV_LOCK_FILE="$LOCK" DEV_LOG_DIR="$RACE_ROOT/$label/a-logs" sh "$WA/scripts/dev.sh" test >"$RACE_ROOT/$label/a.log" 2>&1) &
        pa=$!
        sleep 3
        (DEV_LOCK_FILE="$LOCK" DEV_LOG_DIR="$RACE_ROOT/$label/b-logs" sh "$WB/scripts/dev.sh" test >"$RACE_ROOT/$label/b.log" 2>&1)
    fi
    wait "$pa"
    h1="$(bin_hash)"
    if [ "$mode" = bare ]; then alog="$RACE_ROOT/$label/a.log"; else alog="$RACE_ROOT/$label/a-logs/test-all.log"; fi
    if grep -q 'b_panics' "$alog" 2>/dev/null; then hit=1; else hit=0; fi
    echo "race: $label: A saw B's test=$hit; binary hash start=$h0 end=$h1" >&2
    if [ "$mode" = locked ]; then grep -i 'waiting for build lock' "$RACE_ROOT/$label/b.log" >&2 || echo "race: $label: B printed no wait line" >&2; fi
    return "$hit"
}

run_scenario red bare; red=$?
run_scenario green locked; green=$?
[ "$red" -eq 1 ] && verdict=REPRODUCED || verdict=NOT-REPRODUCED
[ "$green" -eq 0 ] && locked=PASS || locked=FAIL
echo "RACE verdict=$verdict locked=$locked"
[ "$verdict" = REPRODUCED ] && [ "$locked" = PASS ]
