#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/embed-smoke.sh
# PURPOSE: Smoke test for the matrix-hs embedding API. Builds
#          the cdylib in a SEPARATE CARGO_TARGET_DIR so the shared target dir does
#          not clobber `cargo test`, compiles the dlopen harness, starts an in-process
#          node on a scratch mktemp data dir, probes GET /_matrix/client/versions on
#          127.0.0.1, stops the node (twice, idempotency), and prints "EMBED PASS"
#          as its last line.
# DEPENDENCIES: sh, cargo, cc, mktemp
# PUBLIC_API: script (env: EMBED_TARGET_DIR override) — exit 0, last line EMBED PASS
# END_AI_HEADER

set -eu

HERE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
ROOT=$(CDPATH= cd -- "$HERE/.." && pwd)

TARGET_DIR=${EMBED_TARGET_DIR:-$ROOT/.scratch-embed/embed-target}
HARNESS_SRC=$HERE/embed-harness.c
HARNESS_BIN=$TARGET_DIR/embed-harness

mkdir -p "$TARGET_DIR"

# Build the cdylib in a SEPARATE target dir (track law: shared target clobbers cargo test).
(
    cd "$ROOT"
    CARGO_TARGET_DIR="$TARGET_DIR" cargo build --release --lib
)

SO=$TARGET_DIR/release/libmrgd.so
[ -f "$SO" ] || {
    echo "embed-smoke: cdylib not built at $SO" >&2
    exit 1
}

cc -O2 -o "$HARNESS_BIN" "$HARNESS_SRC" -ldl

# Scratch data dir for the node, cleaned up on exit.
DATA_DIR=$(mktemp -d "${TMPDIR:-/tmp}/embed-data.XXXXXX")
trap 'rm -rf "$DATA_DIR"' EXIT

# Port 0 => the harness picks a free loopback port itself.
"$HARNESS_BIN" "$SO" "$DATA_DIR" 0
