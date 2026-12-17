#!/usr/bin/env bash
# e2e.sh — minimal smoke-test for matrix-hs
# Usage: ./scripts/e2e.sh [port]
#
# Starts matrix-hs on a random (or specified) port, runs a few CS-API calls,
# then tears down the server.
#
# The binary is taken from <CARGO_TARGET_DIR>/debug/matrix-hs where
# CARGO_TARGET_DIR defaults to <DEV_TARGET_ROOT>/hrc and DEV_TARGET_ROOT
# defaults to KO_TARGET_ROOT (env, else the same-named key of paths.conf);
# same resolution as dev.sh. An empty value is treated as unset. No default:
# when KO_TARGET_ROOT is set nowhere, exit 2.
#
# The node data dir is MATRIX_HS_DATA_DIR, set to an explicit mktemp dir
# (never the current directory); it is removed with the server on exit.
#
# Dependencies: curl, jq (optional but improves output)

set -euo pipefail

PORT=${1:-18448}

# KO_TARGET_ROOT: env wins, else paths.conf (same parsing as dev.sh paths_need).
# Empty (set-but-empty) is treated as unset.
if [[ -z "${KO_TARGET_ROOT:-}" ]]; then
  PATHS_CONF="${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/paths.conf"
  if [[ ! -f "$PATHS_CONF" ]]; then
    echo "e2e.sh: FAIL: KO_TARGET_ROOT is not in env and node paths config is missing: $PATHS_CONF (see scripts/paths.conf.example)" >&2
    exit 2
  fi
  while IFS= read -r line || [[ -n "$line" ]]; do
    case "$line" in KO_TARGET_ROOT=*) KO_TARGET_ROOT="${line#*=}"; case "$KO_TARGET_ROOT" in \"*\") KO_TARGET_ROOT="${KO_TARGET_ROOT#\"}"; KO_TARGET_ROOT="${KO_TARGET_ROOT%\"}" ;; esac; break ;; esac
  done <"$PATHS_CONF"
  if [[ -z "${KO_TARGET_ROOT:-}" ]]; then
    echo "e2e.sh: FAIL: key KO_TARGET_ROOT is not set in $PATHS_CONF" >&2
    exit 2
  fi
fi

# DEV_TARGET_ROOT: env wins, else KO_TARGET_ROOT (same resolution as dev.sh).
if [[ -z "${DEV_TARGET_ROOT:-}" ]]; then
  DEV_TARGET_ROOT="$KO_TARGET_ROOT"
fi
# CARGO_TARGET_DIR: env wins, else <DEV_TARGET_ROOT>/hrc (same as dev.sh).
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-${DEV_TARGET_ROOT}/hrc}"
export CARGO_TARGET_DIR
BIN="${CARGO_TARGET_DIR}/debug/matrix-hs"
# Guard source: the launcher refuses root / missing / foreign-owned data dir.
. "$(dirname "$0")/harness-guard.sh"

# All requests target loopback — never route them through an ambient HTTP proxy.
# `--noproxy '*'` is more reliable than exporting no_proxy for every curl.
CURL=(curl --noproxy '*' -sf)

if [[ ! -x "$BIN" ]]; then
  echo "Binary not found: $BIN — build it first with scripts/dev.sh build" >&2
  exit 1
fi
echo "e2e.sh: binary $BIN"

# Data dir: explicit mktemp, never the current directory; removed on exit.
DATA_DIR="$(mktemp -d "${TMPDIR:-/tmp}/e2e-data.XXXXXX")" || { echo "e2e.sh: FAIL: mktemp data dir" >&2; exit 2; }

# Start server in background.
# matrix-hs reads its bind address from MATRIX_HS_LISTEN (default 127.0.0.1:8448).
# MATRIX_HS_DATA_DIR points at the explicit mktemp data dir.
# The MATRIX_HS_ZENOH_PREFIX / MATRIX_HS_BARRIER_KEY vars only take effect in a
# `--features cluster` build; harmless (ignored) in the default single-node build.
MATRIX_HS_LISTEN="127.0.0.1:${PORT}" \
MATRIX_HS_DATA_DIR="$DATA_DIR" \
MATRIX_HS_ZENOH_PREFIX="mrgd/e2e/room" \
MATRIX_HS_BARRIER_KEY="mrgd/e2e/barrier" \
  sh -c '. "$1" && shift && mrgd_harness_guard && exec "$0"' "$BIN" "$(dirname "$0")/harness-guard.sh" &
SERVER_PID=$!
trap 'kill "${SERVER_PID:-}" 2>/dev/null || true; rm -rf -- "$DATA_DIR"' EXIT

# Wait for server to be ready
for i in $(seq 1 20); do
  if "${CURL[@]}" "http://127.0.0.1:${PORT}/_matrix/client/versions" >/dev/null 2>&1; then
    break
  fi
  sleep 0.2
done

BASE="http://127.0.0.1:${PORT}/_matrix/client/v3"

echo "=== versions ==="
"${CURL[@]}" "$BASE/../../../_matrix/client/versions" | (command -v jq >/dev/null && jq . || cat)

echo ""
echo "=== register (Matrix UIA: 401 challenge, then m.login.dummy) ==="
# Step 1: initial POST with no auth → HTTP 401 + a UIA session id.
# curl -f fails on 401, so drop -f for this one call and read the body directly.
CHALLENGE=$(curl --noproxy '*' -s -X POST "$BASE/register" \
  -H "Content-Type: application/json" \
  -d '{"username":"testuser","password":"s3cr3t"}')
SESSION=$(printf '%s' "$CHALLENGE" \
  | (command -v jq >/dev/null && jq -r '.session' || grep -o '"session":"[^"]*"' | cut -d'"' -f4))
echo "uia session: $SESSION"

# Step 2: resubmit with the dummy auth stage + session → HTTP 200 + access_token.
TOKEN=$("${CURL[@]}" -X POST "$BASE/register" \
  -H "Content-Type: application/json" \
  -d "{\"username\":\"testuser\",\"password\":\"s3cr3t\",\"auth\":{\"type\":\"m.login.dummy\",\"session\":\"$SESSION\"}}" \
  | (command -v jq >/dev/null && jq -r '.access_token' || grep -o '"access_token":"[^"]*"' | cut -d'"' -f4))
echo "access_token: $TOKEN"

echo ""
echo "=== whoami ==="
"${CURL[@]}" "$BASE/account/whoami" \
  -H "Authorization: Bearer $TOKEN" \
  | (command -v jq >/dev/null && jq . || cat)

echo ""
echo "=== create room ==="
ROOM_ID=$("${CURL[@]}" -X POST "$BASE/createRoom" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"name":"test-room"}' \
  | (command -v jq >/dev/null && jq -r '.room_id' || grep -o '"room_id":"[^"]*"' | cut -d'"' -f4))
echo "room_id: $ROOM_ID"

echo ""
echo "=== send message ==="
"${CURL[@]}" -X PUT "$BASE/rooms/${ROOM_ID}/send/m.room.message/txn1" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"msgtype":"m.text","body":"hello mrgd"}' \
  | (command -v jq >/dev/null && jq . || cat)

echo ""
echo "=== sync ==="
"${CURL[@]}" "$BASE/sync" \
  -H "Authorization: Bearer $TOKEN" \
  | (command -v jq >/dev/null && jq '.rooms.join | keys' || cat)

echo ""
echo "ALL CHECKS PASSED"
