#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/e2e-invite-carriers.sh
# PURPOSE: E0-loopback invite-carrier scenario (mesh-up.sh, MESH_CARRIER=invite-carrier,
#          MESH_N=2): node a holds a loopback stub carrier table and listens on it; node b
#          starts with a bare tcp/ CONNECT to that stub and NO carrier table. The invite a
#          delivers to b carries a's table, b maps it with its OWN node id and reaches a
#          over the mapped ends. mesh-up's round trip in this mode is the scenario itself:
#          it invites, b joins over the invite, and messages must flow both ways. Pass
#          requires that round trip AND b's log line proving the invite table was mapped
#          (b had no carriers of its own, so the line can only come from the invite).
#          Prints one verdict line: CARRIER PASS|FAIL <reason>.
# DEPENDENCIES: sh, grep, sed, mktemp; sibling scripts mesh-up.sh, mesh-down.sh; a
#               cluster-feature node binary (MESH_BIN, else built into target-e2e)
# PUBLIC_API: script (env: MESH_BIN, MESH_ROOT, MESH_WAIT_S, MESH_STEP_S, MESH_MAX_LOG_MB);
#             acceptance: sh scripts/e2e-invite-carriers.sh 2>&1 | grep -q 'CARRIER PASS'
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
ROOT=""
log() { echo "e2e-invite-carriers: $*" >&2; }
cleanup() {
	if [ -n "${ROOT:-}" ] && [ -d "$ROOT" ]; then
		MESH_ROOT="$ROOT" sh "$HERE/mesh-down.sh" >/dev/null 2>&1
	fi
}
verdict() {
	echo "CARRIER $1: $2"
	cleanup
	if [ "$1" = PASS ]; then exit 0; else exit 1; fi
}
trap cleanup EXIT INT TERM
command -v grep >/dev/null 2>&1 || verdict FAIL "missing-tool-grep"

MESH_TARGET_DIR="${MESH_TARGET_DIR:-$REPO/target-e2e}"; export MESH_TARGET_DIR
if [ -z "${MESH_BIN:-}" ]; then
	log "building cluster binary into target-e2e (cold start takes minutes)"
	( cd "$REPO" && CARGO_TARGET_DIR="$REPO/target-e2e" cargo build -q --features cluster ) \
		|| verdict FAIL "cargo-build-cluster"
	MESH_BIN="$REPO/target-e2e/debug/matrix-hs"
fi
[ -x "$MESH_BIN" ] || verdict FAIL "MESH_BIN-not-executable"

UP_ERR=$(mktemp "${TMPDIR:-/tmp}/e2einvcarriers.err.XXXXXX")
UP_OUT=$(MESH_CARRIER=invite-carrier MESH_N=2 MESH_BIN="$MESH_BIN" sh "$HERE/mesh-up.sh" 2>"$UP_ERR")
UP_RC=$?
ROOT=$(sed -n 's/.*mesh-root=//p' "$UP_ERR" | tail -1); rm -f "$UP_ERR"
[ "$UP_RC" = 0 ] || verdict FAIL "mesh-up-did-not-pass"
case $UP_OUT in *"MESH PASS"*) ;; *) verdict FAIL "mesh-up-verdict-unreadable" ;; esac
[ -n "$ROOT" ] && [ -d "$ROOT" ] || verdict FAIL "mesh-root-unknown"
log "mesh-root=$ROOT"

# mapped_ends:start
#   purpose: prove the invite carried the table and the invitee mapped its own ends:
#            b had no MATRIX_HS_CARRIERS of its own, so this line can only come from the
#            received invite (node-b is foreign to node-a's stub entry -> connect).
#   input:   $ROOT/b/log
#   output:  verdict FAIL when the mapping line is absent
#   sideEffects: none (read-only check)
# mapped_ends:end
grep -q 'invite: carrier table mapped for node-b' "$ROOT/b/log" \
	|| verdict FAIL "invite-carrier-table-not-mapped-on-b"
grep -q 'invite: accepted for .* caught-up=true' "$ROOT/b/log" \
	|| verdict FAIL "invite-delta-not-caught-up-on-b"

verdict PASS "invite-carried carrier table mapped on b; join and delta converged over the mapped ends"
