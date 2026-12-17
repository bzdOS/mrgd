#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/signed-announce.sh
# PURPOSE: E2b signed-announce scenario on the E0 mesh harness (mesh-up.sh, MESH_N=2).
#          Drives the three mandatory refusals and the one mandatory acceptance on the
#          WIRE (not only in unit tests), across real process restarts of node A while
#          node B observes:
#            1. B learns A's key from a signed announcement (first use, still TOFU).
#            2. A restarts with a fresh key and NO rotation signature -> B refuses the
#               forged announcement (valid self-sig, no authority to replace k1).
#            3. A restarts with the old seed kept as .prev -> B accepts the rotation
#               (old key signed the new one; the key itself is read from disk, so the
#               rotation survives the node restart, not just the live process).
#            4. A rotates again and revokes the previous key (.prev + revoke flag) ->
#               B accepts the rotation, then marks the old key revoked.
#            5. A restarts signing with the REVOKED seed -> B refuses the announcement
#               even though its self-signature verifies, and does not re-trust it.
#          Only the scenario's own two mesh nodes under a temp root are ever stopped;
#          no stand, no shared service is touched. Prints one verdict line:
#          SIGNED-ANNOUNCE PASS|FAIL <reason>. Nodes are stopped on exit via
#          mesh-down.sh (EXIT trap).
# DEPENDENCIES: sh, curl, od, head, stat (BSD or GNU), mktemp, sed, grep; sibling scripts
#               mesh-up.sh, mesh-down.sh; a cluster-feature node binary (MESH_BIN, else
#               cargo build --features cluster)
# PUBLIC_API: script (env: MESH_BIN, SIGNANN_STEP_S per-step timeout default 120, and the
#             mesh-up passthroughs it forwards: MESH_WAIT_S, MESH_MAX_LOG_MB)
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
. "$HERE/harness-guard.sh"
STEP=${SIGNANN_STEP_S:-120}
ROOT=""
OFF=""   # per-check log byte offsets, see off_of
log() { echo "signed-announce: $*" >&2; }

# cleanup:start
#   purpose: stop the mesh if it is still running (EXIT trap; an aborted run
#            never leaves live nodes behind)
#   sideEffects: runs mesh-down.sh when a mesh root exists; clears ROOT
# cleanup:end
cleanup() {
	if [ -n "$ROOT" ] && [ -d "$ROOT" ]; then
		MESH_ROOT=$ROOT sh "$HERE/mesh-down.sh" >/dev/null 2>&1
		ROOT=""
	fi
}
trap 'cleanup' EXIT

# verdict:start
#   purpose: print the single verdict line, stop the mesh, exit
#   input:   $1 PASS|FAIL, $2 reason
#   output:  "SIGNED-ANNOUNCE <$1> <reason>" on stdout; exit 0 on PASS, 1 on FAIL
#   sideEffects: cleanup
# verdict:end
verdict() {
	cleanup
	echo "SIGNED-ANNOUNCE $1 $2"
	[ "$1" = PASS ] && exit 0
	exit 1
}

for _t in curl od stat; do
	command -v "$_t" >/dev/null 2>&1 || verdict FAIL "missing-tool-$_t"
done

# node binary: MESH_BIN wins; else a debug build with the cluster feature
if [ -z "${MESH_BIN:-}" ]; then
	MESH_BIN=${CARGO_TARGET_DIR:-$REPO/target}/debug/matrix-hs
	# bare-cargo-ok: harness builds into its own default target, incremental rebuild
	( cd "$REPO" && cargo build -q --features cluster ) >/dev/null 2>&1 || verdict FAIL "cargo-build-cluster"
fi
[ -x "$MESH_BIN" ] || verdict FAIL "MESH_BIN-not-executable"

# bring up the E0 harness with exactly two nodes; its own round trip must pass first
UP_ERR=$(mktemp "${TMPDIR:-/tmp}/signann.err.XXXXXX")
UP_OUT=$(MESH_N=2 MESH_BIN="$MESH_BIN" sh "$HERE/mesh-up.sh" 2>"$UP_ERR"); UP_RC=$?
ROOT=$(sed -n 's/.*mesh-root=//p' "$UP_ERR" | tail -1); rm -f "$UP_ERR"
[ "$UP_RC" = 0 ] || verdict FAIL "mesh-up-did-not-pass"
case $UP_OUT in *"MESH PASS"*) ;; *) verdict FAIL "mesh-up-verdict-unreadable" ;; esac
[ -n "$ROOT" ] && [ -d "$ROOT" ] || verdict FAIL "mesh-root-unknown"

# size_of:start
#   purpose: current byte size of a log file (BSD stat -f, GNU stat -c fallback)
#   input:   $1 path
#   output:  bytes on stdout (0 when missing)
#   sideEffects: none
# size_of:end
size_of() { stat -f %z "$1" 2>/dev/null || stat -c %s "$1" 2>/dev/null || echo 0; }

# wait_for:start
#   purpose: block until $2 (ERE) matches $1's log content AFTER the byte offset
#            $3 (so an old line can never satisfy a later step); timeout $4
#   input:   $1 file, $2 pattern, $3 offset bytes, $4 timeout secs
#   output:  0 on match, 1 on timeout
#   sideEffects: sleeps up to $4
# wait_for:end
wait_for() {
	w_f=$1; w_p=$2; w_off=$3; w_to=${4:-$STEP}; w_i=0
	while [ "$w_i" -le "$w_to" ]; do
		tail -c +"$((w_off + 1))" -q "$w_f" 2>/dev/null | grep -qE "$w_p" && return 0
		sleep 1; w_i=$((w_i + 1))
	done
	return 1
}

# refuted:start
#   purpose: the NEGATIVE half of a check — after the PASS of wait_for, assert the
#            forbidden pattern did NOT appear in the same window (a re-trust line
#            beside a refusal line would mean the store learned the key anyway)
#   input:   $1 file, $2 forbidden ERE, $3 offset bytes
#   output:  0 when absent, 1 when present
#   sideEffects: none
# refuted:end
refuted() {
	! tail -c +"$((${3} + 1))" -q "$1" 2>/dev/null | grep -qE "$2"
}

# stop_node:start
#   purpose: stop exactly one scenario node by the pid mesh-up recorded, after
#            printing which process that pid is; wait for it to be gone. NEVER
#            pattern-kill; NEVER touches a stand (these pids are children of this
#            temp root only).
#   input:   $1 label (a|b)
#   output:  none; verdict FAIL on a pid that is not our binary
#   sideEffects: sends TERM to one recorded pid; waits for exit and port release
# stop_node:end
stop_node() {
	_p=$(cat "$ROOT/$1/pid") || verdict FAIL "no-pid-$1"
	_args=$(ps -p "$_p" -o args= 2>/dev/null)
	case "$_args" in *matrix-hs*) ;; *) verdict FAIL "pid-not-matrix-hs-$1" ;; esac
	kill "$_p" 2>/dev/null || true
	_i=0
	while kill -0 "$_p" 2>/dev/null && [ $_i -le 30 ]; do sleep 1; _i=$((_i + 1)); done
	kill -0 "$_p" 2>/dev/null && verdict FAIL "node-$1-would-not-stop"
}

# start_node:start
#   purpose: (re)start a scenario node with its original mesh-up env file,
#            appending to the same log; optional extra env assignments are
#            exported AFTER sourcing (so they win). Waits for its HTTP endpoint.
#   input:   $1 label; remaining args: KEY=VAL assignments (may be none)
#   sideEffects: spawns one nohup process, updates $ROOT/$1/pid, writes log
# start_node:end
start_node() {
	_l=$1; shift
	( cd "$ROOT/$_l" && . ./node.env && while [ $# -gt 0 ]; do export "$1"; shift; done && mrgd_harness_guard && \
	  exec nohup nice -n 15 "$MESH_BIN" >>"$ROOT/$_l/log" 2>&1 </dev/null ) &
	echo $! > "$ROOT/$_l/pid"
	_h=$(sed -n "s/.*MATRIX_HS_LISTEN='127\.0\.0\.1:\([0-9]*\)'.*/\1/p" "$ROOT/$_l/node.env" | head -1)
	_i=0
	until curl --noproxy '*' -sf -m 3 "http://127.0.0.1:$_h/_matrix/client/versions" >/dev/null 2>&1; do
		kill -0 "$(cat "$ROOT/$_l/pid")" 2>/dev/null || { log "node-$_l exited on restart"; return 1; }
		_i=$((_i + 1)); [ $_i -le "$STEP" ] || return 1
		sleep 1
	done
	return 0
}

# rotate_key:start
#   purpose: the operator's rotation move, on disk: $2 = keep-current-as-prev flag,
#            writes a fresh 32-byte seed into A's key file and (when flag=1) keeps
#            the replaced seed as node_ed25519.key.prev so A's next boot can sign
#            the new key with the old one
#   input:   $1 label, $2 keep-prev (0|1)
#   sideEffects: replaces $ROOT/$1/data/node_ed25519.key (0600), optional .prev
# rotate_key:end
rotate_key() {
	_d="$ROOT/$1/data"
	if [ "$2" = 1 ]; then
		cp "$_d/node_ed25519.key" "$_d/node_ed25519.key.prev" || verdict FAIL "prev-copy-$1"
		chmod 600 "$_d/node_ed25519.key.prev"
	fi
	head -c 32 /dev/urandom > "$_d/node_ed25519.key.tmp" || verdict FAIL "new-seed-$1"
	chmod 600 "$_d/node_ed25519.key.tmp"
	mv "$_d/node_ed25519.key.tmp" "$_d/node_ed25519.key" || verdict FAIL "key-replace-$1"
}

B_LOG=$ROOT/b/log
TRUST='first-seen pubkey for node .*node-a\.test'
ROT_OK='rotate: new pubkey for node .*node-a\.test.*trusted'
ROT_NO='rotate: node .*node-a\.test.* WITHOUT a valid signature'
REVOKE_OK='revoke: pubkey for node .*node-a\.test.* revoked'
REVOKED_REF='announce: pubkey for node .*node-a\.test.* is REVOKED'

mkdir -p "$ROOT/keys"; chmod 700 "$ROOT/keys"

# 1. B learned A's key from a signed announcement at mesh-up time.
OFF0=$(size_of "$B_LOG")
wait_for "$B_LOG" "$TRUST" 0 "$STEP" || verdict FAIL "no-first-learn"
log "step1 ok: signed announce learned by B"

# 2. Forged announcement: fresh key, no rotation signature — refused, not re-learned.
cp "$ROOT/a/data/node_ed25519.key" "$ROOT/keys/k1" || verdict FAIL "k1-copy"
chmod 600 "$ROOT/keys/k1"
stop_node a
rotate_key a 0
start_node a || verdict FAIL "restart-a-forged"
OFF1=$(size_of "$B_LOG")
wait_for "$B_LOG" "$ROT_NO" "$OFF0" "$STEP" || verdict FAIL "forged-not-refused"
refuted "$B_LOG" "$ROT_OK" "$OFF0" || verdict FAIL "forged-was-accepted"
log "step2 ok: forged announce (no old-key sig) refused by B"

# 3. Authorized rotation ACROSS A RESTART: restore k1 as the signing key, keep it as
#    .prev, install k2 as the new key file. A boots, reads k2 from DISK, signs the
#    rotation with k1 from .prev. This is the restart-survival trap: the key that
#    rotates is the one that came off disk, and the frame works after the process
#    that built the situation is long gone.
stop_node a
cp "$ROOT/keys/k1" "$ROOT/a/data/node_ed25519.key" || verdict FAIL "k1-restore"
chmod 600 "$ROOT/a/data/node_ed25519.key"
cp "$ROOT/a/data/node_ed25519.key" "$ROOT/a/data/node_ed25519.key.prev" || verdict FAIL "prev-3"
chmod 600 "$ROOT/a/data/node_ed25519.key.prev"
head -c 32 /dev/urandom > "$ROOT/a/data/node_ed25519.key" || verdict FAIL "k2-write"
chmod 600 "$ROOT/a/data/node_ed25519.key"
cp "$ROOT/a/data/node_ed25519.key" "$ROOT/keys/k2"
start_node a || verdict FAIL "restart-a-rotation"
OFF2=$(size_of "$B_LOG")
wait_for "$B_LOG" "$ROT_OK" "$OFF2" "$STEP" || verdict FAIL "rotation-not-accepted"
[ -f "$ROOT/a/data/node_ed25519.key.prev" ] && verdict FAIL "prev-not-consumed"
log "step3 ok: rotation signed by old key accepted across restart; .prev consumed"

# 4. Rotation + revocation of the replaced key (revoke flag on the rotation boot).
stop_node a
cp "$ROOT/a/data/node_ed25519.key" "$ROOT/a/data/node_ed25519.key.prev" || verdict FAIL "prev-4"
chmod 600 "$ROOT/a/data/node_ed25519.key.prev"
head -c 32 /dev/urandom > "$ROOT/a/data/node_ed25519.key" || verdict FAIL "k3-write"
chmod 600 "$ROOT/a/data/node_ed25519.key"
start_node a MATRIX_HS_REVOKE_PREV_KEY=1 || verdict FAIL "restart-a-revoke"
OFF3=$(size_of "$B_LOG")
wait_for "$B_LOG" "$ROT_OK" "$OFF3" "$STEP" || verdict FAIL "rotation-4-not-accepted"
wait_for "$B_LOG" "$REVOKE_OK" "$OFF3" "$STEP" || verdict FAIL "revocation-not-recorded"
log "step4 ok: k2 -> k3 rotation accepted, k2 revoked on B"

# 5. The revoked seed is replayed as A's current key (fresh boot, no .prev): the
#    self-signature is still mathematically valid — and STILL refused.
stop_node a
cp "$ROOT/keys/k2" "$ROOT/a/data/node_ed25519.key" || verdict FAIL "k2-replay"
chmod 600 "$ROOT/a/data/node_ed25519.key"
rm -f "$ROOT/a/data/node_ed25519.key.prev"
start_node a || verdict FAIL "restart-a-replay"
OFF4=$(size_of "$B_LOG")
wait_for "$B_LOG" "$REVOKED_REF" "$OFF4" "$STEP" || verdict FAIL "revoked-key-not-refused"
refuted "$B_LOG" "$ROT_OK|$TRUST" "$OFF4" || verdict FAIL "revoked-key-retrusted"
log "step5 ok: revoked key refused even with a valid signature"

verdict PASS "three-refusals-and-rotation-held-on-the-wire-across-restarts"
