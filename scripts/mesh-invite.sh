#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/mesh-invite.sh
# PURPOSE: E1 remote-invite scenario on the E0 mesh harness (mesh-up.sh, MESH_N=2):
#          a user on node A invites a user whose home server is node B. Pass requires
#          ALL of: the invite appears in B's /sync as rooms.invite with stripped state
#          (create + name + join_rules + the invite event itself), B's user joins the
#          invite-only room, the join is visible on A, and room messages flow BOTH ways
#          (A->B seen on B, B->A seen on A). A one-way flow is a FAIL. Every /sync and
#          /messages call carries a Bearer token (a bare /sync answers 401 since the
#          auth tightening). Prints one verdict line: INVITE PASS|FAIL <reason>.
# DEPENDENCIES: sh, curl, jq, od, mktemp, sed; sibling scripts mesh-up.sh, mesh-down.sh;
#               a cluster-feature node binary (MESH_BIN, else cargo build --features cluster)
# PUBLIC_API: script (env: MESH_BIN, INVITE_STEP_S (default MESH_STEP_S or 90), and every
#             mesh-up env passthrough: MESH_ROOT, MESH_WAIT_S, MESH_STEP_S, MESH_CATCHUP_S,
#             MESH_MAX_LOG_MB; nodes are always stopped on exit via mesh-down.sh)
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
STEP=${INVITE_STEP_S:-${MESH_STEP_S:-90}}
ROOT=""
log() { echo "mesh-invite: $*" >&2; }

# cleanup:start
#   purpose: stop the mesh if it is still running (idempotent; also the EXIT trap, so an
#            aborted run never leaves live nodes behind)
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
#   output:  "INVITE <$1> <...>" on stdout; exit 0 on PASS, 1 on FAIL
# verdict:end
verdict() {
	cleanup
	echo "INVITE $1 $2"
	[ "$1" = PASS ] && exit 0
	exit 1
}
for _t in curl jq; do
	command -v "$_t" >/dev/null 2>&1 || verdict FAIL "missing-tool-$_t"
done

# node binary: MESH_BIN wins; else a debug build with the cluster feature (incremental,
# cheap when already built; rebuilt automatically if the feature set changed)
if [ -z "${MESH_BIN:-}" ]; then
	MESH_BIN=${CARGO_TARGET_DIR:-$REPO/target}/debug/matrix-hs
	# bare-cargo-ok: harness builds into its own default target, incremental rebuild
	( cd "$REPO" && cargo build -q --features cluster ) >/dev/null 2>&1 || verdict FAIL "cargo-build-cluster"
fi
[ -x "$MESH_BIN" ] || verdict FAIL "MESH_BIN-not-executable"

# bring up the E0 harness with exactly two nodes; its own round trip must pass first
UP_ERR=$(mktemp "${TMPDIR:-/tmp}/meshinvite.err.XXXXXX")
UP_OUT=$(MESH_N=2 MESH_BIN="$MESH_BIN" sh "$HERE/mesh-up.sh" 2>"$UP_ERR"); UP_RC=$?
ROOT=$(sed -n 's/.*mesh-root=//p' "$UP_ERR" | tail -1); rm -f "$UP_ERR"
[ "$UP_RC" = 0 ] || verdict FAIL "mesh-up-did-not-pass"
case $UP_OUT in *"MESH PASS"*) ;; *) verdict FAIL "mesh-up-verdict-unreadable" ;; esac
[ -n "$ROOT" ] && [ -d "$ROOT" ] || verdict FAIL "mesh-root-unknown"
port_of() { sed -n "s/.*MATRIX_HS_LISTEN='127\.0\.0\.1:\([0-9]*\)'.*/\1/p" "$ROOT/$1/node.env" | head -1; }
H_A=$(port_of a); H_B=$(port_of b)
[ -n "$H_A" ] && [ -n "$H_B" ] || verdict FAIL "node-ports-unknown"
U_A=http://127.0.0.1:$H_A
U_B=http://127.0.0.1:$H_B

# call:start
#   purpose: one HTTP call; sets CODE and BODY (token via a 0600 header file, like mesh-up)
#   input:   $1 method, $2 base url, $3 path, $4 token or empty, $5 json body or empty
#   output:  CODE, BODY; return 0 on HTTP 200
# call:end
HDR=$ROOT/.invite-hdr
call() {
	c_m=$1; c_u=$2; c_p=$3; c_t=${4:-}; c_d=${5:-}
	set -- --noproxy '*' -s --max-time 45 -X "$c_m"
	if [ -n "$c_t" ]; then printf 'Authorization: Bearer %s\n' "$c_t" > "$HDR"; set -- "$@" -H "@$HDR"; fi
	if [ -n "$c_d" ]; then set -- "$@" -H 'Content-Type: application/json' -d "$c_d"; fi
	c_raw=$(curl "$@" -w '\n%{http_code}' "$c_u$c_p" 2>/dev/null); c_rc=$?
	if [ "$c_rc" -ne 0 ]; then CODE="curl:$c_rc"; BODY=""; return 1; fi
	CODE=${c_raw##*
}
	BODY=${c_raw%
*}
	[ "$CODE" = 200 ]
}

# register:start
#   purpose: register a user (UIA two-step: 401 challenge session, then m.login.dummy)
#   input:   $1 base url, $2 localpart; output: "token user_id" on stdout, empty on failure
# register:end
register() {
	_pw=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
	call POST "$1" /_matrix/client/v3/register "" "{\"username\":\"$2\",\"password\":\"$_pw\"}" || true
	_s=$(printf '%s' "$BODY" | jq -r '.session // empty' 2>/dev/null)
	[ -n "$_s" ] || { echo ""; return 1; }
	call POST "$1" /_matrix/client/v3/register "" \
		"{\"username\":\"$2\",\"password\":\"$_pw\",\"auth\":{\"type\":\"m.login.dummy\",\"session\":\"$_s\"}}" || true
	_tk=$(printf '%s' "$BODY" | jq -r '.access_token // empty' 2>/dev/null)
	_uid=$(printf '%s' "$BODY" | jq -r '.user_id // empty' 2>/dev/null)
	[ -n "$_tk" ] && [ -n "$_uid" ] && printf '%s %s\n' "$_tk" "$_uid" || echo ""
}

# until_ok:start
#   purpose: retry a predicate until it returns 0 or STEP seconds pass
#   input:   $2.. command and args (run every 3 s); $1 kept for the FAIL reason tag
# until_ok:end
until_ok() {
	_reason=$1; shift
	_i=0
	until "$@"; do
		_i=$((_i + 3))
		[ "$_i" -lt "$STEP" ] || verdict FAIL "$_reason"
		sleep 3
	done
	log "$_reason: ok after ${_i}s"
}

TAG=$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')
AA=$(register "$U_A" "alice_$TAG"); [ -n "$AA" ] || verdict FAIL "register-alice-on-A"
T_A=${AA% *}; UID_A=${AA#* }
BB=$(register "$U_B" "bob_$TAG"); [ -n "$BB" ] || verdict FAIL "register-bob-on-B"
T_B=${BB% *}; UID_B=${BB#* }
log "alice=$UID_A bob=$UID_B"

# private (invite-only) room on A, no invitee in the create body: the invite is a
# separate POST /invite, exactly what a client does for a remote user
call POST "$U_A" /_matrix/client/v3/createRoom "$T_A" \
	"{\"name\":\"remote-invite-$TAG\",\"preset\":\"private_chat\"}" || verdict FAIL "create-room:$CODE"
RID=$(printf '%s' "$BODY" | jq -r '.room_id // empty'); [ -n "$RID" ] || verdict FAIL "create-room-no-id"
log "room=$RID"

call POST "$U_A" "/_matrix/client/v3/rooms/$RID/invite" "$T_A" "{\"user_id\":\"$UID_B\"}" \
	|| verdict FAIL "invite-call:$CODE"

# 1) B's /sync must show the invite as rooms.invite with stripped state, while bob is
#    NOT joined (a room appearing under "join" instead is the old bug this guards)
inv_seen() {
	call GET "$U_B" "/_matrix/client/v3/sync?timeout=0" "$T_B" || return 1
	printf '%s' "$BODY" | jq -e --arg r "$RID" \
		'(.rooms.invite[$r].invite_state.events
		  | map(.type)
		  | (index("m.room.create") != null) and (index("m.room.join_rules") != null) and (index("m.room.member") != null))
		 and (.rooms.join | has($r) | not)' >/dev/null 2>&1
}
until_ok "invite-not-seen-in-B-sync" inv_seen

# 2) bob joins the invite-only room from B; A must see the membership flip to join
call POST "$U_B" "/_matrix/client/v3/join/$RID" "$T_B" '{}' || verdict FAIL "join-call:$CODE"
_enc=$(printf '%s' "$UID_B" | sed 's/@/%40/; s/:/%3A/g')
join_on_a() {
	call GET "$U_A" "/_matrix/client/v3/rooms/$RID/state/m.room.member/$_enc" "$T_A" || return 1
	printf '%s' "$BODY" | jq -e '.membership == "join"' >/dev/null 2>&1
}
until_ok "bob-join-not-visible-on-A" join_on_a

# 3) messages BOTH ways: B->A and A->B, each seen on the other node's /messages
send_msg() {
	call PUT "$1" "/_matrix/client/v3/rooms/$RID/send/m.room.message/inv-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')" "$2" \
		'{"msgtype":"m.text","body":"'"$3"'"}'
}
sees_msg() {
	call GET "$1" "/_matrix/client/v3/rooms/$RID/messages?dir=b&limit=100" "$2" &&
		printf '%s' "$BODY" | jq -e --arg b "$3" \
			'[.chunk[]? | select(.content.body == $b)] | length > 0' >/dev/null 2>&1
}
send_msg "$U_B" "$T_B" "b-to-a-$TAG" || verdict FAIL "send-b-to-a:$CODE"
until_ok "b-to-a-not-seen-on-A" sees_msg "$U_A" "$T_A" "b-to-a-$TAG"
send_msg "$U_A" "$T_A" "a-to-b-$TAG" || verdict FAIL "send-a-to-b:$CODE"
until_ok "a-to-b-not-seen-on-B" sees_msg "$U_B" "$T_B" "a-to-b-$TAG"

rm -f "$HDR"
verdict PASS "invite-in-sync=ok join-visible-on-A=ok msgs=a-to-b,b-to-a step=${STEP}s"
