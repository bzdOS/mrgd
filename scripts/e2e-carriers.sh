#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/e2e-carriers.sh
# PURPOSE: E0-loopback replaceable-carrier scenario (mesh-up.sh, MESH_CARRIER=scout, MESH_N=3):
#          three nodes share one UDP multicast group (the scout carrier) on loopback; node a
#          ALSO listens on the plain tcp/ stub carrier and node c dials it, so one run
#          exercises both carriers on the same node code. Message flow a -> {b, c} must
#          deliver to ALL members, and c must hold a live TCP connection to a's stub port
#          (the stub leg's proof — sockets, not vibes).
# DEPENDENCIES: sh, curl, jq, sockstat, od, mktemp, sed; sibling scripts mesh-up.sh,
#               mesh-down.sh; a cluster-feature node binary (MESH_BIN, else built into
#               target-e2e — scenario binaries never pollute the shared target)
# PUBLIC_API: script (env: MESH_BIN, MESH_N (default 3), MESH_ROOT, MESH_WAIT_S, MESH_STEP_S
#             (default 90), MESH_MAX_LOG_MB);
#             acceptance: MESH_N=3 sh scripts/e2e-carriers.sh 2>&1 | grep -q 'CARRIER PASS'
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
N=${MESH_N:-3}
STEP=${MESH_STEP_S:-90}
ROOT=""
log() { echo "e2e-carriers: $*" >&2; }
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
for _t in curl jq sockstat; do
	command -v "$_t" >/dev/null 2>&1 || verdict FAIL "missing-tool-$_t"
done

# build:start
#   purpose: ensure a cluster-feature node binary; scenario builds go to target-e2e so the
#            shared target's cargo-test artifacts are never overwritten (own law).
#   input:  MESH_BIN or the repo checkout
#   output: MESH_BIN set to an executable path
#   sideEffects: compiles the workspace on first run
# build:end
# scenario target dir: mesh-up's sha lock file lives next to the scenario build,
# so an explicitly passed MESH_BIN is gated against THIS dir's record, not the
# shared default dir's last scenario build
MESH_TARGET_DIR="${MESH_TARGET_DIR:-$REPO/target-e2e}"; export MESH_TARGET_DIR
if [ -z "${MESH_BIN:-}" ]; then
	log "building cluster binary into target-e2e (cold start takes minutes)"
	( cd "$REPO" && CARGO_TARGET_DIR="$REPO/target-e2e" cargo build -q --features cluster ) \
		|| verdict FAIL "cargo-build-cluster"
	MESH_BIN="$REPO/target-e2e/debug/matrix-hs"
fi
[ -x "$MESH_BIN" ] || verdict FAIL "MESH_BIN-not-executable"

# mesh_up:start
#   purpose: bring up 3 loopback nodes on the carrier table (wifi-scout + tcp stub
#            on a, dialled by c); mesh-up's own round trip must pass first.
#   input:  MESH_BIN, MESH_CARRIER=scout-carrier
#   output: ROOT set to the mesh root; verdict FAIL on any harness failure
#   sideEffects: spawns 3 node processes
# mesh_up:end
UP_ERR=$(mktemp "${TMPDIR:-/tmp}/e2ecarriers.err.XXXXXX")
UP_OUT=$(MESH_CARRIER=scout-carrier MESH_N=$N MESH_BIN="$MESH_BIN" sh "$HERE/mesh-up.sh" 2>"$UP_ERR")
UP_RC=$?
ROOT=$(sed -n 's/.*mesh-root=//p' "$UP_ERR" | tail -1); rm -f "$UP_ERR"
[ "$UP_RC" = 0 ] || verdict FAIL "mesh-up-did-not-pass"
case $UP_OUT in *"MESH PASS"*) ;; *) verdict FAIL "mesh-up-verdict-unreadable" ;; esac
[ -n "$ROOT" ] && [ -d "$ROOT" ] || verdict FAIL "mesh-root-unknown"
log "mesh-root=$ROOT"

port_of() { sed -n "s/.*MATRIX_HS_LISTEN='127\.0\.0\.1:\([0-9]*\)'.*/\1/p" "$ROOT/$1/node.env" | head -1; }
H_A=$(port_of a); H_B=$(port_of b); H_C=$(port_of c)
[ -n "$H_A" ] && [ -n "$H_B" ] && [ -n "$H_C" ] || verdict FAIL "node-ports-unknown"
U_A="http://127.0.0.1:$H_A"; U_B="http://127.0.0.1:$H_B"; U_C="http://127.0.0.1:$H_C"

# stub_link:start
#   purpose: prove the replaceability leg on the wire: the carrier table names the
#            stub listener (node-a's stub entry) and c holds a live TCP connection
#            to it (sockstat), so the run really used both carriers, not scout alone.
#   input:  the shared carriers.json table and c's pid
#   output: verdict FAIL when the stub table entry or the c->a link is missing
#   sideEffects: none (read-only checks)
# stub_link:end
STUB=$(jq -r '[.[] | select(.kind=="stub" and .node_id=="node-a") | .addr][0] // empty' "$ROOT/carriers.json" 2>/dev/null | sed -n 's/^127\.0\.0\.1:\([0-9]*\)$/\1/p')
[ -n "$STUB" ] || verdict FAIL "stub-table-entry-missing"
_pid_c=$(cat "$ROOT/c/pid"); _i=0
until sockstat -4c | awk -v p="$_pid_c" '$3==p' | grep -q ":$STUB"; do
	_i=$((_i + 3))
	[ "$_i" -lt "$STEP" ] || verdict FAIL "c-no-stub-link"
	sleep 3
done
log "c holds the stub tcp link to a:$STUB"

# call:start
#   purpose: one HTTP call; sets CODE and BODY (token via a 0600 header file, like mesh-up)
#   input:   $1 method, $2 base url, $3 path, $4 token or empty, $5 json body or empty
#   output:  CODE, BODY; return 0 on HTTP 200
# call:end
HDR=$ROOT/.carriers-hdr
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
#   input:   $1 kept for the FAIL reason tag; $2.. the predicate command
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

# users:start
#   purpose: one user per node: alice@a (dual carrier), carol@b (scout only), bob@c (scout + stub dial)
#   input:  base urls
#   output: T_/UID_ variables for a, b, c
#   sideEffects: three accounts created
# users:end
TAG=$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')
AA=$(register "$U_A" "alice_$TAG"); [ -n "$AA" ] || verdict FAIL "register-alice-on-a"
T_A=${AA% *}; UID_A=${AA#* }
CC=$(register "$U_B" "carol_$TAG"); [ -n "$CC" ] || verdict FAIL "register-carol-on-b"
T_B=${CC% *}; UID_B=${CC#* }
BB=$(register "$U_C" "bob_$TAG"); [ -n "$BB" ] || verdict FAIL "register-bob-on-c"
T_C=${BB% *}; UID_C=${BB#* }
log "alice=$UID_A carol=$UID_B bob=$UID_C"

call POST "$U_A" /_matrix/client/v3/createRoom "$T_A" \
	"{\"name\":\"carrier-mesh-$TAG\",\"preset\":\"public_chat\"}" || verdict FAIL "create-room:$CODE"
RID=$(printf '%s' "$BODY" | jq -r '.room_id // empty'); [ -n "$RID" ] || verdict FAIL "create-room-no-id"
log "room=$RID"

for _u in "$UID_B" "$UID_C"; do
	call POST "$U_A" "/_matrix/client/v3/rooms/$RID/invite" "$T_A" "{\"user_id\":\"$_u\"}" \
		|| verdict FAIL "invite-$_u:$CODE"
done

member_join() {  # $1 base url, $2 token, $3 encoded uid
	call GET "$1" "/_matrix/client/v3/rooms/$RID/state/m.room.member/$3" "$2" || return 1
	printf '%s' "$BODY" | jq -e '.membership == "join"' >/dev/null 2>&1
}
# join:start
#   purpose: An invite leaves membership at "invite"; only the room creator auto-joins, so
#            a state read can never return "join" unless the invited user joins. mesh-up
#            issues the same POST .../join/<room id> before it trusts a membership — this
#            is that step, then the state read proves it landed on the peer's own node.
#   input:   $1 base url, $2 token, $3 encoded uid (RID is in scope)
#   output:  0 when the join POST is 200 and the peer's node reports membership=join
#   sideEffects: one m.room.membership(join) per invited user
# join:end
joined() {
	call POST "$1" "/_matrix/client/v3/join/$RID" "$2" '{}' || return 1
	member_join "$1" "$2" "$3"
}
_enc_b=$(jq -rn --arg u "$UID_B" '$u|@uri') && until_ok "carol-join" joined "$U_B" "$T_B" "$_enc_b"
_enc_c=$(jq -rn --arg u "$UID_C" '$u|@uri') && until_ok "bob-join" joined "$U_C" "$T_C" "$_enc_c"

call PUT "$U_A" "/_matrix/client/v3/rooms/$RID/send/m.room.message/carrier-$TAG" "$T_A" \
	"{\"msgtype\":\"m.text\",\"body\":\"carrier-mesh-$TAG\"}" || verdict FAIL "send:$CODE"

sees_msg() {  # $1 base url, $2 token, $3 body
	call GET "$1" "/_matrix/client/v3/rooms/$RID/messages?dir=b&limit=100" "$2" || return 1
	printf '%s' "$BODY" | jq -e --arg b "$3" \
		'[.chunk[]? | select(.content.body == $b)] | length > 0' >/dev/null 2>&1
}
until_ok "carol-b-sees-msg" sees_msg "$U_B" "$T_B" "carrier-mesh-$TAG"
until_ok "bob-c-sees-msg" sees_msg "$U_C" "$T_C" "carrier-mesh-$TAG"

verdict PASS "3-node scout mesh + tcp stub leg, message delivered to b (scout) and c (scout+stub)"
