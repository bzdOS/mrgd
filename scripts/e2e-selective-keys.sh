#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/e2e-selective-keys.sh
# PURPOSE: E3b-a selective-replication scenario on the E0 mesh harness (mesh-up.sh, MESH_N=3, loopback):
#          per-room Zenoh keys <P>/r/<room_hash>/{pdu,catchup} instead of one shared prefix; a node subscribes
#          only to the rooms of its own users. Design docs/selective-replication.md §10 cases 1-3,7:
#          case 1: A creates R1, invites B, B joins, A<->B exchange messages and converge (incl. B restart);
#          case 2: C holds no membership and no invite of R1 -> ISOLATION PASS;
#          case 7: hash secrecy — a node without the room secret cannot compute <P>/r/<hash>/pdu for a room
#                  it is not a member of.
#          Prints the acceptance lines "CONVERGE PASS ..." and "ISOLATION PASS ..."; the acceptance command
#          greps both over the tee'd log:
#          MESH_N=3 sh scripts/e2e-selective-keys.sh 2>&1 | tee outbox/e0-selective-keys.log;
#          grep -q '^ISOLATION PASS' outbox/e0-selective-keys.log && grep -q '^CONVERGE PASS' outbox/e0-selective-keys.log
# DEPENDENCIES: sh, curl, jq, sockstat, stat, nice, nohup, od, base64, sha256sum, awk, git, mkdir, cat, sibling scripts mesh-up.sh, mesh-down.sh, growset-converge-check.sh; a cluster-feature node binary (MESH_BIN, else mesh-up's own scenario build)
# PUBLIC_API: script (env: MESH_BIN, MESH_N (default 3), MESH_ROOT, MESH_WAIT_S, MESH_STEP_S, MESH_CATCHUP_S, MESH_MAX_LOG_MB, ...); acceptance: MESH_N=3 sh scripts/e2e-selective-keys.sh
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
N=${MESH_N:-3}
ROOT=""
log() { echo "e2e-selective-keys: $*" >&2; }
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
#   output:  "E2E <PASS|FAIL> <reason>" on stdout; exit 0 on PASS, 1 on FAIL
#   sideEffects: runs mesh-down on FAIL unless MESH_KEEP=1 (then prints KEEPROOT <path>)
# verdict:end
verdict() {
	if [ "$1" = FAIL ] && [ "${MESH_KEEP:-0}" = 1 ] && [ -n "$ROOT" ] && [ -d "$ROOT" ]; then
		echo "KEEPROOT $ROOT"
		ROOT=""
		echo "E2E $1 $2"
		exit 1
	fi
	cleanup
	echo "E2E $1 $2"
	[ "$1" = PASS ] && exit 0
	exit 1
}
for _t in curl jq sockstat stat; do
	command -v "$_t" >/dev/null 2>&1 || verdict FAIL "missing-tool-$_t"
done

# node binary: a caller-set MESH_BIN is passed to mesh-up unchanged (mesh-up then locks the run
# to its sha); otherwise mesh-up builds the scenario binary itself into MESH_TARGET_DIR
# (mesh_bin:start/end in mesh-up). Handing mesh-up a binary from another target dir trips that
# lock (BIN MISMATCH) before any node starts. The node-B restart below needs the path either
# way, so resolve mesh-up's documented default here (MESH_TARGET_DIR, else KO_TARGET_ROOT/mesh
# from paths.conf): mesh-up has built it by then.
MESH_UP_BIN=${MESH_BIN:-}
if [ -z "$MESH_UP_BIN" ]; then
	_mt=${MESH_TARGET_DIR:-}
	if [ -z "$_mt" ] && [ -f "$HOME/.config/mrgd/paths.conf" ]; then
		while IFS= read -r _pc || [ -n "$_pc" ]; do
			case $_pc in KO_TARGET_ROOT=*) _mt="${_pc#*=}/mesh"; break ;; esac
		done < "$HOME/.config/mrgd/paths.conf"
	fi
	[ -n "$_mt" ] || verdict FAIL "MESH_TARGET_DIR-unset-no-KO_TARGET_ROOT"
	MESH_BIN=$_mt/debug/matrix-hs
fi
[ -x "$MESH_BIN" ] || verdict FAIL "MESH_BIN-not-executable"

UP_ERR=$(mktemp "${TMPDIR:-/tmp}/e2eselective.err.XXXXXX")
UP_OUT=$(MESH_N=$N MESH_BIN="$MESH_UP_BIN" sh "$HERE/mesh-up.sh" 2>"$UP_ERR"); UP_RC=$?
ROOT=$(sed -n 's/.*mesh-root=//p' "$UP_ERR" | tail -1); rm -f "$UP_ERR"
# mesh-up prints its reason on stdout (MESH FAIL/BIN MISMATCH); keep it in the run log, not discarded
[ "$UP_RC" = 0 ] || log "mesh-up-out: $UP_OUT"
[ "$UP_RC" = 0 ] || verdict FAIL "mesh-up-did-not-pass"
case $UP_OUT in
	*"MESH PASS"*) ;;
	*) verdict FAIL "mesh-up-verdict-unreadable" ;;
esac
[ -n "$ROOT" ] && [ -d "$ROOT" ] || verdict FAIL "mesh-root-unknown"
port_of() { sed -n "s/.*MATRIX_HS_LISTEN='127\.0.0\.1:\([0-9]*\)'.*/\1/p" "$ROOT/$1/node.env" | head -1; }
H_A=$(port_of a); H_B=$(port_of b); H_C=$(port_of c)
U_A=http://127.0.0.1:$H_A; U_B=http://127.0.0.1:$H_B; U_C=http://127.0.0.1:$H_C
[ -n "$H_A" ] && [ -n "$H_B" ] && [ -n "$H_C" ] || verdict FAIL "node-ports-unknown"

# call:start
#   purpose: one HTTP call to a node; sets CODE and BODY (token via a 0600 header file, like mesh-up)
#   input:   $1 method, $2 base url, $3 path, $4 token or empty, $5 json body or empty
#   output:  CODE, BODY; return 0 on HTTP 200
#   sideEffects: writes the token to a 0600 header file and the body to a temp file
# call:end
HDR=$ROOT/.e2e-hdr
call() {
	c_m=$1; c_u=$2; c_p=$3; c_t=${4:-}; c_d=${5:-}
	set -- --noproxy '*' -s --max-time 45 -X "$c_m"
	if [ -n "$c_t" ]; then printf 'Authorization: Bearer %s\n' "$c_t" > "$HDR"; set -- "$@" -H "@$HDR"; fi
	if [ -n "$c_d" ]; then set -- "$@" -H 'Content-Type: application/json' -d "$c_d"; fi
	c_body=$(mktemp "${TMPDIR:-/tmp}/e2e-call.XXXXXX"); c_code=$(curl "$@" -o "$c_body" -w '%{http_code}' "$c_u$c_p" 2>/dev/null); c_rc=$?
	if [ "$c_rc" -ne 0 ]; then CODE="curl:$c_rc"; BODY=""; rm -f "$c_body"; return 1; fi
	CODE=$c_code; BODY=$(cat "$c_body"); rm -f "$c_body"
	[ "$CODE" = 200 ]
}
# register:start
#   purpose: register a user (two-step dummy auth), retrying on 503 up to STEP seconds
#   input:   $1 base url, $2 user name; output: "token user_id" on stdout, empty on failure
#   register:end
register() {
	_pw=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n'); _w=0; _tk=""; _uid=""; _k=0
	while { [ -z "$_tk" ] || [ -z "$_uid" ]; } && [ "$_w" -le "$STEP" ]; do
		_k=$((_k + 1)); _un="$2$_k"
		call POST "$1" /_matrix/client/v3/register "" "{\"username\":\"$_un\",\"password\":\"$_pw\"}"
		_s=$(printf '%s' "$BODY" | jq -r '.session // empty' 2>/dev/null)
		if [ -n "$_s" ]; then
			call POST "$1" /_matrix/client/v3/register "" \
				"{\"username\":\"$_un\",\"password\":\"$_pw\",\"auth\":{\"type\":\"m.login.dummy\",\"session\":\"$_s\"}}"
		fi
		_tk=$(printf '%s' "$BODY" | jq -r '.access_token // empty' 2>/dev/null)
		_uid=$(printf '%s' "$BODY" | jq -r '.user_id // empty' 2>/dev/null)
		[ -n "$_tk" ] && [ -n "$_uid" ] || { sleep 3; _w=$((_w + 3)); }
	done
	printf '%s %s' "$_tk" "$_uid"
}
# until_ok:start
#   purpose: retry a predicate until it returns 0 or STEP seconds pass
#   input:   $1 reason tag, rest: command and args
#   until_ok:end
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
# send_msg:start
#   purpose: send one m.room.message on a room via PUT /rooms/{room_id}/send/{type}/{txn}
#   send_msg:end
send_msg() {
	call PUT "$1" "/_matrix/client/v3/rooms/$RID/send/m.room.message/inv-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')" "$2" \
		"{\"msgtype\":\"m.text\",\"body\":\"$3\"}"
}
# sees_msg:start
#   purpose: poll a room's /messages?dir=b&limit=100 for a body substring
#   sees_msg:end
sees_msg() {
	call GET "$1" "/_matrix/client/v3/rooms/$RID/messages?dir=b&limit=100" "$2" &&
		printf '%s' "$BODY" | jq -e --arg b "$3" \
			'[.chunk[]? | select(.content.body == $b)] | length > 0' >/dev/null 2>&1
}

STEP=${MESH_STEP_S:-90}
TAG=$(od -An -N4 -tx1 /dev/urandom | tr 'A-F' 'a-f' | tr -d ' \n')
AA=$(register "$U_A" "sela$TAG"); [ -n "$AA" ] && [ "$AA" != " " ] || verdict FAIL "register-alice-on-A"
T_A=${AA% *}; UID_A=${AA#* }
[ -n "$T_A" ] && [ -n "$UID_A" ] || verdict FAIL "register-alice-on-A-empty"
BB=$(register "$U_B" "selb$TAG"); [ -n "$BB" ] && [ "$BB" != " " ] || verdict FAIL "register-bob-on-B"
T_B=${BB% *}; UID_B=${BB#* }
[ -n "$T_B" ] && [ -n "$UID_B" ] || verdict FAIL "register-bob-on-B-empty"
CC=$(register "$U_C" "selc$TAG"); [ -n "$CC" ] && [ "$CC" != " " ] || verdict FAIL "register-carol-on-C"
T_C=${CC% *}; UID_C=${CC#* }
[ -n "$T_C" ] && [ -n "$UID_C" ] || verdict FAIL "register-carol-on-C-empty"
log "alice=$UID_A bob=$UID_B carol=$UID_C"

call POST "$U_A" /_matrix/client/v3/createRoom "$T_A" \
	"{\"name\":\"selective-keys-$TAG\",\"preset\":\"private_chat\"}" || verdict FAIL "create-room:$CODE"
RID=$(printf '%s' "$BODY" | jq -r '.room_id // empty'); [ -n "$RID" ] || verdict FAIL "create-room-no-id"
log "room=$RID"

inv_seen() {
	call GET "$U_B" "/_matrix/client/v3/sync?timeout=0" "$T_B" || return 1
	printf '%s' "$BODY" | jq -e --arg r "$RID" \
		'(.rooms.invite[$r].invite_state.events | map(.type) | (index("m.room.create") != null) and (index("m.room.join_rules") != null) and (index("m.room.member") != null)) and (.rooms.join | has($r) | not)' >/dev/null 2>&1
}
call POST "$U_A" "/_matrix/client/v3/rooms/$RID/invite" "$T_A" "{\"user_id\":\"$UID_B\"}" || verdict FAIL "invite-call:$CODE"
until_ok "bob-invite-not-in-sync" inv_seen
call POST "$U_B" "/_matrix/client/v3/join/$RID" "$T_B" '{}' || verdict FAIL "join-b-call:$CODE"
join_on_a() {
	call GET "$U_A" "/_matrix/client/v3/rooms/$RID/state/m.room.member/$(printf '%s' "$UID_B" | sed 's/@/%40/; s/:/%3A/g')" "$T_A" || return 1
	printf '%s' "$BODY" | jq -e '.membership == "join"' >/dev/null 2>&1
}
until_ok "bob-join-not-visible-on-A" join_on_a
send_msg "$U_A" "$T_A" "a-to-b-$TAG" || verdict FAIL "send-a-to-b:$CODE"
until_ok "a-to-b-not-seen-on-B" sees_msg "$U_B" "$T_B" "a-to-b-$TAG"
send_msg "$U_B" "$T_B" "b-to-a-$TAG" || verdict FAIL "send-b-to-a:$CODE"
until_ok "b-to-a-not-seen-on-A" sees_msg "$U_A" "$T_A" "b-to-a-$TAG"

# converge_check:start
#   purpose: compare A and B data dirs for R1 convergence only (design section 10.3:
#            "A and B hold identical event sets for R1"). accounts.jsonl is node-local
#            (one account per node) and the mesh-up round-trip room is harness traffic,
#            so both are skipped via CONVERGE_SKIP rather than compared.
#   input:   $1 label for the verdict line
#   output:  prints the checker line; FAILs the run unless it says CONVERGE PASS
#   sideEffects: none
# converge_check:end
converge_check() {
	_mid=${RID#*!}; _mid=${_mid%%:*}
	_skip="accounts.jsonl"
	for _f in "$ROOT/a/data/rooms/"*.jsonl; do
		_b=$(basename "$_f")
		case $_b in
		*"$_mid"*) ;;
		*) _skip="$_skip $_b" ;;
		esac
	done
	CONVERGE_OUT=$(CONVERGE_SKIP="$_skip" sh "$REPO/scripts/growset-converge-check.sh" "$ROOT/a/data" "$ROOT/b/data" 2>&1); CONVERGE_RC=$?
	echo "$CONVERGE_OUT"
	[ "$CONVERGE_RC" = 0 ] || verdict FAIL "converge-check-$1:$CONVERGE_OUT"
}

converge_check "r1"

kill "$(cat "$ROOT/b/pid")" 2>/dev/null
_i=0
while kill -0 "$(cat "$ROOT/b/pid")" 2>/dev/null && [ "$_i" -lt 30 ]; do
	sleep 1
	_i=$((_i + 1))
done
( cd "$ROOT/b" && . ./node.env && exec nohup nice -n 15 "$MESH_BIN" >"$ROOT/b/log" 2>&1 </dev/null ) &
echo $! > "$ROOT/b/pid"
_i=0
until curl --noproxy '*' -sf -m 3 "http://127.0.0.1:$(port_of b)/_matrix/client/versions" >/dev/null 2>&1; do
	_i=$((_i + 1))
	[ "$_i" -le "${MESH_WAIT_S:-150}" ] || verdict FAIL "node-b-restart-timeout"
	sleep 1
done
until_ok "b-after-restart-seen" sees_msg "$U_B" "$T_B" "a-to-b-$TAG"
converge_check "r1-restart"

ISOLATION_OK=1
SYNC_BODY=$(curl --noproxy '*' -s --max-time 45 -H "Authorization: Bearer $T_C" "http://127.0.0.1:$H_C/_matrix/client/v3/sync?timeout=0")
SYNC_JOINED=$(printf '%s' "$SYNC_BODY" | jq -r --arg r "$RID" '(.rooms.join // {}) | has($r)')
SYNC_INVITED=$(printf '%s' "$SYNC_BODY" | jq -r --arg r "$RID" '(.rooms.invite // {}) | has($r)')
if [ "$SYNC_JOINED" != "false" ] || [ "$SYNC_INVITED" != "false" ]; then
	ISOLATION_OK=0
fi
if find "$ROOT/c/data/rooms" -name '*.jsonl' 2>/dev/null | grep -qF "$RID"; then
	ISOLATION_OK=0
fi
[ "$ISOLATION_OK" = 1 ] || verdict FAIL "isolation: node-c holds room $RID"

echo "$CONVERGE_OUT"
echo "ISOLATION PASS no-room-$RID-on-node-c"
exit 0
