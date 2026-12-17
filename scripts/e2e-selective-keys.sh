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
#          ISOLATION is measured on BOTH axes the task names (design section 10.3):
#            network — A published R1 traffic on the wire and C's per-room receive counter
#                      for R1 keys is zero, with a control room's counter on C non-zero so
#                      a silent observability path cannot fake the zero;
#            disk    — no R1 bytes in C's data dir (content and file names), room_is_known
#                      false (404 where a known-but-unjoined room answers 403), and a direct
#                      catch-up GET with only C alive returns nothing — paired with a control
#                      key C does answer, so an unreachable session cannot fake the zero.
#          Prints the acceptance lines "CONVERGE PASS ..." and "ISOLATION PASS ..."; the acceptance command
#          greps both over the tee'd log:
#          MESH_N=3 sh scripts/e2e-selective-keys.sh 2>&1 | tee outbox/e0-selective-keys.log;
#          grep -q '^ISOLATION PASS' outbox/e0-selective-keys.log && grep -q '^CONVERGE PASS' outbox/e0-selective-keys.log
# DEPENDENCIES: sh, curl, jq, sockstat, stat, nice, nohup, od, base64, sha256sum, awk, git, mkdir, cat, find, sed, grep, tr, cut, ps, kill, python3 (room-hash and key-segment derivations), cargo (probe build, bare-cargo-ok), sibling scripts mesh-up.sh, mesh-down.sh, growset-converge-check.sh; a cluster-feature node binary (MESH_BIN, else mesh-up's own scenario build)
# PUBLIC_API: script (env: MESH_BIN, MESH_N (default 3), MESH_ROOT, MESH_WAIT_S, MESH_STEP_S, MESH_CATCHUP_S, MESH_MAX_LOG_MB, MRGD_OBSERV (default 1 here: per-room receive lines in node logs), ...); acceptance: MESH_N=3 sh scripts/e2e-selective-keys.sh
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
. "$HERE/harness-guard.sh"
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
for _t in curl jq sockstat stat python3; do
	command -v "$_t" >/dev/null 2>&1 || verdict FAIL "missing-tool-$_t"
done

# node binary: a caller-set MESH_BIN is passed to mesh-up unchanged (mesh-up then locks the run
# to its sha); otherwise mesh-up builds the scenario binary itself into MESH_TARGET_DIR
# (mesh_bin:start/end in mesh-up). Handing mesh-up a binary from another target dir trips that
# lock (BIN MISMATCH) before any node starts. The node-B restart below needs the path either
# way, and the catch-up probe at the end builds next to it, so resolve mesh-up's documented
# default here (MESH_TARGET_DIR, else KO_TARGET_ROOT/mesh from paths.conf): mesh-up has built it by then.
_mt=${MESH_TARGET_DIR:-}
if [ -z "$_mt" ] && [ -f "$HOME/.config/mrgd/paths.conf" ]; then
	while IFS= read -r _pc || [ -n "$_pc" ]; do
		case $_pc in KO_TARGET_ROOT=*) _mt="${_pc#*=}/mesh"; break ;; esac
	done < "$HOME/.config/mrgd/paths.conf"
fi
MESH_UP_BIN=${MESH_BIN:-}
if [ -z "$MESH_UP_BIN" ]; then
	[ -n "$_mt" ] || verdict FAIL "MESH_TARGET_DIR-unset-no-KO_TARGET_ROOT"
	MESH_BIN=$_mt/debug/matrix-hs
fi
[ -x "$MESH_BIN" ] || verdict FAIL "MESH_BIN-not-executable"

UP_ERR=$(mktemp "${TMPDIR:-/tmp}/e2eselective.err.XXXXXX")
UP_OUT=$(MRGD_OBSERV=${MRGD_OBSERV:-1} MESH_N=$N MESH_BIN="$MESH_UP_BIN" sh "$HERE/mesh-up.sh" 2>"$UP_ERR"); UP_RC=$?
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
	_rtok=${3:-}
	while { [ -z "$_tk" ] || [ -z "$_uid" ]; } && [ "$_w" -le "$STEP" ]; do
		_k=$((_k + 1)); _un="$2$_k"
		call POST "$1" /_matrix/client/v3/register "" "{\"username\":\"$_un\",\"password\":\"$_pw\"}"
		_s=$(printf '%s' "$BODY" | jq -r '.session // empty' 2>/dev/null)
		_st=$(printf '%s' "$BODY" | jq -r '.flows[0].stages[0] // empty' 2>/dev/null)
		if [ -n "$_s" ]; then
			if [ "$_st" = "m.login.registration_token" ] && [ -n "$_rtok" ]; then
				call POST "$1" /_matrix/client/v3/register "" \
					"{\"username\":\"$_un\",\"password\":\"$_pw\",\"auth\":{\"type\":\"m.login.registration_token\",\"token\":\"$_rtok\",\"session\":\"$_s\"}}"
			else
				call POST "$1" /_matrix/client/v3/register "" \
					"{\"username\":\"$_un\",\"password\":\"$_pw\",\"auth\":{\"type\":\"m.login.dummy\",\"session\":\"$_s\"}}"
			fi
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
AA=$(register "$U_A" "sela$TAG" "$(cat "$ROOT/a/reg.token")"); [ -n "$AA" ] && [ "$AA" != " " ] || verdict FAIL "register-alice-on-A"
T_A=${AA% *}; UID_A=${AA#* }
[ -n "$T_A" ] && [ -n "$UID_A" ] || verdict FAIL "register-alice-on-A-empty"
BB=$(register "$U_B" "selb$TAG" "$(cat "$ROOT/b/reg.token")"); [ -n "$BB" ] && [ "$BB" != " " ] || verdict FAIL "register-bob-on-B"
T_B=${BB% *}; UID_B=${BB#* }
[ -n "$T_B" ] && [ -n "$UID_B" ] || verdict FAIL "register-bob-on-B-empty"
CC=$(register "$U_C" "selc$TAG" "$(cat "$ROOT/c/reg.token")"); [ -n "$CC" ] && [ "$CC" != " " ] || verdict FAIL "register-carol-on-C"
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
( cd "$ROOT/b" && . ./node.env && mrgd_harness_guard && exec nohup nice -n 15 "$MESH_BIN" >"$ROOT/b/log" 2>&1 </dev/null ) &
echo $! > "$ROOT/b/pid"
_i=0
until curl --noproxy '*' -sf -m 3 "http://127.0.0.1:$(port_of b)/_matrix/client/versions" >/dev/null 2>&1; do
	_i=$((_i + 1))
	[ "$_i" -le "${MESH_WAIT_S:-150}" ] || verdict FAIL "node-b-restart-timeout"
	sleep 1
done
until_ok "b-after-restart-seen" sees_msg "$U_B" "$T_B" "a-to-b-$TAG"
converge_check "r1-restart"

# iso_fail:start
#   purpose: append one violated isolation assertion to the verdict accumulator, so a FAIL
#            line names every axis that broke instead of only the earliest one
#   input:   $1 — failure token (reason=measured-value)
#   output:  none
#   sideEffects: mutates ISO_FAIL, which gates the ISOLATION PASS line
# iso_fail:end
ISO_FAIL=""
iso_fail() { ISO_FAIL="$ISO_FAIL $1"; }

# R1 identity: the room id's safe prefix ([A-Za-z0-9-_] run before the first ':') survives
# percent-encoding in both key layouts and in stored file names, so it picks R1 out of
# old-layout keys/files (<P>/<enc>/<leaf>, %XX lowercase in names) and of the new-layout
# keys (<P>/r/<hash>/<leaf>) once the hash below is derived.
R1_LOCAL=${RID#!}
R1_LOCAL=${R1_LOCAL%%:*}
[ -n "$R1_LOCAL" ] || verdict FAIL "isolation: r1-local-empty"

# ---- /sync axis (design section 10.3: no R1 entry in C's sync) ----
SYNC_BODY=$(curl --noproxy '*' -s --max-time 45 -H "Authorization: Bearer $T_C" "http://127.0.0.1:$H_C/_matrix/client/v3/sync?timeout=0")
SYNC_JOINED=$(printf '%s' "$SYNC_BODY" | jq -r --arg r "$RID" '(.rooms.join // {}) | has($r)')
SYNC_INVITED=$(printf '%s' "$SYNC_BODY" | jq -r --arg r "$RID" '(.rooms.invite // {}) | has($r)')
if [ "$SYNC_JOINED" != "false" ] || [ "$SYNC_INVITED" != "false" ]; then
	iso_fail "r1-in-c-sync(join=$SYNC_JOINED,invite=$SYNC_INVITED)"
fi

# ---- network axis: no R1 subscriber on C ----
# crdt.publish/crdt.recv are the observability pair around a per-room Zenoh subscriber:
# publish is emitted before the put, receive inside the subscriber's drain task, so
# "A published N, C received 0" is a statement about C's subscription set, not about
# the disk it writes. MRGD_OBSERV reaches the nodes through mesh-up's node.env; the
# control counters below are what keep a silent log from counting as isolation.
PUB_A_R1=$(grep 'OBSERV crdt.publish' "$ROOT/a/log" 2>/dev/null | grep -cE "$R1_LOCAL|/r/[a-z2-7]{26}/" || true)
RECV_C_R1=$(grep 'OBSERV crdt.recv' "$ROOT/c/log" 2>/dev/null | grep -cE "$R1_LOCAL|/r/[a-z2-7]{26}/" || true)
RECV_C_ALL=$(grep -c 'OBSERV crdt.recv' "$ROOT/c/log" 2>/dev/null || true)
# a log grep that found no file prints nothing at all; default it, or the integer tests
# below would compare an empty string instead of a measured zero
[ -n "$PUB_A_R1" ] || PUB_A_R1=0
[ -n "$RECV_C_R1" ] || RECV_C_R1=0
[ -n "$RECV_C_ALL" ] || RECV_C_ALL=0
log "isolation network: pub_a_r1=$PUB_A_R1 recv_c_r1=$RECV_C_R1 recv_c_all=$RECV_C_ALL"
[ "$PUB_A_R1" -gt 0 ] || iso_fail "r1-published-on-a=$PUB_A_R1"
[ "$RECV_C_R1" -eq 0 ] || iso_fail "r1-recv-on-c=$RECV_C_R1"
[ "$RECV_C_ALL" -gt 0 ] || iso_fail "observ-recv-c=$RECV_C_ALL"

# control room: the mesh-up round-trip room C joined, whose receive counter on C must be
# non-zero — otherwise the R1 zero above would be indistinguishable from an observability
# path that never logged anything.
CTRL_FILE=$(find "$ROOT/c/data/rooms" -name '%21room_0_*.jsonl' ! -name '*.pdumeta.jsonl' 2>/dev/null | head -1)
CTRL_ENC=""
R0_LOCAL=""
if [ -n "$CTRL_FILE" ]; then
	_b=$(basename "$CTRL_FILE" .jsonl)
	R0_LOCAL=$(printf '%s' "${_b#%21}" | sed 's/%3[aA].*$//')
	# stored names are percent-encoded the store's way (lowercase hex, '.' kept raw);
	# a Zenoh key segment is encode_segment's way (uppercase hex, '.' is not in the keep
	# set). Decode the name back to the room id and encode it the key way, or the query
	# below asks under a segment no queryable on the node matches.
	CTRL_ENC=$(python3 -c '
import re, sys
room = re.sub(r"%([0-9a-fA-F]{2})", lambda m: chr(int(m.group(1), 16)), sys.argv[1])
keep = lambda x: (48 <= x <= 57) or (65 <= x <= 90) or (97 <= x <= 122) or x in (45, 95)
sys.stdout.write("".join(chr(b) if keep(b) else "%%%02X" % b for b in room.encode()))
' "$_b")
fi
RECV_C_CTRL=0
[ -z "$R0_LOCAL" ] || RECV_C_CTRL=$(grep 'OBSERV crdt.recv' "$ROOT/c/log" 2>/dev/null | grep -cF "$R0_LOCAL" || true)
log "isolation control: room0_local=${R0_LOCAL:-none} recv_c_ctrl=$RECV_C_CTRL"
[ "$RECV_C_CTRL" -gt 0 ] || iso_fail "control-recv-on-c=$RECV_C_CTRL"

# ---- disk axis: zero R1 bytes in C's data dir ----
# Content first (a journal line carries the raw room id wherever it was written), then
# file names (a stored room file or secret sidecar is named after the encoded room id,
# whose safe prefix is R1_LOCAL). The old name-only check compared the raw id against a
# percent-encoded name and could never match.
if grep -rqF -- "$RID" "$ROOT/c/data" 2>/dev/null; then
	iso_fail "r1-content-in-c-data"
fi
if find "$ROOT/c/data/rooms" -name "*${R1_LOCAL}*" 2>/dev/null | grep -q .; then
	iso_fail "r1-file-in-c-rooms"
fi

# ---- room_is_known: false on C, true on A (design section 10.3) ----
# The pair is what makes the 404 mean "unknown room": require_joined_room answers 404
# for a room this node does not know and 403 for one it knows but the caller has not
# joined, so the same call on A must come back 403 or the 404 on C proves nothing.
# The caller must hold A's own token — access tokens are minted per node (each node has
# its own token secret), so C's token is not a credential on A and would answer 401.
# A freshly registered non-member on A is exactly the "known here, not joined" case.
AT_CTL=$(register "$U_A" "isoctl$TAG" "$(cat "$ROOT/a/reg.token")")
T_CTL=${AT_CTL% *}
[ -n "$T_CTL" ] || verdict FAIL "isolation: control-register-on-a"
call PUT "$U_C" "/_matrix/client/v3/rooms/$RID/send/m.room.message/iso-known-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')" "$T_C" \
	'{"msgtype":"m.text","body":"iso-known-probe"}'
CODE_C=$CODE
call PUT "$U_A" "/_matrix/client/v3/rooms/$RID/send/m.room.message/iso-known-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')" "$T_CTL" \
	'{"msgtype":"m.text","body":"iso-known-probe"}'
CODE_A=$CODE
log "isolation room_is_known: c=$CODE_C control_a=$CODE_A"
[ "$CODE_C" = 404 ] || iso_fail "room-is-known-on-c=$CODE_C"
[ "$CODE_A" = 403 ] || iso_fail "control-a-not-403=$CODE_A"

# ---- direct catch-up GET: with A and B stopped, every reply can only come from C ----
for _p in a b; do
	_pid=$(cat "$ROOT/$_p/pid" 2>/dev/null)
	[ -n "$_pid" ] || continue
	echo "STOP node-$_p pid=$_pid cmd=$(ps -p "$_pid" -o command= 2>/dev/null | cut -c1-90)"
	kill "$_pid" 2>/dev/null
done
_i=0
while kill -0 "$(cat "$ROOT/a/pid" 2>/dev/null)" 2>/dev/null || kill -0 "$(cat "$ROOT/b/pid" 2>/dev/null)" 2>/dev/null; do
	_i=$((_i + 1))
	[ "$_i" -lt 30 ] || break
	sleep 1
done
# C must outlive its two peers or the catch-up GET below would measure a dead target:
# an unreachable session and an empty store both answer nothing
if ! curl --noproxy '*' -sf -m 5 "http://127.0.0.1:$H_C/_matrix/client/versions" >/dev/null 2>&1; then
	echo "NODE-C-DIED after peer loss; tail of node-c log:"
	tail -n 20 "$ROOT/c/log"
	verdict FAIL "isolation: node-c-dead-after-peer-loss"
fi

PROBE_BIN=$_mt/debug/matrix-hs
# never trust a stale probe binary: it masked the source defect in the committed PASS;
# rm then always rebuild so the run measures the current source
rm -f "$PROBE_BIN"
mkdir -p "$_mt"
# bare-cargo-ok: probe builds into scratch MESH_TARGET_DIR beside the node binary
if ! (cd "$REPO" && CARGO_TARGET_DIR="$_mt" cargo build -q --features cluster --bin matrix-hs) \
	> "$_mt/probe-build.log" 2>&1; then
	cat "$_mt/probe-build.log" >&2
	verdict FAIL "probe-build-failed"
fi
[ -x "$PROBE_BIN" ] || verdict FAIL "probe-binary-missing"

# iso_env:start
#   purpose: read C's own Zenoh connect locator and the cluster key prefix out of its env
#            file (0600, written by mesh-up) — the probe must join the run's obfs link with
#            the run's PSK, and the keys below are relative to this prefix
#   input:   $ROOT/c/node.env
#   output:  Z_C (obfs locator incl. PSK), PFX (key prefix); FAILs when either is absent
# iso_env:end
Z_C=$(sed -n "s/^export MATRIX_HS_ZENOH_LISTEN='\(.*\)'$/\1/p" "$ROOT/c/node.env" | head -1)
PFX=$(sed -n "s/^export MATRIX_HS_ZENOH_PREFIX='\(.*\)'$/\1/p" "$ROOT/c/node.env" | head -1)
[ -n "$Z_C" ] && [ -n "$PFX" ] || verdict FAIL "isolation: c-zenoh-env-unknown"

# R1's new-layout keys need the hash the design defines (section 3):
# base32_lower_nopad(HMAC-SHA256(secret, room_id))[..26], recomputed here from A's
# 0600 secret sidecar — a member can derive the key, and a node without the secret (C)
# cannot, which is what the hash-secrecy case asserts.
R1_SECRET=$(find "$ROOT/a/data/rooms" -name "*${R1_LOCAL}*.secret" 2>/dev/null | head -1)
[ -n "$R1_SECRET" ] || verdict FAIL "isolation: r1-secret-sidecar-missing-on-a"
R1_HASH=$(python3 -c '
import base64, hashlib, hmac, sys
secret = open(sys.argv[1], "rb").read()
digest = hmac.new(secret, sys.argv[2].encode(), hashlib.sha256).digest()
sys.stdout.write(base64.b32encode(digest).decode().lower().rstrip("=")[:26])
' "$R1_SECRET" "$RID") || verdict FAIL "isolation: room-hash-failed"
[ "${#R1_HASH}" = 26 ] || verdict FAIL "isolation: room-hash-len-${#R1_HASH}"
R1_ENC=$(python3 -c '
import sys
b = sys.argv[1].encode()
keep = lambda x: (48 <= x <= 57) or (65 <= x <= 90) or (97 <= x <= 122) or x in (45, 95)
sys.stdout.write("".join(chr(x) if keep(x) else "%%%02X" % x for x in b))
' "$RID")
[ -n "$R1_ENC" ] || verdict FAIL "isolation: r1-key-segment-failed"

# iso_probe:start
#   purpose: one direct catch-up GET from the probe binary, connected to C alone
#   input:   $1 key expression
#   output:  reply count on stdout, -1 when the probe itself failed (its lines are echoed
#            to the run log, so a -1 shows the reason rather than passing as silence)
#   sideEffects: spawns and drops one short-lived egress-only Zenoh session
# iso_probe:end
iso_probe() {
	_o=$(PROBE_CONNECT="$Z_C" PROBE_TIMEOUT_MS="${MESH_PROBE_MS:-5000}" "$PROBE_BIN" probe catchup-probe "$1" 2>&1)
	_rc=$?
	log "probe rc=$_rc $_o"
	[ "$_rc" = 0 ] || { printf '%s\n' "-1"; return 0; }
	_n=$(printf '%s' "$_o" | sed -n 's/.*replies=\([0-9][0-9]*\).*/\1/p' | head -1)
	[ -n "$_n" ] || { printf '%s\n' "-1"; return 0; }
	printf '%s\n' "$_n"
}

# control first: C holds the mesh-up round-trip room, so its history must come back with
# replies. Without that, an unreachable session would read as "C answers nothing".
CTRL_REPLIES=-1
[ -z "$CTRL_ENC" ] || CTRL_REPLIES=$(iso_probe "$PFX/$CTRL_ENC/history")
log "isolation catchup control: key=$PFX/${CTRL_ENC:-none} replies=$CTRL_REPLIES"
[ "$CTRL_REPLIES" -ge 1 ] || iso_fail "catchup-control-replies=$CTRL_REPLIES"
# encoding-free second view of the same path: the wildcard needs no room segment, so a
# concrete-zero next to a wildcard-zero means the session, and a wildcard-one next to a
# concrete-zero means the key form
CTRL_WILD=$(iso_probe "$PFX/*/history")
log "isolation catchup control-wildcard: replies=$CTRL_WILD"

R1_CATCHUP=$(iso_probe "$PFX/r/$R1_HASH/catchup")
R1_HIST=$(iso_probe "$PFX/$R1_ENC/history")
R1_STATE=$(iso_probe "$PFX/$R1_ENC/state")
log "isolation catchup r1: r=$R1_CATCHUP h=$R1_HIST s=$R1_STATE"
if [ "$R1_CATCHUP" != 0 ] || [ "$R1_HIST" != 0 ] || [ "$R1_STATE" != 0 ]; then
	iso_fail "catchup-r1-replies=$R1_CATCHUP/$R1_HIST/$R1_STATE"
fi

if [ -n "$ISO_FAIL" ]; then
	echo "ISOLATION FAIL$ISO_FAIL"
	verdict FAIL "isolation:$ISO_FAIL"
fi

echo "$CONVERGE_OUT"
echo "ISOLATION PASS network=no-r1-subscriber(pub_a_r1=$PUB_A_R1,recv_c_r1=$RECV_C_R1,recv_c_ctrl=$RECV_C_CTRL) disk=no-r1-bytes room_is_known=false(404,control-403) catchup=0(control=$CTRL_REPLIES)"
exit 0
