#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/e2e-selective-catchup.sh
# PURPOSE: Selective-replication scenario section 10 case 4 on the E0 mesh harness (mesh-up.sh,
#          MESH_N=3, loopback), plus the lifecycle the design names next to it (section 5):
#          case 4a: A creates R2 and invites C — C must learn the room from the per-node invite
#                   key <prefix>/n/<node_id_hash>/invite (section 6), join, and converge with A;
#          case 4b: B holds no membership and no invite of R2 → ISOLATION on both axes the task
#                   names: subscription (per-room receive counters) and disk (no R2 bytes or
#                   file names in B's data dir), plus room_is_known false and a direct catch-up
#                   GET that answers nothing from B alone;
#          rejoin:  B leaves R1, traffic during the absence does not reach B, A re-invites B and
#                   B rejoins — the second join is served by catch-up from the relays (section 5);
#          restart: C is restarted mid-run and converges again from its journal replay (section 5).
#          node_id_hash secrecy: the invite key C logged is checked against the derivation the
#          design specifies (HKDF-SHA256, salt = node id, IKM = MATRIX_HS_KEYS_PSK, 128 bits):
#          the keyed derivation must reproduce it exactly, and no unkeyed derivation of any
#          candidate node name may — the key carries no open node id.
#          Prints the acceptance lines "CONVERGE PASS ..." and "ISOLATION PASS ..."; the
#          acceptance command greps both over the tee'd log:
#          MESH_N=3 sh scripts/e2e-selective-catchup.sh 2>&1 | tee outbox/e0-selective-catchup.log;
#          grep -q '^ISOLATION PASS' outbox/e0-selective-catchup.log &&
#          grep -q '^CONVERGE PASS' outbox/e0-selective-catchup.log
# DEPENDENCIES: sh, curl, jq, sockstat, stat, nice, nohup, od, base64, sha256sum, awk, git, mkdir, cat, find, sed, grep, tr, cut, ps, kill, python3 (room-hash, node-id-hash and key-segment derivations), cargo (probe build, bare-cargo-ok), sibling scripts mesh-up.sh, mesh-down.sh, growset-converge-check.sh; a cluster-feature node binary (MESH_BIN, else mesh-up's own scenario build)
# PUBLIC_API: script (env: MESH_BIN, MESH_N (default 3), MESH_ROOT, MESH_WAIT_S, MESH_STEP_S, MESH_CATCHUP_S, MESH_MAX_LOG_MB, MESH_LEAVE_WAIT_S, MRGD_OBSERV (default here: per-room receive lines in node logs)); acceptance: MESH_N=3 sh scripts/e2e-selective-catchup.sh
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
. "$HERE/harness-guard.sh"
N=${MESH_N:-3}
ROOT=""
log() { echo "e2e-selective-catchup: $*" >&2; }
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
# (mesh_bin:start/end in mesh-up). The node restarts below need the path either way, and the
# catch-up probe builds next to it, so resolve mesh-up's documented default here.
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

UP_ERR=$(mktemp "${TMPDIR:-/tmp}/e2ecatchup.err.XXXXXX")
UP_OUT=$(MRGD_OBSERV=${MRGD_OBSERV:-1} MESH_N=$N MESH_BIN="$MESH_UP_BIN" sh "$HERE/mesh-up.sh" 2>"$UP_ERR"); UP_RC=$?
ROOT=$(sed -n 's/.*mesh-root=//p' "$UP_ERR" | tail -1); rm -f "$UP_ERR"
[ "$UP_RC" = 0 ] || log "mesh-up-out: $UP_OUT"
[ "$UP_RC" = 0 ] || verdict FAIL "mesh-up-did-not-pass"
case $UP_OUT in
	*"MESH PASS"*) ;;
	*) verdict FAIL "mesh-up-verdict-unreadable" ;;
esac
[ -n "$ROOT" ] && [ -d "$ROOT" ] || verdict FAIL "mesh-root-unknown"
port_of() { sed -n "s/.*MATRIX_HS_LISTEN='127\.0\.0\.1:\([0-9]*\)'.*/\1/p" "$ROOT/$1/node.env" | head -1; }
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
#   input:   $1 base url, $2 token, $3 room id, $4 body text
#   send_msg:end
send_msg() {
	call PUT "$1" "/_matrix/client/v3/rooms/$3/send/m.room.message/inv-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')" "$2" \
		"{\"msgtype\":\"m.text\",\"body\":\"$4\"}"
}
# sees_msg:start
#   purpose: poll a room's /messages?dir=b&limit=100 for a body substring
#   input:   $1 base url, $2 token, $3 room id, $4 body text
#   sees_msg:end
sees_msg() {
	call GET "$1" "/_matrix/client/v3/rooms/$3/messages?dir=b&limit=100" "$2" &&
		printf '%s' "$BODY" | jq -e --arg b "$4" \
			'[.chunk[]? | select(.content.body == $b)] | length > 0' >/dev/null 2>&1
}

STEP=${MESH_STEP_S:-90}
TAG=$(od -An -N4 -tx1 /dev/urandom | tr 'A-F' 'a-f' | tr -d ' \n')
# Fresh one-time registration tokens for this scenario: mesh-up consumed its own
# token on each node's reg.token file (file truncated on successful registration),
# so write new ones before the scenario's registrations.
for _l in a b c; do
    _t=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
    printf '%s\n' "$_t" > "$ROOT/$_l/reg.token"
done
AA=$(register "$U_A" "ckpa$TAG" "$(cat "$ROOT/a/reg.token")"); [ -n "$AA" ] && [ "$AA" != " " ] || verdict FAIL "register-alice-on-A"
T_A=${AA% *}; UID_A=${AA#* }
[ -n "$T_A" ] && [ -n "$UID_A" ] || verdict FAIL "register-alice-on-A-empty"
BB=$(register "$U_B" "ckpb$TAG" "$(cat "$ROOT/b/reg.token")"); [ -n "$BB" ] && [ "$BB" != " " ] || verdict FAIL "register-bob-on-B"
T_B=${BB% *}; UID_B=${BB#* }
[ -n "$T_B" ] && [ -n "$UID_B" ] || verdict FAIL "register-bob-on-B-empty"
CC=$(register "$U_C" "ckpc$TAG" "$(cat "$ROOT/c/reg.token")"); [ -n "$CC" ] && [ "$CC" != " " ] || verdict FAIL "register-carol-on-C"
T_C=${CC% *}; UID_C=${CC#* }
[ -n "$T_C" ] && [ -n "$UID_C" ] || verdict FAIL "register-carol-on-C-empty"
log "alice=$UID_A bob=$UID_B carol=$UID_C"

# REGGATE: server default is Closed (apply_server_registration_default). Probing
# /register without a token must be rejected before any UIA: 403 M_FORBIDDEN for
# Closed gate, 401 UIA challenge (m.login.registration_token stage) for TokenFile.
call POST "$U_A" /_matrix/client/v3/register "" '{"username":"reggate_probe","password":"pw"}'
case "$CODE" in
    403)
        printf '%s' "$BODY" | jq -e '.errcode == "M_FORBIDDEN"' >/dev/null 2>&1 \
            || verdict FAIL "reggate-403-not-m_forbidden:$BODY"
        echo "REGGATE 403 registration_closed_m_forbidden" ;;
    401)
        _st=$(printf '%s' "$BODY" | jq -r '.flows[0].stages[0] // empty' 2>/dev/null)
        [ "$_st" = "m.login.registration_token" ] \
            || verdict FAIL "reggate-401-not-registration_token:$CODE"
        echo "REGGATE 401 registration_requires_token" ;;
    *)
        verdict FAIL "reggate-expected-403-or-401-got-$CODE" ;;
esac

# ---- R1: A and B (the room B later leaves and rejoins) ----
call POST "$U_A" /_matrix/client/v3/createRoom "$T_A" \
	"{\"name\":\"catchup-r1-$TAG\",\"preset\":\"private_chat\"}" || verdict FAIL "create-r1:$CODE"
R1=$(printf '%s' "$BODY" | jq -r '.room_id // empty'); [ -n "$R1" ] || verdict FAIL "create-r1-no-id"
log "r1=$R1"
# inv_seen:start
#   purpose: the invitee's /sync shows this room as invited and not yet joined — which on the
#            invitee's node can only come from the per-node invite key (section 6): it holds no
#            subscription for the room at that moment
#   input:   $1 base url, $2 token, $3 room id
#   inv_seen:end
inv_seen() {
	call GET "$1" "/_matrix/client/v3/sync?timeout=0" "$2" || return 1
	printf '%s' "$BODY" | jq -e --arg r "$3" \
		'(.rooms.invite[$r].invite_state.events | map(.type) | (index("m.room.create") != null) and (index("m.room.join_rules") != null) and (index("m.room.member") != null)) and (.rooms.join | has($r) | not)' >/dev/null 2>&1
}
call POST "$U_A" "/_matrix/client/v3/rooms/$R1/invite" "$T_A" "{\"user_id\":\"$UID_B\"}" || verdict FAIL "invite-b:$CODE"
until_ok "bob-invite-not-in-sync" inv_seen "$U_B" "$T_B" "$R1"
call POST "$U_B" "/_matrix/client/v3/join/$R1" "$T_B" '{}' || verdict FAIL "join-b:$CODE"
# join_on_a:start
#   purpose: poll A until it sees a member's join membership for the given user
#   input:   $1 base url, $2 token, $3 room id, $4 member user id
#   join_on_a:end
join_on_a() {
	call GET "$1" "/_matrix/client/v3/rooms/$3/state/m.room.member/$(printf '%s' "$4" | sed 's/@/%40/; s/:/%3A/g')" "$2" || return 1
	printf '%s' "$BODY" | jq -e '.membership == "join"' >/dev/null 2>&1
}
until_ok "bob-join-not-visible-on-A" join_on_a "$U_A" "$T_A" "$R1" "$UID_B"
send_msg "$U_A" "$T_A" "$R1" "r1-a-to-b-$TAG" || verdict FAIL "send-r1-ab:$CODE"
until_ok "r1-a-to-b-not-seen-on-B" sees_msg "$U_B" "$T_B" "$R1" "r1-a-to-b-$TAG"
send_msg "$U_B" "$T_B" "$R1" "r1-b-to-a-$TAG" || verdict FAIL "send-r1-ba:$CODE"
until_ok "r1-b-to-a-not-seen-on-A" sees_msg "$U_A" "$T_A" "$R1" "r1-b-to-a-$TAG"

# converge_check:start
#   purpose: compare A's data dir with a peer's for one room only (section 10.3: identical event
#            sets). accounts.jsonl is node-local and every other room of the run is harness or
#            sibling-scenario traffic, so both are skipped via CONVERGE_SKIP.
#   input:   $1 peer label (b|c), $2 room id, $3 label for the verdict line
#   output:  prints the checker line; FAILs the run unless it says CONVERGE PASS; stores the
#            line in CONV_$1 so the acceptance lines can be re-printed at the end
#   sideEffects: none
# converge_check:end
converge_check() {
	_cv_peer=$1; _cv_room=$2; _cv_label=$3
	_mid=${_cv_room#*!}; _mid=${_mid%%:*}
	# Node-local and sibling-room files are skipped by name: accounts.jsonl is node-local,
	# pending_invites.json is node-local by design (each node keeps the invites it received),
	# and every journal/pdumeta/secret sidecar of a room other than the one under test
	# belongs to a scenario step this comparison is not about.
	_skip="accounts.jsonl pending_invites.json"
	for _f in "$ROOT/a/data/rooms/"*.jsonl "$ROOT/a/data/rooms/"*.secret; do
		[ -e "$_f" ] || continue
		_b=$(basename "$_f")
		case $_b in
		*"$_mid"*) ;;
		*) _skip="$_skip $_b" ;;
		esac
	done
	_cv_out=$(CONVERGE_SKIP="$_skip" sh "$REPO/scripts/growset-converge-check.sh" "$ROOT/a/data" "$ROOT/$_cv_peer/data" 2>&1); _cv_rc=$?
	echo "$_cv_out"
	[ "$_cv_rc" = 0 ] || verdict FAIL "converge-check-$_cv_label:$_cv_out"
	case $_cv_peer in
	b) CONV_B=$_cv_out ;;
	c) CONV_C=$_cv_out ;;
	esac
}
CONV_B=""; CONV_C=""
converge_check b "$R1" r1

# ---- R2: A invites C; C must learn it from the per-node invite key ----
call POST "$U_A" /_matrix/client/v3/createRoom "$T_A" \
	"{\"name\":\"catchup-r2-$TAG\",\"preset\":\"private_chat\"}" || verdict FAIL "create-r2:$CODE"
R2=$(printf '%s' "$BODY" | jq -r '.room_id // empty'); [ -n "$R2" ] || verdict FAIL "create-r2-no-id"
log "r2=$R2"
call POST "$U_A" "/_matrix/client/v3/rooms/$R2/invite" "$T_A" "{\"user_id\":\"$UID_C\"}" || verdict FAIL "invite-c:$CODE"
until_ok "carol-invite-not-in-sync" inv_seen "$U_C" "$T_C" "$R2"
call POST "$U_C" "/_matrix/client/v3/join/$R2" "$T_C" '{}' || verdict FAIL "join-c:$CODE"
until_ok "carol-join-not-visible-on-A" join_on_a "$U_A" "$T_A" "$R2" "$UID_C"
echo "JOIN404 PASS join-c-not-404-after-targeted-catchup"
send_msg "$U_A" "$T_A" "$R2" "r2-a-to-c-$TAG" || verdict FAIL "send-r2-ac:$CODE"
until_ok "r2-a-to-c-not-seen-on-C" sees_msg "$U_C" "$T_C" "$R2" "r2-a-to-c-$TAG"
send_msg "$U_C" "$T_C" "$R2" "r2-c-to-a-$TAG" || verdict FAIL "send-r2-ca:$CODE"
until_ok "r2-c-to-a-not-seen-on-A" sees_msg "$U_A" "$T_A" "$R2" "r2-c-to-a-$TAG"
converge_check c "$R2" r2

# ---- node_id_hash: the invite key C logged, against the specified derivation ----
# PFX comes from C's own env (the prefix every node of the run shares).
PFX=$(sed -n "s/^export MATRIX_HS_ZENOH_PREFIX='\(.*\)'$/\1/p" "$ROOT/c/node.env" | head -1)
[ -n "$PFX" ] || verdict FAIL "c-prefix-unknown"
KPSK=$(sed -n "s/^export MATRIX_HS_KEYS_PSK='\(.*\)'$/\1/p" "$ROOT/c/node.env" | head -1)
[ -n "$KPSK" ] || verdict FAIL "c-keys-psk-unknown"
# Compute C's own invite-key hash (HKDF-SHA256: salt=node-id "node-c.test", IKM=KPSK)
# and verify C's log publishes exactly that key — not another node's key learnt
# over discovery (grep -m1 could grab a peer's key published earlier in the log).
EXPECT=$(python3 -c '
import base64, hashlib, hmac, sys
kpsk, node_id = sys.argv[1].encode(), sys.argv[2].encode()
prk = hmac.new(node_id, kpsk, hashlib.sha256).digest()
okm = hmac.new(prk, b"mrgd/node-id-hash/v1\x01", hashlib.sha256).digest()[:16]
sys.stdout.write(base64.b32encode(okm).decode().lower().rstrip("=")[:26])
' "$KPSK" "node-c.test") || verdict FAIL "node-id-hash-derivation-error"
[ "${#EXPECT}" = 26 ] || verdict FAIL "invite-hash-len-${#EXPECT}"
[ -z "$(printf '%s' "$EXPECT" | tr -d 'a-z2-7')" ] || verdict FAIL "invite-hash-not-base32-segment"
case $EXPECT in
*node-c*) verdict FAIL "invite-key-carries-open-node-id" ;;
esac
INVITE_KEY=$(grep -m1 -o "$PFX"'/n/'"$EXPECT"'/invite' "$ROOT/c/log" 2>/dev/null | head -1)
[ -n "$INVITE_KEY" ] || verdict FAIL "invite-key-not-logged-on-c"
INVITE_HASH=${INVITE_KEY#"$PFX/n/"}; INVITE_HASH=${INVITE_HASH%/invite}
[ "$EXPECT" = "$INVITE_HASH" ] || verdict FAIL "node-id-hash-derivation-mismatch:expect=$EXPECT.wire=$INVITE_HASH"
BRUTE=$(python3 -c '
import base64, hashlib, sys
target, names = sys.argv[1], ["node-c", "node-c.test", "node_c", "nodec", "c", "node-c.test\n"]
b32 = lambda d: base64.b32encode(d).decode().lower().rstrip("=")[:26]
hits = []
for name in names:
    raw = name.encode()
    for algo in (hashlib.sha256, hashlib.sha1, hashlib.md5, hashlib.sha512):
        if b32(algo(raw).digest()) == target:
            hits.append("%s:%s" % (algo().name, name))
    if b32(raw) == target:
        hits.append("plain:%s" % name)
sys.stdout.write(",".join(hits) if hits else "none")
' "$INVITE_HASH") || verdict FAIL "node-id-hash-bruteforce-error"
[ "$BRUTE" = "none" ] || verdict FAIL "node-id-hash-recoverable-from-node-names:$BRUTE"
log "invite-key=$INVITE_HASH derivation=keyed-hkdf-salt-node-id bruteforce=none"

# ---- restart C mid-run (section 5: replay rebuilds the set before the first pass) ----
kill "$(cat "$ROOT/c/pid")" 2>/dev/null
_i=0
while kill -0 "$(cat "$ROOT/c/pid")" 2>/dev/null && [ "$_i" -lt 30 ]; do
	sleep 1
	_i=$((_i + 1))
done
( cd "$ROOT/c" && . ./node.env && mrgd_harness_guard && exec nohup nice -n 15 "$MESH_BIN" >"$ROOT/c/log" 2>&1 </dev/null ) &
echo $! > "$ROOT/c/pid"
_i=0
until curl --noproxy '*' -sf -m 3 "http://127.0.0.1:$H_C/_matrix/client/versions" >/dev/null 2>&1; do
	_i=$((_i + 1))
	[ "$_i" -le "${MESH_WAIT_S:-150}" ] || verdict FAIL "node-c-restart-timeout"
	sleep 1
done
send_msg "$U_A" "$T_A" "$R2" "r2-after-c-restart-$TAG" || verdict FAIL "send-r2-restart:$CODE"
until_ok "r2-after-c-restart-not-seen-on-C" sees_msg "$U_C" "$T_C" "$R2" "r2-after-c-restart-$TAG"
converge_check c "$R2" r2-restart

# ---- leave and rejoin through the relays (section 5) ----
call POST "$U_B" "/_matrix/client/v3/rooms/$R1/leave" "$T_B" '{}' || verdict FAIL "leave-b:$CODE"
send_msg "$U_A" "$T_A" "$R1" "r1-while-b-away-$TAG" || verdict FAIL "send-r1-away:$CODE"
# A published after B left; B must not pull it. The window covers at least one periodic
# catch-up pass (MESH_CATCHUP_S, default 10 s), so "not seen" is a subscription statement
# and not a race.
sleep "${MESH_LEAVE_WAIT_S:-15}"
if sees_msg "$U_B" "$T_B" "$R1" "r1-while-b-away-$TAG"; then
	verdict FAIL "b-received-room-traffic-after-leave"
fi
call POST "$U_A" "/_matrix/client/v3/rooms/$R1/invite" "$T_A" "{\"user_id\":\"$UID_B\"}" || verdict FAIL "reinvite-b:$CODE"
until_ok "bob-reinvite-not-in-sync" inv_seen "$U_B" "$T_B" "$R1"
call POST "$U_B" "/_matrix/client/v3/join/$R1" "$T_B" '{}' || verdict FAIL "rejoin-b:$CODE"
until_ok "r1-while-b-away-not-seen-after-rejoin" sees_msg "$U_B" "$T_B" "$R1" "r1-while-b-away-$TAG"
until_ok "bob-rejoin-not-visible-on-A" join_on_a "$U_A" "$T_A" "$R1" "$UID_B"
send_msg "$U_B" "$T_B" "$R1" "r1-b-back-$TAG" || verdict FAIL "send-r1-back:$CODE"
until_ok "r1-b-back-not-seen-on-A" sees_msg "$U_A" "$T_A" "$R1" "r1-b-back-$TAG"
converge_check b "$R1" r1-rejoin

# ---- room identity for the isolation axes: raw safe prefixes and new-layout hashes ----
room_hash_of() {
	python3 -c '
import base64, hashlib, hmac, sys
room_id, path = sys.argv[1], sys.argv[2]
secret = open(path, "rb").read()
digest = hmac.new(secret, room_id.encode(), hashlib.sha256).digest()
sys.stdout.write(base64.b32encode(digest).decode().lower().rstrip("=")[:26])
' "$1" "$2"
}
room_key_segment() {
	python3 -c '
import sys
b = sys.argv[1].encode()
keep = lambda x: (48 <= x <= 57) or (65 <= x <= 90) or (97 <= x <= 122) or x in (45, 95)
sys.stdout.write("".join(chr(x) if keep(x) else "%%%02X" % x for x in b))
' "$1"
}
R1_LOCAL=${R1#!}; R1_LOCAL=${R1_LOCAL%%:*}
R2_LOCAL=${R2#!}; R2_LOCAL=${R2_LOCAL%%:*}
[ -n "$R1_LOCAL" ] && [ -n "$R2_LOCAL" ] || verdict FAIL "room-local-prefix-empty"
sidecar_of() {
	find "$ROOT/a/data/rooms" -name "*$2*.secret" 2>/dev/null | head -1
}
S1=$(sidecar_of "$R1" "$R1_LOCAL"); S2=$(sidecar_of "$R2" "$R2_LOCAL")
[ -n "$S1" ] || verdict FAIL "r1-secret-sidecar-missing-on-a"
[ -n "$S2" ] || verdict FAIL "r2-secret-sidecar-missing-on-a"
R1_HASH=$(room_hash_of "$R1" "$S1") || verdict FAIL "r1-hash-failed"
R2_HASH=$(room_hash_of "$R2" "$S2") || verdict FAIL "r2-hash-failed"
[ "${#R1_HASH}" = 26 ] && [ "${#R2_HASH}" = 26 ] || verdict FAIL "room-hash-len"
R1_ENC=$(room_key_segment "$R1"); R2_ENC=$(room_key_segment "$R2")
log "r1=$R1_LOCAL/$R1_HASH r2=$R2_LOCAL/$R2_HASH"

# ---- ISOLATION of B from R2: subscription axis, then disk, then room_is_known ----
ISO_FAIL=""
iso_fail() { ISO_FAIL="$ISO_FAIL $1"; }

SYNC_BODY=$(curl --noproxy '*' -s --max-time 45 -H "Authorization: Bearer $T_B" "http://127.0.0.1:$H_B/_matrix/client/v3/sync?timeout=0")
SYNC_JOINED=$(printf '%s' "$SYNC_BODY" | jq -r --arg r "$R2" '(.rooms.join // {}) | has($r)')
SYNC_INVITED=$(printf '%s' "$SYNC_BODY" | jq -r --arg r "$R2" '(.rooms.invite // {}) | has($r)')
if [ "$SYNC_JOINED" != "false" ] || [ "$SYNC_INVITED" != "false" ]; then
	iso_fail "r2-in-b-sync(join=$SYNC_JOINED,invite=$SYNC_INVITED)"
fi

# subscription axis: B's per-room receive counters. Each pattern names R2 exactly — the old
# layout key carries the room's safe prefix, the new layout its hash — so B's own R1 traffic
# (which also rides a hash key) cannot be counted as R2.
PUB_A_R2=$(grep 'OBSERV crdt.publish' "$ROOT/a/log" 2>/dev/null | grep -cE "$R2_LOCAL|/r/$R2_HASH/" || true)
RECV_B_R2=$(grep 'OBSERV crdt.recv' "$ROOT/b/log" 2>/dev/null | grep -cE "$R2_LOCAL|/r/$R2_HASH/" || true)
RECV_B_R1=$(grep 'OBSERV crdt.recv' "$ROOT/b/log" 2>/dev/null | grep -cE "$R1_LOCAL|/r/$R1_HASH/" || true)
RECV_B_ALL=$(grep -c 'OBSERV crdt.recv' "$ROOT/b/log" 2>/dev/null || true)
[ -n "$PUB_A_R2" ] || PUB_A_R2=0
[ -n "$RECV_B_R2" ] || RECV_B_R2=0
[ -n "$RECV_B_R1" ] || RECV_B_R1=0
[ -n "$RECV_B_ALL" ] || RECV_B_ALL=0
log "isolation subscription: pub_a_r2=$PUB_A_R2 recv_b_r2=$RECV_B_R2 recv_b_r1=$RECV_B_R1 recv_b_all=$RECV_B_ALL"
[ "$PUB_A_R2" -gt 0 ] || iso_fail "r2-published-on-a=$PUB_A_R2"
[ "$RECV_B_R2" -eq 0 ] || iso_fail "r2-recv-on-b=$RECV_B_R2"
[ "$RECV_B_R1" -gt 0 ] || iso_fail "r1-recv-on-b=$RECV_B_R1"
[ "$RECV_B_ALL" -gt 0 ] || iso_fail "observ-recv-b=$RECV_B_ALL"

# disk axis: zero R2 bytes in B's data dir — content first, then file names.
if grep -rqF -- "$R2" "$ROOT/b/data" 2>/dev/null; then
	iso_fail "r2-content-in-b-data"
fi
if find "$ROOT/b/data/rooms" -name "*${R2_LOCAL}*" 2>/dev/null | grep -q .; then
	iso_fail "r2-file-in-b-rooms"
fi

# room_is_known: false on B, true on A — the same call that answers 403 for a known-but-
# unjoined room on A is what makes B's 404 mean "unknown here" rather than "not joined".
# Registration tokens are one-time (file truncated on success): refresh per node so
# the control registrations below have a valid token to present.
for _l in a b; do
    _t=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
    printf '%s\n' "$_t" > "$ROOT/$_l/reg.token"
done
BT_CTL=$(register "$U_B" "isoctlb$TAG" "$(cat "$ROOT/b/reg.token")")
T_BCTL=${BT_CTL% *}
[ -n "$T_BCTL" ] || verdict FAIL "isolation: control-register-on-b"
call PUT "$U_B" "/_matrix/client/v3/rooms/$R2/send/m.room.message/iso-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')" "$T_BCTL" \
	'{"msgtype":"m.text","body":"iso-known-probe"}'
CODE_B=$CODE
AT_CTL=$(register "$U_A" "isoctla$TAG" "$(cat "$ROOT/a/reg.token")")
T_ACTL=${AT_CTL% *}
[ -n "$T_ACTL" ] || verdict FAIL "isolation: control-register-on-a"
call PUT "$U_A" "/_matrix/client/v3/rooms/$R2/send/m.room.message/iso-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')" "$T_ACTL" \
	'{"msgtype":"m.text","body":"iso-known-probe"}'
CODE_A=$CODE
log "isolation room_is_known: b=$CODE_B control_a=$CODE_A"
[ "$CODE_B" = 404 ] || iso_fail "room-is-known-on-b=$CODE_B"
[ "$CODE_A" = 403 ] || iso_fail "control-a-not-403=$CODE_A"

# ---- direct catch-up GET: with A and C stopped, every reply can only come from B ----
for _p in a c; do
	_pid=$(cat "$ROOT/$_p/pid" 2>/dev/null)
	[ -n "$_pid" ] || continue
	echo "STOP node-$_p pid=$_pid cmd=$(ps -p "$_pid" -o command= 2>/dev/null | cut -c1-90)"
	kill "$_pid" 2>/dev/null
done
_i=0
while kill -0 "$(cat "$ROOT/a/pid" 2>/dev/null)" 2>/dev/null || kill -0 "$(cat "$ROOT/c/pid" 2>/dev/null)" 2>/dev/null; do
	_i=$((_i + 1))
	[ "$_i" -lt 30 ] || break
	sleep 1
done
# B must outlive its two peers or the catch-up GET would measure a dead target: an
# unreachable session and an empty store both answer nothing.
if ! curl --noproxy '*' -sf -m 5 "http://127.0.0.1:$H_B/_matrix/client/versions" >/dev/null 2>&1; then
	echo "NODE-B-DIED after peer loss; tail of node-b log:"
	tail -n 20 "$ROOT/b/log"
	verdict FAIL "isolation: node-b-dead-after-peer-loss"
fi

PROBE_BIN=$_mt/debug/matrix-hs
# never trust a stale probe binary: it masked the source defect in a committed PASS;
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

Z_B=$(sed -n "s/^export MATRIX_HS_ZENOH_LISTEN='\(.*\)'$/\1/p" "$ROOT/b/node.env" | head -1)
[ -n "$Z_B" ] && [ -n "$PFX" ] || verdict FAIL "isolation: b-zenoh-env-unknown"

# iso_probe:start
#   purpose: one direct catch-up GET from the probe binary, connected to B alone
#   input:   $1 key expression
#   output:  reply count on stdout, -1 when the probe itself failed (its lines are echoed to
#            the run log, so a -1 shows the reason rather than passing as silence)
#   sideEffects: spawns and drops one short-lived egress-only Zenoh session
# iso_probe:end
iso_probe() {
	_o=$(PROBE_CONNECT="$Z_B" PROBE_TIMEOUT_MS="${MESH_PROBE_MS:-5000}" "$PROBE_BIN" probe catchup-probe "$1" 2>&1)
	_rc=$?
	log "probe rc=$_rc $_o"
	[ "$_rc" = 0 ] || { printf '%s\n' "-1"; return 0; }
	_n=$(printf '%s' "$_o" | sed -n 's/.*replies=\([0-9][0-9]*\).*/\1/p' | head -1)
	[ -n "$_n" ] || { printf '%s\n' "-1"; return 0; }
	printf '%s\n' "$_n"
}

# control first: B holds R1, so both the new-layout catch-up key and the legacy key for that
# room must answer. Without that, an unreachable session would read as "B answers nothing".
R1_CU=$(iso_probe "$PFX/r/$R1_HASH/catchup")
R1_HIST=$(iso_probe "$PFX/$R1_ENC/history")
log "isolation catchup control r1: cu=$R1_CU hist=$R1_HIST"
[ "$R1_CU" -ge 1 ] || iso_fail "catchup-control-r1-cu=$R1_CU"
[ "$R1_HIST" -ge 1 ] || iso_fail "catchup-control-r1-hist=$R1_HIST"
R2_CU=$(iso_probe "$PFX/r/$R2_HASH/catchup")
R2_HIST=$(iso_probe "$PFX/$R2_ENC/history")
log "isolation catchup r2: cu=$R2_CU hist=$R2_HIST"
if [ "$R2_CU" != 0 ] || [ "$R2_HIST" != 0 ]; then
	iso_fail "catchup-r2-replies=$R2_CU/$R2_HIST"
fi

if [ -n "$ISO_FAIL" ]; then
	echo "ISOLATION FAIL$ISO_FAIL"
	verdict FAIL "isolation:$ISO_FAIL"
fi

[ -n "$CONV_B" ] || verdict FAIL "converge-r1-line-missing"
[ -n "$CONV_C" ] || verdict FAIL "converge-r2-line-missing"
echo "$CONV_B"
echo "$CONV_C"
echo "ISOLATION PASS subscription=no-r2-recv(pub_a_r2=$PUB_A_R2,recv_b_r2=$RECV_B_R2,recv_b_r1=$RECV_B_R1) disk=no-r2-bytes room_is_known=false(404,control-403) catchup=r2-0(control-r1=$R1_CU) invite-key=node-id-hash-keyed-bruteforce-none"
exit 0
