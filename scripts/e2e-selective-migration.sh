#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/e2e-selective-migration.sh
# PURPOSE: Release-N migration slice on the E0 mesh harness (mesh-up.sh, MESH_N=3, loopback) —
#          design section 8 as a whole run, both acceptance lines printed by one run:
#          legacy / N-1 node: node a is restarted with MATRIX_HS_DUAL_WRITE=0 BEFORE any
#                   traffic, so it writes the old <prefix>/<room_id>/ keys only, exactly what
#                   an N-1 peer does (section 8.1, D-migration);
#          mixed fleet both directions (section 10 case 5): a (legacy) -> b receives R1 over
#                   the old prefix, b -> a reaches the legacy node back, and the event sets
#                   converge on disk in both directions while b and c run with the flag on;
#          dual-write itself: b and c each publish on <prefix>/r/<hash>/ for the room they
#                   hold, and the legacy node publishes there never — the flag, not chance,
#                   is what decides;
#          old-prefix filter (section 8.2, Q3 = drop): c holds no membership in R1, so R1's
#                   old-prefix samples are dropped on c, logged by the selective drop line
#                   and stored nowhere — subscription axis (no crdt.recv) and disk axis (no
#                   R1 bytes or file names under c's data dir), plus room_is_known false and
#                   a direct catch-up GET that answers nothing from c alone;
#          old-sample counter (section 8.3): every node prints the startup line it starts
#                   from, and the drop lines on b (for R2) and c (for R1) show it advancing.
#          Prints the acceptance lines "CONVERGE PASS ..." and "ISOLATION PASS ..."; the
#          acceptance command greps both over the tee'd log:
#          MESH_N=3 sh scripts/e2e-selective-migration.sh 2>&1 | tee outbox/e0-selective-migration.log;
#          grep -q '^ISOLATION PASS' outbox/e0-selective-migration.log &&
#          grep -q '^CONVERGE PASS' outbox/e0-selective-migration.log
# DEPENDENCIES: sh, curl, jq, sockstat, stat, nice, nohup, od, awk, mkdir, cat, find, sed, grep, tr, cut, ps, kill, python3 (room-hash and key-segment derivations), cargo (probe build, bare-cargo-ok), sibling scripts mesh-up.sh, mesh-down.sh, growset-converge-check.sh; a cluster-feature node binary (MESH_BIN, else mesh-up's own scenario build)
# PUBLIC_API: script (env: MESH_BIN, MESH_N (default 3), MESH_ROOT, MESH_WAIT_S, MESH_STEP_S, MESH_CATCHUP_S, MESH_MAX_LOG_MB, MRGD_OBSERV (default here: per-room receive lines in node logs)); acceptance: MESH_N=3 sh scripts/e2e-selective-migration.sh
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
. "$HERE/harness-guard.sh"
N=${MESH_N:-3}
ROOT=""
log() { echo "e2e-selective-migration: $*" >&2; }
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
# to its sha); otherwise mesh-up builds the scenario binary itself into MESH_TARGET_DIR. The
# node restart and the catch-up probe below need the path either way, so resolve mesh-up's
# documented default here.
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

UP_ERR=$(mktemp "${TMPDIR:-/tmp}/e2emig.err.XXXXXX")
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
# inv_seen:start
#   purpose: the invitee's /sync shows this room as invited and not yet joined
#   input:   $1 base url, $2 token, $3 room id
#   inv_seen:end
inv_seen() {
	call GET "$1" "/_matrix/client/v3/sync?timeout=0" "$2" || return 1
	printf '%s' "$BODY" | jq -e --arg r "$3" \
		'(.rooms.invite[$r].invite_state.events | map(.type) | (index("m.room.create") != null) and (index("m.room.join_rules") != null) and (index("m.room.member") != null)) and (.rooms.join | has($r) | not)' >/dev/null 2>&1
}
# join_on_a:start
#   purpose: poll A until it sees a member's join membership for the given user
#   input:   $1 base url, $2 token, $3 room id, $4 member user id
#   join_on_a:end
join_on_a() {
	call GET "$1" "/_matrix/client/v3/rooms/$3/state/m.room.member/$(printf '%s' "$4" | sed 's/@/%40/; s/:/%3A/g')" "$2" || return 1
	printf '%s' "$BODY" | jq -e '.membership == "join"' >/dev/null 2>&1
}
# converge_check:start
#   purpose: compare A's data dir with a peer's for one room only (section 10.3: identical
#            event sets). accounts.jsonl is node-local and every other room of the run is
#            harness or sibling-scenario traffic, so both are skipped via CONVERGE_SKIP.
#   input:   $1 peer label (b|c), $2 room id, $3 label for the verdict line
#   output:  prints the checker line on stdout; FAILs the run unless it says CONVERGE PASS
#   sideEffects: none
# converge_check:end
converge_check() {
	_cv_peer=$1; _cv_room=$2; _cv_label=$3
	_mid=${_cv_room#*!}; _mid=${_mid%%:*}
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
}

STEP=${MESH_STEP_S:-90}
TAG=$(od -An -N4 -tx1 /dev/urandom | tr 'A-F' 'a-f' | tr -d ' \n')
AA=$(register "$U_A" "migpa$TAG" "$(cat "$ROOT/a/reg.token")"); [ -n "$AA" ] && [ "$AA" != " " ] || verdict FAIL "register-alice-on-A"
T_A=${AA% *}; UID_A=${AA#* }
[ -n "$T_A" ] && [ "$UID_A" ] || verdict FAIL "register-alice-on-A-empty"
BB=$(register "$U_B" "migpb$TAG" "$(cat "$ROOT/b/reg.token")"); [ -n "$BB" ] && [ "$BB" != " " ] || verdict FAIL "register-bob-on-B"
T_B=${BB% *}; UID_B=${BB#* }
[ -n "$T_B" ] && [ "$UID_B" ] || verdict FAIL "register-bob-on-B-empty"
CC=$(register "$U_C" "migpc$TAG" "$(cat "$ROOT/c/reg.token")"); [ -n "$CC" ] && [ "$CC" != " " ] || verdict FAIL "register-carol-on-C"
T_C=${CC% *}; UID_C=${CC#* }
[ -n "$T_C" ] && [ "$UID_C" ] || verdict FAIL "register-carol-on-C-empty"
log "alice=$UID_A bob=$UID_B carol=$UID_C"

# ---- the legacy (N-1) node: a writes the old prefix only, from the very first sample ----
# node.env is sourced by the start command, so appending the flag there and restarting is
# what turns a into an N-1 peer. Done before any room exists, so no traffic is measured
# against a node that changed its mind mid-run.
echo "export MATRIX_HS_DUAL_WRITE='0'" >> "$ROOT/a/node.env"
kill "$(cat "$ROOT/a/pid")" 2>/dev/null
_i=0
while kill -0 "$(cat "$ROOT/a/pid")" 2>/dev/null && [ "$_i" -lt 30 ]; do
	sleep 1
	_i=$((_i + 1))
done
kill -0 "$(cat "$ROOT/a/pid")" 2>/dev/null && verdict FAIL "node-a-will-not-die"
( cd "$ROOT/a" && . ./node.env && mrgd_harness_guard && exec nohup nice -n 15 "$MESH_BIN" >"$ROOT/a/log" 2>&1 </dev/null ) &
echo $! > "$ROOT/a/pid"
_i=0
until curl --noproxy '*' -sf -m 3 "http://127.0.0.1:$H_A/_matrix/client/versions" >/dev/null 2>&1; do
	_i=$((_i + 1))
	[ "$_i" -le "${MESH_WAIT_S:-150}" ] || verdict FAIL "node-a-restart-timeout"
	sleep 1
done
log "node a restarted with the dual-write flag off"

# startup lines (section 8.3): where each node's old-sample counter starts, and which way the
# flag points. a's log was truncated by the restart, so it can only carry the off line.
grep -q 'selective migration: old-sample counter=0 dual-write=off' "$ROOT/a/log" \
	|| verdict FAIL "a-startup-line-not-off"
grep -q 'selective migration: old-sample counter=0 dual-write=on' "$ROOT/b/log" \
	|| verdict FAIL "b-startup-line-not-on"
grep -q 'selective migration: old-sample counter=0 dual-write=on' "$ROOT/c/log" \
	|| verdict FAIL "c-startup-line-not-on"
log "startup lines: a=off b=on c=on"

# ---- R1: the legacy writer publishes, an N node must receive it (section 10 case 4) ----
call POST "$U_A" /_matrix/client/v3/createRoom "$T_A" \
	"{\"name\":\"migration-r1-$TAG\",\"preset\":\"private_chat\"}" || verdict FAIL "create-r1:$CODE"
R1=$(printf '%s' "$BODY" | jq -r '.room_id // empty'); [ -n "$R1" ] || verdict FAIL "create-r1-no-id"
log "r1=$R1"
call POST "$U_A" "/_matrix/client/v3/rooms/$R1/invite" "$T_A" "{\"user_id\":\"$UID_B\"}" || verdict FAIL "invite-b:$CODE"
until_ok "bob-invite-not-in-sync" inv_seen "$U_B" "$T_B" "$R1"
call POST "$U_B" "/_matrix/client/v3/join/$R1" "$T_B" '{}' || verdict FAIL "join-b:$CODE"
until_ok "bob-join-not-visible-on-A" join_on_a "$U_A" "$T_A" "$R1" "$UID_B"
send_msg "$U_A" "$T_A" "$R1" "r1-legacy-to-n-$TAG" || verdict FAIL "send-r1-ab:$CODE"
until_ok "r1-legacy-to-n-not-seen-on-B" sees_msg "$U_B" "$T_B" "$R1" "r1-legacy-to-n-$TAG"
send_msg "$U_B" "$T_B" "$R1" "r1-n-to-legacy-$TAG" || verdict FAIL "send-r1-ba:$CODE"
until_ok "r1-n-to-legacy-not-seen-on-A" sees_msg "$U_A" "$T_A" "$R1" "r1-n-to-legacy-$TAG"
converge_check b "$R1" r1

# ---- R2: the N node c's set, the probe's control room ----
call POST "$U_A" /_matrix/client/v3/createRoom "$T_A" \
	"{\"name\":\"migration-r2-$TAG\",\"preset\":\"private_chat\"}" || verdict FAIL "create-r2:$CODE"
R2=$(printf '%s' "$BODY" | jq -r '.room_id // empty'); [ -n "$R2" ] || verdict FAIL "create-r2-no-id"
log "r2=$R2"
call POST "$U_A" "/_matrix/client/v3/rooms/$R2/invite" "$T_A" "{\"user_id\":\"$UID_C\"}" || verdict FAIL "invite-c:$CODE"
until_ok "carol-invite-not-in-sync" inv_seen "$U_C" "$T_C" "$R2"
call POST "$U_C" "/_matrix/client/v3/join/$R2" "$T_C" '{}' || verdict FAIL "join-c:$CODE"
until_ok "carol-join-not-visible-on-A" join_on_a "$U_A" "$T_A" "$R2" "$UID_C"
send_msg "$U_A" "$T_A" "$R2" "r2-legacy-to-c-$TAG" || verdict FAIL "send-r2-ac:$CODE"
until_ok "r2-legacy-to-c-not-seen-on-C" sees_msg "$U_C" "$T_C" "$R2" "r2-legacy-to-c-$TAG"
send_msg "$U_C" "$T_C" "$R2" "r2-c-to-legacy-$TAG" || verdict FAIL "send-r2-ca:$CODE"
until_ok "r2-c-to-legacy-not-seen-on-A" sees_msg "$U_A" "$T_A" "$R2" "r2-c-to-legacy-$TAG"
converge_check c "$R2" r2

# ---- room identity: raw safe prefixes and new-layout hashes ----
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
sidecar_of() {
	find "$ROOT/a/data/rooms" -name "*$2*.secret" 2>/dev/null | head -1
}
R1_LOCAL=${R1#!}; R1_LOCAL=${R1_LOCAL%%:*}
R2_LOCAL=${R2#!}; R2_LOCAL=${R2_LOCAL%%:*}
[ -n "$R1_LOCAL" ] && [ -n "$R2_LOCAL" ] || verdict FAIL "room-local-prefix-empty"
S1=$(sidecar_of "$R1" "$R1_LOCAL"); S2=$(sidecar_of "$R2" "$R2_LOCAL")
[ -n "$S1" ] || verdict FAIL "r1-secret-sidecar-missing-on-a"
[ -n "$S2" ] || verdict FAIL "r2-secret-sidecar-missing-on-a"
R1_HASH=$(room_hash_of "$R1" "$S1") || verdict FAIL "r1-hash-failed"
R2_HASH=$(room_hash_of "$R2" "$S2") || verdict FAIL "r2-hash-failed"
[ "${#R1_HASH}" = 26 ] && [ "${#R2_HASH}" = 26 ] || verdict FAIL "room-hash-len"
R1_ENC=$(room_key_segment "$R1"); R2_ENC=$(room_key_segment "$R2")
PFX=$(sed -n "s/^export MATRIX_HS_ZENOH_PREFIX='\(.*\)'$/\1/p" "$ROOT/c/node.env" | head -1)
[ -n "$PFX" ] || verdict FAIL "c-prefix-unknown"
log "r1=$R1_LOCAL/$R1_HASH r2=$R2_LOCAL/$R2_HASH pfx=$PFX"

# ---- dual-write: the flag decides where a node publishes, not which room it holds ----
# A node's own publishes ride its own sink; the pattern names the room exactly — the old
# layout carries its safe prefix, the new layout its hash. The new-layout counts use ONLY
# the hash pattern: the safe prefix appears under both layouts, so matching it would let an
# old-prefix-only write pass for dual-write. The legacy node must never appear on a
# new-layout key at all.
count_pub() { # $1 node label, $2 pattern
	grep 'OBSERV crdt.publish' "$ROOT/$1/log" 2>/dev/null | grep -cE "$2" || true
}
PUB_B_R1_NEW=$(count_pub b "/r/$R1_HASH/"); [ -n "$PUB_B_R1_NEW" ] || PUB_B_R1_NEW=0
PUB_C_R2_NEW=$(count_pub c "/r/$R2_HASH/"); [ -n "$PUB_C_R2_NEW" ] || PUB_C_R2_NEW=0
PUB_A_NEW=$(count_pub a "/r/$R1_HASH/|/r/$R2_HASH/"); [ -n "$PUB_A_NEW" ] || PUB_A_NEW=0
PUB_B_R1_OLD=$(count_pub b "$R1_LOCAL"); [ -n "$PUB_B_R1_OLD" ] || PUB_B_R1_OLD=0
log "dual-write new layout: b_r1=$PUB_B_R1_NEW c_r2=$PUB_C_R2_NEW legacy_a_new=$PUB_A_NEW (old layout b_r1=$PUB_B_R1_OLD)"
[ "$PUB_B_R1_NEW" -gt 0 ] || verdict FAIL "b-never-published-the-new-layout=$PUB_B_R1_NEW"
[ "$PUB_C_R2_NEW" -gt 0 ] || verdict FAIL "c-never-published-the-new-layout=$PUB_C_R2_NEW"
[ "$PUB_A_NEW" -eq 0 ] || verdict FAIL "legacy-a-published-the-new-layout=$PUB_A_NEW"
[ "$PUB_B_R1_OLD" -gt 0 ] || verdict FAIL "b-never-published-the-old-layout=$PUB_B_R1_OLD"

# ---- old-sample counter advancing, and the drop line the filter writes (section 8.2/8.3) ----
# b holds no membership in R2 and c none in R1: each must see the other's room as an
# old-prefix sample, count it and log the drop instead of storing it.
grep -q "selective old-prefix drop" "$ROOT/c/log" 2>/dev/null \
	|| verdict FAIL "c-logged-no-old-prefix-drop"
grep -q "selective old-prefix drop.*$R1_ENC" "$ROOT/c/log" 2>/dev/null \
	|| verdict FAIL "c-did-not-log-the-r1-old-prefix-drop"
grep -q "selective old-prefix drop.*$R2_ENC" "$ROOT/b/log" 2>/dev/null \
	|| verdict FAIL "b-did-not-log-the-r2-old-prefix-drop"
log "old-sample counter: drop lines present on b (r2) and c (r1)"

# ---- ISOLATION of c from R1: subscription axis, then disk, room_is_known, then catch-up ----
ISO_FAIL=""
iso_fail() { ISO_FAIL="$ISO_FAIL $1"; }

RECV_C_R1=$(grep 'OBSERV crdt.recv' "$ROOT/c/log" 2>/dev/null | grep -cE "$R1_LOCAL|/r/$R1_HASH/" || true)
RECV_C_R2=$(grep 'OBSERV crdt.recv' "$ROOT/c/log" 2>/dev/null | grep -cE "$R2_LOCAL|/r/$R2_HASH/" || true)
[ -n "$RECV_C_R1" ] || RECV_C_R1=0
[ -n "$RECV_C_R2" ] || RECV_C_R2=0
log "isolation subscription: recv_c_r1=$RECV_C_R1 recv_c_r2(control)=$RECV_C_R2"
[ "$RECV_C_R1" -eq 0 ] || iso_fail "r1-recv-on-c=$RECV_C_R1"
[ "$RECV_C_R2" -gt 0 ] || iso_fail "r2-control-recv-on-c=$RECV_C_R2"

if grep -rqF -- "$R1" "$ROOT/c/data" 2>/dev/null; then
	iso_fail "r1-content-in-c-data"
fi
if find "$ROOT/c/data/rooms" -name "*${R1_LOCAL}*" 2>/dev/null | grep -q .; then
	iso_fail "r1-file-in-c-rooms"
fi

# room_is_known: false on c, true on a — the same call that answers 403 for a known-but-
# unjoined room on a is what makes c's 404 mean "unknown here" rather than "not joined".
CT_C=$(register "$U_C" "migctlc$TAG" "$(cat "$ROOT/c/reg.token")"); T_CCTL=${CT_C% *}
[ -n "$T_CCTL" ] || verdict FAIL "isolation: control-register-on-c"
call PUT "$U_C" "/_matrix/client/v3/rooms/$R1/send/m.room.message/iso-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')" "$T_CCTL" \
	'{"msgtype":"m.text","body":"iso-known-probe"}'
CODE_C=$CODE
CT_A=$(register "$U_A" "migctla$TAG" "$(cat "$ROOT/a/reg.token")"); T_ACTL=${CT_A% *}
[ -n "$T_ACTL" ] || verdict FAIL "isolation: control-register-on-a"
call PUT "$U_A" "/_matrix/client/v3/rooms/$R1/send/m.room.message/iso-$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')" "$T_ACTL" \
	'{"msgtype":"m.text","body":"iso-known-probe"}'
CODE_A=$CODE
log "isolation room_is_known: c=$CODE_C control_a=$CODE_A"
[ "$CODE_C" = 404 ] || iso_fail "room-is-known-on-c=$CODE_C"
[ "$CODE_A" = 403 ] || iso_fail "control-a-not-403=$CODE_A"

# ---- direct catch-up GET: with a and b stopped, every reply can only come from c ----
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
if ! curl --noproxy '*' -sf -m 5 "http://127.0.0.1:$H_C/_matrix/client/versions" >/dev/null 2>&1; then
	echo "NODE-C-DIED after peer loss; tail of node-c log:"
	tail -n 20 "$ROOT/c/log"
	verdict FAIL "isolation: node-c-dead-after-peer-loss"
fi

PROBE_BIN=$_mt/debug/matrix-hs
# never trust a stale probe binary: it masked the source defect in a committed PASS
rm -f "$PROBE_BIN"
mkdir -p "$_mt"
# bare-cargo-ok: probe builds into scratch MESH_TARGET_DIR beside the node binary
if ! (cd "$REPO" && CARGO_TARGET_DIR="$_mt" cargo build -q --features cluster --bin matrix-hs) \
	> "$_mt/probe-build.log" 2>&1; then
	cat "$_mt/probe-build.log" >&2
	verdict FAIL "probe-build-failed"
fi
[ -x "$PROBE_BIN" ] || verdict FAIL "probe-binary-missing"

Z_C=$(sed -n "s/^export MATRIX_HS_ZENOH_LISTEN='\(.*\)'$/\1/p" "$ROOT/c/node.env" | head -1)
[ -n "$Z_C" ] && [ -n "$PFX" ] || verdict FAIL "isolation: c-zenoh-env-unknown"

# iso_probe:start
#   purpose: one direct catch-up GET from the probe binary, connected to c alone
#   input:   $1 key expression
#   output:  reply count on stdout, -1 when the probe itself failed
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

# control first: c holds R2, so both the new-layout catch-up key and the legacy queryable for
# that room must answer. Without that, an unreachable session would read as "c answers nothing".
R2_CU=$(iso_probe "$PFX/r/$R2_HASH/catchup")
R2_HIST=$(iso_probe "$PFX/$R2_ENC/history")
log "isolation catchup control r2: cu=$R2_CU hist=$R2_HIST"
[ "$R2_CU" -ge 1 ] || iso_fail "catchup-control-r2-cu=$R2_CU"
[ "$R2_HIST" -ge 1 ] || iso_fail "catchup-control-r2-hist=$R2_HIST"
R1_CU=$(iso_probe "$PFX/r/$R1_HASH/catchup")
R1_HIST=$(iso_probe "$PFX/$R1_ENC/history")
log "isolation catchup r1: cu=$R1_CU hist=$R1_HIST"
if [ "$R1_CU" != 0 ] || [ "$R1_HIST" != 0 ]; then
	iso_fail "catchup-r1-replies=$R1_CU/$R1_HIST"
fi

if [ -n "$ISO_FAIL" ]; then
	echo "ISOLATION FAIL$ISO_FAIL"
	verdict FAIL "isolation:$ISO_FAIL"
fi

echo "ISOLATION PASS subscription=no-r1-recv(recv_c_r1=$RECV_C_R1,control_r2=$RECV_C_R2) disk=no-r1-bytes room_is_known=false(404,control-403) catchup=r1-0(control-r2=$R2_CU) old-prefix-drop=logged-on-c dual-write=off-on-legacy-a"
exit 0
