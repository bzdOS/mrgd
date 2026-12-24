#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/redaction-stall-repro.sh
# PURPOSE: Reproduce "incremental /sync stops delivering a room event right after a
#          redaction" on a throwaway loopback node: two clients with their own
#          tokens keep long-polling /sync (timeout=30000) while one of them sends
#          and immediately redacts messages. Every redaction event id must reach
#          BOTH clients; a client that never sees one has had its since-token
#          advanced past an event it was never given (the stall signature).
#          Prints one line per round and a final verdict. Loopback only: the
#          stand and the live hub are never touched.
# DEPENDENCIES: sh, curl, sed, awk, python3; a matrix-hs binary (BIN)
# PUBLIC_API: script (env: BIN, ROUNDS, FILL, CLIENTS, PORT, WORK, KEEP)
# END_AI_HEADER
set -u
umask 077
BIN=${BIN:-${CARGO_TARGET_DIR:-$(dirname "$0")/../target}/debug/matrix-hs}
ROUNDS=${ROUNDS:-5}
FILL=${FILL:-300}
CLIENTS=${CLIENTS:-4}
PORT=${PORT:-$((20000 + $$ % 20000))}
WORK=${WORK:-$(mktemp -d /var/tmp/fleet/rstall.XXXXXX)}
KEEP=${KEEP:-0}
WAIT=${WAIT:-40}
# Condition knobs for the barechat matrix:
#   ENCRYPT=1  events are m.room.encrypted with opaque megolm-shaped content (the
#              server-visible part of an E2EE room) instead of plain m.text.
#   FILTER=1   every /sync carries the filter a real SDK sends (timeline limit,
#              lazy-loaded members) instead of the unfiltered default.
# Both are server-visible conditions only: this harness speaks HTTP, not E2EE.
ENCRYPT=${ENCRYPT:-0}
FILTER=${FILTER:-0}
B="http://127.0.0.1:$PORT"
SRV=""
LOOPS=""
FAILS=0

cleanup() {
	for p in $LOOPS; do kill "$p" 2>/dev/null; done
	[ -n "$SRV" ] && kill "$SRV" 2>/dev/null
	[ "$KEEP" = 1 ] || rm -rf "$WORK"
}
trap cleanup EXIT INT TERM

jget() { python3 -c 'import json,sys
try:
    d=json.load(sys.stdin)
except Exception:
    print(""); sys.exit(0)
k=sys.argv[1].split(".")
for x in k:
    d=d.get(x) if isinstance(d,dict) else None
print(d if d is not None else "")' "$1"; }

curlq() { curl -s --noproxy '*' "$@"; }
post() { curlq -X POST -H 'Content-Type: application/json' "$@"; }
put()  { curlq -X PUT  -H 'Content-Type: application/json' "$@"; }

msg_type() { [ "$ENCRYPT" = 1 ] && printf 'm.room.encrypted' || printf 'm.room.message'; }
msg_body() { # $1 id-ish, $2 plain body
	if [ "$ENCRYPT" = 1 ]; then
		printf '{"algorithm":"m.megolm.v1.aes-sha2","ciphertext":"%s","device_id":"DEV1","sender_key":"curve25519:key-%s","session_id":"sess-%s"}' "$2" "$1" "$1"
	else
		printf '{"msgtype":"m.text","body":"%s"}' "$2"
	fi
}
filter_query() {
	[ "$FILTER" = 1 ] || return 0
	python3 -c 'import sys,urllib.parse; print("&filter="+urllib.parse.quote(sys.argv[1]))' \
		'{"room":{"timeline":{"limit":20},"state":{"lazy_load_members":true}}}'
}

mkdir -p "$WORK/data"
printf 'repro-token' > "$WORK/tok"

env -u MATRIX_HS_KEYS_PSK -u MATRIX_HS_ZENOH_CONNECT -u MATRIX_HS_ZENOH_LISTEN \
	-u MATRIX_HS_ZENOH_SCOUTING -u MATRIX_HS_ZENOH_MODE -u MATRIX_HS_CARRIERS \
	MATRIX_HS_LISTEN="127.0.0.1:$PORT" MATRIX_HS_DATA_DIR="$WORK/data" \
	MATRIX_HS_REGISTRATION_TOKEN_FILE="$WORK/tok" \
	"$BIN" >"$WORK/server.log" 2>&1 &
SRV=$!
t=0
while [ $t -lt 300 ]; do
	[ "$(curlq -o /dev/null -m 2 -w '%{http_code}' "$B/_matrix/client/versions")" = 200 ] && break
	kill -0 "$SRV" 2>/dev/null || { echo "server died: $WORK/server.log"; exit 2; }
	sleep 1; t=$((t+1))
done
[ "$t" -lt 300 ] || { echo "server did not start"; exit 2; }

# register USER: two-step token gate, prints the access token.
register() {
	u=$1
	printf 'repro-token' > "$WORK/tok"
	sess=$(post "$B/_matrix/client/v3/register" -d "{\"username\":\"$u\",\"password\":\"pw-$u\"}" | jget session)
	post "$B/_matrix/client/v3/register" \
		-d "{\"username\":\"$u\",\"password\":\"pw-$u\",\"auth\":{\"type\":\"m.login.registration_token\",\"token\":\"repro-token\",\"session\":\"$sess\"}}" \
		| jget access_token
}

TA=$(register alice)
TB=$(register bob)
[ -n "$TA" ] && [ -n "$TB" ] || { echo "register failed: $WORK/server.log"; exit 2; }
AIDA=$(curlq -H "Authorization: Bearer $TA" "$B/_matrix/client/v3/account/whoami" | jget user_id)
BIDB=$(curlq -H "Authorization: Bearer $TB" "$B/_matrix/client/v3/account/whoami" | jget user_id)
ROOM=$(post -H "Authorization: Bearer $TA" "$B/_matrix/client/v3/createRoom" -d '{"name":"stall"}' | jget room_id)
post -H "Authorization: Bearer $TA" "$B/_matrix/client/v3/rooms/$ROOM/invite" -d "{\"user_id\":\"$BIDB\"}" >/dev/null
post -H "Authorization: Bearer $TB" "$B/_matrix/client/v3/rooms/$ROOM/join" -d '{}' >/dev/null
[ -n "$ROOM" ] || { echo "room setup failed"; exit 2; }

# Fill the room so every /sync build walks a long timeline under the lock.
i=0
while [ $i -lt "$FILL" ]; do
	i=$((i+1))
	put -H "Authorization: Bearer $TA" "$B/_matrix/client/v3/rooms/$ROOM/send/$(msg_type)/fill$i" \
		-d "$(msg_body "fill$i" "fill $i")" >/dev/null
done

# One long-poll loop per client: rounds of /sync?since=..&timeout=30000, each round
# logged as "ROUND <tag> <ms> <tl> <next>", plus every event id the round carried.
sync_loop() {
	tag=$1; tok=$2
	FQ=$(filter_query)
	since=$(curlq -H "Authorization: Bearer $tok" "$B/_matrix/client/v3/sync?timeout=0$FQ" | jget next_batch)
	while :; do
		t0=$(date +%s)
		body=$(curlq -m 40 -H "Authorization: Bearer $tok" "$B/_matrix/client/v3/sync?since=$since&timeout=30000$FQ")
		t1=$(date +%s)
		nb=$(printf '%s' "$body" | jget next_batch)
		tl=$(printf '%s' "$body" | python3 -c 'import json,sys
d=json.load(sys.stdin)
r=d.get("rooms",{}).get("join",{})
print(sum(len(x.get("timeline",{}).get("events",[])) for x in r.values()))' 2>/dev/null)
		eph=$(printf '%s' "$body" | python3 -c 'import json,sys
d=json.load(sys.stdin)
r=d.get("rooms",{}).get("join",{})
print(sum(len(x.get("ephemeral",{}).get("events",[])) for x in r.values()))' 2>/dev/null)
		printf '%s\n' "$body" >>"$WORK/body.$tag"
		printf '%s' "$body" | grep -o '"event_id":"[^"]*"' | cut -d'"' -f4 >>"$WORK/events.$tag"
		echo "ROUND $tag $(( (t1-t0)*1000 )) ${tl:-err} $nb ${eph:-err}" >>"$WORK/rounds.log"
		[ -n "$nb" ] && since=$nb
		[ -f "$WORK/stop" ] && break
	done
}
: >"$WORK/rounds.log"
k=0
while [ $k -lt "$CLIENTS" ]; do
	k=$((k+1))
	if [ $((k % 2)) = 0 ]; then sync_loop "b$k" "$TB"; else sync_loop "a$k" "$TA"; fi &
	LOOPS="$LOOPS $!"
done
sleep 1

round=0
while [ $round -lt "$ROUNDS" ]; do
	round=$((round+1))
	M=$(put -H "Authorization: Bearer $TA" "$B/_matrix/client/v3/rooms/$ROOM/send/$(msg_type)/msg$round" \
		-d "$(msg_body "msg$round" "round $round")" | jget event_id)
	R=$(put -H "Authorization: Bearer $TA" "$B/_matrix/client/v3/rooms/$ROOM/redact/$M/red$round" -d '{}' | jget event_id)
	[ -n "$M" ] && [ -n "$R" ] || { echo "round $round: send/redact failed"; FAILS=$((FAILS+1)); continue; }
	seen_a=0; seen_b=0; waited=0
	while [ $waited -lt "$WAIT" ]; do
		sleep 1; waited=$((waited+1))
		grep -q -F "$R" "$WORK/events.a"* 2>/dev/null && seen_a=1
		grep -q -F "$R" "$WORK/events.b"* 2>/dev/null && seen_b=1
		[ $seen_a = 1 ] && [ $seen_b = 1 ] && break
	done
	if [ $seen_a = 1 ] && [ $seen_b = 1 ]; then
		echo "REDACTION round=$round delivered=ab after<=${waited}s event=$R"
	else
		echo "REDACTION round=$round delivered=a:$seen_a,b:$seen_b after=${waited}s event=$R"
		FAILS=$((FAILS+1))
	fi
done

touch "$WORK/stop"
for p in $LOOPS; do wait "$p" 2>/dev/null; done
LOOPS=""

echo "--- rounds with a 25s+ wait or an empty timeline ---"
awk '$3+0 >= 25000 || $4 == 0 {print}' "$WORK/rounds.log" | head -40
echo "REPRO verdict=$([ $FAILS -eq 0 ] && echo PASS || echo FAIL) rounds=$ROUNDS fails=$FAILS clients=$CLIENTS fill=$FILL work=$WORK"
[ "$FAILS" -eq 0 ]
