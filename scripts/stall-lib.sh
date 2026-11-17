#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/stall-lib.sh
# PURPOSE: Shared helpers of the node-on-a-data-copy rehearsal scripts: read one variable of a node env
#          file, pick the room whose journal is closest to its cap and the one with the largest journal,
#          and run one load client (login, join, send once per interval, hold a long-poll /sync).
#          Sourced, never run on its own.
# DEPENDENCIES: sh, curl, sed, awk, grep, wc; sudo only when SU is set
# PUBLIC_API: env_value, pick_room, pick_room_largest, client_loop, port_free, loopback_env (globals read: ENV_FILE, DATA_SRC, SU, PASSWORD,
#             ROOMLOG_CAP, ROOM_OVERRIDE, B, SENDI, ROOM, ROOM2; the caller defines die)
# END_AI_HEADER

# env_value:start
#   purpose: read one variable of the env file without printing the rest of it
#   input:   $1 variable name
#   output:  the value on stdout
#   sideEffects: none (sourced in a subshell)
# env_value:end
env_value() {
	( set -a; . "$ENV_FILE"; set +a; eval "printf '%s' \"\${$1:-}\"" )
}

# pick_room:start
#   purpose: choose the room to write into: the journal with the most lines still below the room-log cap
#   input:   ROOM_OVERRIDE, DATA_SRC, env file cap, ROOMLOG_CAP
#   output:  sets ROOM (room id) and ROOM_LINES; exit 2 when no room qualifies
#   sideEffects: reads journal files of the source data (through sudo when SU is set)
# pick_room:end
pick_room() {
	if [ -n "${ROOM_OVERRIDE:-}" ]; then ROOM=$ROOM_OVERRIDE; ROOM_LINES=0; return 0; fi
	cap=${ROOMLOG_CAP:-$(env_value MATRIX_HS_ROOMLOG_MAX_EVENTS)}
	[ -n "$cap" ] || die "no room-log cap in the env file and no ROOMLOG_CAP"
	best=$($SU sh -c 'cd "$1" && for f in *.jsonl; do case $f in *pdumeta*) continue;; esac; echo "$(wc -l < "$f") $f"; done' sh "$DATA_SRC/rooms" |
		awk -v c="$cap" '$1<c && $1>m{m=$1; f=$2} END{if(f!="") print m, f}')
	[ -n "$best" ] || die "no room journal below the cap"
	ROOM_LINES=${best%% *}
	ROOM=$(echo "${best#* }" | sed -e 's/\.jsonl$//' -e 's/%21/!/' -e 's/%3[aA]/:/g')
}

# pick_room_largest:start
#   purpose: choose a second room to write into: the journal with the most lines, whatever its size
#            relative to the cap. A room already over the cap is where the garbage-collection path runs
#            at once, and one with unresolvable events is where its input is least regular.
#   input:   DATA_SRC, ROOM (the room pick_room chose)
#   output:  sets ROOM2 to the largest room, or to empty when that is ROOM itself
#   sideEffects: reads journal files of the source data (through sudo when SU is set)
# pick_room_largest:end
pick_room_largest() {
	ROOM2=""
	big=$($SU sh -c 'cd "$1" && for f in *.jsonl; do case $f in *pdumeta*) continue;; esac; echo "$(wc -l < "$f") $f"; done' sh "$DATA_SRC/rooms" |
		awk '$1>m{m=$1; f=$2} END{if(f!="") print f}')
	[ -n "$big" ] || return 0
	big=$(echo "$big" | sed -e 's/\.jsonl$//' -e 's/%21/!/' -e 's/%3[aA]/:/g')
	[ "$big" = "$ROOM" ] || ROOM2=$big
}

# client_loop:start
#   purpose: one client: log in, join ROOM (clients with an even index use ROOM2 when it is set), send a message every SENDI s, and in a second loop
#            hold a long-poll /sync (timeout 30000) from the last next_batch
#   input:   $1 localpart, $2 index, $3 run dir, ROOM
#   output:  none (a token header file in the run dir, mode 0600)
#   sideEffects: HTTP requests to the node; runs until killed
# client_loop:end
client_loop() {
	u=$1; i=$2; d=$3; h="$d/hdr.$i"; seq=0
	[ -n "${ROOM2:-}" ] && [ $((i % 2)) -eq 0 ] && ROOM=$ROOM2
	enc=$(echo "$ROOM" | sed -e 's/!/%21/' -e 's/:/%3A/g')
	tok=$(curl -s -m 60 -X POST "$B/_matrix/client/v3/login" -H 'Content-Type: application/json' \
		-d "{\"type\":\"m.login.password\",\"identifier\":{\"type\":\"m.id.user\",\"user\":\"$u\"},\"password\":\"$PASSWORD\"}" |
		sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')
	[ -n "$tok" ] || { echo "login failed user=$i" >> "$d/clients.log"; return 1; }
	printf 'Authorization: Bearer %s\n' "$tok" > "$h"
	curl -s -m 60 -o /dev/null -X POST -H @"$h" -H 'Content-Type: application/json' -d '{}' \
		"$B/_matrix/client/v3/join/$enc"
	since=$(curl -s -m 120 -H @"$h" "$B/_matrix/client/v3/sync?timeout=0" |
		grep -o '"next_batch":"[^"]*"' | head -1 | cut -d'"' -f4)
	: > "$d/ready.$i"
	(
		while :; do
			seq=$((seq+1))
			curl -s -m 20 -o /dev/null -X PUT -H @"$h" -H 'Content-Type: application/json' \
				-d '{"msgtype":"m.text","body":"repro"}' \
				"$B/_matrix/client/v3/rooms/$enc/send/m.room.message/r$i-$$-$seq"
			sleep "$SENDI"
		done
	) &
	sp=$!
	trap 'kill $sp 2>/dev/null; exit 0' TERM INT
	while :; do
		n=$(curl -s -m 40 -H @"$h" "$B/_matrix/client/v3/sync?timeout=30000&since=$since" |
			grep -o '"next_batch":"[^"]*"' | head -1 | cut -d'"' -f4)
		[ -n "$n" ] && since=$n || sleep 1
	done
}

# port_free:start
#   purpose: tell whether anything still listens on the HTTP port or on the cluster port next to it
#   input:   PORT
#   output:  exit 0 when both are free
#   sideEffects: reads the socket table
# port_free:end
port_free() {
	! sockstat -46l 2>/dev/null | awk -v p=":$PORT" -v z=":$((PORT+1000))" 'index($0,p) || index($0,z){f=1} END{exit !f}'
}

# loopback_env:start
#   purpose: inside a subshell that has sourced the node env: force the listen addresses to loopback ports
#            derived from PORT, point the peer address at a closed port (the cluster gate stays armed), switch
#            the data dir to a copy and drop the hubd bridge; everything else of the env stays as it is
#   input:   $1 data dir, PORT, the sourced env
#   output:  exported MATRIX_HS_DATA_DIR, MATRIX_HS_LISTEN, MATRIX_HS_ZENOH_LISTEN, and MATRIX_HS_ZENOH_CONNECT only
#            when the env file sets it (never invented); MATRIX_HS_KEYS_PSK is a fresh random test value
#            when the sourced env has none (cluster mode refuses to start without one). The value goes
#            through a mode-600 temp file that is removed at once; it is never printed or logged.
#   sideEffects: changes the environment of the calling subshell only
# loopback_env:end
loopback_env() {
	_zl=${MATRIX_HS_ZENOH_LISTEN:-}
	_ls=${_zl%%/*}; case "$_zl" in */*) ;; *) _ls=tcp ;; esac
	_cc=${MATRIX_HS_ZENOH_CONNECT:-}; _cs=${_cc%%/*}; [ -n "$_cs" ] || _cs=$_ls
	unset MATRIX_HS_HUBD_QUEUES_DIR MATRIX_HS_HUBD_HUB_DIR
	if [ -z "${MATRIX_HS_KEYS_PSK:-}" ]; then
		_pf=$(umask 077; mktemp "${TMPDIR:-/tmp}/rehearse-psk.XXXXXX") || return 1
		(umask 077; head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n' >"$_pf")
		MATRIX_HS_KEYS_PSK=$(cat "$_pf"); rm -f "$_pf"
		export MATRIX_HS_KEYS_PSK
	fi
	export MATRIX_HS_DATA_DIR="$1" MATRIX_HS_LISTEN="127.0.0.1:$PORT"
	export MATRIX_HS_ZENOH_LISTEN="$_ls/127.0.0.1:$((PORT+1000))"
	# the peer address is injected only when the env file has one; without it none is set (and an inherited one is dropped)
	if [ -n "$_cc" ]; then
		export MATRIX_HS_ZENOH_CONNECT="$_cs/127.0.0.1:$((PORT+2000))"
	else
		unset MATRIX_HS_ZENOH_CONNECT
	fi
}
