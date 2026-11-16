#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/repro-http-stall.sh
# PURPOSE: Reproduce the "HTTP stops answering" incident: a node with its cluster gate armed and no
#          peer, 30 clients sending and long-polling /sync, a /versions probe every 5 s. Optionally
#          builds the candidate first and runs an older binary as a control that is expected to stall.
# DEPENDENCIES: sh, curl, awk, sed, cp, sockstat (or ss); cargo only when REPRO_SRC_DIR is set
# PUBLIC_API: script (env: REPRO_BIN or REPRO_SRC_DIR+REPRO_TARGET_DIR, REPRO_CONTROL_BIN,
#             REPRO_DATA_SRC, REPRO_WORK, REPRO_USER_PREFIX, REPRO_USER_PASSWORD, REPRO_PORT,
#             REPRO_SECONDS, REPRO_CONTROL_SECONDS, REPRO_CLIENTS, REPRO_BASE_ENV)
# END_AI_HEADER

# repro-http-stall.sh — one command: build (optional), run, verdict.
#
# Environment (no path has a built-in value):
#   REPRO_SRC_DIR / REPRO_TARGET_DIR  build the candidate from this checkout into this target dir
#                                     (cargo release, feature cluster); the result is the candidate
#   REPRO_BIN              candidate binary, used when REPRO_SRC_DIR is not set
#   REPRO_CONTROL_BIN      optional older binary; run after the candidate; it must time out or slow down (max >= 1 s)
#   REPRO_DATA_SRC         pristine data directory; every run works on a fresh copy
#   REPRO_WORK             scratch directory for copies, logs and the CSV
#   REPRO_USER_PREFIX      localpart prefix of the existing accounts to use as clients
#   REPRO_USER_PASSWORD    their password
#   REPRO_BASE_ENV         optional file of KEY=VALUE lines sourced for the node
#   REPRO_PORT             HTTP port on 127.0.0.1 (default 18431)
#   REPRO_SECONDS          candidate run length (default 900); REPRO_CONTROL_SECONDS (default 600)
#   REPRO_CLIENTS          number of clients (default 30)
#   REPRO_ROOMLOG_CAP      per-room event cap given to the node (default 100): a low cap makes the
#                          room-log collection run constantly, which is what the incident hit
#   REPRO_SEND_INTERVAL    seconds between sends of one client (default 1)
# Output: per run a line "RUN tag=... n=.. timeouts=.. max=.. csv=PATH", then the last line
#   REPRO verdict=PASS|FAIL n=<probes> timeouts=<k> max=<seconds>   (of the candidate)
# Exit: 0 when the candidate passes (all 200, no timeout, max < 2 s) and the control, if given,
#   stalled or slowed; 1 otherwise; 2 on a usage error. Listens on 127.0.0.1 only. Tokens are never printed.

set -u
umask 077

PORT=${REPRO_PORT:-18431}
SECS=${REPRO_SECONDS:-900}
CSECS=${REPRO_CONTROL_SECONDS:-600}
NCLI=${REPRO_CLIENTS:-30}
CAP=${REPRO_ROOMLOG_CAP:-100}
SENDI=${REPRO_SEND_INTERVAL:-1}
B="http://127.0.0.1:$PORT"
SRV_PID=""
CLI_PIDS=""

die() { echo "repro-http-stall: $*" >&2; exit 2; }

for _v in REPRO_DATA_SRC REPRO_WORK REPRO_USER_PREFIX REPRO_USER_PASSWORD; do
	eval "_x=\${$_v:-}"
	[ -n "$_x" ] || die "$_v is required"
done
[ -d "$REPRO_DATA_SRC" ] || die "REPRO_DATA_SRC is not a directory"
mkdir -p "$REPRO_WORK" || die "cannot create REPRO_WORK"

# build_candidate:start
#   purpose: build the candidate binary from REPRO_SRC_DIR when it is set
#   input:   REPRO_SRC_DIR, REPRO_TARGET_DIR
#   output:  sets BIN; exit 2 on a build failure
#   sideEffects: cargo writes under REPRO_TARGET_DIR; log in REPRO_WORK/build.log
# build_candidate:end
build_candidate() {
	if [ -n "${REPRO_SRC_DIR:-}" ]; then
		[ -n "${REPRO_TARGET_DIR:-}" ] || die "REPRO_TARGET_DIR is required with REPRO_SRC_DIR"
		(cd "$REPRO_SRC_DIR" && CARGO_TARGET_DIR=$REPRO_TARGET_DIR \
			cargo build --release --offline -j 6 --features cluster --bin matrix-hs) \
			>"$REPRO_WORK/build.log" 2>&1 || die "build failed, see build.log in REPRO_WORK"
		BIN=$REPRO_TARGET_DIR/release/matrix-hs
	else
		BIN=${REPRO_BIN:-}
	fi
	[ -n "$BIN" ] && [ -x "$BIN" ] || die "no candidate binary (REPRO_BIN or REPRO_SRC_DIR)"
}

# port_free:start
#   purpose: tell whether anything still listens on the repro port
#   input:   PORT
#   output:  exit 0 when free
#   sideEffects: none
# port_free:end
port_free() {
	! sockstat -46l 2>/dev/null | awk -v p=":$PORT" 'index($0,p){f=1} END{exit !f}'
}

# stop_all:start
#   purpose: stop the node and all client loops of the current run, by pid only
#   input:   SRV_PID, CLI_PIDS
#   output:  none
#   sideEffects: kills own child processes, waits for them
# stop_all:end
stop_all() {
	for p in $CLI_PIDS; do kill "$p" 2>/dev/null; done
	[ -n "$SRV_PID" ] && kill "$SRV_PID" 2>/dev/null
	for p in $CLI_PIDS $SRV_PID; do wait "$p" 2>/dev/null; done
	CLI_PIDS=""; SRV_PID=""
}
trap 'stop_all; exit 1' INT TERM

# client_loop:start
#   purpose: one client: log in, send a message every REPRO_SEND_INTERVAL s in one joined room, and in a second
#            loop hold a long-poll /sync (timeout 30000) from the last next_batch
#   input:   $1 localpart, $2 index, $3 run dir
#   output:  none (a token file in the run dir, mode 0600)
#   sideEffects: HTTP requests to the node; runs until killed
# client_loop:end
client_loop() {
	u=$1; i=$2; d=$3; h="$d/hdr.$i"; seq=0
	tok=$(curl -s -m 60 -X POST "$B/_matrix/client/v3/login" -H 'Content-Type: application/json' \
		-d "{\"type\":\"m.login.password\",\"identifier\":{\"type\":\"m.id.user\",\"user\":\"$u\"},\"password\":\"$REPRO_USER_PASSWORD\"}" |
		sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')
	[ -n "$tok" ] || { echo "login failed user=$i" >> "$d/clients.log"; return 1; }
	printf 'Authorization: Bearer %s\n' "$tok" > "$h"
	room=$(curl -s -m 60 -H @"$h" "$B/_matrix/client/v3/joined_rooms" | sed -n 's/.*"\(![^"]*\)".*/\1/p' | head -1)
	[ -n "$room" ] || room=$(curl -s -m 60 -X POST -H @"$h" -H 'Content-Type: application/json' -d '{}' \
		"$B/_matrix/client/v3/createRoom" | sed -n 's/.*"room_id":"\([^"]*\)".*/\1/p')
	[ -n "$room" ] || { echo "no room user=$i" >> "$d/clients.log"; return 1; }
	since=$(curl -s -m 120 -H @"$h" "$B/_matrix/client/v3/sync?timeout=0" |
		sed -n 's/.*"next_batch":"\([^"]*\)".*/\1/p')
	: > "$d/ready.$i"
	(
		while :; do
			seq=$((seq+1))
			curl -s -m 20 -o /dev/null -X PUT -H @"$h" -H 'Content-Type: application/json' \
				-d '{"msgtype":"m.text","body":"repro"}' \
				"$B/_matrix/client/v3/rooms/$room/send/m.room.message/r$i-$$-$seq"
			sleep "$SENDI"
		done
	) &
	sp=$!
	trap 'kill $sp 2>/dev/null; exit 0' TERM INT
	while :; do
		n=$(curl -s -m 40 -H @"$h" "$B/_matrix/client/v3/sync?timeout=30000&since=$since" |
			sed -n 's/.*"next_batch":"\([^"]*\)".*/\1/p')
		[ -n "$n" ] && since=$n || sleep 1
	done
}

# one_run:start
#   purpose: run one binary for N seconds under load and probe /versions every 5 s
#   input:   $1 tag, $2 binary, $3 seconds
#   output:  prints "RUN ..."; sets RUN_N, RUN_TO, RUN_MAX, RUN_CSV
#   sideEffects: fresh data copy, node process on 127.0.0.1:PORT, client processes, CSV file;
#                everything is stopped by pid before it returns
# one_run:end
one_run() {
	tag=$1; bin=$2; secs=$3
	port_free || die "port $PORT is busy before the run"
	rd="$REPRO_WORK/run-$tag"; rm -rf "$rd"; mkdir -p "$rd"
	cp -a "$REPRO_DATA_SRC" "$rd/data" || die "data copy failed"
	RUN_CSV="$rd/probes.csv"; echo "epoch,code,time_total" > "$RUN_CSV"
	(
		if [ -n "${REPRO_BASE_ENV:-}" ]; then set -a; . "$REPRO_BASE_ENV"; set +a; fi
		# peer never started: connect target is a closed local port, so the grow-set gate is armed
		# and the node keeps dialing an absent peer.
		MATRIX_HS_DATA_DIR="$rd/data" MATRIX_HS_LISTEN="127.0.0.1:$PORT" \
		MATRIX_HS_NODE_ID="repro-a" \
		MATRIX_HS_TIMELINE_MAX_EVENTS="$CAP" MATRIX_HS_ROOMLOG_MAX_EVENTS="$CAP" \
		MATRIX_HS_ZENOH_LISTEN="tcp/127.0.0.1:$((PORT+1000))" \
		MATRIX_HS_ZENOH_CONNECT="tcp/127.0.0.1:$((PORT+2000))" \
		MATRIX_HS_ZENOH_SCOUTING=off \
		exec "$bin"
	) >"$rd/node.log" 2>&1 &
	SRV_PID=$!
	t=0
	while [ $t -lt 300 ]; do
		c=$(curl -s -o /dev/null -m 2 -w '%{http_code}' "$B/_matrix/client/versions" 2>/dev/null)
		[ "$c" = 200 ] && break
		kill -0 "$SRV_PID" 2>/dev/null || { stop_all; die "node died on start ($tag)"; }
		sleep 1; t=$((t+1))
	done
	[ "$c" = 200 ] || { stop_all; die "node did not come up ($tag)"; }
	ul=$(grep -o "\"localpart\":\"$REPRO_USER_PREFIX[0-9]*\"" "$rd/data/accounts.jsonl" | cut -d'"' -f4 | sort -u | head -"$NCLI")
	i=0
	for u in $ul; do
		i=$((i+1))
		client_loop "$u" "$i" "$rd" >/dev/null 2>&1 &
		CLI_PIDS="$CLI_PIDS $!"
	done
	# Warm-up: the login burst (password hashing) is not the scenario; probing starts once every
	# client that can log in has finished its setup and entered the loop (at most 180 s).
	t=0
	while [ $t -lt 180 ]; do
		[ "$(ls "$rd" | grep -c '^ready\.')" -ge "$i" ] && break
		sleep 1; t=$((t+1))
	done
	end=$(( $(date +%s) + secs ))
	while [ "$(date +%s)" -lt "$end" ]; do
		r=$(curl -s -o /dev/null -m 5 -w '%{http_code} %{time_total}' "$B/_matrix/client/versions" 2>/dev/null)
		[ -n "$r" ] || r="000 5"
		echo "$(date +%s),${r% *},${r#* }" >> "$RUN_CSV"
		sleep 5
	done
	stop_all
	sleep 2
	port_free || echo "warning: port $PORT still busy after run $tag" >&2
	eval "$(awk -F, 'NR>1{n++; if($2!="200")k++; if($3+0>m)m=$3+0} END{printf "RUN_N=%d RUN_TO=%d RUN_MAX=%.3f", n, k, m}' "$RUN_CSV")"
	echo "RUN tag=$tag n=$RUN_N timeouts=$RUN_TO max=$RUN_MAX csv=$RUN_CSV"
}

build_candidate
rc=0
one_run candidate "$BIN" "$SECS"
cn=$RUN_N; ct=$RUN_TO; cm=$RUN_MAX
verdict=PASS
[ "$cn" -gt 0 ] && [ "$ct" -eq 0 ] && awk -v m="$cm" 'BEGIN{exit !(m<2)}' || verdict=FAIL
if [ -n "${REPRO_CONTROL_BIN:-}" ]; then
	[ -x "$REPRO_CONTROL_BIN" ] || die "REPRO_CONTROL_BIN is not executable"
	one_run control "$REPRO_CONTROL_BIN" "$CSECS"
	if [ "$RUN_TO" -eq 0 ] && awk -v m="$RUN_MAX" 'BEGIN{exit !(m<1)}'; then
		echo "control neither timed out nor slowed down (max < 1 s): the scenario does not catch the bug" >&2
		verdict=FAIL
	fi
fi
echo "REPRO verdict=$verdict n=$cn timeouts=$ct max=$cm"
[ "$verdict" = PASS ]
