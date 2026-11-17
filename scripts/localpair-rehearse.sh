#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/localpair-rehearse.sh
# PURPOSE: Rehearse the whole two-node sequence on one machine, without any secret of a live service:
#          pair-up (local pair) -> SERVER_NAME check -> growset convergence -> short two-node soak ->
#          pair-down with purge. One verdict line per stage and one final line.
# DEPENDENCIES: sh, curl, jq, awk, sudo, sibling scripts pair-up.sh, pair-down.sh, soak-gen.sh,
#          growset-converge-check.sh, stand-soak-watch.sh
# PUBLIC_API: script (env: PAIR_* as for pair-up.sh local mode, REH_WORK, REH_LOAD_S, REH_QUIET_S,
#             REH_CONV_WAIT_S, REH_SOAK_S, REH_MIN_RATE_S, REH_MAX_RSS_MIB_H, REH_MAX_CPU_S_H,
#             REH_UP_CMD, REH_DOWN_CMD, REH_GEN_CMD, REH_CONVERGE_CMD, REH_WATCH_CMD)
#             lines: UP, SERVERNAME, CONVERGE, SOAK, DOWN, and the last line LOCALPAIR-REHEARSAL
# END_AI_HEADER

# localpair-rehearse.sh — local two-node rehearsal. The node environment, ports and secrets are made by
# pair-up.sh (PAIR_LOCAL=1); this script only needs the same PAIR_* variables and drives the nodes
# through their client HTTP API on 127.0.0.1.
#   REH_WORK            evidence dir (default: <parent of PAIR_DIR>/localpair-run)
#   REH_LOAD_S (120)    seconds of load before the convergence check
#   REH_QUIET_S (60)    quiet seconds after the load, before the first check
#   REH_CONV_WAIT_S (420) how long the check is repeated (every 15 s) before it counts as FAIL
# Defaults 420 s for join and check: with the default catch-up interval (300 s) a room made on A reaches a clean B only by the periodic catch-up (measured: the join by room id failed for 120 s).
#   REH_SEE_S (420)      seconds a node gets to show an event sent on the other; REH_JOIN_S (420) for the join by room id
#   REH_SOAK_S (720)    seconds of the soak stage
#   REH_MIN_RATE_S (300) SOAK_MIN_RATE_S for the soak stage (growth rates judged after this window)
#   REH_MAX_RSS_MIB_H (4000)  REH_MAX_CPU_S_H (7200)  soak thresholds
#   REH_CONVERGE_SKIP (accounts.jsonl)  node-local files left out of the comparison (nodes do not replicate accounts)
#   REH_MAX_LOG_MB (500)  REH_MAX_DISK_PCT (85)  guard: the run is stopped (pair purged) when a node log grows past
#                       this size or root usage reaches the percentage
#   REH_*_CMD           replace a step by another command (self-test); words are split
# Both nodes start CLEAN (empty data dirs, own key, own server name); nothing of the stand is read or copied
# (PAIR_STAND_DATA is not used). Convergence is judged only on events made during the run, on both sides.
# Every stage runs even when an earlier one failed, except that nothing runs without a node pair.
# The pair is always stopped and purged at the end. Only the pids in the pidfiles are signalled.
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
for _v in PAIR_DIR PAIR_STAND_PID PAIR_STAND_SHA_PREFIX PAIR_USER PAIR_STAND_ZENOH_PORT; do
	eval "_x=\${$_v:-}"; [ -n "$_x" ] || { echo "LOCALPAIR-REHEARSAL FAIL usage: $_v is required"; exit 2; }
done
export PAIR_LOCAL=1
W=${REH_WORK:-$(dirname "$PAIR_DIR")/localpair-run}
LOAD_S=${REH_LOAD_S:-120}; QUIET_S=${REH_QUIET_S:-60}; CONV_WAIT_S=${REH_CONV_WAIT_S:-420}
SEE_S=${REH_SEE_S:-420}; JOIN_S=${REH_JOIN_S:-420}
SOAK_S=${REH_SOAK_S:-720}; MIN_RATE=${REH_MIN_RATE_S:-300}
UP_CMD=${REH_UP_CMD:-sh $HERE/pair-up.sh}
DOWN_CMD=${REH_DOWN_CMD:-sh $HERE/pair-down.sh}
GEN_CMD=${REH_GEN_CMD:-sh $HERE/soak-gen.sh}
CONV_CMD=${REH_CONVERGE_CMD:-}
WATCH_CMD=${REH_WATCH_CMD:-sh $HERE/stand-soak-watch.sh}
mkdir -p "$W" || exit 2
# a run never reuses users or tokens of an earlier one
rm -rf "$W"/gena "$W"/genb "$W"/soak
# a run never reuses state: generators and soak state are wiped above, users carry a per-run random suffix
# accounts.jsonl is node-local by design: see the rationale in growset-converge-check.sh (docs/WIRE.md section 3.1 and 5.4, docs/node-identity-tofu.md:68)
CONV_SKIP=${REH_CONVERGE_SKIP:-accounts.jsonl}
HDR="$W/.hdr"
GENPIDS=""
R_UP=FAIL; R_SN=FAIL; R_CV=FAIL; R_SK=FAIL; R_DN=FAIL

# stop_gens:start
#   purpose: stop the load generators this script started (own pids only)
#   input:   GENPIDS
#   output:  none
#   sideEffects: kill on those pids, waits for them
# stop_gens:end
stop_gens() {
	[ -z "${GUARDPID:-}" ] || { kill "$GUARDPID" 2>/dev/null; GUARDPID=""; }
	[ -z "${WP:-}" ] || kill "$WP" 2>/dev/null
	for _g in $GENPIDS; do kill "$_g" 2>/dev/null; wait "$_g" 2>/dev/null; done
	GENPIDS=""
}

# finish:start
#   purpose: stop load, stop and purge the pair, print the DOWN and final lines, exit
#   input:   R_* results
#   output:  lines on stdout; never returns
#   sideEffects: runs the pair-down command with PAIR_PURGE=1
# finish:end
finish() {
	stop_gens
	rm -f "$HDR"
	if PAIR_PURGE=1 $DOWN_CMD >"$W/down.out" 2>&1; then R_DN=PASS; fi
	echo "DOWN $R_DN"
	_v=PASS
	for _r in $R_UP $R_SN $R_CV $R_SK $R_DN; do [ "$_r" = PASS ] || _v=FAIL; done
	echo "LOCALPAIR-REHEARSAL $_v up=$R_UP servername=$R_SN converge=$R_CV soak=$R_SK down=$R_DN"
	[ "$_v" = PASS ]; exit $?
}
trap 'finish' INT TERM

# call:start
#   purpose: one HTTP call to a node; never exits
#   input:   $1 method, $2 base url, $3 path, $4 token or empty, $5 json body or empty
#   output:  sets CODE (status or curl:<rc>) and BODY
#   sideEffects: one request; the token goes through a 0600 header file, not the command line
# call:end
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
#   purpose: register a user (two-step dummy auth) and return its token; retries while the node holds
#            grow-set writes after its start (HTTP 503), for up to JOIN_S seconds
#   input:   $1 base url, $2 user name
#   output:  token on stdout, empty on failure; the last HTTP code is left in $W/.regcode
#   sideEffects: creates an account on that node
# register:end
register() {
	_pw=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n'); _w=0; _tk=""; _k=0
	while [ -z "$_tk" ] && [ "$_w" -le "$JOIN_S" ]; do
		# a fresh name per attempt: a timed-out attempt may still have created its account
		_k=$((_k + 1)); _un="$2$_k"
		call POST "$1" /_matrix/client/v3/register "" "{\"username\":\"$_un\",\"password\":\"$_pw\"}"
		_s=$(printf '%s' "$BODY" | jq -r '.session // empty' 2>/dev/null)
		if [ -n "$_s" ]; then
			call POST "$1" /_matrix/client/v3/register "" \
				"{\"username\":\"$_un\",\"password\":\"$_pw\",\"auth\":{\"type\":\"m.login.dummy\",\"session\":\"$_s\"}}"
		fi
		_tk=$(printf '%s' "$BODY" | jq -r '.access_token // empty' 2>/dev/null)
		[ -n "$_tk" ] || { sleep 5; _w=$((_w + 5)); }
	done
	echo "$CODE" > "$W/.regcode"
	printf '%s' "$_tk"
}

# send_msg:start
#   purpose: send one m.room.message text event
#   input:   $1 base url, $2 token, $3 room id, $4 text
#   output:  returns 0 on HTTP 200
#   sideEffects: one event on that node
# send_msg:end
send_msg() {
	call PUT "$1" "/_matrix/client/v3/rooms/$3/send/m.room.message/reh-$(date +%s)-$$-$(od -An -N3 -tx1 /dev/urandom | tr -d " \n")" "$2" \
		"{\"msgtype\":\"m.text\",\"body\":\"$4\"}"
}

# sees_msg:start
#   purpose: wait until a node's room history shows an event body
#   input:   $1 base url, $2 token, $3 room id, $4 text, $5 max seconds
#   output:  returns 0 when seen
#   sideEffects: repeated GET of /messages
# sees_msg:end
sees_msg() {
	_si=0
	while [ "$_si" -lt "$5" ]; do
		if call GET "$1" "/_matrix/client/v3/rooms/$3/messages?dir=b&limit=100" "$2" &&
			printf '%s' "$BODY" | jq -e --arg b "$4" '[.chunk[]? | select(.content.body == $b)] | length > 0' >/dev/null 2>&1; then
			return 0
		fi
		_si=$((_si + 3)); sleep 3
	done
	return 1
}

# stage_servername:start
#   purpose: user and room on A, B joins by room id, events from both sides seen on both nodes
#   input:   URL_A, URL_B
#   output:  prints the SERVERNAME line, sets R_SN
#   sideEffects: creates two accounts, one room and two events
# stage_servername:end
stage_servername() {
	_tag=$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')
	_d="stage=register-a"
	TA=$(register "$URL_A" "reh_a_$_tag")
	if [ -n "$TA" ]; then
		_d="stage=create-room"
		call POST "$URL_A" /_matrix/client/v3/createRoom "$TA" "{\"name\":\"reh-$_tag\",\"preset\":\"public_chat\"}"
		RID=$(printf '%s' "$BODY" | jq -r '.room_id // empty' 2>/dev/null)
	fi
	if [ -n "${RID:-}" ]; then
		_d="stage=register-b"
		TB=$(register "$URL_B" "reh_b_$_tag")
	fi
	if [ -n "${TB:-}" ]; then
		_d="stage=join-b room_id=$RID"
		_i=0
		until call POST "$URL_B" "/_matrix/client/v3/join/$RID" "$TB" '{}'; do
			_i=$((_i + 5)); [ "$_i" -lt "$JOIN_S" ] || break; sleep 5
		done
		[ "$_i" -lt "$JOIN_S" ] && _d="stage=a-to-b"
	fi
	case $_d in "stage=a-to-b")
		send_msg "$URL_A" "$TA" "$RID" "from-a-$_tag" && sees_msg "$URL_B" "$TB" "$RID" "from-a-$_tag" "$SEE_S" && sees_msg "$URL_A" "$TA" "$RID" "from-a-$_tag" "$SEE_S" && _d="stage=b-to-a"
		;;
	esac
	case $_d in "stage=b-to-a")
		send_msg "$URL_B" "$TB" "$RID" "from-b-$_tag" && sees_msg "$URL_A" "$TA" "$RID" "from-b-$_tag" "$SEE_S" && sees_msg "$URL_B" "$TB" "$RID" "from-b-$_tag" "$SEE_S" && _d=ok
		;;
	esac
	if [ "$_d" = ok ]; then
		R_SN=PASS
		echo "SERVERNAME PASS server_names=node-a.test,node-b.test room_domain=${RID#*:} b_joined_by_room_id=ok a_to_b=ok b_to_a=ok"
	else
		echo "SERVERNAME FAIL failed_at=$_d reg_http=$(cat "$W/.regcode" 2>/dev/null || echo none)"
	fi
	TA=""; TB=""; RID=""
}

# stage_converge:start
#   purpose: load both nodes, wait for quiescence, compare the data dirs
#   input:   URL_A, URL_B, DATA_A, DATA_B
#   output:  prints the CONVERGE line, sets R_CV
#   sideEffects: two soak-gen processes for LOAD_S seconds
# stage_converge:end
stage_converge() {
	for _n in a b; do
		eval "_u=\$URL_$(echo $_n | tr a-z A-Z)"
		$GEN_CMD --endpoint "$_u" --run-dir "$W/gen$_n" --users 3 --rooms 2 --rate 30 --duration "$LOAD_S" >"$W/gen$_n.out" 2>&1 &
		GENPIDS="$GENPIDS $!"
	done
	for _g in $GENPIDS; do wait "$_g" 2>/dev/null; done
	GENPIDS=""
	sleep "$QUIET_S"
	_t0=$(date +%s); _line=""
	while :; do
		# sudo resets the environment, so the skip list is handed over through env(1), not as a prefix assignment
		if [ -n "$CONV_CMD" ]; then _line=$(CONVERGE_SKIP="$CONV_SKIP" $CONV_CMD "$DATA_A" "$DATA_B" 2>&1 | tail -n 1)
		else _line=$(sudo env "CONVERGE_SKIP=$CONV_SKIP" sh "$HERE/growset-converge-check.sh" "$DATA_A" "$DATA_B" 2>&1 | tail -n 1); fi
		case $_line in "CONVERGE PASS"*) R_CV=PASS; break ;; esac
		[ $(( $(date +%s) - _t0 )) -lt "$CONV_WAIT_S" ] || break
		sleep 15
	done
	case $_line in CONVERGE*) echo "$_line" ;; *) echo "CONVERGE FAIL no result line from the check" ;; esac
}

# stage_soak:start
#   purpose: steady load on both nodes while the two-node soak watch runs
#   input:   ports, pid files, REH_* thresholds
#   output:  prints the SOAK line, sets R_SK
#   sideEffects: two soak-gen processes, the watch; files under $W/soak
# stage_soak:end
stage_soak() {
	for _n in a b; do
		eval "_u=\$URL_$(echo $_n | tr a-z A-Z)"
		$GEN_CMD --endpoint "$_u" --run-dir "$W/gen$_n" --users 3 --rooms 2 --rate 12 --duration 0 >>"$W/gen$_n.out" 2>&1 &
		GENPIDS="$GENPIDS $!"
	done
	printf '#!/bin/sh\nprintf "%%s\\n" "$*" >> "%s/alerts.txt"\n' "$W" > "$W/send.sh"; chmod 700 "$W/send.sh"
	rm -rf "$W/soak"
	SOAK_PID_FILE="$PAIR_DIR/a/pid" SOAK_URL="$URL_A" SOAK_JOURNAL="$PAIR_DIR/a/log" SOAK_WORK="$W/soak" \
	SOAK_PEER_PID_FILE="$PAIR_DIR/b/pid" SOAK_PEER_URL="$URL_B" SOAK_PEER_JOURNAL="$PAIR_DIR/b/log" \
	SOAK_PEER_LISTEN_EXPECT="127.0.0.1:$HB 127.0.0.1:$ZB" SOAK_LISTEN_EXPECT="127.0.0.1:$HA 127.0.0.1:$ZA" \
	SOAK_DURATION_S="$SOAK_S" SOAK_SAMPLE_S=30 SOAK_MIN_RATE_S="$MIN_RATE" SOAK_SUDO=1 \
	SOAK_MAX_RSS_MIB_H="${REH_MAX_RSS_MIB_H:-4000}" SOAK_MAX_CPU_S_H="${REH_MAX_CPU_S_H:-7200}" SOAK_MAX_CONSEC=6 \
	SOAK_QUEUE=rehearse SOAK_FROM=localpair-rehearse SOAK_SEND_CMD="$W/send.sh" SOAK_REPEAT_S=600 \
		$WATCH_CMD >"$W/soak.out" 2>&1 &
	WP=$!
	wait "$WP"
	stop_gens
	_line=$(tail -n 1 "$W/soak.out")
	case $_line in
		"SOAK verdict=PASS "*) R_SK=PASS; echo "SOAK PASS ${_line#SOAK }" ;;
		"SOAK verdict="*) echo "SOAK FAIL ${_line#SOAK }" ;;
		*) echo "SOAK FAIL no verdict line from the watch" ;;
	esac
}

# guard:start
#   purpose: background loop; stops the run through the INT/TERM trap when a node log or the disk grows too much
#   input:   $1 pid of this script
#   output:  one GUARD line on stdout before it stops the run
#   sideEffects: signals only the given pid
# guard:end
guard() {
	while :; do
		sleep 15
		_mb=$(sudo du -sk "$PAIR_DIR/a/log" "$PAIR_DIR/b/log" 2>/dev/null | awk '$1>m{m=$1} END{printf "%d", m/1024}')
		_pc=$(df -k "$W" | awk 'NR==2{printf "%.2f", $3*100/($3+$4)}')
		if [ "${_mb:-0}" -gt "${REH_MAX_LOG_MB:-500}" ] || awk -v p="${_pc:-0}" -v l="${REH_MAX_DISK_PCT:-85}" 'BEGIN{exit !(p>=l)}'; then
			echo "GUARD stop log_mb=${_mb:-0} disk_pct=${_pc:-0}"
			kill -TERM "$1"; return 0
		fi
	done
}
guard $$ &
GUARDPID=$!
echo "UP starting local pair (two clean nodes, empty data dirs)"
if $UP_CMD >"$W/up.out" 2>&1; then
	_lp=$(grep '^LOCALPAIR ' "$W/up.out" | tail -n 1)
	HA=$(echo "$_lp" | sed -n 's/.*a_http=\([0-9]*\).*/\1/p'); ZA=$(echo "$_lp" | sed -n 's/.*a_zenoh=\([0-9]*\).*/\1/p')
	HB=$(echo "$_lp" | sed -n 's/.*b_http=\([0-9]*\).*/\1/p'); ZB=$(echo "$_lp" | sed -n 's/.*b_zenoh=\([0-9]*\).*/\1/p')
	if [ -n "$HA" ] && [ -n "$HB" ] && [ -n "$ZA" ] && [ -n "$ZB" ]; then R_UP=PASS; fi
fi
if [ "$R_UP" != PASS ]; then
	echo "UP FAIL $(tail -n 1 "$W/up.out" 2>/dev/null)"
	finish
fi
echo "UP PASS a_http=$HA a_zenoh=$ZA b_http=$HB b_zenoh=$ZB"
URL_A="http://127.0.0.1:$HA"; URL_B="http://127.0.0.1:$HB"
DATA_A="$PAIR_DIR/a/data"; DATA_B="$PAIR_DIR/b/data"

stage_servername
stage_converge
stage_soak
finish
