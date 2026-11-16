#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/rehearse-switch.sh
# PURPOSE: Rehearse switching a running node to a new binary, on a COPY of its data and on loopback only.
#          One command does: fresh data copy, old binary up, load clients, a test account with a few
#          messages, switch (SIGTERM, drain, SIGKILL if still alive, new binary up on the same data and env,
#          peer unreachable so the cluster gate stays armed), a timed acceptance window (/versions probes,
#          login of the existing account, history, listeners), then rollback to the old binary and the same
#          checks, then cleanup. One verdict line.
# DEPENDENCIES: sh, curl, awk, sed, grep, od, tr, cp, ps, sockstat; sudo only for REHEARSE_DATA_SUDO=1;
#          sibling file stall-lib.sh
# PUBLIC_API: script (env: REHEARSE_OLD_BIN, REHEARSE_NEW_BIN, REHEARSE_DATA_SRC, REHEARSE_ENV_FILE,
#             REHEARSE_WORK, REHEARSE_USER_PREFIX, REHEARSE_USER_PASSWORD, REHEARSE_DATA_SUDO,
#             REHEARSE_PORT, REHEARSE_CLIENTS, REHEARSE_SEND_INTERVAL, REHEARSE_ACCEPT_SECONDS,
#             REHEARSE_DRAIN_SECONDS, REHEARSE_ROOM, REHEARSE_KEEP_DATA)
# END_AI_HEADER

# rehearse-switch.sh — the switch rehearsal in one command.
#
# Environment (no path has a built-in value; required ones are marked *):
#   REHEARSE_OLD_BIN *       binary that is running before the switch (also the rollback target)
#   REHEARSE_NEW_BIN *       binary to switch to
#   REHEARSE_DATA_SRC *      pristine data directory; the run works on a fresh copy of it
#   REHEARSE_ENV_FILE *      KEY=VALUE file of the node environment; used unchanged for both binaries
#                            except that listen/peer addresses and the data dir are forced to loopback
#                            ports and to the copy (the URL scheme of the cluster addresses is kept)
#   REHEARSE_WORK *          scratch directory for the copy, logs and CSV
#   REHEARSE_USER_PREFIX *   localpart prefix of the existing accounts used as load clients
#   REHEARSE_USER_PASSWORD * their password
#   REHEARSE_DATA_SUDO      1 when REHEARSE_DATA_SRC is readable only through sudo
#   REHEARSE_PORT           HTTP port on 127.0.0.1 (default 18461); cluster listener PORT+1000, the closed
#                           peer address PORT+2000
#   REHEARSE_CLIENTS        number of load clients (default 50); REHEARSE_SEND_INTERVAL (default 1 s)
#   REHEARSE_ACCEPT_SECONDS length of the acceptance window (default 600), probes every 5 s, 5 s timeout
#   REHEARSE_DRAIN_SECONDS  wait after SIGTERM before SIGKILL (default 10)
#   REHEARSE_ROOM           room the load clients write into. Default: BOTH the room whose journal is closest
#                           below the room-log cap and the room with the largest journal; the clients split
#                           between them (even-numbered ones write to the largest). Set it to force one room.
#   REHEARSE_KEEP_DATA      1 keeps the data copy
# Output: progress lines "STEP ...", then the last line
#   REHEARSE verdict=PASS|FAIL new_sha=<12 hex> probes=n timeouts=k max=s login=ok|fail history=ok|fail
#            reg=ok|fail reg_new=<http code> reg_rb=<http code> reg_new_wait_s=<s> reg_rb_wait_s=<s>
#            stop_s=s rollback_s=s switch_s=s listen=ok|fail kills=a,b panics=n old_panics=n [reason=...]
#   (panics = panics in the new binary's log, decides the verdict; old_panics = the replaced/rollback binary, informational)
# Exit: 0 on PASS, 1 on FAIL, 2 on a usage error. Listens on 127.0.0.1 only. Tokens and the test password
#   are never printed.

set -u
umask 077

PORT=${REHEARSE_PORT:-18461}
NCLI=${REHEARSE_CLIENTS:-50}
SENDI=${REHEARSE_SEND_INTERVAL:-1}
ASECS=${REHEARSE_ACCEPT_SECONDS:-600}
DRAIN=${REHEARSE_DRAIN_SECONDS:-10}
B="http://127.0.0.1:$PORT"
SU=""
[ "${REHEARSE_DATA_SUDO:-0}" = 1 ] && SU="sudo"
SRV_PID=""
CLI_PIDS=""
WORK=${REHEARSE_WORK:-}
DDIR=""
NEW_SHA="-"
N=0; TO=0; MAX=0
LOGIN=fail; HIST=fail; LISTEN=fail; REG_NEW=fail; REG_RB=fail; REGC_NEW=-; REGC_RB=-; REGW_NEW=0; REGW_RB=0; LABEL=$(date +%s)
STOP_S=-; RB_S=-; SW_S=-; KILLS_OLD=0; KILLS_NEW=0; PANICS=0
STOP_KILLED=0
TSTEP=

die() { echo "rehearse-switch: $*" >&2; exit 2; }

for _v in REHEARSE_OLD_BIN REHEARSE_NEW_BIN REHEARSE_DATA_SRC REHEARSE_ENV_FILE REHEARSE_WORK \
	REHEARSE_USER_PREFIX REHEARSE_USER_PASSWORD; do
	eval "_x=\${$_v:-}"
	[ -n "$_x" ] || die "$_v is required"
done
[ -d "$REHEARSE_DATA_SRC" ] || die "REHEARSE_DATA_SRC is not a directory"
[ -r "$REHEARSE_ENV_FILE" ] || die "REHEARSE_ENV_FILE is not readable"
[ -x "$REHEARSE_OLD_BIN" ] || die "REHEARSE_OLD_BIN is not executable"
[ -x "$REHEARSE_NEW_BIN" ] || die "REHEARSE_NEW_BIN is not executable"
mkdir -p "$WORK" || die "cannot create REHEARSE_WORK"

ENV_FILE=$REHEARSE_ENV_FILE; DATA_SRC=$REHEARSE_DATA_SRC; PASSWORD=$REHEARSE_USER_PASSWORD
ROOMLOG_CAP=""; ROOM_OVERRIDE=${REHEARSE_ROOM:-}; ROOM2=""
. "$(dirname "$0")/stall-lib.sh"

# node_alive:start
#   purpose: tell whether the node process of this run still runs (a zombie counts as gone)
#   input:   SRV_PID
#   output:  exit 0 when alive
#   sideEffects: none
# node_alive:end
node_alive() {
	[ -n "$SRV_PID" ] || return 1
	_s=$(ps -o stat= -p "$SRV_PID" 2>/dev/null | tr -d ' ')
	[ -n "$_s" ] || return 1
	case "$_s" in Z*) return 1 ;; esac
	return 0
}

# start_node:start
#   purpose: start one binary on the data copy with the shared env, loopback listeners and a closed peer port
#   input:   $1 binary, $2 log tag, DDIR, ENV_FILE, PORT
#   output:  sets SRV_PID (the pid of the binary itself)
#   sideEffects: background process on 127.0.0.1:PORT, log in WORK
# start_node:end
start_node() {
	(
		set -a; . "$ENV_FILE"; set +a
		loopback_env "$DDIR"
		exec "$1"
	) >"$WORK/node-$2.log" 2>&1 &
	SRV_PID=$!
}

# wait_versions:start
#   purpose: wait until /versions answers 200
#   input:   $1 seconds at most, SRV_PID
#   output:  exit 0 on 200; sets UP_S to the seconds waited; exit 1 when the node died or the time ran out
#   sideEffects: HTTP probes
# wait_versions:end
wait_versions() {
	UP_S=0
	while [ "$UP_S" -lt "$1" ]; do
		c=$(curl -s -o /dev/null -m 2 -w '%{http_code}' "$B/_matrix/client/versions" 2>/dev/null)
		[ "$c" = 200 ] && return 0
		node_alive || return 1
		sleep 1; UP_S=$((UP_S+1))
	done
	return 1
}

# stop_node:start
#   purpose: stop the node of this run the way the switch does: SIGTERM, wait up to DRAIN s, SIGKILL if alive
#   input:   SRV_PID, DRAIN
#   output:  sets STOP_S (seconds from SIGTERM to exit) and STOP_KILLED (1 when SIGKILL was needed)
#   sideEffects: signals this run's own child pid only; reaps it
# stop_node:end
stop_node() {
	STOP_S=0; STOP_KILLED=0
	[ -n "$SRV_PID" ] || return 0
	_t0=$(date +%s)
	kill -TERM "$SRV_PID" 2>/dev/null
	_i=0
	while node_alive && [ "$_i" -lt "$DRAIN" ]; do sleep 1; _i=$((_i+1)); done
	if node_alive; then kill -KILL "$SRV_PID" 2>/dev/null; STOP_KILLED=1; fi
	wait "$SRV_PID" 2>/dev/null
	STOP_S=$(( $(date +%s) - _t0 ))
	SRV_PID=""
}

# stop_all:start
#   purpose: stop the load clients and any node of this run by pid, remove the data copy
#   input:   CLI_PIDS, SRV_PID, DDIR, REHEARSE_KEEP_DATA
#   output:  none
#   sideEffects: kills own child processes, waits for them, deletes the copy
# stop_all:end
stop_all() {
	for p in $CLI_PIDS; do kill "$p" 2>/dev/null; done
	[ -n "$SRV_PID" ] && stop_node
	for p in $CLI_PIDS; do wait "$p" 2>/dev/null; done
	CLI_PIDS=""
	rm -f "$WORK"/hdr.* "$WORK"/thdr "$WORK"/resp "$WORK"/ready.*
	[ "${REHEARSE_KEEP_DATA:-0}" = 1 ] || { [ -n "$DDIR" ] && rm -rf "$DDIR"; }
}

# finish:start
#   purpose: count panics, print the verdict line and exit
#   input:   $1 reason ("" for a clean run), all result variables
#   output:  the REHEARSE line; exit 0 (PASS) or 1 (FAIL)
#   sideEffects: stop_all
# finish:end
finish() {
	_reason=$1
	_ss=$STOP_S
	stop_all
	STOP_S=$_ss
	# panics counts the binary under test only (node-new*.log). The binary being replaced and the rollback
	# target is not under test: it may be the very build whose defect the new one fixes, and its panics are
	# reported separately as old_panics without deciding the verdict.
	PANICS=0; OLD_PANICS=0
	for _f in "$WORK"/node-*.log; do
		[ -f "$_f" ] || continue
		_p=$(grep -c 'panicked at' "$_f" 2>/dev/null)
		case $_f in
			*/node-new*.log) PANICS=$((PANICS + ${_p:-0})) ;;
			*) OLD_PANICS=$((OLD_PANICS + ${_p:-0})) ;;
		esac
	done
	_v=PASS
	[ -z "$_reason" ] || _v=FAIL
	[ "$N" -gt 0 ] && [ "$TO" -eq 0 ] && [ "$LOGIN" = ok ] && [ "$HIST" = ok ] && [ "$LISTEN" = ok ] &&
		[ "$REG_NEW" = ok ] && [ "$REG_RB" = ok ] && [ "$PANICS" -eq 0 ] || _v=FAIL
	_reg=fail
	[ "$REG_NEW" = ok ] && [ "$REG_RB" = ok ] && _reg=ok
	echo "REHEARSE verdict=$_v new_sha=$NEW_SHA probes=$N timeouts=$TO max=$MAX login=$LOGIN history=$HIST" \
		"reg=$_reg reg_new=$REGC_NEW reg_rb=$REGC_RB reg_new_wait_s=$REGW_NEW reg_rb_wait_s=$REGW_RB" \
		"stop_s=$STOP_S rollback_s=$RB_S switch_s=$SW_S listen=$LISTEN kills=$KILLS_OLD,$KILLS_NEW" \
		"panics=$PANICS old_panics=$OLD_PANICS${_reason:+ reason=$_reason}"
	[ "$_v" = PASS ] && exit 0
	exit 1
}
trap 'finish interrupted' INT TERM

# api:start
#   purpose: one HTTP call to the node
#   input:   $1 method, $2 path, $3 JSON body (may be empty), $4 header file with the bearer token (may be empty)
#   output:  the status code on stdout; the body in WORK/resp
#   sideEffects: HTTP request
# api:end
api() {
	_m=$1; _p=$2; _d=${3:-}; _h=${4:-}
	set -- -s -m 20 -o "$WORK/resp" -w '%{http_code}' -X "$_m" -H 'Content-Type: application/json'
	[ -n "$_h" ] && set -- "$@" -H @"$_h"
	[ -n "$_d" ] && set -- "$@" -d "$_d"
	curl "$@" "$B$_p" 2>/dev/null || true
}

# jget:start
#   purpose: first string value of a JSON key in the last response
#   input:   $1 key
#   output:  the value on stdout
#   sideEffects: reads WORK/resp
# jget:end
jget() { sed -n "s/.*\"$1\":\"\\([^\"]*\\)\".*/\\1/p" "$WORK/resp" | head -1; }

# tester_login:start
#   purpose: log the test account in with its password and write a bearer header file
#   input:   TUSER, TPASS
#   output:  exit 0 and WORK/thdr on success
#   sideEffects: HTTP request, file in WORK (mode 0600)
# tester_login:end
tester_login() {
	_c=$(api POST /_matrix/client/v3/login \
		"{\"type\":\"m.login.password\",\"identifier\":{\"type\":\"m.id.user\",\"user\":\"$TUSER\"},\"password\":\"$TPASS\"}")
	[ "$_c" = 200 ] || return 1
	_t=$(jget access_token)
	[ -n "$_t" ] || return 1
	printf 'Authorization: Bearer %s\n' "$_t" > "$WORK/thdr"
}

# tester_setup:start
#   purpose: on the running old node: register a test account, create a room and send three marker messages
#   input:   WORK
#   output:  sets TUSER, TPASS, TROOM; event ids in WORK/events; exit 1 on any failure
#   sideEffects: HTTP requests; account, room and events appear in the data copy only
# tester_setup:end
tester_setup() {
	TUSER="rhtest$(date +%s)"
	TPASS=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
	_c=$(api POST /_matrix/client/v3/register "{\"username\":\"$TUSER\",\"password\":\"$TPASS\"}")
	if [ "$_c" = 401 ]; then
		_s=$(jget session)
		_c=$(api POST /_matrix/client/v3/register \
			"{\"username\":\"$TUSER\",\"password\":\"$TPASS\",\"auth\":{\"type\":\"m.login.dummy\",\"session\":\"$_s\"}}")
	fi
	TSTEP=register:$_c
	[ "$_c" = 200 ] || return 1
	tester_login || { TSTEP=login:$_c; return 1; }
	_c=$(api POST /_matrix/client/v3/createRoom '{"preset":"private_chat"}' "$WORK/thdr")
	TSTEP=createRoom:$_c
	[ "$_c" = 200 ] || return 1
	TROOM=$(jget room_id)
	[ -n "$TROOM" ] || return 1
	TENC=$(echo "$TROOM" | sed -e 's/!/%21/' -e 's/:/%3A/g')
	: > "$WORK/events"
	_k=0
	while [ "$_k" -lt 3 ]; do
		_k=$((_k+1))
		_c=$(api PUT "/_matrix/client/v3/rooms/$TENC/send/m.room.message/rh$_k" \
			"{\"msgtype\":\"m.text\",\"body\":\"rehearsal marker $_k\"}" "$WORK/thdr")
		TSTEP=send:$_c
		[ "$_c" = 200 ] || return 1
		echo "$(jget event_id)" >> "$WORK/events"
	done
	[ "$(grep -c . "$WORK/events")" -eq 3 ]
}

# check_account:start
#   purpose: after a node change: the pre-existing test account logs in and all its marker messages are
#            still in the room history
#   input:   TUSER, TPASS, TENC, WORK/events
#   output:  sets LOGIN and/or HIST to fail on a failure; leaves them unchanged otherwise
#   sideEffects: HTTP requests
# check_account:end
check_account() {
	tester_login || { LOGIN=fail; HIST=fail; return 0; }
	_c=$(api GET "/_matrix/client/v3/rooms/$TENC/messages?dir=b&limit=50" "" "$WORK/thdr")
	if [ "$_c" = 200 ]; then
		while read -r _e; do grep -qF "$_e" "$WORK/resp" || HIST=fail; done < "$WORK/events"
	else
		HIST=fail
	fi
}

# reg_probe:start
#   purpose: register a brand-new account the way tester_setup does (200, or 401 session then m.login.dummy)
#            and require a 200 with an access_token; a 503/429 M_LIMIT_EXCEEDED (the cluster gate closing
#            registration while the peer is unreachable) is waited out for retry_after_ms (1 s if absent)
#            and retried, 45 s in total from the first attempt; any other code fails at once
#   input:   $1 suffix (new|rb), LABEL, WORK
#   output:  sets REG_<NEW|RB> to ok|fail, REGC_<NEW|RB> to the final HTTP code and REG_<NEW|RB>_WAIT to the
#            seconds from the first attempt to success (or to giving up)
#   sideEffects: HTTP requests, sleeps up to 45 s; the account bc_rh_<LABEL>_<suffix> appears in the data copy only
# reg_probe:end
reg_probe() {
	_u="bc_rh_${LABEL}_$1"
	_pw=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
	_t0=$(date +%s); _r=fail
	while :; do
		_c=$(api POST /_matrix/client/v3/register "{\"username\":\"$_u\",\"password\":\"$_pw\"}")
		if [ "$_c" = 401 ]; then
			_s=$(jget session)
			_c=$(api POST /_matrix/client/v3/register \
				"{\"username\":\"$_u\",\"password\":\"$_pw\",\"auth\":{\"type\":\"m.login.dummy\",\"session\":\"$_s\"}}")
		fi
		if [ "$_c" = 200 ] && [ -n "$(jget access_token)" ]; then _r=ok; break; fi
		case $_c in 503|429) grep -q '"errcode":"M_LIMIT_EXCEEDED"' "$WORK/resp" || break ;; *) break ;; esac
		_ms=$(sed -n 's/.*"retry_after_ms":\([0-9][0-9]*\).*/\1/p' "$WORK/resp" | head -1)
		_w=$(( ${_ms:-1000} / 1000 )); [ "$_w" -ge 1 ] || _w=1
		[ $(( $(date +%s) - _t0 + _w )) -le 45 ] || break
		sleep "$_w"
	done
	_wt=$(( $(date +%s) - _t0 ))
	case $1 in
		new) REG_NEW=$_r; REGC_NEW=$_c; REGW_NEW=$_wt ;;
		*) REG_RB=$_r; REGC_RB=$_c; REGW_RB=$_wt ;;
	esac
}

# check_listen:start
#   purpose: the node pid listens on TCP only on 127.0.0.1 and only on the two ports of this run
#   input:   SRV_PID, PORT
#   output:  exit 0 when so (at least one listener, no IPv6 listener)
#   sideEffects: reads the socket table
# check_listen:end
check_listen() {
	sockstat -4 -l -P tcp 2>/dev/null | awk -v p="$SRV_PID" -v a="$PORT" -v z="$((PORT+1000))" \
		'$3==p{n++; split($6,x,":"); if(x[1]!="127.0.0.1"||(x[2]!=a&&x[2]!=z))bad=1} END{exit !(n>0&&!bad)}' || return 1
	! sockstat -6 -l -P tcp 2>/dev/null | awk -v p="$SRV_PID" '$3==p{f=1} END{exit !f}'
}

# probe_window:start
#   purpose: probe /versions every 5 s (5 s timeout) for a number of seconds and record every probe
#   input:   $1 seconds, CSV
#   output:  appends to CSV "epoch,code,time_total"
#   sideEffects: HTTP probes
# probe_window:end
probe_window() {
	_end=$(( $(date +%s) + $1 ))
	while [ "$(date +%s)" -lt "$_end" ]; do
		_r=$(curl -s -o /dev/null -m 5 -w '%{http_code} %{time_total}' "$B/_matrix/client/versions" 2>/dev/null)
		[ -n "$_r" ] || _r="000 5"
		echo "$(date +%s),${_r% *},${_r#* }" >> "$CSV"
		sleep 5
	done
}

# main:start
#   purpose: run the rehearsal: copy, old up, load, switch, acceptance window, rollback, cleanup, verdict
#   input:   all REHEARSE_* variables
#   output:  STEP lines and the final REHEARSE line; exit status 0 (PASS) or 1 (FAIL)
#   sideEffects: see start_node, stop_node, tester_setup; everything is stopped and removed at the end
# main:end
port_free || die "port $PORT is busy before the run"
NEW_SHA=$( (sha256 -q "$REHEARSE_NEW_BIN" 2>/dev/null || sha256sum "$REHEARSE_NEW_BIN" | cut -d' ' -f1) | cut -c1-12)
pick_room
[ -n "$ROOM_OVERRIDE" ] || pick_room_largest
CSV="$WORK/probes.csv"; echo "epoch,code,time_total" > "$CSV"
rm -f "$WORK"/node-*.log

echo "STEP copy data"
DDIR="$WORK/data-rh-$$"; rm -rf "$DDIR"
$SU cp -a "$REHEARSE_DATA_SRC" "$DDIR" || finish "data-copy"
[ -n "$SU" ] && $SU chown -R "$(id -u):$(id -g)" "$DDIR"

echo "STEP old binary up"
start_node "$REHEARSE_OLD_BIN" old
wait_versions 300 || finish "old-not-up"
tester_setup || finish "tester-setup-${TSTEP:-?}"
ul=$(grep -o "\"localpart\":\"$REHEARSE_USER_PREFIX[0-9]*\"" "$DDIR/accounts.jsonl" | cut -d'"' -f4 | sort -u | head -"$NCLI")
i=0
for u in $ul; do
	i=$((i+1))
	client_loop "$u" "$i" "$WORK" >/dev/null 2>&1 &
	CLI_PIDS="$CLI_PIDS $!"
done
rm -f "$WORK"/ready.*
t=0
while [ $t -lt 180 ]; do
	[ "$(ls "$WORK" | grep -c '^ready\.')" -ge "$i" ] && break
	sleep 1; t=$((t+1))
done
echo "STEP load running clients=$i room=$ROOM${ROOM2:+ room2=$ROOM2}"
sleep 20

echo "STEP switch"
SW0=$(date +%s)
stop_node
STOP_S_SW=$STOP_S; KILLS_OLD=$STOP_KILLED
start_node "$REHEARSE_NEW_BIN" new
wait_versions 180 || finish "new-not-up"
SW_S=$(( $(date +%s) - SW0 ))
STOP_S=$STOP_S_SW
reg_probe new

echo "STEP acceptance window ${ASECS}s"
LOGIN=ok; HIST=ok
check_account
check_listen && LISTEN=ok
probe_window "$ASECS"
check_account
check_listen || LISTEN=fail

echo "STEP rollback"
RB0=$(date +%s)
stop_node
KILLS_NEW=$STOP_KILLED
start_node "$REHEARSE_OLD_BIN" old2
wait_versions 60 || finish "rollback-not-up"
RB_S=$(( $(date +%s) - RB0 ))
reg_probe rb
check_account

eval "$(awk -F, 'NR>1{n++; if($2!="200")k++; if($3+0>m)m=$3+0} END{printf "N=%d TO=%d MAX=%.3f", n, k, m}' "$CSV")"
finish ""
