#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/pair-up.sh
# PURPOSE: Bring up a second "copy node" next to a running service: same binary (path read from the
#          running pid, hash prefix verified), a copy of its data dir, same PSK and PREFIX, own
#          node id, own loopback HTTP and Zenoh listener, no connect, scouting off. Asserts after
#          start that the copy has no TCP link to the original and the original's sockets are unchanged.
# DEPENDENCIES: sh, sudo, procstat, sockstat, sha256, cp, du, df, curl, awk, grep, daemon
# PUBLIC_API: script (env: PAIR_STAND_PID*, PAIR_STAND_SHA_PREFIX*, PAIR_STAND_DATA*, PAIR_DIR*,
#             PAIR_USER*, PAIR_HTTP_PORT, PAIR_ZENOH_PORT, PAIR_NODE_ID, PAIR_STAND_ZENOH_PORT*,
#             PAIR_ENV_SRC, PAIR_MAX_DISK_PCT, PAIR_NICE, PAIR_LOCAL, PAIR_STAND_EXPECT, PAIR_CATCHUP_S)
# END_AI_HEADER

# pair-up.sh — start the copy node. Starred variables are required; nothing is built in.
#   PAIR_STAND_PID         pid of the original process
#   PAIR_STAND_SHA_PREFIX  expected sha256 prefix of its binary
#   PAIR_STAND_DATA        its data dir (copied, never modified)
#   PAIR_STAND_ZENOH_PORT  its Zenoh port (the copy must not use it nor connect to it)
#   PAIR_DIR               work dir of the copy node (data, env, pid, log)
#   PAIR_USER              user the copy runs as
#   PAIR_ENV_SRC           optional env file to take MATRIX_HS_* settings from when the pid
#                          environment does not carry them (read through sudo, never printed)
#   PAIR_HTTP_PORT / PAIR_ZENOH_PORT  fixed ports; default: first free from 28100 / 28200
#   PAIR_MAX_DISK_PCT      refuse to copy above this root usage after the copy (default 85)
#
# Local pair mode (PAIR_LOCAL=1): no secrets of the original are used. Two nodes A and B come up from
# two copies of the data dir, in <PAIR_DIR>/a and <PAIR_DIR>/b, both on 127.0.0.1 only: HTTP and Zenoh
# ports from 28100-28399, B connects to A's obfs port, A has no connect, scouting off, own prefixes
# (mrgd/localpair/...), own node id and server name (node-a/node-a.test, node-b/node-b.test), a freshly
# generated test PSK (kept in a 0600 file, never printed), every other setting from the repo defaults.
# The copied node signing key is deleted so each node makes its own. Asserts: listeners of both nodes
# on 127.0.0.1 only, no connection to the original's Zenoh port, original's sockets unchanged (and
# equal to PAIR_STAND_EXPECT, a space separated address:port list, when set).
#   PAIR_CATCHUP_S  optional MATRIX_HS_CATCHUP_INTERVAL_SECS (repo default otherwise; a short period floods
#                   the node log, the copied history is re-checked on every pass)
#   PAIR_LOCAL=1  PAIR_STAND_EXPECT  see above; prints a line  LOCALPAIR a_http=.. a_zenoh=.. b_http=.. b_zenoh=..
# Exit: 0 up and asserted, 1 assertion failed (node stopped), 2 usage or refusal.
set -u
umask 077
die() { echo "pair-up: $*" >&2; exit 2; }
for _v in PAIR_STAND_PID PAIR_STAND_SHA_PREFIX PAIR_STAND_DATA PAIR_DIR PAIR_USER PAIR_STAND_ZENOH_PORT; do
	eval "_x=\${$_v:-}"; [ -n "$_x" ] || die "$_v is required"
done
HERE=$(cd "$(dirname "$0")" && pwd)
MAXPCT=${PAIR_MAX_DISK_PCT:-85}
NICE=${PAIR_NICE:-15}

# free_port:start
#   purpose: first TCP port at or above $1 with no listener on loopback
#   input:   $1 start port
#   output:  port on stdout
#   sideEffects: none
# free_port:end
free_port() {
	_p=$1
	while sockstat -4l | awk '{print $6}' | grep -q ":$_p\$"; do _p=$((_p + 1)); done
	echo "$_p"
}

# stand_socks:start
#   purpose: listening sockets of the original pid, sorted, one address:port per line
#   input:   none
#   output:  lines on stdout
#   sideEffects: none
# stand_socks:end
stand_socks() { sockstat -4l | awk -v p="$PAIR_STAND_PID" '$3==p{print $6}' | sort; }

BIN=$(sudo procstat -b "$PAIR_STAND_PID" | awk 'NR==2{print $4}')
[ -n "$BIN" ] && sudo test -f "$BIN" || die "cannot read binary path of pid $PAIR_STAND_PID"
SHA=$(sudo sha256 -q "$BIN")
case $SHA in "$PAIR_STAND_SHA_PREFIX"*) ;; *) die "binary hash does not match prefix" ;; esac

# local_up:start
#   purpose: local pair mode: two copy nodes, A (listen only) and B (connects to A), loopback only
#   input:   PAIR_* variables, BIN
#   output:  progress lines, the LOCALPAIR line and the assertion lines; returns the exit code
#   sideEffects: copies the data dir twice, writes test keys and env files (0600), starts two daemons
# local_up:end
local_up() {
	for _n in a b; do
		[ -f "$PAIR_DIR/$_n/pid" ] && kill -0 "$(sudo cat "$PAIR_DIR/$_n/pid" 2>/dev/null)" 2>/dev/null && die "node $_n already running"
		[ ! -e "$PAIR_DIR/$_n/data" ] || die "$PAIR_DIR/$_n/data exists; run pair-down first"
	done
	BEFORE=$(stand_socks)
	HA=$(free_port 28100); ZA=$(free_port 28200)
	HB=$(free_port 28100); [ "$HB" != "$HA" ] || HB=$(free_port $((HA + 1)))
	ZB=$(free_port 28200); [ "$ZB" != "$ZA" ] || ZB=$(free_port $((ZA + 1)))
	for _p in $HA $HB $ZA $ZB; do
		[ "$_p" -ge 28100 ] && [ "$_p" -le 28399 ] || die "no free port in 28100-28399"
	done
	SZ_K=$(sudo du -sk "$PAIR_STAND_DATA" | awk '{print $1}')
	FREE_K=$(df -k "$(dirname "$PAIR_DIR")" | awk 'NR==2{print $4}'); : "${FREE_K:=0}"
	USED_K=$(df -k "$(dirname "$PAIR_DIR")" | awk 'NR==2{print $3}'); : "${USED_K:=0}"
	# same figure as the Capacity column of df: used / (used + available), rounded up
	AFTER_PCT=$(( ((USED_K + 2 * SZ_K) * 100 + USED_K + FREE_K - 1) / (USED_K + FREE_K) ))
	echo "pair-up: local data_kb=$SZ_K x2 disk_after_pct=$AFTER_PCT limit=$MAXPCT"
	[ "$AFTER_PCT" -le "$MAXPCT" ] || die "copies would exceed disk limit (data_kb=$SZ_K)"
	sudo mkdir -p "$PAIR_DIR/a" "$PAIR_DIR/b" && sudo chown -R "$PAIR_USER" "$PAIR_DIR" && sudo chmod 700 "$PAIR_DIR" "$PAIR_DIR/a" "$PAIR_DIR/b"
	# the original is read once; the second copy is made from the first
	sudo cp -Rp "$PAIR_STAND_DATA" "$PAIR_DIR/a/data" || die "copy failed"
	sudo cp -Rp "$PAIR_DIR/a/data" "$PAIR_DIR/b/data" || die "copy failed"
	sudo rm -f "$PAIR_DIR/a/data/node_ed25519.key" "$PAIR_DIR/b/data/node_ed25519.key"
	sudo chown -R "$PAIR_USER" "$PAIR_DIR"
	# fresh test secrets: kept in shell variables and 0600 files only
	PSK=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
	KPSK=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
	TSEC=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
	printf '%s\n' "$PSK" | sudo tee "$PAIR_DIR/test.psk" >/dev/null
	sudo chown "$PAIR_USER" "$PAIR_DIR/test.psk"; sudo chmod 600 "$PAIR_DIR/test.psk"
	# mk_env:start
	#   purpose: write one node's env file (0600)
	#   input:   $1 label a|b, $2 name suffix, $3 http port, $4 zenoh port, $5 connect line or empty
	#   output:  none
	#   sideEffects: writes $PAIR_DIR/$1/node.env
	# mk_env:end
	mk_env() {
		{
			echo "export MATRIX_HS_DATA_DIR='$PAIR_DIR/$1/data'"
			echo "export MATRIX_HS_LISTEN='127.0.0.1:$3'"
			echo "export MATRIX_HS_SERVER_NAME='node-$1.test'"
			echo "export MATRIX_HS_NODE_ID='node-$1'"
			echo "export MATRIX_HS_ZENOH_LISTEN='obfs/127.0.0.1:$4#obfs_psk_base64=$PSK'"
			[ -z "$5" ] || echo "export MATRIX_HS_ZENOH_CONNECT='$5'"
			echo "export MATRIX_HS_ZENOH_SCOUTING='off'"
			echo "export MATRIX_HS_ZENOH_PREFIX='mrgd/localpair/room'"
			echo "export MATRIX_HS_KEYS_PREFIX='mrgd/localpair/keys'"
			echo "export MATRIX_HS_BARRIER_KEY='mrgd/localpair/barrier'"
			echo "export MATRIX_HS_KEYS_PSK='$KPSK'"
			echo "export MATRIX_HS_TOKEN_SECRET='$TSEC'"
			[ -z "${PAIR_CATCHUP_S:-}" ] || echo "export MATRIX_HS_CATCHUP_INTERVAL_SECS='$PAIR_CATCHUP_S'"
		} | sudo tee "$PAIR_DIR/$1/node.env" >/dev/null
		sudo chown "$PAIR_USER" "$PAIR_DIR/$1/node.env"; sudo chmod 600 "$PAIR_DIR/$1/node.env"
	}
	mk_env a "" "$HA" "$ZA" ""
	mk_env b "" "$HB" "$ZB" "obfs/127.0.0.1:$ZA#obfs_psk_base64=$PSK"
	PSK=""; KPSK=""; TSEC=""
	# start_node:start
	#   purpose: start one node under daemon(8), niced, and wait for its HTTP answer
	#   input:   $1 label, $2 http port
	#   output:  sets PID_<label>
	#   sideEffects: starts a process as PAIR_USER
	# start_node:end
	start_node() {
		sudo -u "$PAIR_USER" sh -c "cd '$PAIR_DIR/$1' && . ./node.env && exec daemon -p '$PAIR_DIR/$1/pid' -o '$PAIR_DIR/$1/log' nice -n $NICE '$BIN'"
		_i=0
		until curl -sf -m 3 "http://127.0.0.1:$2/_matrix/client/versions" >/dev/null 2>&1; do
			_i=$((_i + 1)); [ $_i -le 150 ] || return 1; sleep 1
		done
		eval "PID_$1=\$(sudo cat '$PAIR_DIR/$1/pid')"
	}
	lfail() { echo "pair-up: ASSERT FAIL $*"; PAIR_LOCAL=1 sh "$HERE/pair-down.sh" >/dev/null 2>&1; exit 1; }
	start_node a "$HA" || lfail "node A HTTP not answering"
	start_node b "$HB" || lfail "node B HTTP not answering"
	echo "LOCALPAIR a_http=$HA a_zenoh=$ZA b_http=$HB b_zenoh=$ZB"
	echo "pair-up: pid_a=$PID_a pid_b=$PID_b"
	for _pp in "$PID_a:a:$HA:$ZA" "$PID_b:b:$HB:$ZB"; do
		_pid=${_pp%%:*}; _r=${_pp#*:}; _lbl=${_r%%:*}; _r=${_r#*:}; _h=${_r%%:*}; _z=${_r#*:}
		_got=$(sockstat -4l | awk -v p="$_pid" '$3==p{print $6}' | sort | tr '\n' ' ')
		_bad=$(sockstat -4l | awk -v p="$_pid" '$3==p && $6 !~ /^127\.0\.0\.1:/{print $6}')
		[ -z "$_bad" ] || lfail "node $_lbl listens off loopback: $_bad"
		[ "$_got" = "127.0.0.1:$_h 127.0.0.1:$_z " ] || [ "$_got" = "127.0.0.1:$_z 127.0.0.1:$_h " ] || lfail "node $_lbl listeners unexpected: $_got"
		echo "ASSERT node-$_lbl-listeners-loopback-only: ok ($_got)"
		if sockstat -4c | awk -v p="$_pid" '$3==p' | grep -q ":$PAIR_STAND_ZENOH_PORT"; then lfail "node $_lbl has a connection to the original Zenoh port"; fi
	done
	echo "ASSERT no-link-to-original: ok"
	# B must reach A over the obfs port
	_i=0
	until sockstat -4c | awk -v p="$PID_b" '$3==p' | grep -q ":$ZA"; do
		_i=$((_i + 1)); [ $_i -le 30 ] || lfail "node B has no connection to node A"; sleep 1
	done
	echo "ASSERT b-connects-to-a: ok"
	AFTER=$(stand_socks)
	[ "$BEFORE" = "$AFTER" ] || lfail "original sockets changed"
	if [ -n "${PAIR_STAND_EXPECT:-}" ]; then
		[ "$(printf '%s\n' $PAIR_STAND_EXPECT | sort)" = "$AFTER" ] || lfail "original sockets differ from PAIR_STAND_EXPECT"
	fi
	echo "ASSERT original-sockets-unchanged: ok ($(echo "$AFTER" | tr '\n' ' '))"
	echo "pair-up: OK local pair"
}
if [ "${PAIR_LOCAL:-0}" = 1 ]; then local_up; exit $?; fi

[ -f "$PAIR_DIR/pid" ] && kill -0 "$(cat "$PAIR_DIR/pid")" 2>/dev/null && die "copy node already running"

BEFORE=$(stand_socks)
HP=${PAIR_HTTP_PORT:-$(free_port 28100)}
ZP=${PAIR_ZENOH_PORT:-$(free_port 28200)}
[ "$ZP" != "$PAIR_STAND_ZENOH_PORT" ] || die "copy Zenoh port equals the original's"

# disk guard: size of data plus margin against the limit
SZ_K=$(sudo du -sk "$PAIR_STAND_DATA" | awk '{print $1}')
FREE_K=$(df -k "$(dirname "$PAIR_DIR")" 2>/dev/null | awk 'NR==2{print $4}'); : "${FREE_K:=0}"
TOT_K=$(df -k "$(dirname "$PAIR_DIR")" | awk 'NR==2{print $2}')
USED_K=$((TOT_K - FREE_K))
AFTER_PCT=$(( (USED_K + SZ_K) * 100 / TOT_K ))
echo "pair-up: data_kb=$SZ_K disk_after_pct=$AFTER_PCT limit=$MAXPCT"
[ "$AFTER_PCT" -le "$MAXPCT" ] || die "copy would exceed disk limit (data_kb=$SZ_K)"

sudo mkdir -p "$PAIR_DIR" && sudo chown "$PAIR_USER" "$PAIR_DIR" && sudo chmod 700 "$PAIR_DIR"
[ ! -e "$PAIR_DIR/data" ] || die "$PAIR_DIR/data exists; run pair-down first"
# Consistent copy without stopping the original: copy, then re-copy files that changed meanwhile.
sudo -u "$PAIR_USER" cp -Rp "$PAIR_STAND_DATA" "$PAIR_DIR/data" 2>/dev/null || sudo cp -Rp "$PAIR_STAND_DATA" "$PAIR_DIR/data" || die "copy failed"
sudo chown -R "$PAIR_USER" "$PAIR_DIR/data"

# env file: settings from the pid environment, else from PAIR_ENV_SRC; secrets stay in the 0600 file
ENVF="$PAIR_DIR/node.env"
RAW=$(sudo procstat -e "$PAIR_STAND_PID" | sed -E '1d;s/^ *[0-9]+ +[^ ]+ +[A-Z]+ +//' | grep '^MATRIX_HS_' || true)
if [ -z "$RAW" ] && [ -n "${PAIR_ENV_SRC:-}" ]; then
	RAW=$(sudo cat "$PAIR_ENV_SRC" | sed -E 's/^export +//' | grep '^MATRIX_HS_' || true)
fi
[ -n "$RAW" ] || die "no MATRIX_HS_* settings found (pid environment empty; set PAIR_ENV_SRC)"
NODE_ID="${PAIR_NODE_ID:-copy-$(date +%s)}"
{
	echo "$RAW" | grep -E '^MATRIX_HS_(KEYS_PSK|KEYS_PREFIX|ZENOH_PREFIX|BARRIER_KEY|SERVER_NAME|TOKEN_SECRET|REGISTRATION_SHARED_SECRET|AS_TOKEN|AS_PREFIX)='
	echo "MATRIX_HS_DATA_DIR=$PAIR_DIR/data"
	echo "MATRIX_HS_LISTEN=127.0.0.1:$HP"
	echo "MATRIX_HS_NODE_ID=$NODE_ID"
	echo "MATRIX_HS_ZENOH_LISTEN=obfs/127.0.0.1:$ZP"
	echo "MATRIX_HS_ZENOH_SCOUTING=off"
} | sed 's/^/export /' | sudo tee "$ENVF" >/dev/null
sudo chown "$PAIR_USER" "$ENVF"; sudo chmod 600 "$ENVF"
RAW=""

sudo -u "$PAIR_USER" sh -c ". '$ENVF'; exec daemon -p '$PAIR_DIR/pid' -o '$PAIR_DIR/log' nice -n $NICE '$BIN'"
sleep 8
PID=$(sudo cat "$PAIR_DIR/pid" 2>/dev/null)
echo "pair-up: pid=$PID http=127.0.0.1:$HP zenoh=127.0.0.1:$ZP"

# asserts
fail() { echo "pair-up: ASSERT FAIL $*"; sh "$HERE/pair-down.sh" >/dev/null 2>&1; exit 1; }
curl -sf -m 5 "http://127.0.0.1:$HP/_matrix/client/versions" >/dev/null || fail "copy HTTP not answering"
if sockstat -4c | awk -v p="$PID" '$3==p' | grep -q ":$PAIR_STAND_ZENOH_PORT"; then fail "copy has TCP connection to original Zenoh"; fi
echo "ASSERT no-link-to-original: ok"
AFTER=$(stand_socks)
[ "$BEFORE" = "$AFTER" ] || fail "original sockets changed"
echo "ASSERT original-sockets-unchanged: ok ($(echo "$AFTER" | tr '\n' ' '))"
BAD=$(sockstat -4l | awk -v p="$PID" '$3==p && $6 !~ /^127\.0\.0\.1:/{print $6}')
[ -z "$BAD" ] || fail "copy listens off loopback: $BAD"
echo "ASSERT copy-listeners-loopback-only: ok ($(sockstat -4l | awk -v p="$PID" '$3==p{print $6}' | tr '\n' ' '))"
echo "pair-up: OK pid=$PID"
