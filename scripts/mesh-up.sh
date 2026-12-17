#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/mesh-up.sh
# PURPOSE: Bring up 2 or 3 clean nodes on 127.0.0.1 (fresh data dirs, own keys, own server names and
#          ports, per-run test obfs PSK), check they link, and run a room/join/message round trip.
#          Prints one verdict line: MESH PASS|FAIL <reason>. On PASS the nodes keep running
#          (stop with mesh-down.sh); on FAIL everything is stopped and removed unless MESH_KEEP=1.
# DEPENDENCIES: sh, curl, jq, sockstat, stat, nice, nohup, od, base64, sha256sum, awk, git, mkdir, cat, sibling script mesh-down.sh
# PUBLIC_API: script (env: MESH_BIN (default: scenario build below), MESH_TARGET_DIR
#             (default: KO_TARGET_ROOT/mesh from paths.conf), MESH_N=2|3, MESH_ROOT, MESH_HOST,
#             MESH_MAX_LOG_MB=50, MESH_WAIT_S=150, MESH_STEP_S=90, MESH_CATCHUP_S=10, MESH_KEEP);
#             first stdout line BIN sha256=<hex> head=<12>; stderr line mesh-root=<dir>
# END_AI_HEADER
# Nothing is built here. Node a listens; b (and c) connect to a. Scouting off, loopback only.
# Ports come from 28400-28599 (first free). The PSK lives in 0600 env files only and is never printed.
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
. "$HERE/harness-guard.sh"
N=${MESH_N:-3}
HOST=${MESH_HOST:-127.0.0.1}
MAXMB=${MESH_MAX_LOG_MB:-50}
WAIT_S=${MESH_WAIT_S:-150}
STEP_S=${MESH_STEP_S:-90}
CATCHUP_S=${MESH_CATCHUP_S:-10}   # clean nodes learn rooms through the periodic catch-up (repo default 300 s)
ROOT=""
log() { echo "mesh-up: $*" >&2; }

# verdict:start
#   purpose: print the single verdict line, stop and clean up on FAIL, exit
#   input:   $1 PASS|FAIL, $2 reason
#   output:  "MESH <$1> <$2>" on stdout; exit 0 on PASS, 1 on FAIL
#   sideEffects: runs mesh-down on FAIL unless MESH_KEEP=1
# verdict:end
verdict() {
	if [ "$1" = FAIL ] && [ -n "$ROOT" ] && [ "${MESH_KEEP:-0}" != 1 ]; then
		MESH_ROOT=$ROOT sh "$HERE/mesh-down.sh" >/dev/null 2>&1
	fi
	echo "MESH $1 $2"
	[ "$1" = PASS ] && exit 0
	exit 1
}

case $N in 2|3) ;; *) verdict FAIL "bad-MESH_N" ;; esac
[ "$HOST" = 127.0.0.1 ] || verdict FAIL "forbidden-listen-host"
case $MAXMB in ''|*[!0-9]*) verdict FAIL "bad-MESH_MAX_LOG_MB" ;; esac

# mesh_bin:start
#   purpose: default the run binary to the scenario build in its own target dir
#            (never the shared hrc target cargo test overwrites), hash it, and
#            lock the run to exactly that binary
#   input:   MESH_BIN, MESH_TARGET_DIR, HERE (script dir)
#   output:  MESH_BIN absolute path; first stdout line BIN sha256=<hex> head=<12>
#   sideEffects: builds the cluster binary into MESH_TARGET_DIR when MESH_BIN is
#            unset (records its sha in matrix-hs.sha256); when MESH_BIN is set and
#            a recorded sha exists, a hash difference fails before any node starts
# mesh_bin:end
if [ -z "${MESH_TARGET_DIR:-}" ]; then
	MESH_TARGET_DIR=""
	if [ -f "$HOME/.config/mrgd/paths.conf" ]; then
		while IFS= read -r _pc || [ -n "$_pc" ]; do
			case "$_pc" in KO_TARGET_ROOT=*) MESH_TARGET_DIR="${_pc#*=}/mesh"; break ;; esac
		done < "$HOME/.config/mrgd/paths.conf"
	fi
	[ -n "$MESH_TARGET_DIR" ] || verdict FAIL "MESH_TARGET_DIR-unset-no-KO_TARGET_ROOT"
fi
MESH_SCEN_SHA_FILE="$MESH_TARGET_DIR/matrix-hs.sha256"
MESH_SCEN_BIN="$MESH_TARGET_DIR/debug/matrix-hs"
if [ -z "${MESH_BIN:-}" ]; then
	mkdir -p "$MESH_TARGET_DIR" || verdict FAIL "target-dir-mkdir"
	# bare-cargo-ok: scenario build into scratch MESH_TARGET_DIR, never the shared target
	if ! (cd "$(dirname "$HERE")" && CARGO_TARGET_DIR="$MESH_TARGET_DIR" cargo build -q --features cluster --bin matrix-hs) \
		> "$MESH_TARGET_DIR/build.log" 2>&1; then
		cat "$MESH_TARGET_DIR/build.log" >&2
		verdict FAIL "scenario-build-failed"
	fi
	[ -x "$MESH_SCEN_BIN" ] || verdict FAIL "scenario-binary-missing"
	sha256sum "$MESH_SCEN_BIN" | awk '{print $1}' > "$MESH_SCEN_SHA_FILE"
	MESH_BIN="$MESH_SCEN_BIN"
elif [ ! -x "$MESH_BIN" ]; then
	verdict FAIL "MESH_BIN-not-set-or-not-executable"
fi
MESH_BIN_SHA=$(sha256sum "$MESH_BIN") || verdict FAIL "MESH_BIN-unhashable"
MESH_BIN_SHA=${MESH_BIN_SHA%% *}
MESH_HEAD=$(git -C "$(dirname "$HERE")" rev-parse --short=12 HEAD 2>/dev/null || echo unknown)
echo "BIN sha256=$MESH_BIN_SHA head=$MESH_HEAD"
if [ -f "$MESH_SCEN_SHA_FILE" ]; then
	MESH_SCEN_SHA=$(cat "$MESH_SCEN_SHA_FILE")
	if [ "$MESH_BIN_SHA" != "$MESH_SCEN_SHA" ]; then
		echo "BIN MISMATCH expected=$MESH_SCEN_SHA got=$MESH_BIN_SHA"
		exit 1
	fi
fi
for _t in curl jq sockstat; do command -v "$_t" >/dev/null 2>&1 || verdict FAIL "missing-tool-$_t"; done

if [ -n "${MESH_ROOT:-}" ]; then
	ROOT=$MESH_ROOT; [ ! -e "$ROOT" ] || { ROOT=""; verdict FAIL "root-exists"; }
	mkdir -p "$ROOT" || verdict FAIL "root-mkdir"
else
	ROOT=$(mktemp -d "${TMPDIR:-/tmp}/mesh.XXXXXX") || verdict FAIL "root-mkdir"
fi
chmod 700 "$ROOT"; : > "$ROOT/.mesh-marker"
log "mesh-root=$ROOT"
case $N in 2) LABELS="a b" ;; 3) LABELS="a b c" ;; esac

# free_port:start
#   purpose: first port at or above $1 (below 28600) with no listener and not already taken in this run
#   input:   $1 start port, $2 space separated ports to avoid
#   output:  port on stdout, empty when none
# free_port:end
free_port() {
	_p=$1
	while [ "$_p" -lt 28600 ]; do
		case " $2 " in *" $_p "*) _p=$((_p + 1)); continue ;; esac
		sockstat -4l | awk '{print $6}' | grep -q ":$_p\$" || { echo "$_p"; return 0; }
		_p=$((_p + 1))
	done
}

# PORTS_FILE: ports picked and, via free_port, checked free with sockstat at pick time
TAKEN=""
for _l in $LABELS; do
	_h=$(free_port 28400 "$TAKEN"); [ -n "$_h" ] || verdict FAIL "no-free-port"; TAKEN="$TAKEN $_h"
	_z=$(free_port 28400 "$TAKEN"); [ -n "$_z" ] || verdict FAIL "no-free-port"; TAKEN="$TAKEN $_z"
	eval "H_$_l=$_h; Z_$_l=$_z"
done

# scout carrier: one shared multicast group port for every node (a UDP multicast
# group has no per-node listen port; all members join the same group:port).
# The replaceability leg: node a ALSO listens on the plain tcp/ stub carrier on
# loopback and node c dials it, so the same node code is exercised over both
# carriers in one run (contract: carriers are replaceable per locator).
case ${MESH_CARRIER:-obfs} in
scout)
	_zg=$Z_a
	for _l in $LABELS; do eval "Z_$_l=$_zg"; done
	STUB_TCP=$(free_port 28400 "$TAKEN"); [ -n "$STUB_TCP" ] || verdict FAIL "no-free-port"
	TAKEN="$TAKEN $STUB_TCP"
	;;
scout-carrier)
	# Same topology as scout, but the endpoints come from the carrier table
	# (MATRIX_HS_CARRIERS) the node maps itself — the harness writes one
	# shared table, each node keeps its own node_id.
	_zg=$Z_a
	for _l in $LABELS; do eval "Z_$_l=$_zg"; done
	STUB_TCP=$(free_port 28400 "$TAKEN"); [ -n "$STUB_TCP" ] || verdict FAIL "no-free-port"
	TAKEN="$TAKEN $STUB_TCP"
	;;
invite-carrier)
	# A carries a loopback stub table and listens on it; B starts with a plain
	# CONNECT to that stub and NO carrier table at all, so the only way it learns
	# any other end is the table A's invite carries.
	;;
obfs) ;;
*) verdict FAIL "bad-MESH_CARRIER" ;;
esac

PSK=$(head -c 32 /dev/urandom | base64 | tr -d '\n')
KPSK=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')  # shared by all nodes of the run
printf '%s\n' "$PSK" > "$ROOT/test.psk"; chmod 600 "$ROOT/test.psk"
# Carrier table for scout-carrier mode: one shared table for the mesh, each
# node maps its own ends from node_id. Loopback-only by construction (the node
# refuses anything else); the pub fields ride along as contract (d') ballast
# and are not consulted by the mapper.
if [ "${MESH_CARRIER:-obfs}" = scout-carrier ]; then
	_pub_a=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
	_pub_b=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
	_pub_c=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
	CARRIER_TABLE='[{"kind":"wifi-scout","addr":"239.255.42.98:'"$Z_a"'","node_id":"node-a","pub":"'"$_pub_a"'"}'
	CARRIER_TABLE=$CARRIER_TABLE',{"kind":"wifi-scout","addr":"239.255.42.98:'"$Z_a"'","node_id":"node-b","pub":"'"$_pub_b"'"}'
	CARRIER_TABLE=$CARRIER_TABLE',{"kind":"wifi-scout","addr":"239.255.42.98:'"$Z_a"'","node_id":"node-c","pub":"'"$_pub_c"'"}'
	CARRIER_TABLE=$CARRIER_TABLE',{"kind":"stub","addr":"'"$HOST:$STUB_TCP"'","node_id":"node-a","pub":"'"$_pub_a"'"}]'
	export CARRIER_TABLE
	printf '%s\n' "$CARRIER_TABLE" > "$ROOT/carriers.json"; chmod 600 "$ROOT/carriers.json"
	_pub_a=""; _pub_b=""; _pub_c=""
fi

# mk_env:start
#   purpose: write one node's env file (0600)
#   input:   $1 label, $2 http port, $3 zenoh port, $4 connect address (host:port) or empty,
#            $5 extra tcp/ stub listen port or empty (scout mode, node a),
#            $6 tcp/ stub connect target host:port or empty (scout mode, node c)
#   sideEffects: creates $ROOT/$1/data and $ROOT/$1/node.env
# mk_env:end
mk_env() {
	mkdir -p "$ROOT/$1/data"; chmod 700 "$ROOT/$1" "$ROOT/$1/data"
	_s=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
	{
		echo "export MATRIX_HS_DATA_DIR='$ROOT/$1/data'"
		echo "export MATRIX_HS_LISTEN='$HOST:$2'"
		echo "export MATRIX_HS_SERVER_NAME='node-$1.test'"
		echo "export MATRIX_HS_NODE_ID='node-$1'"
		case ${MESH_CARRIER:-obfs} in
		scout)
			# LAN-multicast carrier: all nodes join the same group on loopback
			# (iface=bind=127.0.0.1 keeps everything loopback-only in tests).
			_listen="scout/239.255.42.98:$3#scout_psk_base64=$PSK;iface=$HOST;bind=$HOST:$3"
			[ -z "$5" ] || _listen="$_listen,tcp/$HOST:$5"
			echo "export MATRIX_HS_ZENOH_LISTEN='$_listen'"
			[ -z "$6" ] || echo "export MATRIX_HS_ZENOH_CONNECT='tcp/$6'"
			;;
		scout-carrier)
			# Carrier-table mode: the node maps MATRIX_HS_CARRIERS to endpoints
			# itself (carriers.rs). The table is shared by the mesh; node_id
			# decides which stub end is listen and which is connect. The
			# scout PSK rides BSDOS_SCOUT_PSK out of band (never in ps).
			echo "export BSDOS_SCOUT_PSK='$PSK'"
			echo "export MATRIX_HS_CARRIERS='$CARRIER_TABLE'"
			;;
		invite-carrier)
			# A holds the carrier table and listens on its stub; every other node
			# starts with a bare CONNECT to that stub and no carriers, so the
			# invite is what hands it the table.
			if [ "$1" = a ]; then
				_pub=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
				echo "export MATRIX_HS_CARRIERS='[{\"kind\":\"stub\",\"addr\":\"$HOST:$3\",\"node_id\":\"node-a\",\"pub\":\"$_pub\"}]'"
				_pub=""
			else
				echo "export MATRIX_HS_ZENOH_CONNECT='tcp/$4'"
			fi
			;;
		obfs)
			echo "export MATRIX_HS_ZENOH_LISTEN='obfs/$HOST:$3#obfs_psk_base64=$PSK'"
			[ -z "$4" ] || echo "export MATRIX_HS_ZENOH_CONNECT='obfs/$4#obfs_psk_base64=$PSK'"
			;;
		esac
		echo "export MATRIX_HS_ZENOH_SCOUTING='off'"
		echo "export MATRIX_HS_ZENOH_PREFIX='mrgd/mesh/room'"
		echo "export MATRIX_HS_KEYS_PREFIX='mrgd/mesh/keys'"
		echo "export MATRIX_HS_BARRIER_KEY='mrgd/mesh/barrier'"
		echo "export MATRIX_HS_KEYS_PSK='$KPSK'"
		echo "export MATRIX_HS_TOKEN_SECRET='$_s'"
		echo "export MATRIX_HS_CATCHUP_INTERVAL_SECS='$CATCHUP_S'"
		# Registration gate: the binary defaults to Closed (apply_server_registration_default).
		# Give each node a one-time token file so the harness can register via
		# m.login.registration_token; the file is read per request and truncated on success.
		_reg_tok=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
		printf '%s\n' "$_reg_tok" > "$ROOT/$1/reg.token"
		chmod 600 "$ROOT/$1/reg.token"
		echo "export MATRIX_HS_REGISTRATION_TOKEN_FILE='$ROOT/$1/reg.token'"
		# Observability is opt-in and belongs to the caller: a set MRGD_OBSERV is the
		# only way a scenario can see per-room subscribe/receive lines in a node log,
		# so nothing (a deliberate silence) is written when the caller did not ask.
		[ -z "${MRGD_OBSERV:-}" ] || echo "export MRGD_OBSERV='$MRGD_OBSERV'"
		# Same opt-in rule for close-reason diagnostics: MRGD_CLOSE_DIAG arms the
		# SIGUSR1 initiator-close handler (substrate/close_log.rs). Unset, SIGUSR1
		# keeps its default terminate, so only a diagnosed run changes behaviour.
		[ -z "${MRGD_CLOSE_DIAG:-}" ] || echo "export MRGD_CLOSE_DIAG='$MRGD_CLOSE_DIAG'"
	} > "$ROOT/$1/node.env"
	chmod 600 "$ROOT/$1/node.env"
}
for _l in $LABELS; do
	eval "_h=\$H_$_l; _z=\$Z_$_l"
	if [ "$_l" = a ]; then _c=""; else _c="$HOST:$Z_a"; fi
	_sl=""; _sc=""
	case ${MESH_CARRIER:-obfs} in
	scout|scout-carrier)
		[ "$_l" = a ] && _sl=${STUB_TCP:-}
		[ "$_l" = c ] && _sc="$HOST:${STUB_TCP:-}"
		;;
	esac
	mk_env "$_l" "$_h" "$_z" "$_c" "$_sl" "$_sc"
done
PSK=""; KPSK=""
# no wildcard or non-loopback listen address may appear in any env file
if grep -hE "0\.0\.0\.0|\[::\]" "$ROOT"/*/node.env >/dev/null 2>&1; then verdict FAIL "forbidden-listen-host"; fi

# log_cap:start
#   purpose: abort the run when any node log exceeds MESH_MAX_LOG_MB
#   output:  none; calls verdict FAIL log-cap (own loop variable: callers iterate on _l)
# log_cap:end
log_cap() {
	_max=$((MAXMB * 1048576))
	for _cl in $LABELS; do
		[ -f "$ROOT/$_cl/log" ] || continue
		_sz=$(stat -f %z "$ROOT/$_cl/log" 2>/dev/null || stat -c %s "$ROOT/$_cl/log" 2>/dev/null || echo 0)
		[ "$_sz" -le "$_max" ] || verdict FAIL "log-cap"
	done
}

for _l in $LABELS; do
	(
		cd "$ROOT/$_l" && . ./node.env && mrgd_harness_guard && exec nohup nice -n 15 "$MESH_BIN" >"$ROOT/$_l/log" 2>&1 </dev/null
	) &
	echo $! > "$ROOT/$_l/pid"
done

# wait for every HTTP endpoint
for _l in $LABELS; do
	eval "_h=\$H_$_l"; _i=0
	until curl --noproxy '*' -sf -m 3 "http://$HOST:$_h/_matrix/client/versions" >/dev/null 2>&1; do
		log_cap
		kill -0 "$(cat "$ROOT/$_l/pid")" 2>/dev/null || verdict FAIL "node-$_l-exited"
		_i=$((_i + 1)); [ $_i -le "$WAIT_S" ] || verdict FAIL "node-$_l-http-timeout"
		sleep 1
	done
done
log "all nodes answer"

# listeners: loopback only; own keys distinct. In scout mode the group socket binds
# the MULTICAST GROUP address (a unicast-bound socket never matches a multicast
# destination on FreeBSD, measured 23.11): the group address opens no unicast port
# and membership stays on the configured (loopback) interface, so it passes the
# no-external-listen gate by the same reasoning as 127.0.0.1.
for _l in $LABELS; do
	_pid=$(cat "$ROOT/$_l/pid")
	_grp_ok=""
	case ${MESH_CARRIER:-obfs} in
	scout|scout-carrier) _grp_ok='&& $6 !~ /^239\.255\.42\.98:/' ;;
	esac
	_bad=$(sockstat -4l | awk -v p="$_pid" "\$3==p $_grp_ok && \$6 !~ /^127\.0\.0\.1:/{print \$6}")
	_bad6=$(sockstat -6l | awk -v p="$_pid" '$3==p{print $6}')
	{ [ -z "$_bad" ] && [ -z "$_bad6" ]; } || verdict FAIL "node-$_l-listens-off-loopback"
done
KEYS=$(for _l in $LABELS; do cat "$ROOT/$_l"/data/*.key 2>/dev/null | od -An -tx1 | tr -d ' \n'; echo; done | grep -v '^$' | sort | uniq -d)
[ -z "$KEYS" ] || verdict FAIL "shared-node-key"

# peer link: obfs counts TCP connections to a's zenoh port; scout counts a bound
# UDP socket on the shared group port per node (convergence itself is proven by
# the scenario's message flow, not by sockets).
case ${MESH_CARRIER:-obfs} in
scout|scout-carrier)
	# Every node must hold the shared group socket. PEERS counts the members
	# besides a, the way the obfs branch counts a's TCP peers: without it the
	# final verdict line reads an unbound variable under `set -u` and the run
	# dies after a successful round trip.
	PEERS=0
	for _l in $LABELS; do
		_pid=$(cat "$ROOT/$_l/pid"); _i=0
		until sockstat -4u | awk -v p="$_pid" '$3==p' | grep -q ":$Z_a"; do
			log_cap
			_i=$((_i + 1)); [ $_i -le 60 ] || verdict FAIL "node-$_l-no-group-socket"; sleep 1
		done
		[ "$_l" = a ] || PEERS=$((PEERS + 1))
	done
	[ "$PEERS" -ge $((N - 1)) ] || verdict FAIL "peer-count-$PEERS"
	log "peers on the group: $PEERS"
	;;
*)
	for _l in $LABELS; do
		[ "$_l" != a ] || continue
		_pid=$(cat "$ROOT/$_l/pid"); _i=0
		until sockstat -4c | awk -v p="$_pid" '$3==p' | grep -q ":$Z_a"; do
			log_cap
			_i=$((_i + 1)); [ $_i -le 60 ] || verdict FAIL "node-$_l-no-peer-link"; sleep 1
		done
	done
	_pa=$(cat "$ROOT/a/pid")
	PEERS=$(sockstat -4c | awk -v p="$_pa" '$3!=p' | grep -c ":$Z_a")
	[ "$PEERS" -ge $((N - 1)) ] || verdict FAIL "peer-count-$PEERS"
	log "peers on a: $PEERS"
	;;
esac

# call:start
#   purpose: one HTTP call to a node; sets CODE and BODY; token goes through a 0600 header file
#   input:   $1 method, $2 base url, $3 path, $4 token or empty, $5 json body or empty
# call:end
HDR="$ROOT/.hdr"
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
#   purpose: register a user (two-step dummy auth), retrying on 503 up to STEP_S seconds
#   input:   $1 base url, $2 user name; output: token on stdout, empty on failure
# register:end
register() {
	_pw=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n'); _w=0; _tk=""; _k=0
	_rtok=${3:-}
	while [ -z "$_tk" ] && [ "$_w" -le "$STEP_S" ]; do
		log_cap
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
		[ -n "$_tk" ] || { sleep 3; _w=$((_w + 3)); }
	done
	printf '%s' "$_tk"
}
send_msg() {
	call PUT "$1" "/_matrix/client/v3/rooms/$3/send/m.room.message/mesh-$(date +%s)-$$-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')" "$2" \
		"{\"msgtype\":\"m.text\",\"body\":\"$4\"}"
}
sees_msg() {
	_si=0
	while [ "$_si" -lt "$5" ]; do
		log_cap
		if call GET "$1" "/_matrix/client/v3/rooms/$3/messages?dir=b&limit=100" "$2" &&
			printf '%s' "$BODY" | jq -e --arg b "$4" '[.chunk[]? | select(.content.body == $b)] | length > 0' >/dev/null 2>&1; then
			return 0
		fi
		_si=$((_si + 3)); sleep 3
	done
	return 1
}

TAG=$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')
for _l in $LABELS; do
	eval "U_$_l=http://$HOST:\$H_$_l"
	eval "_u=\$U_$_l"
	_rtok=$(cat "$ROOT/$_l/reg.token")
	_t=$(register "$_u" "mesh_${_l}_$TAG" "$_rtok"); [ -n "$_t" ] || verdict FAIL "register-$_l"
	eval "T_$_l=\$_t"
done
# user_ids:start
#   purpose: learn each node's registered user_id (the invite below names it)
#   input:   U_<label>, T_<label> (set above)
#   output:  UID_<label>
#   sideEffects: none (one authenticated read per node)
# user_ids:end
for _l in $LABELS; do
	eval "_u=\$U_$_l; _t=\$T_$_l"
	call GET "$_u" /_matrix/client/v3/account/whoami "$_t" || verdict FAIL "whoami-$_l:$CODE"
	_uid=$(printf '%s' "$BODY" | jq -r '.user_id // empty')
	[ -n "$_uid" ] || verdict FAIL "whoami-$_l-no-user-id"
	eval "UID_$_l=\$_uid"
done
call POST "$U_a" /_matrix/client/v3/createRoom "$T_a" "{\"name\":\"mesh-$TAG\",\"preset\":\"public_chat\"}" || verdict FAIL "create-room"
RID=$(printf '%s' "$BODY" | jq -r '.room_id // empty'); [ -n "$RID" ] || verdict FAIL "create-room-no-id"
# invite_first:start
#   purpose: A node stores nothing of a room it has no local member and no invite for
#            (docs/selective-replication.md section 4), so a join by room id from a
#            node that has never heard of the room cannot work however public the room
#            is. Invite each peer first: the invite carries the room secret that puts
#            the room into the peer's selective set, which is what lets the join below
#            find the room at all (design section 5, invite lifecycle).
#   input:   RID, T_a, UID_<label>
#   output:  none
#   sideEffects: one m.room.member(invite) per peer via POST .../invite
# invite_first:end
for _l in $LABELS; do
	[ "$_l" != a ] || continue
	eval "_uid=\$UID_$_l"
	call POST "$U_a" "/_matrix/client/v3/rooms/$RID/invite" "$T_a" "{\"user_id\":\"$_uid\"}" || verdict FAIL "invite-$_l:$CODE"
done
log "invited peers"
for _l in $LABELS; do
	[ "$_l" != a ] || continue
	eval "_u=\$U_$_l; _t=\$T_$_l"; _i=0
	until call POST "$_u" "/_matrix/client/v3/join/$RID" "$_t" '{}'; do
		log_cap
		_i=$((_i + 5)); [ "$_i" -lt "$STEP_S" ] || verdict FAIL "join-$_l"; sleep 5
	done
done
log "joined by room id"
for _l in $LABELS; do
	[ "$_l" != a ] || continue
	eval "_u=\$U_$_l; _t=\$T_$_l"
	send_msg "$U_a" "$T_a" "$RID" "a-to-$_l-$TAG" || verdict FAIL "send-a-to-$_l"
	sees_msg "$_u" "$_t" "$RID" "a-to-$_l-$TAG" "$STEP_S" || verdict FAIL "a-to-$_l-not-seen"
	send_msg "$_u" "$_t" "$RID" "$_l-to-a-$TAG" || verdict FAIL "send-$_l-to-a"
	sees_msg "$U_a" "$T_a" "$RID" "$_l-to-a-$TAG" "$STEP_S" || verdict FAIL "$_l-to-a-not-seen"
done
rm -f "$HDR"
verdict PASS "nodes=$N peers=$PEERS join=ok msgs=ok"
