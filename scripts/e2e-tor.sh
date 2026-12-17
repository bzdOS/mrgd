#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/e2e-tor.sh
# PURPOSE: E0 tor-carrier loopback scenario (2 nodes): both nodes carry a tor
#          carrier table (tor/<host>:port, host a .onion name); each dials the
#          other through a minimal SOCKS5 stub on 127.0.0.1:9050 (no tor
#          daemon anywhere in the test) which forwards CONNECT by port to the
#          peer's plain tcp/ zenoh listen on loopback. Message flow both ways
#          must deliver; verdict line is TOR CARRIER PASS|FAIL.
# DEPENDENCIES: sh, curl, jq, sockstat, od, python3, mktemp, sed, awk, base64;
#               node binary built into target-e2e-tor (separate CARGO_TARGET_DIR
#               — scenario binaries never pollute the shared target)
# PUBLIC_API: script (env: MESH_BIN, TARGET_DIR (default target-e2e-tor),
#             STEP_S (default 90), WAIT_S (default 150));
#             acceptance: sh scripts/e2e-tor.sh 2>&1 | grep -q 'TOR CARRIER PASS'
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
. "$HERE/harness-guard.sh"
STEP=${STEP_S:-90}
WAIT=${WAIT_S:-150}
STUB_PORT=9050           # TOR_DEFAULT_SOCKS5_ADDR: endpoint params carry nothing,
                         # so the link dials the classic tor SOCKS port on loopback.
ROOT=""
STUB_PID=""
log() { echo "e2e-tor: $*" >&2; }
cleanup() {
	[ -n "${STUB_PID:-}" ] && kill "$STUB_PID" 2>/dev/null && true
	if [ -n "${ROOT:-}" ] && [ -d "$ROOT" ]; then
		MESH_ROOT="$ROOT" sh "$HERE/mesh-down.sh" >/dev/null 2>&1
	fi
}
verdict() {
	echo "TOR CARRIER $1: $2"
	cleanup
	if [ "$1" = PASS ]; then exit 0; else exit 1; fi
}
trap cleanup EXIT INT TERM
for _t in curl jq sockstat od python3 mktemp sed awk base64; do
	command -v "$_t" >/dev/null 2>&1 || verdict FAIL "missing-tool-$_t"
done
# build:start
#   purpose: cluster-feature node binary into a scenario-private target dir
#   input:  MESH_BIN or the repo checkout
#   output: MESH_BIN set to an executable path
#   sideEffects: compiles once into TARGET_DIR
# build:end
TARGET_DIR="${TARGET_DIR:-$REPO/target-e2e-tor}"; export TARGET_DIR
if [ -z "${MESH_BIN:-}" ]; then
	log "building cluster binary into $TARGET_DIR (cold start takes minutes)"
	mkdir -p "$TARGET_DIR" || verdict FAIL "target-dir-mkdir"
	if ! (cd "$REPO" && CARGO_TARGET_DIR="$TARGET_DIR" cargo build -q --features cluster --bin matrix-hs \
		> "$TARGET_DIR/build.log" 2>&1); then
		cat "$TARGET_DIR/build.log" >&2
		verdict FAIL "scenario-build-failed"
	fi
	MESH_BIN="$TARGET_DIR/debug/matrix-hs"
fi
[ -x "$MESH_BIN" ] || verdict FAIL "MESH_BIN-not-executable"
log "binary=$MESH_BIN"
# stub port: the link dials 127.0.0.1:9050 by default; it must be free and loopback only
if sockstat -4l | awk '{print $6}' | grep -q ":$STUB_PORT\$"; then verdict FAIL "stub-port-$STUB_PORT-taken"; fi
# root + ports
ROOT=$(mktemp -d "${TMPDIR:-/tmp}/e2e-tor.XXXXXX") || verdict FAIL "root-mkdir"
chmod 700 "$ROOT"; : > "$ROOT/.mesh-marker"
log "mesh-root=$ROOT"
free_port() {
	_p=$1; _avoid="$2"
	while [ "$_p" -lt 28600 ]; do
		case " $_avoid " in *" $_p "*) _p=$((_p + 1)); continue ;; esac
		sockstat -4l | awk '{print $6}' | grep -q ":$_p\$" || { echo "$_p"; return 0; }
		_p=$((_p + 1))
	done
	return 1
}
TAKEN=""
for _l in a b; do
	_h=$(free_port 28400 "$TAKEN"); [ -n "$_h" ] || verdict FAIL "no-free-port"; TAKEN="$TAKEN $_h"
	_z=$(free_port 28400 "$TAKEN"); [ -n "$_z" ] || verdict FAIL "no-free-port"; TAKEN="$TAKEN $_z"
	eval "H_$_l=$_h; Z_$_l=$_z"
done
ZA=$Z_a; ZB=$Z_b; HA=$H_a; HB=$H_b
# SOCKS5 stub: binds 127.0.0.1 only (guard: never 0.0.0.0), forwards CONNECT by port
# to 127.0.0.1:<requested port>; the .onion name is a label, the stub resolves nothing.
cat > "$ROOT/socks5_stub.py" <<'PYEOF'
import socket, sys, threading, time
LOG = sys.argv[1]
PROXY = ("127.0.0.1", 9050)
def log(*a):
    with open(LOG, "a") as f:
        f.write(time.strftime("%H:%M:%S ") + " ".join(str(x) for x in a) + "\n")
        f.flush()
def recvn(conn, n):
    b = b""
    while len(b) < n:
        c = conn.recv(n - len(b))
        if not c:
            return None
        b += c
    return b
def relay(a, b):
    try:
        while True:
            data = a.recv(65536)
            if not data:
                break
            b.sendall(data)
    except OSError:
        pass
    try:
        b.shutdown(socket.SHUT_WR)
    except OSError:
        pass
def handle(conn):
    try:
        greeting = recvn(conn, 3)
        if greeting is None or greeting != b"\x05\x01\x00":
            return
        conn.sendall(b"\x05\x00")
        head = recvn(conn, 4)
        if head is None or head[0] != 5 or head[1] != 1 or head[3] != 3:
            return
        dl = recvn(conn, 1)
        if dl is None:
            return
        n = dl[0]
        domain = recvn(conn, n).decode("utf-8", "replace")
        port_b = recvn(conn, 2)
        if port_b is None:
            return
        port = port_b[0] * 256 + port_b[1]
        log("CONNECT", domain, port, "from", conn.getpeername()[1])
        try:
            remote = socket.create_connection(("127.0.0.1", port), timeout=10)
        except OSError as e:
            log("CONNECT-FAIL", domain, port, e)
            try:
                conn.sendall(b"\x05\x01\x00\x01\x00\x00\x00\x00\x00\x00")
            except OSError:
                pass
            return
        conn.sendall(b"\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00")
        t1 = threading.Thread(target=relay, args=(conn, remote), daemon=True)
        t2 = threading.Thread(target=relay, args=(remote, conn), daemon=True)
        t1.start(); t2.start(); t1.join(); t2.join()
    except OSError:
        pass
    finally:
        try:
            conn.close()
        except OSError:
            pass
srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(PROXY)
srv.listen(64)
log("LISTEN", PROXY)
while True:
    try:
        c, _ = srv.accept()
    except OSError:
        break
    threading.Thread(target=handle, args=(c,), daemon=True).start()
PYEOF
python3 "$ROOT/socks5_stub.py" "$ROOT/stub.log" &
STUB_PID=$!
log "stub pid=$STUB_PID on 127.0.0.1:$STUB_PORT"
_i=0
until sockstat -4l | awk '{print $6}' | grep -qE "127\.0\.0\.1:$STUB_PORT\$"; do
	kill -0 "$STUB_PID" 2>/dev/null || verdict FAIL "stub-exited"
	_i=$((_i + 1)); [ "$_i" -le 60 ] || verdict FAIL "stub-listen-timeout"
	sleep 1
done
log "stub listening"
# keys + tokens (one shared PSK for the cluster layer, one registration token file per node)
KPSK=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
_pub_a=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
_pub_b=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
# mk_env:start
#   purpose: write one node's env file (0600); tor carrier table, plain tcp zenoh
#            listen on loopback, scouting off, registration by token file.
#   input:   $1 label, $2 http port, $3 zenoh port, $4 peer onion:port, $5 peer node_id
#   sideEffects: creates $ROOT/$1/data and $ROOT/$1/node.env
# mk_env:end
mk_env() {
	mkdir -p "$ROOT/$1/data"; chmod 700 "$ROOT/$1" "$ROOT/$1/data"
	_s=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
	{
		echo "export MATRIX_HS_DATA_DIR='$ROOT/$1/data'"
		echo "export MATRIX_HS_LISTEN='127.0.0.1:$2'"
		echo "export MATRIX_HS_SERVER_NAME='node-$1.test'"
		echo "export MATRIX_HS_NODE_ID='node-$1'"
		echo "export MATRIX_HS_ZENOH_LISTEN='tcp/127.0.0.1:$3'"
		echo "export MATRIX_HS_CARRIERS='[{\"kind\":\"tor\",\"addr\":\"'$4'\",\"node_id\":\"$5\",\"pub\":\"$_pub\"}]'"
		echo "export MATRIX_HS_ZENOH_SCOUTING='off'"
		echo "export MATRIX_HS_ZENOH_PREFIX='mrgd/tor/room'"
		echo "export MATRIX_HS_KEYS_PREFIX='mrgd/tor/keys'"
		echo "export MATRIX_HS_BARRIER_KEY='mrgd/tor/barrier'"
		echo "export MATRIX_HS_KEYS_PSK='$KPSK'"
		echo "export MATRIX_HS_TOKEN_SECRET='$_s'"
		echo "export MATRIX_HS_REGISTRATION_TOKEN_FILE='$ROOT/$1/reg.token'"
		echo "export MATRIX_HS_CATCHUP_INTERVAL_SECS='10'"
		_reg_tok=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
		printf '%s\n' "$_reg_tok" > "$ROOT/$1/reg.token"; chmod 600 "$ROOT/$1/reg.token"
	} > "$ROOT/$1/node.env"
	chmod 600 "$ROOT/$1/node.env"
	_pub=""; _s=""
}
_pub="$_pub_a"; mk_env a "$HA" "$ZA" "b.onion:$ZB" node-b
_pub="$_pub_b"; mk_env b "$HB" "$ZB" "a.onion:$ZA" node-a
KPSK=""; _pub_a=""; _pub_b=""
# no wildcard or non-loopback listen address may appear in any env file
if grep -hE "0\.0\.0\.0|\[::\]" "$ROOT"/*/node.env >/dev/null 2>&1; then verdict FAIL "forbidden-listen-host"; fi
# start both nodes
for _l in a b; do
	(
		cd "$ROOT/$_l" && . ./node.env && mrgd_harness_guard && exec nohup nice -n 15 "$MESH_BIN" >"$ROOT/$_l/log" 2>&1 </dev/null
	) &
	echo $! > "$ROOT/$_l/pid"
done
# wait for every HTTP endpoint
for _l in a b; do
	eval "_h=\$H_$_l"; _i=0
	until curl --noproxy '*' -sf -m 3 "http://127.0.0.1:$_h/_matrix/client/versions" >/dev/null 2>&1; do
		kill -0 "$(cat "$ROOT/$_l/pid")" 2>/dev/null || verdict FAIL "node-$_l-exited"
		_i=$((_i + 1)); [ "$_i" -le "$WAIT" ] || verdict FAIL "node-$_l-http-timeout"
		sleep 1
	done
done
log "all nodes answer"
# loopback-only listen guard
for _l in a b; do
	_pid=$(cat "$ROOT/$_l/pid")
	_bad=$(sockstat -4l | awk -v p="$_pid" '$3==p && $6 !~ /^127\.0\.0\.1:/{print $6}')
	_bad6=$(sockstat -6l | awk -v p="$_pid" '$3==p{print $6}')
	{ [ -z "$_bad" ] && [ -z "$_bad6" ]; } || verdict FAIL "node-$_l-listens-off-loopback"
done
# link wait: each node must hold a TCP connection to the stub (tor carrier used on the wire)
for _l in a b; do
	_pid=$(cat "$ROOT/$_l/pid"); _i=0
	until sockstat -4c | awk -v p="$_pid" '$3==p' | grep -q ":$STUB_PORT"; do
		kill -0 "$_pid" 2>/dev/null || verdict FAIL "node-$_l-exited"
		_i=$((_i + 1)); [ "$_i" -le "$STEP" ] || verdict FAIL "node-$_l-no-tor-link"
		sleep 1
	done
done
log "both nodes hold tor links via the stub"
# call:start
#   purpose: one HTTP call to a node; sets CODE and BODY; token via a 0600 header file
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
	CODE=${c_raw#*
}
	BODY=${c_raw%
*}
	[ "$CODE" = 200 ]
}
# register:start
#   purpose: register a user (two-step: registration token from the per-node token file)
#   input:   $1 base url, $2 user name, $3 token file; output: token on stdout
# register:end
register() {
	_pw=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n'); _w=0; _tk=""; _k=0
	_rtok=$(cat "$3")
	while [ -z "$_tk" ] && [ "$_w" -le "$STEP" ]; do
		_k=$((_k + 1)); _un="$2$_k"
		call POST "$1" /_matrix/client/v3/register "" "{\"username\":\"$_un\",\"password\":\"$_pw\"}"
		_s=$(printf '%s' "$BODY" | jq -r '.session // empty' 2>/dev/null)
		if [ -n "$_s" ]; then
			call POST "$1" /_matrix/client/v3/register "" \
				"{\"username\":\"$_un\",\"password\":\"$_pw\",\"auth\":{\"type\":\"m.login.registration_token\",\"token\":\"$_rtok\",\"session\":\"$_s\"}}"
		fi
		_tk=$(printf '%s' "$BODY" | jq -r '.access_token // empty' 2>/dev/null)
		[ -n "$_tk" ] || { sleep 3; _w=$((_w + 3)); }
	done
	printf '%s' "$_tk"
}
send_msg() {
	call PUT "$1" "/_matrix/client/v3/rooms/$3/send/m.room.message/tor-$(date +%s)-$$-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')" "$2" \
		"{\"msgtype\":\"m.text\",\"body\":\"$4\"}"
}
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
TAG=$(od -An -N4 -tx1 /dev/urandom | tr -d ' \n')
U_a=http://127.0.0.1:$HA; U_b=http://127.0.0.1:$HB
for _l in a b; do
	eval "_u=\$U_$_l"; _t=$(register "$_u" "mesh_${_l}_$TAG" "$ROOT/$_l/reg.token"); [ -n "$_t" ] || verdict FAIL "register-$_l"
	eval "T_$_l=\$_t"
	call GET "$_u" /_matrix/client/v3/account/whoami "$_t" || verdict FAIL "whoami-$_l:$CODE"
	_uid=$(printf '%s' "$BODY" | jq -r '.user_id // empty')
	[ -n "$_uid" ] || verdict FAIL "whoami-$_l-no-user-id"
	eval "UID_$_l=\$_uid"
done
log "alice=$UID_a bob=$UID_b"
call POST "$U_a" /_matrix/client/v3/createRoom "$T_a" "{\"name\":\"tor-mesh-$TAG\",\"preset\":\"public_chat\"}" || verdict FAIL "create-room:$CODE"
RID=$(printf '%s' "$BODY" | jq -r '.room_id // empty'); [ -n "$RID" ] || verdict FAIL "create-room-no-id"
log "room=$RID"
call POST "$U_a" "/_matrix/client/v3/rooms/$RID/invite" "$T_a" "{\"user_id\":\"$UID_b\"}" || verdict FAIL "invite-b:$CODE"
_i=0
until call POST "$U_b" "/_matrix/client/v3/join/$RID" "$T_b" '{}'; do
	_i=$((_i + 5)); [ "$_i" -lt "$STEP" ] || verdict FAIL "join-b"; sleep 5
done
log "joined by room id"
send_msg "$U_a" "$T_a" "$RID" "a-to-b-$TAG" || verdict FAIL "send-a-to-b"
sees_msg "$U_b" "$T_b" "$RID" "a-to-b-$TAG" "$STEP" || verdict FAIL "a-to-b-not-seen"
send_msg "$U_b" "$T_b" "$RID" "b-to-a-$TAG" || verdict FAIL "send-b-to-a"
sees_msg "$U_a" "$T_a" "$RID" "b-to-a-$TAG" "$STEP" || verdict FAIL "b-to-a-not-seen"
rm -f "$HDR"
verdict PASS "nodes=2 links=tor-via-stub join=ok msgs=ok"
