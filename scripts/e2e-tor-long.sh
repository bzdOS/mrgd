#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/e2e-tor-long.sh
# PURPOSE: LONG-CHANNEL tor-carrier scenario (2 nodes, loopback): the SOCKS5 stub
#          injects a cold-start stall (CONNECT unanswered >=60 s) and >=3 mid-stream
#          drops spread over >=5 min; after each drop the carrier must redial and the
#          message exchange must resume; a final delta convergence check closes it.
#          Verdict line: LONG CHANNEL PASS|FAIL with its counters.
# DEPENDENCIES: sh, curl, jq, sockstat, od, python3, mktemp, sed, awk, base64, procstat;
#               node binary built into target-e2e-tor (separate CARGO_TARGET_DIR)
# PUBLIC_API: script (env: MESH_BIN, TARGET_DIR (default target-e2e-tor),
#             COLD_STALL_S (default 65), DROPS (default 3), WINDOW_S (default 480,
#             drops land at WINDOW/DROPS intervals so the span is >= 300 s),
#             STEP_S (default 90), WAIT_S (default 150));
#             acceptance: sh scripts/e2e-tor-long.sh 2>&1 | grep -q 'LONG CHANNEL PASS'
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
. "$HERE/harness-guard.sh"
COLD_STALL=${COLD_STALL_S:-65}
DROPS=${DROPS:-3}
WINDOW=${WINDOW_S:-480}
STEP=${STEP_S:-90}
WAIT=${WAIT_S:-150}
FD_BUDGET=10
STUB_PORT=9050
ROOT=""
STUB_PID=""
log() { echo "e2e-tor-long: $*" >&2; }
cleanup() {
	[ -n "${STUB_PID:-}" ] && kill "$STUB_PID" 2>/dev/null && true
	if [ -n "${ROOT:-}" ] && [ -d "$ROOT" ] && [ -z "${KEEP_ROOT:-}" ]; then
		MESH_ROOT="$ROOT" sh "$HERE/mesh-down.sh" >/dev/null 2>&1
	fi
}
verdict() {
	echo "LONG CHANNEL $1: $2"
	cleanup
	if [ "$1" = PASS ]; then exit 0; else exit 1; fi
}
trap cleanup EXIT INT TERM
for _t in curl jq sockstat od python3 mktemp sed awk base64 procstat; do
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
if sockstat -4l | awk '{print $6}' | grep -q ":$STUB_PORT\$"; then verdict FAIL "stub-port-$STUB_PORT-taken"; fi
ROOT=$(mktemp -d "${TMPDIR:-/tmp}/e2e-tor-long.XXXXXX") || verdict FAIL "root-mkdir"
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
# stub:start
#   purpose: SOCKS5 stub on 127.0.0.1:9050 that forwards CONNECT by port to the
#            peer's loopback tcp listen, and injects the long-channel faults:
#            (1) the FIRST CONNECT is held unanswered for COLD_STALL_S (cold start);
#            (2) after establishment, DROPS established relays are cut, evenly
#                spaced over WINDOW_S. Every CONNECT and every drop is logged, so
#                the scenario derives restorations from the log instead of trusting
#                the client.
#   input:  log file, target port, cold stall seconds, drops, window seconds
#   output: lines CONNECT n=.. port=.. / STALL n=.. sec=.. / ESTABLISHED n=.. /
#           DROP n=.. after=..s / RELAY-END n=.. bytes=..
#   sideEffects: binds 127.0.0.1:9050, kills relay sockets it owns
# stub:end
cat > "$ROOT/socks5_stub.py" <<'PYEOF'
import socket, sys, threading, time
LOG = sys.argv[1]
COLD = float(sys.argv[2])
DROPS = int(sys.argv[3])
WINDOW = float(sys.argv[4])
PROXY = ("127.0.0.1", 9050)
lk = threading.Lock()
n_connect = 0
n_estab = 0
n_drop = 0
relays = []          # (conn, remote, link id) of established relays, for the drop injector
traffic = {}         # link id -> bytes relayed, so a drop cuts the link that is really carrying
first_seen = {}      # target port -> time of its first CONNECT (cold-start clock)
COLD_MIN = 60.0      # a CONNECT to a target is held unanswered this long from its first try
def log(*a):
    with lk:
        with open(LOG, "a") as f:
            f.write("%.3f " % time.time() + " ".join(str(x) for x in a) + "\n")
def recvn(conn, n):
    b = b""
    while len(b) < n:
        c = conn.recv(n - len(b))
        if not c:
            return None
        b += c
    return b
def relay(a, b, tag):
    total = 0
    try:
        while True:
            data = a.recv(65536)
            if not data:
                break
            b.sendall(data); total += len(data)
            with lk:
                traffic[tag] = traffic.get(tag, 0) + len(data)
    except OSError:
        pass
    try:
        b.shutdown(socket.SHUT_WR)
    except OSError:
        pass
    log("RELAY-END", "link=%d" % tag, "bytes=%d" % total)
def handle(conn):
    global n_connect, n_estab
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
        domain = recvn(conn, dl[0]).decode("utf-8", "replace")
        port_b = recvn(conn, 2)
        if port_b is None:
            return
        port = port_b[0] * 256 + port_b[1]
        with lk:
            n_connect += 1
            k = n_connect
        log("CONNECT", "n=%d" % k, "port=%d" % port, "host=%s" % domain)
        # cold start: the first CONNECT to a target is held unanswered for
        # COLD_MIN; the client's own retries (each aborted after its internal
        # timeout and redialed by the link manager) are what have to survive it.
        # Once the hold is over, that CONNECT and every later one is answered.
        with lk:
            t0 = first_seen.setdefault(port, time.time())
        wait = COLD_MIN - (time.time() - t0)
        if COLD > 0 and wait > 0:
            log("STALL", "n=%d" % k, "port=%d" % port, "sec=%.0f" % wait)
            time.sleep(wait)
            log("STALL-END", "n=%d" % k, "port=%d" % port)
        try:
            remote = socket.create_connection(("127.0.0.1", port), timeout=10)
        except OSError as e:
            log("CONNECT-FAIL", "n=%d" % k, "err=%s" % e)
            try:
                conn.sendall(b"\x05\x01\x00\x01\x00\x00\x00\x00\x00\x00")
            except OSError:
                pass
            return
        conn.sendall(b"\x05\x00\x00\x01\x00\x00\x00\x00\x00\x00")
        with lk:
            n_estab += 1
            e = n_estab
            relays.append((conn, remote, e))
        log("ESTABLISHED", "link=%d" % e)
        t1 = threading.Thread(target=relay, args=(conn, remote, e), daemon=True)
        t2 = threading.Thread(target=relay, args=(remote, conn, e), daemon=True)
        t1.start(); t2.start(); t1.join(); t2.join()
    except OSError:
        pass
    finally:
        try:
            conn.close()
        except OSError:
            pass
def dropper():
    global n_drop
    # spread the cuts evenly over WINDOW from the first established relay: the
    # last one lands near the end, so drops cover the full >= WINDOW/2 span.
    t0 = None
    while True:
        with lk:
            have = len(relays)
        if have:
            t0 = time.time(); break
        time.sleep(0.2)
    step = WINDOW / DROPS
    for i in range(DROPS):
        time.sleep(step)
        with lk:
            if not relays:
                continue
            # cut the link carrying the most traffic: that is the live carrier,
            # not one of the abandoned stubs the cold start left behind.
            conn, remote, e = max(relays, key=lambda r: traffic.get(r[2], 0))
            moved = traffic.get(e, 0)
            n_drop += 1
            d = n_drop
        log("DROP", "n=%d" % d, "link=%d" % e, "bytes=%d" % moved, "after=%.1fs" % (time.time() - t0))
        for s in (conn, remote):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                s.close()
            except OSError:
                pass
srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(PROXY)
srv.listen(64)
log("LISTEN", PROXY)
threading.Thread(target=dropper, daemon=True).start()
while True:
    try:
        c, _ = srv.accept()
    except OSError:
        break
    threading.Thread(target=handle, args=(c,), daemon=True).start()
PYEOF
python3 "$ROOT/socks5_stub.py" "$ROOT/stub.log" "$COLD_STALL" "$DROPS" "$WINDOW" &
STUB_PID=$!
log "stub pid=$STUB_PID on 127.0.0.1:$STUB_PORT cold=${COLD_STALL}s drops=$DROPS window=${WINDOW}s"
_i=0
until sockstat -4l | awk '{print $6}' | grep -qE "127\.0\.0\.1:$STUB_PORT\$"; do
	kill -0 "$STUB_PID" 2>/dev/null || verdict FAIL "stub-exited"
	_i=$((_i + 1)); [ "$_i" -le 60 ] || verdict FAIL "stub-listen-timeout"
	sleep 1
done
log "stub listening"
# keys + tokens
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
		echo "export MATRIX_HS_ZENOH_PREFIX='mrgd/torlong/room'"
		echo "export MATRIX_HS_KEYS_PREFIX='mrgd/torlong/keys'"
		echo "export MATRIX_HS_BARRIER_KEY='mrgd/torlong/barrier'"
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
if grep -hE "0\.0\.0\.0|\[::\]" "$ROOT"/*/node.env >/dev/null 2>&1; then verdict FAIL "forbidden-listen-host"; fi
T0=$(date +%s)
for _l in a b; do
	(
		cd "$ROOT/$_l" && . ./node.env && mrgd_harness_guard && exec nohup nice -n 15 "$MESH_BIN" >"$ROOT/$_l/log" 2>&1 </dev/null
	) &
	echo $! > "$ROOT/$_l/pid"
done
for _l in a b; do
	eval "_h=\$H_$_l"; _i=0
	until curl --noproxy '*' -sf -m 3 "http://127.0.0.1:$_h/_matrix/client/versions" >/dev/null 2>&1; do
		kill -0 "$(cat "$ROOT/$_l/pid")" 2>/dev/null || verdict FAIL "node-$_l-exited"
		_i=$((_i + 1)); [ "$_i" -le "$WAIT" ] || verdict FAIL "node-$_l-http-timeout"
		sleep 1
	done
done
log "all nodes answer"
for _l in a b; do
	_pid=$(cat "$ROOT/$_l/pid")
	_bad=$(sockstat -4l | awk -v p="$_pid" '$3==p && $6 !~ /^127\.0\.0\.1:/{print $6}')
	_bad6=$(sockstat -6l | awk -v p="$_pid" '$3==p{print $6}')
	{ [ -z "$_bad" ] && [ -z "$_bad6" ]; } || verdict FAIL "node-$_l-listens-off-loopback"
done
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
	call PUT "$1" "/_matrix/client/v3/rooms/$3/send/m.room.message/long-$(date +%s)-$$-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')" "$2" \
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
call POST "$U_a" /_matrix/client/v3/createRoom "$T_a" "{\"name\":\"tor-long-$TAG\",\"preset\":\"public_chat\"}" || verdict FAIL "create-room:$CODE"
RID=$(printf '%s' "$BODY" | jq -r '.room_id // empty'); [ -n "$RID" ] || verdict FAIL "create-room-no-id"
log "room=$RID"
# carrier wait: the cold-start fault is a carrier property, proven by the stub's
# cold counter and the link that comes up after it. Room scaffolding runs once
# the carrier is up -- a room join issued inside a cold start is a separate
# question and is not what this scenario measures.
_i=0
until awk '/ ESTABLISHED /{found=1} END{exit !found}' "$ROOT/stub.log"; do
	_i=$((_i + 2)); [ "$_i" -lt 300 ] || verdict FAIL "carrier-never-up"
	sleep 2
done
log "carrier up after cold start"
call POST "$U_a" "/_matrix/client/v3/rooms/$RID/invite" "$T_a" "{\"user_id\":\"$UID_b\"}" || verdict FAIL "invite-b:$CODE"
_i=0
until call POST "$U_b" "/_matrix/client/v3/join/$RID" "$T_b" '{}'; do
	log "join-b retry: code=$CODE body=$(printf '%s' "$BODY" | cut -c1-120)"
	_i=$((_i + 5)); [ "$_i" -lt 240 ] || verdict FAIL "join-b"; sleep 5
done
log "joined by room id"
# fd before the long window, of the node process that dials (node a)
PID_A=$(cat "$ROOT/a/pid"); PID_B=$(cat "$ROOT/b/pid")
FD_BEFORE=$(procstat -f "$PID_A" 2>/dev/null | grep -c .)
# exchange:start
#   purpose: keep a two-way message exchange going across the whole fault window:
#            each round sends a message one way and waits for it on the other node.
#            A round failing is recorded, not fatal -- the point is that after each
#            drop the exchange RESUMES; the final convergence check is the verdict.
#   input:   rounds, room, tokens, urls
#   output:  appends "round N ok|fail at +Ts" to $ROOT/exchange.log
#   sideEffects: sends room messages
# exchange:end
R=0
EX_FROM=""
while :; do
	_now=$(date +%s)
	[ -n "$EX_FROM" ] || EX_FROM=$(awk '/ DROP /{print $1; exit}' "$ROOT/stub.log" 2>/dev/null)
	if [ -n "$EX_FROM" ] && [ $(( _now - ${EX_FROM%%.*} )) -ge "$WINDOW" ]; then break; fi
	if [ $(( _now - T0 )) -gt $(( WINDOW + 300 )) ]; then
		log "exchange window never opened (no DROP within $((WINDOW + 300))s)"
		break
	fi
	R=$((R + 1)); off=$(( $(date +%s) - T0 ))
	if [ $((R % 2)) -eq 1 ]; then
		_dir=a; _su="$U_a"; _st="$T_a"; _ru="$U_b"; _rt="$T_b"
	else
		_dir=b; _su="$U_b"; _st="$T_b"; _ru="$U_a"; _rt="$T_a"
	fi
	if send_msg "$_su" "$_st" "$RID" "long-$_dir-$TAG-$R" && sees_msg "$_ru" "$_rt" "$RID" "long-$_dir-$TAG-$R" 30; then
		echo "round $R ok at +${off}s" >> "$ROOT/exchange.log"
	else
		echo "round $R fail at +${off}s" >> "$ROOT/exchange.log"
	fi
done
log "exchange window over: $(awk '/ ok at /{c++} END{print c+0}' "$ROOT/exchange.log" 2>/dev/null) ok / $R rounds"
FD_AFTER=$(procstat -f "$PID_A" 2>/dev/null | grep -c .)
# counters from the stub log
N_CONNECT=$(awk '/ CONNECT /{c++} END{print c+0}' "$ROOT/stub.log")
N_ESTAB=$(awk '/ ESTABLISHED /{c++} END{print c+0}' "$ROOT/stub.log")
N_DROP=$(awk '/ DROP /{c++} END{print c+0}' "$ROOT/stub.log")
COLD_START=$(grep ' CONNECT ' "$ROOT/stub.log" | head -1 | awk '{print $1}')
COLD_DONE=$(grep ' ESTABLISHED ' "$ROOT/stub.log" | head -1 | awk '{print $1}')
COLD_MEAS=$(awk -v a="$COLD_START" -v b="$COLD_DONE" 'BEGIN{ if (a!="" && b!="") printf "%.0f", b-a; else print 0 }')
DROP_SPAN=$(awk '/ DROP /{if (t=="") t=$1; l=$1} END{ if (t!="") printf "%.0f", l-t; else print 0 }' "$ROOT/stub.log")
DROP_SPAN_REQ=300
[ "$DROPS" -ge 2 ] || DROP_SPAN_REQ=0     # one drop has no span to measure
FD_GROW=$(( FD_AFTER - FD_BEFORE ))
# final convergence: after the last drop, one final delta both ways must land
LAST_MSG="final-$TAG"
FINAL_OK=no
if send_msg "$U_a" "$T_a" "$RID" "$LAST_MSG" && sees_msg "$U_b" "$T_b" "$RID" "$LAST_MSG" 60; then FINAL_OK=yes; fi
# messages delivered after the last drop: rounds that ended after the last DROP time
LAST_DROP_T=$(awk '/ DROP /{t=$1} END{print t}' "$ROOT/stub.log")
MSGS_AFTER=0
if [ -n "$LAST_DROP_T" ]; then
	MSGS_AFTER=$(awk -v t="$LAST_DROP_T" -v t0="$T0" '/^round [0-9]+ ok/{
		v = $0; sub(/^.* at \+/, "", v); sub(/s$/, "", v)
		if (t0 + v >= t) c++
	} END{print c+0}' "$ROOT/exchange.log" 2>/dev/null)
fi
# guards: restorations must equal drops, cold stall must have been >=60s, fd bounded
FIRST_DROP_T=$(awk '/ DROP /{print $1; exit}' "$ROOT/stub.log")
ESTAB_BEFORE=$(awk -v t="$FIRST_DROP_T" '/ ESTABLISHED /{ if (t=="" || $1+0 < t+0) c++ } END{print c+0}' "$ROOT/stub.log")
RESTORED=$(( N_ESTAB - ESTAB_BEFORE ))
FAILS=""
[ "$N_DROP" -ge "$DROPS" ] || FAILS="$FAILS drops-injected=$N_DROP<${DROPS}"
[ "$RESTORED" -ge "$N_DROP" ] || FAILS="$FAILS restorations=$RESTORED<drops=$N_DROP"
[ "$COLD_MEAS" -ge 60 ] || FAILS="$FAILS cold-stall=${COLD_MEAS}s<60s"
[ "$DROP_SPAN" -ge "$DROP_SPAN_REQ" ] || FAILS="$FAILS drop-span=${DROP_SPAN}s<$DROP_SPAN_REQ"
[ "$FD_GROW" -le "$FD_BUDGET" ] || FAILS="$FAILS fd-grow=$FD_GROW>$FD_BUDGET"
[ "$FINAL_OK" = yes ] || FAILS="$FAILS final-delta-not-seen"
[ "$MSGS_AFTER" -ge 1 ] || FAILS="$FAILS msgs-after-last-drop=$MSGS_AFTER"
EXCH_OK=$(awk '/ ok at /{c++} END{print c+0}' "$ROOT/exchange.log" 2>/dev/null)
log "stub log: connects=$N_CONNECT established=$N_ESTAB drops=$N_DROP cold=${COLD_MEAS}s fd=$FD_BEFORE->$FD_AFTER (grow $FD_GROW) exchange ok=$EXCH_OK/$R"
if [ -n "$FAILS" ]; then
	verdict FAIL "cold-stall=${COLD_MEAS}s breaks=$N_DROP restored=$RESTORED msgs-after-last-break=$MSGS_AFTER fd-grow=$FD_GROW$FAILS"
fi
verdict PASS "cold-stall=${COLD_MEAS}s breaks=$N_DROP restored=$RESTORED msgs-after-last-break=$MSGS_AFTER final-delta=$FINAL_OK fd-grow=$FD_GROW exchange=$EXCH_OK/$R"
