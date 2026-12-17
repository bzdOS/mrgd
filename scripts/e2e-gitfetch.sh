#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/e2e-gitfetch.sh
# PURPOSE: loopback acceptance for git remote helper mrgd:// fetch-leg.
#          Two cluster nodes A,B on loopback; each has its own git clone of a hub copy.
#          Room gates: one shared transport room — A creates it with a deterministic
#          alias (room_alias_name = MRGD_GIT_ROOM) and invites gitb; B joins via the
#          per-node invite; both serve legs hold a poll; A's m.text appears in B's poll;
#          no 404/room-not-found in the leg logs. Fetch gates (full circle): A commits
#          a new object and re-announces it; `git fetch` on B lists refs from the room,
#          exchanges FETCH_REQ/PACK_OFFER over the room, ingests the bundle, and B's
#          remote-tracking ref equals A's revision; a repeated fetch adds no objects.
#          Runs only on a hub copy / loopback stand.
# DEPENDENCIES: sh, curl, jq, git, sockstat, od, python3, mktemp, cargo
# PUBLIC_API: script (env: MESH_BIN, HELPER_BIN, TARGET_DIR default target-e2e-gitfetch,
#             STEP_S default 120, WAIT_S default 180)
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
. "$HERE/harness-guard.sh"
STEP=${STEP_S:-120}
# START_WAIT_DEFAULT
#   purpose: WAIT (poll seconds for node-up / invite waits) must be set even when
#            the caller does not export WAIT_S: set -u aborts on the unset variable.
#   input:  env WAIT_S
#   output: WAIT, default 180
#   sideEffects: none
WAIT=${WAIT_S:-180}
# END_WAIT_DEFAULT
ROOT=""
log() { echo "e2e-gitfetch: $*" >&2; }
cleanup() {
	if [ -n "${ROOT:-}" ] && [ -d "$ROOT" ]; then
		# START_CLEANUP_SERVE_PIDS
		#   purpose: mesh-down kills only the node pids; without this the serve
		#            legs outlive the run and hold their ports and repo locks.
		#   input:  $ROOT/{a,b}/serve.pid written by the serve-leg subshells
		#   output: serve legs terminated
		#   sideEffects: kill on the recorded pids only
		for _s in "$ROOT/a/serve.pid" "$ROOT/b/serve.pid"; do
			if [ -f "$_s" ]; then kill "$(cat "$_s")" 2>/dev/null || true; fi
		done
		# END_CLEANUP_SERVE_PIDS
		MESH_ROOT="$ROOT" sh "$HERE/mesh-down.sh" >/dev/null 2>&1 || true
	fi
}
verdict() {
	echo "GITFETCH $1: $2"
	cleanup
	if [ "$1" = PASS ]; then exit 0; else exit 1; fi
}
trap cleanup EXIT INT TERM

for _t in curl jq git sockstat od python3 mktemp; do
	command -v "$_t" >/dev/null 2>&1 || verdict FAIL "missing-tool-$_t"
done

# build:start
#   purpose: build matrix-hs (git-remote helper binary, invoked via symlink) into scenario-private target dir.
#   input:  TARGET_DIR, MESH_BIN, HELPER_BIN
#   output: MESH_BIN, HELPER_BIN executables
#   sideEffects: cargo build
# build:end
TARGET_DIR="${TARGET_DIR:-$REPO/target-e2e-gitfetch}"; export TARGET_DIR
mkdir -p "$TARGET_DIR" || verdict FAIL "target-dir-mkdir"
if [ -z "${MESH_BIN:-}" ]; then
	log "building matrix-hs into $TARGET_DIR"
	(cd "$REPO" && CARGO_TARGET_DIR="$TARGET_DIR" cargo build -q --features cluster --bin matrix-hs > "$TARGET_DIR/build-mesh.log" 2>&1) || { tail -40 "$TARGET_DIR/build-mesh.log" >&2; verdict FAIL "mesh-build-failed"; }
	MESH_BIN="$TARGET_DIR/debug/matrix-hs"
fi
if [ -z "${HELPER_BIN:-}" ]; then
	log "building matrix-hs (git-remote helper) into $TARGET_DIR"
	(cd "$REPO" && CARGO_TARGET_DIR="$TARGET_DIR" cargo build -q --features "cluster,http-client" --bin matrix-hs > "$TARGET_DIR/build-helper.log" 2>&1) || { tail -40 "$TARGET_DIR/build-helper.log" >&2; verdict FAIL "helper-build-failed"; }
	HELPER_BIN="$TARGET_DIR/debug/matrix-hs"
fi
[ -x "$MESH_BIN" ] || verdict FAIL "mesh-bin-missing"
[ -x "$HELPER_BIN" ] || verdict FAIL "helper-bin-missing"

ROOT=$(mktemp -d "${TMPDIR:-/tmp}/e2e-gitfetch.XXXXXX") || verdict FAIL "root-mkdir"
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
HA=$H_a; HB=$H_b; ZA=$Z_a; ZB=$Z_b
KPSK=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')

mk_env() {
	_l=$1; _h=$2; _z=$3; _peer_z=$4
	mkdir -p "$ROOT/$_l/data" "$ROOT/$_l/hub"
	chmod 700 "$ROOT/$_l" "$ROOT/$_l/data" "$ROOT/$_l/hub"
	_s=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
	_rtok=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
	printf '%s\n' "$_rtok" > "$ROOT/$_l/reg.token"; chmod 600 "$ROOT/$_l/reg.token"
	cat > "$ROOT/$_l/node.env" <<ENV
export MATRIX_HS_DATA_DIR='$ROOT/$_l/data'
export MATRIX_HS_LISTEN='127.0.0.1:$_h'
export MATRIX_HS_SERVER_NAME='node-$_l.test'
export MATRIX_HS_NODE_ID='node-$_l'
export MATRIX_HS_ZENOH_LISTEN='tcp/127.0.0.1:$_z'
export MATRIX_HS_ZENOH_CONNECT='tcp/127.0.0.1:$_peer_z'
export MATRIX_HS_ZENOH_SCOUTING='off'
export MATRIX_HS_ZENOH_PREFIX='mrgd/gitfetch/room'
export MATRIX_HS_KEYS_PREFIX='mrgd/gitfetch/keys'
export MATRIX_HS_BARRIER_KEY='mrgd/gitfetch/barrier'
export MATRIX_HS_KEYS_PSK='$KPSK'
export MATRIX_HS_TOKEN_SECRET='$_s'
export MATRIX_HS_REGISTRATION_TOKEN_FILE='$ROOT/$_l/reg.token'
export MATRIX_HS_CATCHUP_INTERVAL_SECS='5'
ENV
	chmod 600 "$ROOT/$_l/node.env"
}
mk_env a "$HA" "$ZA" "$ZB"
mk_env b "$HB" "$ZB" "$ZA"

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
log "nodes up"

HDR="$ROOT/.hdr"
call() {
	c_m=$1; c_u=$2; c_p=$3; c_t=${4:-}; c_d=${5:-}
	set -- --noproxy '*' -s --max-time 45 -X "$c_m"
	if [ -n "$c_t" ]; then printf 'Authorization: Bearer %s\n' "$c_t" > "$HDR"; set -- "$@" -H "@$HDR"; fi
	if [ -n "$c_d" ]; then set -- "$@" -H 'Content-Type: application/json' -d "$c_d"; fi
	c_raw=$(curl "$@" -w '\n%{http_code}' "$c_u$c_p" 2>/dev/null); c_rc=$?
	if [ "$c_rc" -ne 0 ]; then CODE="curl:$c_rc"; BODY=""; return 1; fi
	CODE=${c_raw##*$'\n'}; BODY=${c_raw%$'\n'*}
	[ "$CODE" = 200 ]
}
# START_REGISTER_RETRY
#   purpose: tolerate register 503 M_LIMIT_EXCEEDED ("catching up with its peer"
#            right after node boot, flap ~50%): retry up to 5 attempts, 2s apart.
#            Same arguments as call(); CODE/BODY carry the last attempt.
#   input:  call() arguments
#   output: CODE/BODY of the last attempt; rc of the final call
#   sideEffects: sleeps 2s between attempts
call_retry_503() {
	_r=0
	while :; do
		call "$@"; _rc=$?
		case "$CODE:$BODY" in
		503:*M_LIMIT_EXCEEDED*) ;;
		*) return $_rc ;;
		esac
		_r=$((_r + 1)); [ "$_r" -lt 5 ] || return $_rc
		sleep 2
	done
}
# END_REGISTER_RETRY
register() {
	_pw=$1; _u=$2; _name=$3; _tokf=$4
	_rtok=$(cat "$_tokf")
	call_retry_503 POST "$_u" /_matrix/client/v3/register "" "{\"username\":\"$_name\",\"password\":\"$_pw\"}"
	_s=$(printf '%s' "$BODY" | jq -r '.session // empty' 2>/dev/null)
	if [ -n "$_s" ]; then
		call_retry_503 POST "$_u" /_matrix/client/v3/register "" "{\"username\":\"$_name\",\"password\":\"$_pw\",\"auth\":{\"type\":\"m.login.registration_token\",\"token\":\"$_rtok\",\"session\":\"$_s\"}}"
	fi
	printf '%s' "$BODY" | jq -r '.access_token // empty' 2>/dev/null
}
UA=http://127.0.0.1:$HA; UB=http://127.0.0.1:$HB
PW_A="pw-a-$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')"
PW_B="pw-b-$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')"
TA=$(register "$PW_A" "$UA" "gita" "$ROOT/a/reg.token")
TB=$(register "$PW_B" "$UB" "gitb" "$ROOT/b/reg.token")
[ -n "$TA" ] || verdict FAIL "register-a"
[ -n "$TB" ] || verdict FAIL "register-b"
log "registered users"

# setup hub copy repos
git init -q "$ROOT/hub-src"
git -C "$ROOT/hub-src" config user.email test@test
git -C "$ROOT/hub-src" config user.name test
echo "seed" > "$ROOT/hub-src/README.md"
git -C "$ROOT/hub-src" add README.md
git -C "$ROOT/hub-src" commit -qm seed
cp -a "$ROOT/hub-src" "$ROOT/a/repo"
cp -a "$ROOT/hub-src" "$ROOT/b/repo"
git -C "$ROOT/a/repo" config user.email a@test
git -C "$ROOT/a/repo" config user.name a
git -C "$ROOT/b/repo" config user.email b@test
git -C "$ROOT/b/repo" config user.name b

# ── step 2: shared transport room — A creates with deterministic alias, invites B ──
# START_E2E_ROOM_SETUP
#   purpose: one transport room for both nodes: createRoom with room_alias_name
#            (localpart = MRGD_GIT_ROOM), POST /invite for gitb (per-node invite
#            delivery materialises the room on node b), wait until the invite is
#            visible in gitb's /sync. Selective replication means B cannot resolve
#            the room without this invite.
#   input:  UA/UB, TA/TB, node-a.test server names
#   output: RID set to the shared room id
#   sideEffects: room created on node a, invite delivered to node b
GIT_ROOM="mrgd-git-transport"
ROOM_NAME="git-transport-$GIT_ROOM"
call POST "$UA" /_matrix/client/v3/createRoom "$TA" \
	"{\"room_alias_name\":\"$GIT_ROOM\",\"name\":\"$ROOM_NAME\",\"topic\":\"Git remote helper transport ($GIT_ROOM)\",\"preset\":\"trusted_private_chat\"}" \
	|| verdict FAIL "createroom:$CODE"
RID=$(printf '%s' "$BODY" | jq -r '.room_id // empty')
[ -n "$RID" ] || verdict FAIL "createroom-no-room-id"
ENC_RID=$(python3 -c "import urllib.parse,sys; print(urllib.parse.quote(sys.argv[1], safe=''))" "$RID")
call POST "$UA" "/_matrix/client/v3/rooms/$ENC_RID/invite" "$TA" '{"user_id":"@gitb:node-b.test"}' \
	|| verdict FAIL "invite-b:$CODE"
log "A invited gitb into $RID"
_i=0
until curl --noproxy '*' -s -m 10 "$UB/_matrix/client/v3/sync?timeout=1000" -H "Authorization: Bearer $TB" \
	| jq -e --arg r "$RID" '.rooms.invite | has($r)' >/dev/null 2>&1; do
	kill -0 "$(cat "$ROOT/b/pid")" 2>/dev/null || verdict FAIL "node-b-exited"
	_i=$((_i + 1)); [ "$_i" -le "$WAIT" ] || verdict FAIL "invite-undelivered"
	sleep 1
done
log "invite visible on node b"
# END_E2E_ROOM_SETUP

wait_serving() {
	_l=$1; _i=0
	until grep -q 'SERVE: listening' "$ROOT/$_l/serve.out" 2>/dev/null; do
		kill -0 "$(cat "$ROOT/$_l/serve.pid")" 2>/dev/null || { tail -40 "$ROOT/$_l/serve.err" >&2; verdict FAIL "serve-$_l-exited"; }
		_i=$((_i + 1)); [ "$_i" -le 60 ] || { tail -40 "$ROOT/$_l/serve.out" >&2; verdict FAIL "serve-$_l-not-listening"; }
		sleep 1
	done
}

# START_SERVE_HELPER_SYMLINK
#   purpose: serve legs run through the git-remote-mrgd symlink — the binary
#            dispatches helper mode ONLY by argv[0] basename, so exec of the
#            plain matrix-hs binary starts a regular hub server instead of a
#            serve leg (regression of the one-build law, seen in cross-platform
#            runs where the default hub port was free).
#   input:  HELPER_BIN
#   output: $ROOT/git-remote-mrgd symlink; serve subshells prepend $ROOT to PATH
#   sideEffects: one symlink under $ROOT
ln -sf "$HELPER_BIN" "$ROOT/git-remote-mrgd"
# END_SERVE_HELPER_SYMLINK

# serve leg on A
(
	cd "$ROOT/a/repo" || exit 1
	export MRGD_GIT_HS="$UA"
	export MRGD_GIT_USER="gita"
	export MRGD_GIT_TOKEN="$TA"
	export MRGD_GIT_ROOM="$GIT_ROOM"
	export MRGD_GIT_SELF="a"
	export MRGD_GIT_SERVE=1
	export MRGD_GIT_REPO_DIR="$ROOT/a/repo"
	export PATH="$ROOT:$PATH"
	exec git-remote-mrgd origin "mrgd://b/hub" >"$ROOT/a/serve.out" 2>"$ROOT/a/serve.err"
) &
echo $! > "$ROOT/a/serve.pid"
wait_serving a

# serve leg on B — joins the same room via the delivered invite
(
	cd "$ROOT/b/repo" || exit 1
	export MRGD_GIT_HS="$UB"
	export MRGD_GIT_USER="gitb"
	export MRGD_GIT_TOKEN="$TB"
	export MRGD_GIT_ROOM="$GIT_ROOM"
	export MRGD_GIT_SELF="b"
	export MRGD_GIT_SERVE=1
	export MRGD_GIT_REPO_DIR="$ROOT/b/repo"
	export PATH="$ROOT:$PATH"
	exec git-remote-mrgd origin "mrgd://a/hub" >"$ROOT/b/serve.out" 2>"$ROOT/b/serve.err"
) &
echo $! > "$ROOT/b/serve.pid"
wait_serving b

# (a) both legs in poll; B's /sync shows the room join section with the join event
#     (m.room.member is a state event: it rides the state section of a fresh sync)
curl --noproxy '*' -s -m 10 "$UB/_matrix/client/v3/sync" -H "Authorization: Bearer $TB" > "$ROOT/b/sync-join.json" \
	|| verdict FAIL "sync-b-failed"
jq -e --arg r "$RID" --arg u "@gitb:node-b.test" \
	'[.rooms.join[$r].state.events[]? | select(.type=="m.room.member" and .state_key==$u and .content.membership=="join")] | length > 0' \
	"$ROOT/b/sync-join.json" >/dev/null 2>&1 \
	|| { head -c 600 "$ROOT/b/sync-join.json" >&2; verdict FAIL "b-sync-no-join-section"; }
log "B sync shows room join section"

# (b) A posts a test room message — B must see it in its poll
NONCE=$(od -An -N6 -tx1 /dev/urandom | tr -d ' \n')
call PUT "$UA" "/_matrix/client/v3/rooms/$ENC_RID/send/m.room.message/tmsg-$NONCE" "$TA" \
	"{\"msgtype\":\"m.text\",\"body\":\"TESTMSG-$NONCE\"}" || verdict FAIL "send-testmsg:$CODE"
_i=0
until grep -q "TESTMSG-$NONCE" "$ROOT/b/serve.out" 2>/dev/null; do
	kill -0 "$(cat "$ROOT/b/serve.pid")" 2>/dev/null || { tail -40 "$ROOT/b/serve.err" >&2; verdict FAIL "serve-b-died"; }
	_i=$((_i + 1)); [ "$_i" -le 30 ] || verdict FAIL "testmsg-not-seen-by-b"
	sleep 1
done
log "B polled the test message"

# A commits new object
echo "new-$(date +%s)" > "$ROOT/a/repo/new.txt"
git -C "$ROOT/a/repo" add new.txt
git -C "$ROOT/a/repo" commit -qm "new-object"
REV_A=$(git -C "$ROOT/a/repo" rev-parse --verify refs/heads/main 2>/dev/null || git -C "$ROOT/a/repo" rev-parse --verify refs/heads/master)
log "A rev=$REV_A"

# wait until A's serve leg re-announced the new sha into the room
_i=0
until curl --noproxy '*' -s -m 10 "$UA/_matrix/client/v3/rooms/$ENC_RID/messages?dir=b&limit=30" \
		-H "Authorization: Bearer $TA" | grep -q "$REV_A"; do
	kill -0 "$(cat "$ROOT/a/serve.pid")" 2>/dev/null || verdict FAIL "serve-a-died-before-reannounce"
	_i=$((_i + 1)); [ "$_i" -le 60 ] || verdict FAIL "reannounce-missing-newsha"
	sleep 1
done
log "A re-announced $REV_A in the room"

# fetch legs — full circle: caps/list/fetch over the room, bundle ingest, refs update.
ln -sf "$HELPER_BIN" "$ROOT/git-remote-mrgd"
(
	cd "$ROOT/b/repo" || exit 1
	export MRGD_GIT_HS="$UB"
	export MRGD_GIT_USER="gitb"
	export MRGD_GIT_TOKEN="$TB"
	export MRGD_GIT_ROOM="$GIT_ROOM"
	export MRGD_GIT_SELF="b"
	export PATH="$ROOT:$PATH"
	git remote add mrgd_a "mrgd://a/hub" 2>/dev/null || true
	timeout 90 git fetch mrgd_a >"$ROOT/b/fetch1.out" 2>&1; echo $? > "$ROOT/b/fetch1.rc"
)
REV_B=$(git -C "$ROOT/b/repo" rev-parse --verify refs/remotes/mrgd_a/main 2>/dev/null || git -C "$ROOT/b/repo" rev-parse --verify refs/remotes/mrgd_a/master 2>/dev/null || echo "")
FETCH1_RC=$(cat "$ROOT/b/fetch1.rc" 2>/dev/null || echo nc)
# object count before the repeat fetch — the no-op gate is measured on the odb
git -C "$ROOT/b/repo" count-objects -v > "$ROOT/b/obj1.txt"
(
	cd "$ROOT/b/repo" || exit 1
	export MRGD_GIT_HS="$UB"
	export MRGD_GIT_USER="gitb"
	export MRGD_GIT_TOKEN="$TB"
	export MRGD_GIT_ROOM="$GIT_ROOM"
	export MRGD_GIT_SELF="b"
	export PATH="$ROOT:$PATH"
	timeout 90 git fetch mrgd_a >"$ROOT/b/fetch2.out" 2>&1; echo $? > "$ROOT/b/fetch2.rc"
)
git -C "$ROOT/b/repo" count-objects -v > "$ROOT/b/obj2.txt"
REV_B2=$(git -C "$ROOT/b/repo" rev-parse --verify refs/remotes/mrgd_a/main 2>/dev/null || git -C "$ROOT/b/repo" rev-parse --verify refs/remotes/mrgd_a/master 2>/dev/null || echo "")
FETCH2_RC=$(cat "$ROOT/b/fetch2.rc" 2>/dev/null || echo nc)

# room evidence + FETCH_REQ count after fetch1 (a new one appears after fetch2
# only if git re-requested a batch; the no-op gate is the odb, see obj1/obj2)
printf 'Authorization: Bearer %s\n' "$TA" > "$ROOT/.hdr"
room_msgs() {
	curl --noproxy '*' -s -m 10 "$UA/_matrix/client/v3/rooms/$ENC_RID/messages?dir=b&limit=50" -H "@$ROOT/.hdr" \
		| jq -r '.chunk[]?.content.body // empty'
}
room_msgs > "$ROOT/room1.txt"
FREQ1=$(grep FETCH_REQ "$ROOT/room1.txt" | wc -l | tr -d " ")

{
	echo "===GITFETCH EVIDENCE step3==="
	echo "RID=$RID"
	echo "REV_A=$REV_A"
	echo "REV_B=${REV_B:-none}"
	echo "REV_B2=${REV_B2:-none}"
	echo "FETCH1_RC=$FETCH1_RC FETCH2_RC=$FETCH2_RC"
	echo "FREQ_AFTER_FETCH1=$FREQ1"
	echo "===SERVE_A==="
	tail -40 "$ROOT/a/serve.out"
	echo "===SERVE_B==="
	tail -40 "$ROOT/b/serve.out"
	echo "===B_SYNC_JOIN==="
	jq -c --arg r "$RID" '{joined: (.rooms.join | has($r)), members: [(.rooms.join[$r].state.events[]?, .rooms.join[$r].timeline.events[]? | select(.type=="m.room.member"))] | map({u:.state_key, m:.content.membership})}' "$ROOT/b/sync-join.json"
	echo "===FETCH1==="
	cat "$ROOT/b/fetch1.out"
	echo "===FETCH2==="
	cat "$ROOT/b/fetch2.out"
	echo "===OBJ_BEFORE_AFTER_FETCH2==="
	cat "$ROOT/b/obj1.txt" "---" "$ROOT/b/obj2.txt"
	echo "===SERVE_ERR==="
	tail -120 "$ROOT/a/serve.err" "$ROOT/b/serve.err"
	echo "===ROOM_MESSAGES==="
	grep -E 'FETCH_REQ|PACK_OFFER|REFS_DECLARE|mxc' "$ROOT/room1.txt" || true
	room_msgs > "$ROOT/room2.txt"
	echo "FREQ_AFTER_FETCH2=$(grep FETCH_REQ "$ROOT/room2.txt" | wc -l | tr -d " ")"
} > "$ROOT/evidence.log"
cat "$ROOT/evidence.log"

# START_NOTFOUND_GATE
#   purpose: fail on real not-found responses only: a bare "404" also matches
#            digit substrings of event seq numbers in the leg logs (measured
#            false FAIL), so require non-digit boundaries around it.
#   input:  leg logs
#   output: FAIL verdict if a real 404 / M_NOT_FOUND / room-not-found appears
#   sideEffects: none
if egrep -q '(^|[^0-9])404([^0-9]|$)|room not found|M_NOT_FOUND' "$ROOT/a/serve.out" "$ROOT/a/serve.err" "$ROOT/b/serve.out" "$ROOT/b/serve.err" "$ROOT/b/fetch1.out" "$ROOT/b/fetch2.out"; then
	verdict FAIL "notfound-in-logs"
fi
# END_NOTFOUND_GATE
[ "$FETCH1_RC" = 0 ] || { tail -15 "$ROOT/b/fetch1.out" >&2; verdict FAIL "fetch1-exit=$FETCH1_RC"; }
[ -n "$REV_B" ] || verdict FAIL "fetch1-no-remote-tracking-ref"
[ "$REV_B" = "$REV_A" ] || verdict FAIL "fetch1-revb-ne-reva"
grep -q FETCH_REQ "$ROOT/room1.txt" || verdict FAIL "room-no-fetchreq"
grep -q '"mxc":"mxc://' "$ROOT/room1.txt" || verdict FAIL "room-no-packoffer-mxc"
FREQ2=$(grep FETCH_REQ "$ROOT/room2.txt" | wc -l | tr -d " ")
[ "$FETCH2_RC" = 0 ] || { tail -15 "$ROOT/b/fetch2.out" >&2; verdict FAIL "fetch2-exit=$FETCH2_RC"; }
[ "$REV_B2" = "$REV_A" ] || verdict FAIL "fetch2-revb-moved"
cmp -s "$ROOT/b/obj1.txt" "$ROOT/b/obj2.txt" || verdict FAIL "fetch2-not-noop-objects"

cp "$ROOT/evidence.log" /var/tmp/e-gitfetch.log
verdict PASS "room-shared fetch-circle rid=$RID revb=$REV_B freq=$FREQ1/$FREQ2"
