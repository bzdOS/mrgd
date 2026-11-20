#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/repro-device-id.sh
# PURPOSE: Reproduce (or refute) the device_id-reuse defect on a clean
#          loopback node — never the stand, no restarts, barechat untouched. One user
#          with a fresh profile logs in twice WITHOUT body.device_id (new client store
#          each time): per spec the server must create a NEW device per login. Upload
#          device_keys K1 under the first session, then /keys/query under it: the
#          returned blob must be K1 and must belong to the fresh device slot D1.
# DEPENDENCIES: sh, curl, jq, od, mktemp, sockstat; a node binary (REPRO_BIN, else
#          target/debug/matrix-hs — built by the caller); sibling scripts pair-up.sh,
#          pair-down.sh (PAIR_CLEAN mode: one clean loopback node, empty data dir)
# PUBLIC_API: script (env: REPRO_BIN, REPRO_WORK, REPRO_PORT, REPRO_KEEP=1);
#          last line VERDICT DEVICEID REPRO confirmed|refuted <reason> (+ key
#          fingerprints, truncated to 16 hex chars); runs the scenario 3 times,
#          all three runs must agree for the verdict to hold
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
BIN=${REPRO_BIN:-${CARGO_TARGET_DIR:-$REPO/target}/debug/matrix-hs}
WORK=${REPRO_WORK:-${TMPDIR:-/tmp}/repro-deviceid}
KEEP=${REPRO_KEEP:-0}
RUNS=0
AGREE_D=""
log() { echo "repro-device-id: $*" >&2; }
die() { echo "repro-device-id: usage/config: $*" >&2; echo "VERDICT DEVICEID REPRO ERROR $*"; exit 2; }
[ -x "$BIN" ] || die "binary-not-executable"
for _t in curl jq od sockstat; do command -v "$_t" >/dev/null 2>&1 || die "missing-tool-$_t"; done
mkdir -p "$WORK" || die "work-mkdir"

# call:start
#   purpose: one HTTP call against the loopback node; sets CODE and BODY
#   input:   $1 method, $2 url, $3 json body or empty, $4 bearer token or empty
#   output:  CODE, BODY; return 0 on HTTP 200
# call:end
call() {
	m=$1; u=$2; d=${3:-}; t=${4:-}
	set -- --noproxy '*' -s --max-time 30 -X "$m"
	[ -z "$d" ] || set -- "$@" -H 'Content-Type: application/json' -d "$d"
	[ -z "$t" ] || { printf 'Authorization: Bearer %s\n' "$t" > "$HDR"; set -- "$@" -H "@$HDR"; }
	raw=$(curl "$@" -w '\n%{http_code}' "$u" 2>/dev/null); rc=$?
	[ "$rc" -eq 0 ] || { CODE="curl:$rc"; BODY=""; return 1; }
	CODE=${raw##*
}
	BODY=${raw%
*}
	[ "$CODE" = 200 ]
}

free_port() {
	p=$1
	while sockstat -4l | awk '{print $6}' | grep -q ":$p\$"; do p=$((p + 1)); done
	echo "$p"
}

# one_run:start
#   purpose: run the full scenario once on a fresh clean node: register, login
#            without device_id twice, upload K1 under session 1, query keys
#   input:   $1 run tag
#   output:  run verdict line on stdout; sets RUN_RES (same|reused + details)
#   sideEffects: starts and stops one loopback node in $WORK/run-$1
# one_run:end
one_run() {
	tag=$1; dir=$WORK/run-$tag
	pskf=$(mktemp "$WORK/psk.XXXXXX") || return 1
	chmod 600 "$pskf" || return 1
	head -c 32 /dev/urandom | base64 | tr -d '\n' > "$pskf" || return 1
	HP=$(free_port ${REPRO_PORT:-28700})
	HDR=$dir.hdr
	mkdir -p "$dir" || return 1
	U=http://127.0.0.1:$HP
	PAIR_CLEAN=1 PAIR_DIR=$dir PAIR_BIN=$BIN \
		PAIR_SERVER_NAME="repro-$tag.test" PAIR_LISTEN="127.0.0.1:$HP" \
		PAIR_PSK_FILE=$pskf sh "$HERE/pair-up.sh" >/dev/null 2>&1 || { rm -f "$pskf"; echo "run=$tag setup=fail"; return 1; }
	rm -f "$pskf"
	# register:start — two-step UIA: 401 challenge session, then m.login.dummy
	#   input: base url, localpart, password; output: "token user_id" or empty
	# register:end
	_lp="repro_$tag"
	_pw=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
	call POST "$U/_matrix/client/v3/register" "{\"username\":\"$_lp\",\"password\":\"$_pw\"}" "" || true
	_s=$(printf '%s' "$BODY" | jq -r '.session // empty' 2>/dev/null)
	[ -n "$_s" ] || { down "$dir"; echo "run=$tag setup=register-challenge CODE=$CODE"; return 1; }
	call POST "$U/_matrix/client/v3/register" "{\"username\":\"$_lp\",\"password\":\"$_pw\",\"auth\":{\"type\":\"m.login.dummy\",\"session\":\"$_s\"}}" "" || true
	_uid=$(printf '%s' "$BODY" | jq -r '.user_id // empty' 2>/dev/null)
	[ -n "$_uid" ] || { down "$dir"; echo "run=$tag setup=register CODE=$CODE"; return 1; }
	# login twice WITHOUT device_id — each must mint a fresh device
	call POST "$U/_matrix/client/v3/login" "{\"type\":\"m.login.password\",\"identifier\":{\"type\":\"m.id.user\",\"user\":\"$_lp\"},\"password\":\"$_pw\"}" "" || true
	T1=$(printf '%s' "$BODY" | jq -r '.access_token // empty' 2>/dev/null)
	D1=$(printf '%s' "$BODY" | jq -r '.device_id // empty' 2>/dev/null)
	call POST "$U/_matrix/client/v3/login" "{\"type\":\"m.login.password\",\"identifier\":{\"type\":\"m.id.user\",\"user\":\"$_lp\"},\"password\":\"$_pw\"}" "" || true
	T2=$(printf '%s' "$BODY" | jq -r '.access_token // empty' 2>/dev/null)
	D2=$(printf '%s' "$BODY" | jq -r '.device_id // empty' 2>/dev/null)
	[ -n "$T1" ] && [ -n "$T2" ] && [ -n "$D1" ] && [ -n "$D2" ] || { down "$dir"; echo "run=$tag setup=login CODE=$CODE"; return 1; }
	# keys:start — upload fresh K1 under session 1, query back
	#   input: base url, uid, token; output: K1 curve/ed fingerprints (16 hex) + query blob match flag
	# keys:end
	KCURVE=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n' | cut -c1-64)
	KED=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n' | cut -c1-64)
	call POST "$U/_matrix/client/v3/keys/upload" "{\"device_keys\":{\"user_id\":\"$_uid\",\"device_id\":\"$D1\",\"algorithms\":[\"m.olm.v1.curve25519-aes-sha2\",\"m.ed25519\"],\"keys\":{\"curve25519:$D1\":\"$KCURVE\",\"ed25519:$D1\":\"$KED\"}},\"one_time_keys\":{}}" "$T1" || true
	[ "$CODE" = 200 ] || { down "$dir"; echo "run=$tag setup=upload CODE=$CODE"; return 1; }
	call POST "$U/_matrix/client/v3/keys/query" "{\"device_keys\":{\"$_uid\":[]}}" "$T1" || true
	QCURVE=$(printf '%s' "$BODY" | jq -r --arg u "$_uid" --arg d "$D1" '.device_keys[$u][$d].keys["curve25519:\($d)"] // .device_keys[$u][$d].keys["curve25519:'"$D1"'"] // empty' 2>/dev/null)
	QED=$(printf '%s' "$BODY" | jq -r --arg u "$_uid" '.device_keys[$u] | .. | .["ed25519:'"$D1"'"]? // empty' 2>/dev/null)
	QED2=$(printf '%s' "$BODY" | jq -r --arg u "$_uid" --arg d "$D1" '.device_keys[$u][$d].keys | to_entries[] | select(.key | startswith("ed25519:")) | .value' 2>/dev/null | head -1)
	[ -n "$QED" ] || QED=$QED2
	if [ "$D1" = "$D2" ]; then RES="reused d1==d2=$D1"
	elif [ "$QCURVE" != "$KCURVE" ]; then RES="keys-mismatch curve-query!=K1"
	else RES="same D1!=D2 d1=$D1 d2=$D2 keys=K1"
	fi
	F1=$(printf '%s' "$KCURVE" | cut -c1-16); F2=$(printf '%s' "$KED" | cut -c1-16)
	QF=$(printf '%s' "$QCURVE" | cut -c1-16)
	echo "run=$tag $RES k1curve~$F1 k1ed~$F2 querycurve~$QF"
	down "$dir"
}

# down:start
#   purpose: stop the per-run clean node and remove its dir unless REPRO_KEEP=1
#   input:   $1 run dir
#   sideEffects: stops node via pair-down.sh; removes dir unless kept
# down:end
down() {
	PAIR_CLEAN=1 PAIR_DIR=$1 sh "$HERE/pair-down.sh" >/dev/null 2>&1 || true
	[ "$KEEP" = 1 ] || rm -rf "$1"
}

R1=$(one_run a); R2=$(one_run b); R3=$(one_run c)
log "$R1"; log "$R2"; log "$R3"
class() { case $1 in *same\ D1*) echo refuted;; *reused*) echo confirmed;; *) echo ERROR;; esac; }
V1=$(class "$R1"); V2=$(class "$R2"); V3=$(class "$R3")
if [ "$V1" = "$V2" ] && [ "$V2" = "$V3" ] && [ "$V1" != ERROR ]; then
	echo "VERDICT DEVICEID REPRO $V1 ×3 | $R1 | $R2 | $R3"
	[ "$V1" = refuted ] && exit 0
	exit 1
fi
echo "VERDICT DEVICEID REPRO ERROR disagree $V1/$V2/$V3 | $R1 | $R2 | $R3"
exit 2
