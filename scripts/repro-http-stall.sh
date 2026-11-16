#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/repro-http-stall.sh
# PURPOSE: Reproduce the "HTTP stops answering" incident on a copy of the incident-time data and give one
#          verdict. A control binary (older, known to stall) and a candidate run under the same load:
#          cluster gate armed with no peer, many clients sending into the room whose journal is closest to
#          its cap (so the room-log collection runs under load) and long-polling /sync, a /versions probe
#          every 5 s. Optionally the data lives on a deliberately slow-to-write disk.
# DEPENDENCIES: sh, curl, awk, sed, cp, sockstat; sudo + mdconfig + gnop + newfs + mount only for
#          REPRO_SLOW_DISK=gnop:<ms>; cargo only when REPRO_SRC_DIR is set
# PUBLIC_API: script (env: REPRO_DATA_SRC, REPRO_ENV_FILE, REPRO_CONTROL_BIN, REPRO_BIN or
#             REPRO_SRC_DIR+REPRO_TARGET_DIR, REPRO_WORK, REPRO_USER_PREFIX, REPRO_USER_PASSWORD,
#             REPRO_SLOW_DISK, REPRO_DATA_SUDO, REPRO_PORT, REPRO_SECONDS, REPRO_CONTROL_SECONDS,
#             REPRO_CONTROL_RUNS, REPRO_CLIENTS, REPRO_ROOM, REPRO_ROOMLOG_CAP, REPRO_SEND_INTERVAL,
#             REPRO_DISK_MB, REPRO_KEEP_DATA)
# END_AI_HEADER

# repro-http-stall.sh — one command: build (optional), control branch, candidate branch, verdict.
#
# Environment (no path or address has a built-in value; required ones are marked *):
#   REPRO_DATA_SRC *       pristine data directory; every run works on a fresh copy of it
#   REPRO_ENV_FILE *       KEY=VALUE file of the node environment (keys, GC and compaction limits are
#                          taken from it unchanged; only listen/peer addresses, data dir and bridge
#                          variables are replaced, the URL scheme of the cluster addresses is kept)
#   REPRO_CONTROL_BIN *    older binary that is expected to stall
#   REPRO_BIN              candidate binary, used when REPRO_SRC_DIR is not set
#   REPRO_SRC_DIR / REPRO_TARGET_DIR   build the candidate from this checkout into this target dir
#   REPRO_WORK *           scratch directory for copies, logs and CSV files
#   REPRO_USER_PREFIX *    localpart prefix of the existing accounts used as clients
#   REPRO_USER_PASSWORD *  their password
#   REPRO_SLOW_DISK        empty or "none": data on the work directory; "gnop:<ms>": data on a vnode-backed
#                          UFS volume under a gnop provider that delays every write by <ms> milliseconds
#   REPRO_DISK_MB          size of that volume (default 400)
#   REPRO_DATA_SUDO        1 when REPRO_DATA_SRC is readable only through sudo (copy and chown via sudo)
#   REPRO_ROOM             room id to write into; default: the room whose journal has the most lines
#                          below the room-log cap of the env file
#   REPRO_ROOMLOG_CAP      override of the timeline and room-log caps (default: keep the env file values)
#   REPRO_PORT             HTTP port on 127.0.0.1 (default 18431); the cluster listener uses PORT+1000,
#                          the (closed) peer address PORT+2000
#   REPRO_SECONDS          candidate run length (default 900); REPRO_CONTROL_SECONDS (default 600)
#   REPRO_CONTROL_RUNS     number of control runs, all of which must stall (default 2)
#   REPRO_CLIENTS          number of clients (default 30)
#   REPRO_SEND_INTERVAL    seconds between sends of one client (default 1)
#   REPRO_KEEP_DATA        1 keeps the per-run data copies (default: removed after each run)
# Output: per run "RUN tag=... n=.. timeouts=.. max=.. csv=PATH", then the last line
#   REPRO verdict=PASS|FAIL control_timeouts=a,b candidate_timeouts=k control_max=.. candidate_max=.. ...
# Exit: 0 when every control run stalled (a timeout) and the candidate had none (all 200, max < 2 s, no panic);
#   1 otherwise; 2 on a usage error. Listens on 127.0.0.1 only. Tokens are never printed.

set -u
umask 077

PORT=${REPRO_PORT:-18431}
SECS=${REPRO_SECONDS:-900}
CSECS=${REPRO_CONTROL_SECONDS:-600}
CRUNS=${REPRO_CONTROL_RUNS:-2}
NCLI=${REPRO_CLIENTS:-30}
SENDI=${REPRO_SEND_INTERVAL:-1}
SLOW=${REPRO_SLOW_DISK:-none}
[ -n "$SLOW" ] || SLOW=none
B="http://127.0.0.1:$PORT"
SRV_PID=""
CLI_PIDS=""
MD=""
MNT=""
SU=""
[ "${REPRO_DATA_SUDO:-0}" = 1 ] && SU="sudo"

die() { echo "repro-http-stall: $*" >&2; exit 2; }

for _v in REPRO_DATA_SRC REPRO_ENV_FILE REPRO_CONTROL_BIN REPRO_WORK REPRO_USER_PREFIX REPRO_USER_PASSWORD; do
	eval "_x=\${$_v:-}"
	[ -n "$_x" ] || die "$_v is required"
done
[ -d "$REPRO_DATA_SRC" ] || die "REPRO_DATA_SRC is not a directory"
[ -r "$REPRO_ENV_FILE" ] || die "REPRO_ENV_FILE is not readable"
[ -x "$REPRO_CONTROL_BIN" ] || die "REPRO_CONTROL_BIN is not executable"
case "$SLOW" in none|gnop:[0-9]*) ;; *) die "REPRO_SLOW_DISK must be none or gnop:<ms>" ;; esac
mkdir -p "$REPRO_WORK" || die "cannot create REPRO_WORK"

# build_candidate:start
#   purpose: build the candidate binary from REPRO_SRC_DIR when it is set
#   input:   REPRO_SRC_DIR, REPRO_TARGET_DIR, REPRO_BIN
#   output:  sets BIN; exit 2 on a build failure or a missing binary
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

# disk_down:start
#   purpose: undo disk_up: unmount, destroy the gnop provider and the md device of the current run
#   input:   MNT, MD
#   output:  none
#   sideEffects: umount, gnop destroy, mdconfig -d through sudo; clears MNT and MD
# disk_down:end
disk_down() {
	[ -n "$MNT" ] && { sudo umount -f "$MNT" 2>/dev/null; MNT=""; }
	if [ -n "$MD" ]; then
		sudo gnop destroy -f "$MD.nop" 2>/dev/null
		sudo mdconfig -d -u "${MD#md}" -o force 2>/dev/null
		MD=""
	fi
}

# disk_up:start
#   purpose: put a UFS volume on a vnode-backed md device under gnop, mount it in the run dir
#   input:   $1 run dir, SLOW (gnop:<ms>)
#   output:  sets MNT to the mount point; the volume is owned by the current user
#   sideEffects: image file in the run dir; sudo kldload geom_nop, mdconfig, gnop, newfs, mount;
#                the write delay is switched on after the data copy by disk_slow
# disk_up:end
disk_up() {
	_rd=$1
	truncate -s "${REPRO_DISK_MB:-400}m" "$_rd/disk.img" || die "cannot create disk image"
	kldstat -q -m g_nop 2>/dev/null || sudo kldload geom_nop 2>/dev/null
	MD=$(sudo mdconfig -a -t vnode -f "$_rd/disk.img") || die "mdconfig failed"
	sudo gnop create "$MD" >/dev/null || { disk_down; die "gnop create failed"; }
	sudo newfs -O2 -m 2 "/dev/$MD.nop" >/dev/null 2>&1 || { disk_down; die "newfs failed"; }
	mkdir -p "$_rd/mnt"
	sudo mount "/dev/$MD.nop" "$_rd/mnt" || { disk_down; die "mount failed"; }
	MNT="$_rd/mnt"
	sudo chown "$(id -u):$(id -g)" "$MNT"
}

# disk_slow:start
#   purpose: switch the write delay of the gnop provider on
#   input:   MD, SLOW
#   output:  none
#   sideEffects: gnop configure through sudo: every write is delayed by the configured milliseconds
# disk_slow:end
disk_slow() {
	sudo gnop configure -d "${SLOW#gnop:}" -x 100 -q 0 "$MD.nop" || { disk_down; die "gnop configure failed"; }
}

# stop_all:start
#   purpose: stop the node and all client loops of the current run, by pid only, and release the disk
#   input:   SRV_PID, CLI_PIDS
#   output:  none
#   sideEffects: kills own child processes, waits for them, tears the slow disk down
# stop_all:end
stop_all() {
	for p in $CLI_PIDS; do kill "$p" 2>/dev/null; done
	[ -n "$SRV_PID" ] && kill "$SRV_PID" 2>/dev/null
	for p in $CLI_PIDS $SRV_PID; do wait "$p" 2>/dev/null; done
	CLI_PIDS=""; SRV_PID=""
	disk_down
}
trap 'stop_all; exit 1' INT TERM

# env_value:start
#   purpose: read one variable of the env file without printing the rest of it
#   input:   $1 variable name
#   output:  the value on stdout
#   sideEffects: none (sourced in a subshell)
# env_value:end
env_value() {
	( set -a; . "$REPRO_ENV_FILE"; set +a; eval "printf '%s' \"\${$1:-}\"" )
}

# pick_room:start
#   purpose: choose the room to write into: the journal with the most lines still below the room-log cap
#   input:   REPRO_ROOM, REPRO_DATA_SRC, env file cap, REPRO_ROOMLOG_CAP
#   output:  sets ROOM (room id) and ROOM_LINES; exit 2 when no room qualifies
#   sideEffects: reads journal files of the source data (through sudo when REPRO_DATA_SUDO=1)
# pick_room:end
pick_room() {
	if [ -n "${REPRO_ROOM:-}" ]; then ROOM=$REPRO_ROOM; ROOM_LINES=0; return 0; fi
	cap=${REPRO_ROOMLOG_CAP:-$(env_value MATRIX_HS_ROOMLOG_MAX_EVENTS)}
	[ -n "$cap" ] || die "no room-log cap in the env file and no REPRO_ROOMLOG_CAP"
	best=$($SU sh -c 'cd "$1" && for f in *.jsonl; do case $f in *pdumeta*) continue;; esac; echo "$(wc -l < "$f") $f"; done' sh "$REPRO_DATA_SRC/rooms" |
		awk -v c="$cap" '$1<c && $1>m{m=$1; f=$2} END{if(f!="") print m, f}')
	[ -n "$best" ] || die "no room journal below the cap"
	ROOM_LINES=${best%% *}
	ROOM=$(echo "${best#* }" | sed -e 's/\.jsonl$//' -e 's/%21/!/' -e 's/%3[aA]/:/g')
}

# client_loop:start
#   purpose: one client: log in, join ROOM, send a message every REPRO_SEND_INTERVAL s, and in a second loop
#            hold a long-poll /sync (timeout 30000) from the last next_batch
#   input:   $1 localpart, $2 index, $3 run dir, ROOM
#   output:  none (a token header file in the run dir, mode 0600)
#   sideEffects: HTTP requests to the node; runs until killed
# client_loop:end
client_loop() {
	u=$1; i=$2; d=$3; h="$d/hdr.$i"; seq=0
	enc=$(echo "$ROOM" | sed -e 's/!/%21/' -e 's/:/%3A/g')
	tok=$(curl -s -m 60 -X POST "$B/_matrix/client/v3/login" -H 'Content-Type: application/json' \
		-d "{\"type\":\"m.login.password\",\"identifier\":{\"type\":\"m.id.user\",\"user\":\"$u\"},\"password\":\"$REPRO_USER_PASSWORD\"}" |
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

# one_run:start
#   purpose: run one binary for N seconds under load and probe /versions every 5 s; a control run ends early
#            once the node has not answered for 60 s
#   input:   $1 tag, $2 binary, $3 seconds, $4 early-stop flag (1 for control)
#   output:  prints "RUN ..."; sets RUN_N, RUN_TO, RUN_MAX, RUN_PANICS (panics in the node log), RUN_CSV
#   sideEffects: fresh data copy (on the slow disk when requested), node process on 127.0.0.1:PORT, client
#                processes, CSV file; everything is stopped by pid and the copy removed before it returns
# one_run:end
one_run() {
	tag=$1; bin=$2; secs=$3; early=$4
	port_free || die "port $PORT is busy before the run"
	rd="$REPRO_WORK/run-$tag"; rm -rf "${rd:?}"; mkdir -p "$rd"
	dd_dir="$rd/data"
	if [ "$SLOW" != none ]; then disk_up "$rd"; dd_dir="$MNT/data"; fi
	$SU cp -a "$REPRO_DATA_SRC" "$dd_dir" || { stop_all; die "data copy failed"; }
	[ -n "$SU" ] && $SU chown -R "$(id -u):$(id -g)" "$dd_dir"
	[ "$SLOW" != none ] && disk_slow
	RUN_CSV="$rd/probes.csv"; echo "epoch,code,time_total" > "$RUN_CSV"
	(
		set -a; . "$REPRO_ENV_FILE"; set +a
		_ls=${MATRIX_HS_ZENOH_LISTEN%%/*}; case "$MATRIX_HS_ZENOH_LISTEN" in */*) ;; *) _ls=tcp ;; esac
		_cs=${MATRIX_HS_ZENOH_CONNECT:-}; _cs=${_cs%%/*}; [ -n "$_cs" ] || _cs=$_ls
		unset MATRIX_HS_HUBD_QUEUES_DIR MATRIX_HS_HUBD_HUB_DIR
		# peer never started: the connect target is a closed local port, so the grow-set gate stays armed
		# and the node keeps dialing an absent peer.
		export MATRIX_HS_DATA_DIR="$dd_dir" MATRIX_HS_LISTEN="127.0.0.1:$PORT"
		export MATRIX_HS_ZENOH_LISTEN="$_ls/127.0.0.1:$((PORT+1000))"
		export MATRIX_HS_ZENOH_CONNECT="$_cs/127.0.0.1:$((PORT+2000))"
		if [ -n "${REPRO_ROOMLOG_CAP:-}" ]; then
			export MATRIX_HS_TIMELINE_MAX_EVENTS="$REPRO_ROOMLOG_CAP" MATRIX_HS_ROOMLOG_MAX_EVENTS="$REPRO_ROOMLOG_CAP"
		fi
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
	ul=$(grep -o "\"localpart\":\"$REPRO_USER_PREFIX[0-9]*\"" "$dd_dir/accounts.jsonl" | cut -d'"' -f4 | sort -u | head -"$NCLI")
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
	end=$(( $(date +%s) + secs )); bad=0
	while [ "$(date +%s)" -lt "$end" ]; do
		r=$(curl -s -o /dev/null -m 5 -w '%{http_code} %{time_total}' "$B/_matrix/client/versions" 2>/dev/null)
		[ -n "$r" ] || r="000 5"
		echo "$(date +%s),${r% *},${r#* }" >> "$RUN_CSV"
		if [ "${r% *}" = 200 ]; then bad=0; else bad=$((bad+1)); fi
		[ "$early" = 1 ] && [ "$bad" -ge 12 ] && break
		sleep 5
	done
	stop_all
	sleep 2
	port_free || echo "warning: port $PORT still busy after run $tag" >&2
	[ "${REPRO_KEEP_DATA:-0}" = 1 ] || rm -rf "${rd:?}/data" "${rd:?}/disk.img" "${rd:?}/mnt"
	eval "$(awk -F, 'NR>1{n++; if($2!="200")k++; if($3+0>m)m=$3+0} END{printf "RUN_N=%d RUN_TO=%d RUN_MAX=%.3f", n, k, m}' "$RUN_CSV")"
	RUN_PANICS=$(grep -c 'panicked at' "$rd/node.log" 2>/dev/null); RUN_PANICS=${RUN_PANICS:-0}
	echo "RUN tag=$tag n=$RUN_N timeouts=$RUN_TO max=$RUN_MAX panics=$RUN_PANICS csv=$RUN_CSV"
}

# main:start
#   purpose: build, pick the room, run the control branch CRUNS times and the candidate once, print the verdict
#   input:   all REPRO_* variables
#   output:  RUN lines and the final REPRO line; exit status 0 (PASS), 1 (FAIL)
#   sideEffects: see one_run
# main:end
build_candidate
pick_room
echo "scenario room_lines=$ROOM_LINES clients=$NCLI disk=$SLOW"
ctl_to=""; ctl_max=0; stalled=0; k=0
while [ "$k" -lt "$CRUNS" ]; do
	k=$((k+1))
	one_run "control-$k" "$REPRO_CONTROL_BIN" "$CSECS" 1
	ctl_to="${ctl_to:+$ctl_to,}$RUN_TO"
	[ "$RUN_TO" -gt 0 ] && stalled=$((stalled+1))
	ctl_max=$(awk -v a="$ctl_max" -v b="$RUN_MAX" 'BEGIN{printf "%.3f", (b>a)?b:a}')
done
one_run candidate "$BIN" "$SECS" 0
verdict=PASS
[ "$stalled" -eq "$CRUNS" ] || verdict=FAIL
[ "$RUN_N" -gt 0 ] && [ "$RUN_TO" -eq 0 ] && [ "$RUN_PANICS" -eq 0 ] && awk -v m="$RUN_MAX" 'BEGIN{exit !(m<2)}' || verdict=FAIL
echo "REPRO verdict=$verdict control_timeouts=$ctl_to candidate_timeouts=$RUN_TO control_max=$ctl_max candidate_max=$RUN_MAX candidate_panics=$RUN_PANICS candidate_n=$RUN_N control_stalled=$stalled/$CRUNS disk=$SLOW clients=$NCLI"
[ "$verdict" = PASS ]
