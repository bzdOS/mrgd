#!/bin/sh
# soak-run.sh — background checkpoint recorder for a capped soak run.
#
# WHAT IT IS. One loop, one line per checkpoint, for hours. It pokes the allocator probe
# (SIGUSR2), reads the caps actually in force, reads RSS, reads the served depth of the
# rooms through the API, and appends a CSV row. It also judges the three gates from the
# card and KILLS the server when one trips, because a gate nobody evaluates during the
# night is a gate that fires after the damage.
#
# WHAT IT READS, AND WHAT IT NO LONGER GUESSES. The card asks for roomlog / timeline /
# seen / typing-outer / uia at every checkpoint. Roomlog and timeline are approximated by
# SERVED DEPTH (what /messages returns), a lower bound on the stored depth: the caps bound
# what is served, so a flat served depth is evidence the cap holds, not a measurement of the
# Vec's length. seen / typing-outer / uia USED to be in-process counters with no endpoint,
# and the row carried `not_observable=to_device_seen,typing_outer,uia_sessions` instead of a
# zero. They are now gauges: memprobe's line carries the three counts (see src/memprobe.rs),
# and the recorder copies them into `td_seen`, `typing_rooms`, `uia_sessions` at the END of
# the row. `not_observable` is kept as `none` so an older reader still finds its column.
#
# THE CAPS ROW IS A GATE ON THE RUN, NOT A COMMENT. If the caps cannot be read, the run is
# testing a configuration nobody wrote down, so the recorder says so in the row and keeps
# going — but the operator must treat an unreadable caps row as a STOP, not as a detail.
#
# HOST FREE MEMORY — WHY A FLAT RSS IS NOT ENOUGH. A soak that finds rss flat has two
# possible readings, and they are opposites: (a) nothing accumulates, so there is no leak;
# (b) the process leaks but the host evicts the pages, so rss stays flat while the host is
# being eaten. The 2026-09-29 run said exactly the second and could not prove it — "the leak
# is there, masked by host eviction" — because the recorder never looked at the host. The
# column `host_free_mib` is host free memory, sampled beside rss at every checkpoint: rss flat
# AND host_free flat means (a); rss flat while host_free falls means (b). It is an OBSERVABLE
# OF EVICTION, not proof of a leak: other processes on the host move the same number, so the
# verdict prints it as a range and never as a rate or a verdict.
#
# BARECHAT TRAFFIC, ON ITS OWN COLUMN. The console clients are a declared part of the soak
# load, and a run whose RSS is read against "the pair 2×0.5 msg/s" while a chat client is also
# writing is measuring two things at once. The generator writes one line per successful send
# ("barechat msg N sent + synced"), so its line count IS the client's traffic: the recorder
# copies that running count into `barechat_total` (cumulative, so a restart of the recorder
# does not lose it) and the verdict prints it as a line of its own. The column is never
# folded into rss or mp_alloc — it says how much of the run was someone else's load, and the
# reader subtracts it by choosing the rows outside those intervals.
#
# INTERACTIVE TRAFFIC. The service log has no per-request lines, so "was a client talking"
# is measured by whether the served depth moved during the interval: moved = interactive,
# unchanged = quiet. That is a proxy and is labelled as one. It only works while the depth
# can still move: the depth is now the running sum of what arrived after a stored cursor
# (see served_depth), because a window count stops moving the moment the room hits its cap.
#
# GATES. Two kill; the third only writes a line. The banner printed at startup says which is
# which, because a run whose log claims a gate is armed when it is not is worse than no log.
#   KILL 1. RSS above 2 GiB at any checkpoint.
#   KILL 2. GATE_MP_ALLOC_LINEAR_2H — mp_alloc climbing for 2 hours or more: the slope over the
#            trailing 2-hour window at or above +2 MiB/h, estimated as THEIL-SEN (the median of
#            pairwise slopes), not least squares. Two changes, one defect each:
#              * the series is mp_alloc, the allocator's live-byte count, not rss — rss carries
#                arena retention and swings over 63…456 MiB on this target while mp_alloc sits
#                inside 46.0…46.6, so a gate fitted to rss was judging a quantity the run makes
#                no claim about;
#              * the estimator is the pairwise median, because least squares read +2.569 MiB/h
#                on a series that never rose — values at 45.8…46.1 with two transient
#                excursions to 73.7 — and a 28% margin was enough to shut a live service down.
#                The same window gives +0.000 under Theil-Sen.
#            Threshold, column and window are unchanged: +2 MiB/h is the ratified numeric form
#            of the card's wording, the owner's decision and responsibility, and this gate does
#            not get to quietly re-tune it.
#   LOG ONLY. RSS growth of +100 MiB/h at two consecutive checkpoints. Demoted after it killed
#            the stand on a saw-tooth rebound; the numbers are recorded at its implementation.
#
# READ-ONLY except for the probe signals and the kill a gate authorises.
#
# TWO CONDITIONS THE USAGE LINE USED TO LEAVE OUT, both found by a run that looked clean and
# measured nothing. They are here so the next launch does not repeat it:
#
#   1. --memprobe is NOT optional. The mp_alloc column — the series BOTH growth gates read —
#      is filled only inside `if [ -n "$MEMPROBE" ] && [ -r "$MEMPROBE" ]` (line ~254).
#      Without the flag mp_alloc stays 0.0, both gates read a constant zero and go quiet
#      VACUOUSLY: KILL_MP_ALLOC_LINEAR_2H can never fire, and a report on such a run does not
#      mean "steady", it means "nobody measured". The gates log records pid/hours/interval/
#      csv/gates and NOT memprobe, so an accepted run's invocation cannot be recovered from
#      its own log — this is why the flag has to be read here rather than reconstructed.
#   2. THE PROCESS OWNER, not an unprivileged user. caps_of() reads `ps eww` of the target,
#      which yields nothing on FreeBSD for another user's process, and `kill -USR2` from
#      another user fails and is swallowed by `|| true`. Symptoms: caps_* = UNREADABLE,
#      poke_delta 0.0, and no new usr2 row in the memprobe file at all.
#
# Usage (must run as the process owner — see (2) — and must pass --memprobe — see (1)):
#   scripts/soak-run.sh --pid N --memprobe CSV [--hours 6] [--interval 600]
#                       [--barechat-log F] [--token-file F] [--endpoint URL] [--log F]
#
# --interval defaults to 600 s: the soak card asks for a gauge sample every ten minutes, and
# the warm-up below is three checkpoints, the same 30 minutes validated at the 300 s step.
# --barechat-log is the console client's generator log; its successful sends are recorded in
# barechat_total, one column of their own (see BARECHAT TRAFFIC above).

set -eu

PID=""
HOURS=6
INTERVAL=600
MEMPROBE=""
BARE_CHAT_LOG=""
TOKEN_FILE=""
ENDPOINT=""   # no default: a hardcoded address would be a deployment map in a public file
LOG=""
NO_KILL=0

while [ $# -gt 0 ]; do
	case "$1" in
	--pid) PID=${2:?--pid needs a pid}; shift 2 ;;
	--hours) HOURS=${2:?--hours needs a number}; shift 2 ;;
	--interval) INTERVAL=${2:?--interval needs seconds}; shift 2 ;;
	--memprobe) MEMPROBE=${2:?--memprobe needs a path}; shift 2 ;;
	--barechat-log) BARE_CHAT_LOG=${2:?--barechat-log needs a path}; shift 2 ;;
	--token-file) TOKEN_FILE=${2:?--token-file needs a path}; shift 2 ;;
	--endpoint) ENDPOINT=${2:?--endpoint needs a url}; shift 2 ;;
	--log) LOG=${2:?--log needs a path}; shift 2 ;;
	--no-kill) NO_KILL=1; shift ;;
	-h|--help) sed -n '2,34p' "$0" | cut -c3-; exit 0 ;;
	*) echo "soak-run: unknown argument: $1" >&2; exit 2 ;;
	esac
done

[ -n "$PID" ] || { echo "soak-run: --pid is required" >&2; exit 2; }
# Refuse to monitor a root-owned server: a node started by sudo wrote root-owned
# journals into the data dir for days, and a soak would have kept judging it as healthy.
_pid_uid=$(ps -o uid= -p "$PID" 2>/dev/null | tr -d ' ')
if [ -n "$_pid_uid" ] && [ "$_pid_uid" = 0 ]; then
	echo "soak-run: refuse monitoring root-owned server: pid $PID runs as uid 0" >&2
	exit 2
fi
[ -n "$LOG" ] || LOG="$(dirname "$MEMPROBE" 2>/dev/null || echo .)/soak-run-$(date -u +%Y%m%dT%H%M%SZ).csv"
mkdir -p "$(dirname "$LOG")"

CSV="$LOG"
GATE_LOG="${LOG%.csv}.gates.log"
CSV_HDR='epoch,iso,caps_timeline,caps_roomlog,rss_mib,vsz_mib,rss_after_poke_mib,poke_delta_mib,d_rss_mib,rate_mib_h,mp_seq,mp_resident_mib,mp_alloc_mib,rooms,served_depth,d_depth,traffic,gate,not_observable,d_mp_alloc_mib,rate_mp_alloc_mib,slope_theilsen_mib_h,td_seen,typing_rooms,uia_sessions,barechat_total,host_free_mib'

[ -s "$CSV" ] || echo "$CSV_HDR" > "$CSV"

# Defined HERE, above the say block that prints it, not further down beside the loop.
# Under `set -u` the previous order made a bare `env -u WARMUP_TICKS sh scripts/soak-run.sh`
# die with rc=2 and "WARMUP_TICKS: parameter not set" at the say line — the runner could not
# start on a fresh shell by its own usage, and that was measured, not guessed.
# Default 3: three checkpoints at the 600 s interval is the same 30-minute warm-up validated
# on the stand — long enough to cover the post-restart replay and the allocator ramp, which is
# what made the first version's gates fire on the settling. The number follows the sample step
# (6 at 300 s) so the warm-up stays 30 minutes, not an arbitrary count of ticks.
WARMUP_TICKS=${WARMUP_TICKS:-3}

# The row is written on EVERY tick, warm-up included, and it carries the Theil-Sen
# estimate. The estimate itself is only computed on ticks past the warm-up, so it has to
# exist before the loop or `set -u` kills the runner on tick 1 — which is exactly what
# happened: every acceptance replay ran with WARMUP_TICKS=0, so the warm-up path, the one
# a real 6-hour run always takes, was never exercised. Default 6, so a real launch died
# 45 seconds in with "slope: parameter not set".
slope="na"
ts_col="mp_alloc_mib"
ts_n=0
ts_first=0
ts_last=0
ts_span=0

say() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*" | tee -a "$GATE_LOG" >/dev/null; }

say "soak-run start: pid=$PID hours=$HOURS interval=${INTERVAL}s csv=$CSV gates=$GATE_LOG"
say "gates (KILL): rss>2048MiB (host guard, stays on rss) | trailing-2h slope of mp_alloc >=+2MiB/h"
say "gates (LOG ONLY, no kill): mp_alloc growth >=+100MiB/h twice in a row — growth gates read mp_alloc; rss is reported only"
say "warmup: first $WARMUP_TICKS checkpoints are labelled warmup and cannot trip a gate"
[ "$NO_KILL" = "1" ] && say "VALIDATION MODE (--no-kill): gates are evaluated and logged, the server is NOT killed"
say "structure gauges in csv: td_seen, typing_rooms (typing OUTER room keys), uia_sessions — the three maps formerly 'not observable'"
if [ -n "$BARE_CHAT_LOG" ]; then
	say "barechat traffic: cumulative successful sends from $BARE_CHAT_LOG recorded in column barechat_total, separate from rss/mp_alloc"
	[ -r "$BARE_CHAT_LOG" ] || say "WARN: barechat log is not readable yet; barechat_total will read UNREADABLE until it appears"
else
	say "barechat traffic: no --barechat-log given — barechat_total is UNREADABLE and the console client's load is NOT separated"
fi

caps_of() {
	# Capture, then judge. `ps eww` of another user's process yields nothing on FreeBSD,
	# and a pipeline ending in sed always exits 0 — so the emptiness has to be inspected,
	# not inferred from an exit code.
	ps eww -p "$PID" 2>/dev/null | tr ' ' '\n' \
		| grep -E '^MATRIX_HS_(TIMELINE|ROOMLOG)_MAX_EVENTS=' \
		| sed 's/.*=//' | tr '\n' ' ' || true
}

# One call, two columns, and $2 is RSS because the FIRST -o is pid. The previous
# version asked for `-o pid= -o pid= -o vsz=` and read $2 as vsz — which was the pid
# a second time, so every row carried a pid in the vsz column (29.1 "MiB" = pid).
proc_mib() { ps -o pid= -o rss= -o vsz= -p "$PID" 2>/dev/null | awk '{print $2, $3}'; }

# DEPTH BY DELTA, NOT BY A RISING WINDOW. Counting a window (GET ?limit=5000 and counting
# "event_id") cannot see a client talking once the room holds more events than the cap: at
# MATRIX_HS_ROOMLOG_MAX_EVENTS=5000 the window is permanently full, the total never moves,
# and every tick reads quiet on a stand that is being written to twice a second. Measured on
# the live stand 2026-10-08: served_depth first reached 5000 at 23:43:02Z, 77.5 min into the
# 6 h run, and stayed pinned for the remaining 167 rows while both load clients (pids 90532,
# 90802) kept sending at 1 msg/s. The window answer also reports no cursor at all at
# limit=5000 — "start"/"end" appear only when the window is short — so there is nothing in
# the old call to advance with.
#
# So the depth is read as a DELTA. A cursor per room is kept in ${CSV}.depth-state
# ("room<TAB>cursor"), and served_depth is the running sum of what arrived after it. A room
# with no cursor yet (first tick, or a room joined later) contributes its current window as
# the seed. The cursor is a timestamp, not a pagination token: see depth_since for what was
# measured about the tokens on this target and why.
# The state is "room<TAB>cursor<TAB>total", one line per room. The third column is the
# per-room running sum and it is what served_depth reports: a caller that differences two
# ticks must see THIS tick's arrivals, not a change in the arrival rate — with the total
# left out, a steady 1 msg/s reads d_depth=0 and the label says quiet on a busy room. That
# is measured, not argued: before the total was kept, the per-tick arrival counts were
# 32, 30, 32, 32 and the row above them read d_depth -2, +2, 0.
DEPTH_STATE="${CSV}.depth-state"

depth_cursor() { # room -> the stored cursor, or nothing at all
	[ -r "$DEPTH_STATE" ] || return 0
	awk -F'\t' -v r="$1" '$1==r {print $2; found=1; exit} END{exit (found?0:1)}' \
		"$DEPTH_STATE" 2>/dev/null || :
}

depth_total() { # room -> the running total stored for it, or 0
	[ -r "$DEPTH_STATE" ] || { echo 0; return 0; }
	awk -F'\t' -v r="$1" '$1==r {print ($3==""?0:$3); found=1; exit} END{if(!found) print 0}' \
		"$DEPTH_STATE" 2>/dev/null || echo 0
}

depth_cursor_set() { # room cursor total
	_dt="${DEPTH_STATE}.tmp.$$"
	{ if [ -r "$DEPTH_STATE" ]; then
		awk -F'\t' -v r="$1" '$1!=r' "$DEPTH_STATE" 2>/dev/null || :
	  fi
	} > "$_dt"
	printf '%s\t%s\t%s\n' "$1" "$2" "$3" >> "$_dt"
	mv -f "$_dt" "$DEPTH_STATE"
}

# One room, one call: the same window the base asked for, but counted as a DELTA — how many
# events in it are NEWER than the stored cursor — instead of being added wholesale.
# The cursor is the newest origin_server_ts seen in that window.
#
# WHY NOT THE PAGINATION TOKEN, although the token was the first idea and the dispatch asked
# for it: this target does not return one at this window. Measured on the live stand
# 2026-10-08 02:0xZ, same room, same minute:
#   ?limit=5000                        -> 5000 events, and NO "start"/"end" key anywhere
#   ?limit=5                           -> "end":"t4995" (tokens appear only on a short window)
#   ?limit=5000&dir=f&from=t4995       -> 5 events, newer ts, but NO token back
#   ?limit=5&dir=f&from=t4995          -> 1 event, "start":"t4995" — the SAME token as the
#                                         input, so paging forward does not advance
# and without dir=f the same call walks backward: ?limit=5000&from=t4995 returned 4995
# events of history, which would read as traffic on a room nobody is writing to.
# A cursor that never advances measures the same event forever, so the delta is taken from
# the timestamps the window already carries. Not measured: what a stopped client does to the
# ts cursor under a load stop — the arithmetic says 0, and the silent-room run below is the
# half of that which is measured.
depth_since() { # room cursor-ts -> "count|newest-ts"
	# --noproxy '*': with the environment's HTTP_PROXY set, a request to the stand's
	# internal address is answered 502 by the proxy and the JSON parse below reads it as
	# "no events" — measured 2026-11-13: joined_rooms returns one room via --noproxy and
	# nothing through the proxy, so served_depth sat at 0 on a room that exists.
	_ds_body=$(curl --noproxy '*' -s --max-time 15 -H "Authorization: Bearer $TOK" \
		"$ENDPOINT/_matrix/client/v3/rooms/$1/messages?limit=5000" 2>/dev/null || echo "")
	printf '%s' "$_ds_body" | python3 -c 'import sys,json
try:
    b = json.load(sys.stdin)
except Exception:
    print("0|0"); raise SystemExit
ts = [int(e.get("origin_server_ts", 0)) for e in b.get("chunk", [])]
newest = max(ts) if ts else 0
after = sys.argv[1] if len(sys.argv) > 1 and sys.argv[1] else ""
n = sum(1 for t in ts if t > int(after)) if after.isdigit() and int(after) > 0 else len(ts)
print("%d|%d" % (n, newest))' "${2:-}" 2>/dev/null || echo "0|0"
}

served_depth() {
	[ -n "$TOKEN_FILE" ] && [ -r "$TOKEN_FILE" ] || { echo "-"; return 0; }
	TOK=$(cat "$TOKEN_FILE")
	total=0
	rooms=$(curl --noproxy '*' -s --max-time 15 -H "Authorization: Bearer $TOK" \
		"$ENDPOINT/_matrix/client/v3/joined_rooms" 2>/dev/null \
		| python3 -c 'import sys,json
try: print(len(json.load(sys.stdin).get("joined_rooms",[])))
except Exception: print(0)' 2>/dev/null || echo 0)
	for room in $(curl --noproxy '*' -s --max-time 15 -H "Authorization: Bearer $TOK" \
		"$ENDPOINT/_matrix/client/v3/joined_rooms" 2>/dev/null \
		| python3 -c 'import sys,json
try:
    for r in json.load(sys.stdin).get("joined_rooms",[]): print(r)
except Exception: pass' 2>/dev/null); do
		_pair=$(depth_since "$room" "$(depth_cursor "$room")")
		_delta=${_pair%%|*}
		_fresh=${_pair#*|}
		case "$_delta" in ''|*[!0-9]*) _delta=0 ;; esac
		case "$_fresh" in ''|*[!0-9]*) _fresh=$(depth_cursor "$room") ;; esac
		_sum=$(( $(depth_total "$room") + _delta ))
		[ "$_fresh" != "0" ] && depth_cursor_set "$room" "$_fresh" "$_sum"
		total=$(( total + _sum ))
	done
	echo "$total|${rooms:-0}"
}

last_field() { # last_field <column-index> — 1-based, header on line 1
	awk -F, -v c="$1" 'NR>1 && NF>=2 {v=$c} END{print v+0}' "$CSV" 2>/dev/null || echo 0
}

# The console client's sends, counted from its own log. The generator's success line is
# "barechat msg N sent + synced"; a line that only says a send was attempted is not counted,
# so the number is traffic the server acknowledged, not traffic the client tried. The count is
# CUMULATIVE on purpose: a per-interval delta cannot survive the recorder being restarted
# mid-run (the first row after a restart has no previous count), and a soak is exactly the
# run that gets restarted. The verdict differences consecutive rows.
barechat_total() {
	[ -n "$BARE_CHAT_LOG" ] || { echo "UNREADABLE"; return 0; }
	[ -r "$BARE_CHAT_LOG" ] || { echo "UNREADABLE"; return 0; }
	awk '/barechat msg/ && /sent \+ synced/ {n++} END{print n+0}' "$BARE_CHAT_LOG" 2>/dev/null || echo "UNREADABLE"
}

# Host free memory, read without root: both knobs are world-readable. The binary is resolved
# explicitly because this environment's PATH does not carry /sbin, and a bare `sysctl` that
# is simply not found would be indistinguishable from a host that answered nothing. A knob
# that does not return a number yields UNREADABLE, exactly as a missing barechat log does, so
# an absent observable is never quoted as a flat zero.
SYSCTL=$(command -v sysctl 2>/dev/null || true)
if [ -z "$SYSCTL" ]; then
	for _c in /sbin/sysctl /usr/sbin/sysctl; do
		[ -x "$_c" ] && { SYSCTL=$_c; break; }
	done
fi

host_free_mib() {
	[ -n "$SYSCTL" ] || { echo "UNREADABLE"; return 0; }
	_fc=$("$SYSCTL" -n vm.stats.vm.v_free_count 2>/dev/null || echo "")
	_ps=$("$SYSCTL" -n vm.stats.vm.v_page_size 2>/dev/null || echo "")
	case "$_fc" in ''|*[!0-9]*) echo "UNREADABLE"; return 0 ;; esac
	case "$_ps" in ''|*[!0-9]*) echo "UNREADABLE"; return 0 ;; esac
	awk -v c="$_fc" -v p="$_ps" 'BEGIN{printf "%.1f", c*p/1048576}'
}

prev_rss=$(last_field 5)
prev_mp_alloc=$(last_field 13)   # the series the growth gates are computed from
prev_epoch=$(last_field 1)
prev_depth=$(awk -F, 'NR>1 && NF>=16 {v=$16} END{print v+0}' "$CSV" 2>/dev/null || echo 0)
rate_prev=0
fast_streak=0
# HOURS may be a fraction: a run whose window is "six hours from the node's own t0" is
# not six hours from the moment somebody typed the command, and the integer shell
# arithmetic below rejected 5.7544 outright --
#   arithmetic expression: variable conversion error: " 1791252766 + HOURS * 3600 "
# -- which reads as a runner failure rather than as a number it did not like. awk does
# the multiply, printf "%d" truncates to whole seconds, so an integer --hours lands on
# exactly the same deadline it did before.
deadline=$(awk -v now="$(date +%s)" -v h="$HOURS" 'BEGIN{printf "%d", now + h*3600}')
# The deadline in the gate log, because "six hours from the node's own t0" is a claim
# somebody has to be able to check later without re-deriving it from the start line.
say "deadline: epoch=$deadline iso=$(date -u -r "$deadline" +%Y-%m-%dT%H:%M:%SZ) in $(( deadline - $(date +%s) ))s"

# Warm-up: gates are suppressed for the first two checkpoints. The restart replays the
# journal and the allocator returns memory over the first minutes, and each SIGUSR2 probe
# itself walks every arena — so the earliest intervals measure the settling, not the soak.
# A gate that fires on the settling would kill the run it was meant to judge.
tick=0
first_row=1

while [ "$(date +%s)" -lt "$deadline" ]; do
	if ! ps -p "$PID" >/dev/null 2>&1; then
		say "STOP: pid $PID is gone. A flat line from a dead server is not a result."
		exit 4
	fi

	# Sampled BEFORE the probe, on purpose. The probe is not free: it walks every arena and
	# builds a row of strings, and on this allocator profile each poke leaves ~80 MiB more
	# resident (measured: 101.2 -> 182.1 -> 262.9 MiB over three consecutive pokes). Poke
	# first and that retention is charged to the interval as if it were growth — which is
	# exactly how my own dry run tripped GATE_RATE_100MIB_H_TWICE at +41700 MiB/h and killed
	# a healthy server two minutes after its restart. So: read RSS, poke, read RSS again,
	# and report the probe's own cost in its own column instead of folding it into growth.
	set -- $(proc_mib)
	rss_kb=${1:-0}
	vsz_kb=${2:-0}
	kill -USR2 "$PID" 2>/dev/null || true
	sleep 2
	set -- $(proc_mib)
	rss_after_kb=${1:-0}

	epoch=$(date +%s)
	iso=$(date -u +%Y-%m-%dT%H:%M:%SZ)
	caps=$(caps_of)
	caps_t=$(printf '%s' "$caps" | awk '{print $1}')
	caps_r=$(printf '%s' "$caps" | awk '{print $2}')
	[ -n "$caps_t" ] || caps_t="UNREADABLE"
	[ -n "$caps_r" ] || caps_r="UNREADABLE"

	# One ps call, two columns: field 1 is rss, field 2 is vsz. (The two helpers this
	# replaced were deleted in the same edit that introduced proc_mib, while their call
	# sites stayed — under `set -e` the script died on "command not found" before writing
	# a single checkpoint, which is exactly what a dry run is for.)
	rss=$(awk -v k="${rss_kb:-0}" 'BEGIN{printf "%.1f", k/1024}')
	vsz=$(awk -v k="${vsz_kb:-0}" 'BEGIN{printf "%.1f", k/1024}')
	# The first row has no previous row, so every derived number below it would be
	# measured against zero: the dry run printed a rate of 41914 MiB/h and called its own
	# first interval "interactive" because depth went 0 → 1000. On the FIRST checkpoint
	# they are zeroed and the interval is labelled baseline.
	if [ "$first_row" = "1" ]; then
		d_rss=0.0; rate=0.00; d_depth=0; traffic="baseline"
	else
		d_rss=$(awk -v a="$rss" -v b="$prev_rss" 'BEGIN{printf "%.1f", a-b}')
	fi
	rss_after=$(awk -v k="${rss_after_kb:-0}" 'BEGIN{printf "%.1f", k/1024}')
	poke_delta=$(awk -v a="$rss_after" -v b="$rss" 'BEGIN{printf "%.1f", a-b}')
	if [ "$first_row" != "1" ] && [ "$epoch" -gt "$prev_epoch" ] && [ "$epoch" -gt 0 ]; then
		rate=$(awk -v d="$d_rss" -v dt="$(( epoch - prev_epoch ))" 'BEGIN{printf "%.2f", d/(dt/3600.0)}')
	else
		rate=0.00
	fi

	mp_seq="-"; mp_res="-"; mp_alloc="-"; mp_td="-"; mp_typing="-"; mp_uia="-"
	if [ -n "$MEMPROBE" ] && [ -r "$MEMPROBE" ]; then
		read -r mp_seq mp_res mp_alloc mp_td mp_typing mp_uia <<EOF
$(awk -F, 'NF>=7 {s=$2; r=$5; a=$4; td=$18; ty=$19; uia=$20} END{
	# structure gauges are fields 18-20 of the memprobe line. An older probe, or a
	# process that never registered its state (memprobe::watch), leaves them empty;
	# copy those as "-" so a missing gauge is never quoted as a flat zero.
	if (td=="") td="-"; if (ty=="") ty="-"; if (uia=="") uia="-"
	print s, r, a, td, ty, uia}' "$MEMPROBE")
EOF
		mp_res=$(awk -v b="${mp_res:-0}" 'BEGIN{printf "%.1f", b/1048576}')
		mp_alloc=$(awk -v b="${mp_alloc:-0}" 'BEGIN{printf "%.1f", b/1048576}')
	elif [ -n "$MEMPROBE" ]; then
		# A probe path this user cannot read (on FreeBSD another user's data dir) is an
		# unmeasured column, not a zero. Measured 2026-11-13: the probe data dir is 0700, so
		# a recorder running as freebsd reads nothing there.
		mp_alloc="UNREADABLE"
	fi

	# The growth gates read mp_alloc, the allocator's own live-byte count, NOT rss.
	# One source of data for both gates, so neither can fire on a series the run is not
	# making a claim about. rss carries arena retention and swings over 63…456 MiB on this
	# target while mp_alloc sits inside 46.0…46.6; a least-squares fit over a window that
	# ended at a swing peak read +63.19 MiB/h and took the stand down at 04:15:56Z with no
	# accumulation anywhere in the data.
	case "$mp_alloc" in
	*[0-9]*) : ;;
	UNREADABLE) : ;;     # unreadable probe: keep the word, never quote it as a zero
	*) mp_alloc=0.0 ;;   # no --memprobe given: no series, no gate input
	esac
	if [ "$mp_alloc" = "UNREADABLE" ]; then
		d_mp="-"; rate_mp="-"
	elif [ "$first_row" != "1" ] && [ "$epoch" -gt "$prev_epoch" ] && [ "$epoch" -gt 0 ]; then
		d_mp=$(awk -v a="$mp_alloc" -v b="$prev_mp_alloc" 'BEGIN{printf "%.1f", a-b}')
		rate_mp=$(awk -v d="$d_mp" -v dt="$(( epoch - prev_epoch ))" 'BEGIN{printf "%.2f", d/(dt/3600.0)}')
	else
		d_mp=0.0; rate_mp=0.00
	fi

	depth_pair=$(served_depth)
	depth=${depth_pair%%|*}
	rooms=${depth_pair##*|}
	[ -n "$depth" ] || depth="-"

	# Read on EVERY row, warm-up included: the console client's load is a fact about the
	# interval the row covers, and hiding it behind the warm-up would make the first three
	# checkpoints of every run look quieter than they were.
	barechat=$(barechat_total)
	# Sampled beside rss, in the same tick: the pair is what separates "flat because nothing
	# accumulates" from "flat while the host is being evicted".
	host_free=$(host_free_mib)
	if [ "$first_row" != "1" ]; then
		d_depth=$(awk -v a="$depth" -v b="$prev_depth" 'BEGIN{printf "%d", (a ~ /^[0-9]+$/ && b ~ /^[0-9]+$/) ? a-b : 0}')
		if [ "$d_depth" -gt 0 ] 2>/dev/null; then traffic="interactive"; else traffic="quiet"; fi
	fi

	# ── gates ────────────────────────────────────────────────────────────────────────
	gate="ok"
	gate_detail=""
	tick=$(( tick + 1 ))
	if [ "$tick" -le "$WARMUP_TICKS" ]; then
		gate="warmup"
	else
	awk -v r="$rss" 'BEGIN{exit !(r>2048)}' && { gate="GATE_RSS_OVER_2GIB"; }
	# LOG ONLY — this gate no longer kills. It fired on 2026-10-05T00:12:35Z and took the
	# stand down mid-regression: two consecutive intervals read +1910.86 and +908.91 MiB/h,
	# which is a saw-tooth rebound of ~236 MiB off an 88.5 MiB minimum, not growth. The
	# arithmetic that makes it unusable at this step: +100 MiB/h over 300 s is +8.33 MiB per
	# step, while RSS ranged over 88.5 … 397.0 MiB across the run and the allocator's own
	# resident stayed inside 71.5 … 119.7 MiB. The gate was reading arena noise as a rate.
	# The streak and the line are kept — the signal is worth having — but two noisy samples
	# may not act on a process.
	# `gate` is deliberately NOT assigned: assigning it would route this gate into the same
	# kill path as the two real killers below.
	# LOG ONLY — does not kill, and reads mp_alloc. It killed the stand on 2026-10-05T00:12:35Z
	# by reading rss: two consecutive intervals read +1910.86 and +908.91 MiB/h, a
	# saw-tooth rebound of ~236 MiB off an 88.5 MiB minimum, while the allocator's own
	# numbers never left 71.5 … 119.7 MiB resident. Renamed from GATE_RATE_100MIB_H_TWICE
	# because the series it judges is no longer rss; the +100 MiB/h threshold is unchanged
	# and is the owner's number.
	# `gate` is deliberately NOT assigned: assigning it routes this gate into the kill path.
	awk -v r="$rate_mp" 'BEGIN{exit !(r>=100)}' && fast_streak=$(( fast_streak + 1 )) || fast_streak=0
	if [ "$fast_streak" -ge 2 ]; then
		say "GATE_MP_ALLOC_RATE_TWICE [warn] rate_mp_alloc=$rate_mp MiB/h streak=$fast_streak at $iso — logged, no kill"
	fi
	# The window must actually SPAN two hours, not merely contain four points. The first
	# version only required n>=4, so GATE_RSS_LINEAR_2H fired on a 28-second stretch of
	# dry-run data — a "2-hour" gate judging half a minute.
	#
	# The threshold is 90% of the window, and that tolerance is not slack for its own sake.
	# The row filter is `$1 > now - win` — strictly greater — so the oldest row inside the
	# window is always excluded and the surviving span is at most `win - one_step`. At the
	# 300 s interval this soak actually runs, that is 7200 - 300 = 6900 s, and the original
	# `mx - mn >= win` could therefore never be satisfied: measured, 25 rows in the window
	# spanning 6905 s against a 7200 s requirement. The killer was unreachable code, which
	# is worse than no gate at all — it reads armed in the banner and in the card, and never
	# speaks. One step of tolerance is the smallest correction that makes "two hours of data"
	# true at every interval the recorder is run at.
	# Theil-Sen: the median of all pairwise slopes, not the least-squares fit.
	#
	# Least squares on this window gave +2.569 MiB/h on a series that never rose: the
	# values sit at 45.8…46.1 with two transient excursions to 73.7, and a fit through
	# 24 points of which two are thrown +28 MiB produces a small positive slope. Against a
	# +2 MiB/h threshold that was a 28% margin to shut a live service down, and the margin
	# came entirely from the estimator's sensitivity to outliers. The pairwise median does
	# not care about two points: on the same window it gives +0.000 MiB/h.
	#
	# Output: slope|column|n|first_epoch|last_epoch|span, or "na|..." when the window is not
	# ready. The column name is read from the header rather than hardcoded, so a CSV whose
	# layout changed cannot be silently judged on the wrong series.
	ts_out=$(awk -F, -v now="$epoch" -v win=7200 -v col=13 '
		NR==1 { name=$col; next }
		NF>=col && $1+0 > now-win {
			n++; t[n]=$1+0; y[n]=$col+0
			if (mn=="" || $1+0 < mn) mn=$1+0
			if ($1+0 > mx) { mx=$1+0; first=$1; last=$1 }
		}
		END {
			if (n<4) { printf "na|%s|%d|0|0|0", name, n; exit }
			if (mx-mn < win*0.9) { printf "na|%s|%d|%d|%d|%d", name, n, mn, mx, mx-mn; exit }
			k=0
			for (i=1; i<=n; i++) for (j=i+1; j<=n; j++) {
				dt=(t[j]-t[i])/3600.0
				if (dt<=0) continue
				k++; sl[k]=((y[j]-y[i])/dt)
			}
			if (k<1) { printf "na|%s|%d|%d|%d|%d", name, n, mn, mx, mx-mn; exit }
			for (a=1; a<=k; a++) for (b=a+1; b<=k; b++) if (sl[a]>sl[b]) { tmp=sl[a]; sl[a]=sl[b]; sl[b]=tmp }
			med=(k%2) ? sl[(k+1)/2] : (sl[k/2]+sl[k/2+1])/2
			printf "%.3f|%s|%d|%d|%d|%d", med, name, n, mn, mx, mx-mn
		}' "$CSV" 2>/dev/null || echo "na|mp_alloc_mib|0|0|0|0")
	slope=${ts_out%%|*}
	ts_rest=${ts_out#*|}
	ts_col=${ts_rest%%|*}; ts_rest=${ts_rest#*|}
	ts_n=${ts_rest%%|*}; ts_rest=${ts_rest#*|}
	ts_first=${ts_rest%%|*}; ts_rest=${ts_rest#*|}
	ts_last=${ts_rest%%|*}; ts_span=${ts_rest##*|}
	if [ "$slope" != "na" ] && awk -v s="$slope" 'BEGIN{exit !(s>=2)}'; then
		gate="GATE_MP_ALLOC_LINEAR_2H"
		gate_detail="col=$ts_col estimator=Theil-Sen slope=${slope}MiB/h n=$ts_n window=$ts_first..$ts_last span=${ts_span}s"
	fi
	fi

	echo "$epoch,$iso,$caps_t,$caps_r,$rss,$vsz,$rss_after,$poke_delta,$d_rss,$rate,$mp_seq,$mp_res,$mp_alloc,$rooms,$depth,$d_depth,$traffic,$gate,none,$d_mp,$rate_mp,$slope,$mp_td,$mp_typing,$mp_uia,$barechat,$host_free" >> "$CSV"

	first_row=0
	prev_rss=$rss; prev_mp_alloc=$mp_alloc; prev_epoch=$epoch; prev_depth=$depth
	[ "$d_depth" -ge 0 ] 2>/dev/null && rate_prev=$rate

	case "$gate" in
	GATE_*)
		if [ -n "$gate_detail" ]; then
			say "$gate at $iso — $gate_detail — last rows:"
		else
			say "$gate at $iso — last rows:"
		fi
		tail -5 "$CSV" | sed 's/^/    /' | tee -a "$GATE_LOG"
		if [ "$NO_KILL" = "1" ]; then
			say "WOULD KILL on $gate, but --no-kill is set: pid $PID left running."
			continue
		fi
		kill -TERM "$PID" 2>/dev/null || true
		say "killed pid $PID on $gate. report immediately with the rows above."
		exit 3
		;;
	esac

	sleep "$INTERVAL"
done

say "soak-run finished: $HOURS h elapsed, pid $PID still alive, gates never tripped."
tail -3 "$CSV" | sed 's/^/    /' | tee -a "$GATE_LOG"
