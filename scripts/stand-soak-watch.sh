#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/stand-soak-watch.sh
# PURPOSE: Long observation of a running service process ("soak"). Probes an HTTP endpoint every few
#          seconds, samples RSS, accumulated CPU, journal panic count and listening sockets of the
#          process once a minute, writes everything to a CSV, stays silent while all thresholds hold,
#          sends one queue message per exceeded threshold (rate limited) and ends with one verdict line.
#          --status prints one line about the current state from the CSV.
#          --recompute <dir> re-evaluates a verdict from an existing soak.csv without a run and writes it
#          to a new file in that directory.
# DEPENDENCIES: sh, curl, awk, grep, ps, sockstat, date, sort, tr; sudo only when SOAK_SUDO=1;
#          the send command (default "hub queue send") only when a threshold is exceeded
# PUBLIC_API: script [--status | --recompute <dir>] (env: SOAK_PID_FILE, SOAK_URL, SOAK_JOURNAL, SOAK_WORK, SOAK_HOURS,
#             SOAK_DURATION_S, SOAK_LISTEN_EXPECT, SOAK_MAX_RSS_MIB_H, SOAK_MAX_CPU_S_H, SOAK_MAX_CONSEC,
#             SOAK_QUEUE, SOAK_FROM, SOAK_SEND_CMD, SOAK_REPEAT_S, SOAK_SUDO, SOAK_PROBE_S, SOAK_SAMPLE_S,
#             SOAK_TIMEOUT_S, SOAK_MIN_RATE_S, SOAK_PEER_PID_FILE, SOAK_PEER_URL, SOAK_PEER_LISTEN_EXPECT, SOAK_PEER_JOURNAL)
# END_AI_HEADER

# stand-soak-watch.sh — soak observation of one process.
#
# Environment (no built-in path, address or name; required ones are marked *):
#   SOAK_PID_FILE *        file holding the pid of the observed process (read once at start)
#   SOAK_URL *             base URL of the HTTP endpoint; probe is GET <base>/_matrix/client/versions
#   SOAK_JOURNAL *         journal file in which lines containing "panicked" are counted
#   SOAK_WORK *            directory for soak.csv, state and log
#   SOAK_HOURS *           duration in hours (fractions allowed); SOAK_DURATION_S in seconds overrides it
#   SOAK_LISTEN_EXPECT *   space separated address:port set the process must listen on, exactly
#   SOAK_MAX_RSS_MIB_H *   threshold: RSS growth, MiB per hour
#   SOAK_MAX_CPU_S_H *     threshold: accumulated CPU growth, seconds per hour
#   SOAK_MAX_CONSEC *      threshold: this many failed probes in a row
#   SOAK_QUEUE *           queue (role) the alert is sent to
#   SOAK_FROM              sender name for the queue (default soak-watch)
#   SOAK_SEND_CMD          send command, words split; called as: CMD <queue> <text> --from <who>
#                          (default "hub queue send")
#   SOAK_REPEAT_S          minimum seconds between two messages about the same threshold (default 1800)
#   SOAK_SUDO              1 to read pid file, journal and sockets through sudo
#   SOAK_PROBE_S (5)  SOAK_SAMPLE_S (60)  SOAK_TIMEOUT_S (5)
#   SOAK_MIN_RATE_S        growth rates (rss, cpu) are judged only once the sampled window is at least this
#                          many seconds (default 1800); point-in-time checks are always immediate
#   SOAK_PEER_PID_FILE     two-node mode: a second process is watched at the same time (own pid file,
#   SOAK_PEER_URL          own HTTP base URL, own expected listener set, all three required together);
#   SOAK_PEER_LISTEN_EXPECT it gets its own soak.csv under <SOAK_WORK>/peer, every other setting is shared.
#                          SOAK_PEER_JOURNAL (optional) is the peer's journal file (default: SOAK_JOURNAL).
#                          Output then ends with  SOAK peer verdict=..  and a last line
#                          SOAK verdict=PASS|FAIL nodes=2 a=PASS|FAIL b=PASS|FAIL ; rc 0 only if both pass
#   --recompute <dir>      verdict from <dir>/soak.csv alone (the fired latch is ignored, thresholds from env);
#                          written to <dir>/recompute-verdict, which must not exist yet; rc as for a run
# A failed probe is any curl error (timeout, refused) or a non-200 answer.
# Output: the last line  SOAK verdict=PASS|FAIL hours=h rss_mib_per_h=x cpu_s_per_h=y timeouts=n
#         max_consec=m panics=p listeners=ok|fail
#   --status prints  SOAK status hours=.. rss_mib=.. timeouts=.. panics=.. listeners=.. verdict_so_far=..
# Exit: 0 PASS, 1 FAIL, 2 usage error. Messages carry names and numbers only, no secrets.

set -u
umask 077

die() { echo "stand-soak-watch: $*" >&2; exit 2; }

MODE=run
[ "${1:-}" = "--status" ] && MODE=status
if [ "${1:-}" = "--recompute" ]; then
	MODE=recompute
	[ -n "${2:-}" ] && [ -s "$2/soak.csv" ] || die "--recompute needs a directory holding soak.csv"
	SOAK_WORK=$2
fi

for _v in SOAK_WORK SOAK_MAX_RSS_MIB_H SOAK_MAX_CPU_S_H SOAK_MAX_CONSEC; do
	eval "_x=\${$_v:-}"; [ -n "$_x" ] || die "$_v is required"
done
if [ "$MODE" = run ]; then
	for _v in SOAK_PID_FILE SOAK_URL SOAK_JOURNAL SOAK_LISTEN_EXPECT SOAK_QUEUE; do
		eval "_x=\${$_v:-}"; [ -n "$_x" ] || die "$_v is required"
	done
	[ -n "${SOAK_DURATION_S:-}${SOAK_HOURS:-}" ] || die "SOAK_HOURS or SOAK_DURATION_S is required"
fi

SU=""; [ "${SOAK_SUDO:-0}" = 1 ] && SU="sudo"
PROBE_S=${SOAK_PROBE_S:-5}
SAMPLE_S=${SOAK_SAMPLE_S:-60}
TMO=${SOAK_TIMEOUT_S:-5}
REPEAT=${SOAK_REPEAT_S:-1800}
MINRATE=${SOAK_MIN_RATE_S:-1800}
FROM=${SOAK_FROM:-soak-watch}
SENDCMD=${SOAK_SEND_CMD:-hub queue send}
CSV="$SOAK_WORK/soak.csv"
FIRED="$SOAK_WORK/fired"

# now_s:start
#   purpose: current epoch seconds
#   input:   none
#   output:  integer on stdout
#   sideEffects: none
# now_s:end
now_s() { date +%s; }

# cpu_seconds:start
#   purpose: accumulated CPU time of a pid in seconds
#   input:   $1 pid
#   output:  seconds (decimal) on stdout, empty when the pid is gone
#   sideEffects: runs ps
# cpu_seconds:end
cpu_seconds() {
	ps -o time= -p "$1" 2>/dev/null | awk 'NF{n=split($1,a,/[:-]/); s=0; for(i=1;i<=n;i++) s=s*60+a[i]; if(index($1,"-")){split($1,d,"-"); s=d[1]*86400; m=split(d[2],b,":"); t=0; for(i=1;i<=m;i++) t=t*60+b[i]; s+=t} printf "%.2f", s}'
}

# probe_once:start
#   purpose: one GET of the versions endpoint
#   input:   SOAK_URL, TMO
#   output:  sets HTTP (code or 000 on a curl error)
#   sideEffects: one HTTP request
# probe_once:end
probe_once() {
	HTTP=$(curl -s -o /dev/null -m "$TMO" -w '%{http_code}' "$SOAK_URL/_matrix/client/versions" 2>/dev/null) || HTTP=000
	[ -n "$HTTP" ] || HTTP=000
}

# listeners_ok:start
#   purpose: compare the listening addresses of the pid with the expected set
#   input:   $1 pid, SOAK_LISTEN_EXPECT
#   output:  prints ok or fail
#   sideEffects: runs sockstat (through sudo when SOAK_SUDO=1)
# listeners_ok:end
listeners_ok() {
	_got=$($SU sockstat -46l 2>/dev/null | awk -v p="$1" '$3==p{print $6}' | sort -u | tr '\n' ' ')
	_exp=$(printf '%s\n' $SOAK_LISTEN_EXPECT | sort -u | tr '\n' ' ')
	if [ -n "$_got" ] && [ "$_got" = "$_exp" ]; then echo ok; else echo fail; fi
}

# panics_count:start
#   purpose: number of journal lines containing "panicked"
#   input:   SOAK_JOURNAL
#   output:  integer on stdout (0 when unreadable)
#   sideEffects: reads the journal
# panics_count:end
panics_count() {
	$SU grep -c panicked "$SOAK_JOURNAL" 2>/dev/null || true
}

# compute:start
#   purpose: summarise the CSV into shell assignments (pure: no alerts, no state change)
#   input:   CSV, SOAK_MAX_* thresholds, MINRATE
#   output:  sets HOURS RSS_MIB RSS_RATE CPU_RATE TIMEOUTS MAXC LASTC PANICS LISTEN ALIVE
#   sideEffects: none
# compute:end
compute() {
	[ -s "$CSV" ] || { HOURS=0; RSS_MIB=0; RSS_RATE=0; CPU_RATE=0; TIMEOUTS=0; MAXC=0; LASTC=0; PANICS=0; LISTEN=ok; ALIVE=1; return 0; }
	eval "$(awk -F, -v minrate="$MINRATE" '
		NR==1{next}
		{ if(!f){f=$2} l=$2 }
		$3=="probe"{ if($5>mc) mc=$5; lc=$5; to=$6 }
		$3=="sample"{
			if($11==0) dead=1
			if($11==1){
				if(!s){s=$2; r0=$7; c0=$8; p0=$9}
				e=$2; r1=$7; c1=$8; p1=$9
			}
			if($10=="fail") lf=1
		}
		END{
			hrs=(l-f)/3600; el=e-s
			rr=0; cr=0
			if(el>=minrate){ rr=(r1-r0)/1024/(el/3600); cr=(c1-c0)/(el/3600) }
			printf "HOURS=%.3f RSS_MIB=%.1f RSS_RATE=%.2f CPU_RATE=%.2f TIMEOUTS=%d MAXC=%d LASTC=%d PANICS=%d LISTEN=%s ALIVE=%d\n",
				hrs, r1/1024, rr, cr, to, mc, lc, p1-p0, (lf?"fail":"ok"), (dead?0:1)
		}' "$CSV")"
}

# evaluate:start
#   purpose: decide which thresholds are exceeded right now
#   input:   values set by compute, SOAK_MAX_*
#   output:  sets BAD (space separated names: rss cpu consec panic pid listeners)
#   sideEffects: none
# evaluate:end
evaluate() {
	compute
	BAD=""
	_g() { awk -v a="$1" -v b="$2" 'BEGIN{exit !(a>b)}'; }
	_g "$RSS_RATE" "$SOAK_MAX_RSS_MIB_H" && BAD="$BAD rss"
	_g "$CPU_RATE" "$SOAK_MAX_CPU_S_H" && BAD="$BAD cpu"
	[ "$LASTC" -ge "$SOAK_MAX_CONSEC" ] && BAD="$BAD consec"
	[ "$PANICS" -gt 0 ] && BAD="$BAD panic"
	[ "$ALIVE" = 0 ] && BAD="$BAD pid"
	[ "$LISTEN" = fail ] && BAD="$BAD listeners"
	return 0
}

# alert:start
#   purpose: send one message about a threshold, at most once per SOAK_REPEAT_S per threshold
#   input:   $1 threshold name, current compute values
#   output:  none
#   sideEffects: runs the send command; writes a stamp file and the fired list in SOAK_WORK
# alert:end
alert() {
	grep -qx "$1" "$FIRED" 2>/dev/null || echo "$1" >> "$FIRED"
	_stamp="$SOAK_WORK/.alert-$1"; _n=$(now_s)
	if [ -f "$_stamp" ]; then
		_last=$(cat "$_stamp" 2>/dev/null || echo 0)
		[ $((_n - _last)) -ge "$REPEAT" ] || return 0
	fi
	echo "$_n" > "$_stamp"
	_msg="soak alert threshold=$1 hours=$HOURS rss_mib=$RSS_MIB rss_mib_per_h=$RSS_RATE cpu_s_per_h=$CPU_RATE timeouts=$TIMEOUTS consec=$LASTC panics=$PANICS listeners=$LISTEN pid_alive=$ALIVE"
	# shellcheck disable=SC2086
	$SENDCMD "$SOAK_QUEUE" "$_msg" --from "$FROM" >/dev/null 2>&1 || echo "$(date -u +%FT%TZ) send failed for $1" >> "$SOAK_WORK/soak.log"
}

# verdict_line:start
#   purpose: build the summary fields and the verdict from the CSV and the fired list
#   input:   $1 label (verdict or status)
#   output:  one line on stdout; sets VERDICT
#   sideEffects: none
# verdict_line:end
verdict_line() {
	evaluate
	VERDICT=PASS
	[ -n "$BAD" ] && VERDICT=FAIL
	[ -s "$FIRED" ] && VERDICT=FAIL
	if [ "$1" = verdict ]; then
		echo "SOAK verdict=$VERDICT hours=$HOURS rss_mib_per_h=$RSS_RATE cpu_s_per_h=$CPU_RATE timeouts=$TIMEOUTS max_consec=$MAXC panics=$PANICS listeners=$LISTEN"
	else
		echo "SOAK status hours=$HOURS rss_mib=$RSS_MIB rss_mib_per_h=$RSS_RATE timeouts=$TIMEOUTS max_consec=$MAXC panics=$PANICS listeners=$LISTEN pid_alive=$ALIVE verdict_so_far=$VERDICT"
	fi
}

# run_soak:start
#   purpose: main loop: probe every SOAK_PROBE_S, sample every SOAK_SAMPLE_S, alert, then verdict
#   input:   all SOAK_* variables
#   output:  CSV rows, the verdict line; returns the exit code
#   sideEffects: network probes, ps/sockstat/grep, queue messages, files in SOAK_WORK
# run_soak:end
run_soak() {
	mkdir -p "$SOAK_WORK" || die "cannot create SOAK_WORK"
	PID=$($SU cat "$SOAK_PID_FILE" 2>/dev/null | tr -dc '0-9')
	[ -n "$PID" ] || die "no pid in the pid file"
	if [ -n "${SOAK_DURATION_S:-}" ]; then DUR=$SOAK_DURATION_S
	else DUR=$(awk -v h="$SOAK_HOURS" 'BEGIN{printf "%d", h*3600}'); fi
	: > "$FIRED"; rm -f "$SOAK_WORK"/.alert-*
	echo "iso,epoch,kind,http,consec,timeouts,rss_kib,cpu_s,panics,listeners,alive" > "$CSV"
	START=$(now_s); END=$((START + DUR)); NEXT_SAMPLE=$START
	CONSEC=0; TOT=0; BASE_PANICS=""
	while :; do
		T=$(now_s)
		[ "$T" -lt "$END" ] || break
		probe_once
		T=$(now_s)
		if [ "$HTTP" = 200 ]; then CONSEC=0; else CONSEC=$((CONSEC + 1)); TOT=$((TOT + 1)); fi
		echo "$(date -u +%FT%TZ),$T,probe,$HTTP,$CONSEC,$TOT,,,,," >> "$CSV"
		if [ "$T" -ge "$NEXT_SAMPLE" ]; then
			NEXT_SAMPLE=$((T + SAMPLE_S))
			if ps -p "$PID" >/dev/null 2>&1; then
				RSS=$(ps -o rss= -p "$PID" | tr -d ' '); CPU=$(cpu_seconds "$PID"); AL=1
				LS=$(listeners_ok "$PID")
			else RSS=; CPU=; AL=0; LS=-; fi
			PC=$(panics_count)
			echo "$(date -u +%FT%TZ),$T,sample,,,,$RSS,$CPU,$PC,$LS,$AL" >> "$CSV"
		fi
		evaluate
		for _b in $BAD; do alert "$_b"; done
		sleep "$PROBE_S"
	done
	verdict_line verdict
	[ "$VERDICT" = PASS ]
}

if [ "$MODE" = status ]; then
	verdict_line status
	exit 0
fi
if [ "$MODE" = recompute ]; then
	# the latch is not consulted: the verdict comes from the CSV only
	FIRED=/dev/null
	OUT="$SOAK_WORK/recompute-verdict"
	[ ! -e "$OUT" ] || die "$OUT exists already"
	_line=$(verdict_line verdict)
	echo "$_line" > "$OUT"
	echo "$_line"
	case "$_line" in "SOAK verdict=PASS "*) exit 0;; esac
	exit 1
fi
# two_node:start
#   purpose: two-node mode: watch the peer in a background copy of this script, the first process here
#   input:   SOAK_PEER_* and all shared SOAK_* variables
#   output:  verdict lines of both nodes and the combined last line; returns 0 only if both pass
#   sideEffects: starts and waits for one background shell; files under SOAK_WORK/peer
# two_node:end
two_node() {
	[ -n "${SOAK_PEER_URL:-}" ] && [ -n "${SOAK_PEER_LISTEN_EXPECT:-}" ] || die "two-node mode needs SOAK_PEER_URL and SOAK_PEER_LISTEN_EXPECT"
	mkdir -p "$SOAK_WORK/peer" || die "cannot create SOAK_WORK/peer"
	SOAK_PEER_PID_FILE="" SOAK_PID_FILE="$SOAK_PEER_PID_FILE" SOAK_JOURNAL="${SOAK_PEER_JOURNAL:-$SOAK_JOURNAL}" SOAK_URL="$SOAK_PEER_URL" \
	SOAK_LISTEN_EXPECT="$SOAK_PEER_LISTEN_EXPECT" SOAK_WORK="$SOAK_WORK/peer" \
		sh "$0" > "$SOAK_WORK/peer/out.txt" 2>&1 &
	_pp=$!
	run_soak; _r1=$?
	wait "$_pp"; _r2=$?
	echo "SOAK peer $(tail -n 1 "$SOAK_WORK/peer/out.txt" | sed 's/^SOAK //')"
	_a=PASS; [ "$_r1" = 0 ] || _a=FAIL
	_b=PASS; [ "$_r2" = 0 ] || _b=FAIL
	_v=PASS; [ "$_a$_b" = PASSPASS ] || _v=FAIL
	echo "SOAK verdict=$_v nodes=2 a=$_a b=$_b"
	[ "$_v" = PASS ]
}

if [ -n "${SOAK_PEER_PID_FILE:-}" ]; then
	two_node
	exit $?
fi
run_soak
exit $?
