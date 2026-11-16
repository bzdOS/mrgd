#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/stand-probe.sh
# PURPOSE: Availability probe of an HTTP endpoint: GET <base>/_matrix/client/versions every few
#          seconds for a given number of seconds; one log line per probe, one summary line at the end.
#          Exit 3 on 3 consecutive failed probes (timeout, refused or non-200), else 0.
# DEPENDENCIES: sh, curl, date, sleep, tee
# PUBLIC_API: script [--help] [seconds] (env: STAND_URL, STAND_WORK, STAND_PROBE_LOG, STAND_PROBE_S)
#             last line  PROBE PASS|FAIL probes=n bad=m
# END_AI_HEADER

# stand-probe.sh — see usage() below. No built-in host, address or path: all from the environment.
usage() {
	cat <<'USG'
Usage: stand-probe.sh [--help] [SECONDS]
  SECONDS            probe duration in seconds (default 600)
Environment:
  STAND_URL          base URL of the endpoint (default http://127.0.0.1:8448)
  STAND_WORK         work directory (default ${TMPDIR:-/tmp}/stand-work)
  STAND_PROBE_LOG    log file (default $STAND_WORK/probe.log; truncated at start)
  STAND_PROBE_S      pause between probes, seconds (default 5)
Output: one "HH:MM:SS <http_code> <seconds>" line per probe in the log, last line
  PROBE PASS|FAIL probes=n bad=m. Exit 3 on 3 consecutive failed probes.
USG
}
case "${1:-}" in -h|--help) usage; exit 0;; esac
EP=${STAND_URL:-http://127.0.0.1:8448}; D=${1:-600}
W=${STAND_WORK:-${TMPDIR:-/tmp}/stand-work}; mkdir -p "$W"
LOG=${STAND_PROBE_LOG:-$W/probe.log}; PS=${STAND_PROBE_S:-5}; : > "$LOG"
n=0; bad=0; run=0; end=$(( $(date +%s) + D ))
while [ $(date +%s) -lt $end ]; do
  c=$(curl --noproxy "*" -s -o /dev/null -m 5 -w "%{http_code} %{time_total}" $EP/_matrix/client/versions || true)
  n=$((n+1)); echo "$(date -u +%T) $c" >> "$LOG"
  case "$c" in "200 "*) run=0;; *) bad=$((bad+1)); run=$((run+1));; esac
  [ $run -ge 3 ] && { echo "PROBE FAIL 3-in-a-row probes=$n bad=$bad" | tee -a "$LOG"; exit 3; }
  sleep $PS
done
echo "PROBE PASS probes=$n bad=$bad" | tee -a "$LOG"
