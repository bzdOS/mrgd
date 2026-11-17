#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/stand-soak-watch-selftest.sh
# PURPOSE: Short self-test of stand-soak-watch.sh: a stand-in sleep process, no HTTP server (closed
#          loopback port), short thresholds, a stand-in send command. Checks that every threshold fires
#          exactly once (rate limit), that the message is formed, and that the verdict is FAIL with rc 1.
# DEPENDENCIES: sh, sleep, mktemp, grep, wc, sibling stand-soak-watch.sh
# PUBLIC_API: script, no arguments; one line "SELFTEST stand-soak-watch result=ok|fail", rc 0|1
# END_AI_HEADER

set -u
HERE=$(cd "$(dirname "$0")" && pwd)
W=$(mktemp -d) || exit 1
trap 'kill $FAKE 2>/dev/null; rm -rf "$W"' EXIT

# the stand-in send command records its arguments instead of sending
cat > "$W/send.sh" <<'EOS'
#!/bin/sh
printf '%s\n' "$*" >> "$(dirname "$0")/sent.txt"
EOS
chmod +x "$W/send.sh"

sleep 300 &
FAKE=$!
echo "$FAKE" > "$W/pid"
: > "$W/journal"
( sleep 4; echo "thread panicked at x" >> "$W/journal" ) &
( sleep 7; kill "$FAKE" ) &

SOAK_PID_FILE="$W/pid" SOAK_URL="http://127.0.0.1:1" SOAK_JOURNAL="$W/journal" SOAK_WORK="$W/work" \
SOAK_DURATION_S=12 SOAK_PROBE_S=1 SOAK_SAMPLE_S=2 SOAK_TIMEOUT_S=1 SOAK_MIN_RATE_S=100000 \
SOAK_LISTEN_EXPECT="127.0.0.1:9" SOAK_MAX_RSS_MIB_H=100000 SOAK_MAX_CPU_S_H=100000 SOAK_MAX_CONSEC=3 \
SOAK_QUEUE=testq SOAK_FROM=selftest SOAK_SEND_CMD="$W/send.sh" SOAK_REPEAT_S=3600 \
	sh "$HERE/stand-soak-watch.sh" > "$W/out.txt" 2>&1
RC=$?
OK=1
[ "$RC" = 1 ] || OK=0
grep -q '^SOAK verdict=FAIL ' "$W/out.txt" || OK=0
for t in consec panic pid listeners; do
	[ "$(grep -c "threshold=$t " "$W/sent.txt" 2>/dev/null)" = 1 ] || OK=0
done
grep -q '^testq soak alert .* --from selftest$' "$W/sent.txt" || OK=0
# --status works on the same CSV
SOAK_WORK="$W/work" SOAK_MAX_RSS_MIB_H=1 SOAK_MAX_CPU_S_H=1 SOAK_MAX_CONSEC=3 sh "$HERE/stand-soak-watch.sh" --status | grep -q 'verdict_so_far=FAIL' || OK=0
# rate window: synthetic CSVs, default minimum window (30 min); growth is 60 MiB/h in both
# mk_csv:start
#   purpose: write a synthetic soak.csv with one sample per minute and linear RSS growth
#   input:   $1 dir, $2 minutes, $3 rss growth in KiB per minute
#   output:  none
#   sideEffects: writes $1/soak.csv
# mk_csv:end
mk_csv() {
	mkdir -p "$1"
	echo "iso,epoch,kind,http,consec,timeouts,rss_kib,cpu_s,panics,listeners,alive" > "$1/soak.csv"
	awk -v n="$2" -v g="$3" 'BEGIN{for(i=0;i<=n;i++) printf "x,%d,sample,,,,%d,1.00,0,ok,1\n", 1000000+i*60, 128000+i*g}' >> "$1/soak.csv"
}
RT="SOAK_MAX_RSS_MIB_H=20 SOAK_MAX_CPU_S_H=600 SOAK_MAX_CONSEC=3"
mk_csv "$W/short" 11 1024
mk_csv "$W/long" 40 1024
env $RT SOAK_WORK="$W/short" sh "$HERE/stand-soak-watch.sh" --status | grep -q 'verdict_so_far=PASS' || OK=0
env $RT SOAK_WORK="$W/long" sh "$HERE/stand-soak-watch.sh" --status | grep -q 'verdict_so_far=FAIL' || OK=0
# --recompute: ignores a latch, writes a new file, refuses to overwrite it
echo rss > "$W/short/fired"
env $RT sh "$HERE/stand-soak-watch.sh" --recompute "$W/short" | grep -q '^SOAK verdict=PASS ' || OK=0
[ "$(cat "$W/short/fired")" = rss ] && [ -s "$W/short/recompute-verdict" ] || OK=0
env $RT sh "$HERE/stand-soak-watch.sh" --recompute "$W/short" >/dev/null 2>&1 && OK=0
env $RT sh "$HERE/stand-soak-watch.sh" --recompute "$W/long" | grep -q '^SOAK verdict=FAIL ' || OK=0
# two-node mode: the peer is watched on its own; killing only the peer shows up in its own csv
sleep 300 &
FAKE2=$!
echo "$FAKE2" > "$W/pid2"
( sleep 4; kill "$FAKE2" ) &
sleep 300 &
FAKE=$!
echo "$FAKE" > "$W/pid"
SOAK_PID_FILE="$W/pid" SOAK_URL="http://127.0.0.1:1" SOAK_JOURNAL="$W/journal" SOAK_WORK="$W/work2" \
SOAK_PEER_PID_FILE="$W/pid2" SOAK_PEER_URL="http://127.0.0.1:2" SOAK_PEER_LISTEN_EXPECT="127.0.0.1:9" \
SOAK_DURATION_S=9 SOAK_PROBE_S=1 SOAK_SAMPLE_S=2 SOAK_TIMEOUT_S=1 SOAK_MIN_RATE_S=100000 \
SOAK_LISTEN_EXPECT="127.0.0.1:9" SOAK_MAX_RSS_MIB_H=100000 SOAK_MAX_CPU_S_H=100000 SOAK_MAX_CONSEC=3 \
SOAK_QUEUE=testq SOAK_FROM=selftest SOAK_SEND_CMD="$W/send.sh" SOAK_REPEAT_S=3600 \
	sh "$HERE/stand-soak-watch.sh" > "$W/out2.txt" 2>&1
RC2=$?
[ "$RC2" = 1 ] || OK=0
tail -n 1 "$W/out2.txt" | grep -q '^SOAK verdict=FAIL nodes=2 a=FAIL b=FAIL$' || OK=0
grep -q '^SOAK peer verdict=FAIL ' "$W/out2.txt" || OK=0
grep -q ',sample,.*,0$' "$W/work2/peer/soak.csv" || OK=0
grep -q ',sample,.*,1$' "$W/work2/soak.csv" || OK=0
kill "$FAKE" 2>/dev/null
SOAK_PEER_PID_FILE="$W/pid2" SOAK_PID_FILE="$W/pid" SOAK_URL="http://127.0.0.1:1" SOAK_JOURNAL="$W/journal" SOAK_WORK="$W/work3" \
SOAK_DURATION_S=1 SOAK_MAX_RSS_MIB_H=1 SOAK_MAX_CPU_S_H=1 SOAK_MAX_CONSEC=3 SOAK_QUEUE=q SOAK_LISTEN_EXPECT=x \
	sh "$HERE/stand-soak-watch.sh" >/dev/null 2>&1 && OK=0
if [ "$OK" = 1 ]; then echo "SELFTEST stand-soak-watch result=ok"; exit 0; fi
echo "SELFTEST stand-soak-watch result=fail rc=$RC"; tail -3 "$W/out.txt" >&2; cat "$W/sent.txt" >&2 2>/dev/null
exit 1
