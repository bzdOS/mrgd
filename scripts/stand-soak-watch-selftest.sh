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
if [ "$OK" = 1 ]; then echo "SELFTEST stand-soak-watch result=ok"; exit 0; fi
echo "SELFTEST stand-soak-watch result=fail rc=$RC"; tail -3 "$W/out.txt" >&2; cat "$W/sent.txt" >&2 2>/dev/null
exit 1
