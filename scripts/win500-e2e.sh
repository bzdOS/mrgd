#!/bin/sh
# ACC2M slice on trunk 74cc863: B joins room_0 on A, sends m.room.encrypted, A raw /messages check.
set -u
: "${WIN500_DIR:?WIN500_DIR is required}"
: "${WIN500_OUT:?WIN500_OUT is required}"
cd "$WIN500_DIR" || exit 9
[ -d "$WIN500_OUT" ] || { echo "WIN500_OUT is not a directory: $WIN500_OUT" >&2; exit 9; }
RID_DEFAULT='%21room_0_7246fa48_mrgd-a%3Amrgd-a'
RID_ENV=""
if [ -f room.json ]; then
  RID_ENV=$(python3 -c "import json;print(json.load(open('room.json'))['room_id'])" 2>/dev/null || true)
fi
RID=$(python3 -c "import urllib.parse,sys;print(urllib.parse.quote(sys.argv[1],safe=''))" "${RID_ENV:-$RID_DEFAULT}")
BTOK=$(python3 -c "print(open('b2.token').read().strip())")
ATOK=$(python3 -c "print(open('.a.token').read().strip())")
B=http://127.0.0.1:28459
A=http://127.0.0.1:28558
echo "# room_id=${RID_ENV:-$RID_DEFAULT} ridq=$RID" 

# 2026-12-07 v3: teardown at ANY exit (fleet rule: the harness removes its own
# cluster on every exit). KILL directly - the test servers survive TERM. This
# also stops the up.sh TTL watchdog (it exits when .win500-live disappears).
teardown() {
  for f in r6-head.pid a7-head.pid b8-head.pid; do
    [ -f "$f" ] || continue
    P=$(cat "$f" 2>/dev/null)
    [ -n "$P" ] || continue
    ps -o args= -p "$P" 2>/dev/null | grep -q 'matrix-hs-74cc863' || continue
    ps -o pid,ppid,lstart,rss,args -p "$P" >> .win500-kills.log 2>/dev/null
    kill -9 "$P" 2>/dev/null
    echo "E2E_TEARDOWN killed $f pid=$P"
  done
  rm -f r6-head.pid a7-head.pid b8-head.pid .win500-live
}
trap teardown 0

touch .win500-live

echo "# acc2m slice on 74cc863 $(date -u +%Y-%m-%dT%H:%M:%SZ)"

echo '--- 1. JOIN via B ---'
JOIN=$(curl -s --noproxy '*' -w '\nHTTPCODE %{http_code}' -XPOST -H "Authorization: Bearer $BTOK" "$B/_matrix/client/v3/rooms/$RID/join")
echo "$JOIN"

echo '--- 2. membership on A (poll 20s) ---'
i=0
while [ $i -lt 10 ]; do
  M=$(curl -s --noproxy '*' -H "Authorization: Bearer $ATOK" "$A/_matrix/client/v3/rooms/$RID/state/m.room.member/%40acc2m_b%3Amrgd-b")
  echo "t=${i}s $M" | head -c 200; echo
  echo "$M" | grep -q '"membership":"join"' && break
  i=$((i+2)); sleep 2
done

echo '--- 3. PUT m.room.encrypted via B ---'
MARKER="acc2m-w74c-$(openssl rand -hex 3)"
CIPHER=$(python3 -c "import base64;print(base64.b64encode('$MARKER'.encode()).decode())")
TXID="w74c-t3"
T0=$(python3 -c "import time;print(int(time.time()*1000))")
PUT=$(curl -s --noproxy '*' -w '\nHTTPCODE %{http_code}' -XPUT -H "Authorization: Bearer $BTOK" "$B/_matrix/client/v3/rooms/$RID/send/m.room.encrypted/$TXID" -d "{\"alg\":\"m.megolm.v1.aes-sha2\",\"ciphertext\":\"$CIPHER\",\"session_id\":\"w74c-sess\"}")
echo "$PUT"
echo "marker: $MARKER"
echo "ciphertext: $CIPHER"
echo "t0_ms: $T0"
EID=$(echo "$PUT" | sed -n 's/.*"event_id":"\([^"]*\)".*/\1/p')
[ -n "$EID" ] || { echo NO_EVENT_ID; exit 1; }
echo "event_id: $EID"

echo '--- 4. delivery: poll A /messages (dir=b) ---'
EIDQ=$(python3 -c "import urllib.parse;print(urllib.parse.quote('$EID',safe=''))")
i=0; FOUND=0
while [ $i -lt 20 ]; do
  MSGS=$(curl -s --noproxy '*' -H "Authorization: Bearer $ATOK" "$A/_matrix/client/v3/rooms/$RID/messages?dir=b&limit=10")
  echo "$MSGS" | grep -qF "$EID" && FOUND=1 && break
  i=$((i+1)); sleep 1
done
T1=$(python3 -c "import time;print(int(time.time()*1000))")
echo "delivered: $FOUND"
echo "polls: $i"
echo "delivery_ms_le: $((T1-T0))"
if [ "$FOUND" = 1 ]; then
  curl -s --noproxy '*' -H "Authorization: Bearer $ATOK" "$A/_matrix/client/v3/rooms/$RID/messages?dir=b&limit=5" > "$WIN500_OUT/win500-messages.json"
  echo '--- raw chunk types on A ---'
  python3 -c "
import json
d=json.load(open('$WIN500_OUT/win500-messages.json'))
for e in d.get('chunk',[]):
    c=e.get('content') or {}
    print(e.get('type'), e.get('sender'), (e.get('origin_server_ts')), str(c)[:120])
"
fi
echo "marker: $MARKER" > "$WIN500_OUT/win500-marker.txt"
echo '--- 5. content greps (bounded, timeout 30; content is m.room.encrypted, so the marker is stored as base64 CIPHER) ---'
for root in ./a ./b ./w; do
  N=$(timeout 30 grep -rlF "$CIPHER" "$root" 2>/dev/null | wc -l | tr -d ' ')
  echo "grep cipher($MARKER) in $root: $N files"
done
N=$(timeout 30 grep -lF "$CIPHER" ./*.console.log 2>/dev/null | wc -l | tr -d ' ')
echo "grep cipher($MARKER) in *.console.log: $N files"
echo '--- 6. layout/drop observability (bounded) ---'
for f in a7.console.log b8.console.log r6.console.log; do
  [ -f "$f" ] || continue
  echo "== $f layout =="
  grep -n "selective migration\|room_hash\|layout" "$f" | tail -n 5
  echo "== $f drops =="
  grep -n "selective .*drop" "$f" | tail -n 10 || echo "(no selective drop lines)"
done
echo E2E_DONE
