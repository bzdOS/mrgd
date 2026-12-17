#!/bin/sh
# 500 window up on trunk 74cc863: R -> A -> B, readiness per leg.
# 2026-12-07 v6 fresh-align: reproducible clean start.
#   - FRESH_ALIGN=1 (or arg --fresh-align): wipe data dirs (a/b/w) to clean state,
#     start R then A only, register acc2m_a on A, create ONE fresh room with invite
#     to @acc2m_b:mrgd-b, record room_id+hash, THEN start B. Each leg prints
#     "ALIGN leg=... room_hash=... room=..." after room secret exists on disk.
#     Hash mismatch between A and B -> exit "ALIGN HASH MISMATCH" before e2e.
#   - warm restart from aligned data: run again without FRESH_ALIGN (default) uses
#     existing data dirs (same as v5) and prints ALIGN lines for observability.
#   - v5 hardening kept: process group ownership, sweep_old, TTL watchdog, RSS
#     watchdog, memory gate, audit in .win500-kills.log, explicit pid teardown.
#   - v6 observability: ALIGN lines + layout/drop grep hint in e2e helper.
# Guard: loopback window only; never against production hub.
set -u
: "${WIN500_DIR:?WIN500_DIR is required}"
: "${WIN500_HS_BIN:?WIN500_HS_BIN is required}"
cd "$WIN500_DIR" || exit 9
WIN500_DIR=$(pwd)
BIN=./matrix-hs-74cc863
LEG_PIDS=""
UP_OK=0
WD_PID=""
RSW_PID=""
CLEANED=0
FRESH_ALIGN=${FRESH_ALIGN:-0}
for arg in "$@"; do
  case "$arg" in
    --fresh-align|fresh-align) FRESH_ALIGN=1 ;;
  esac
done

# GUARD (data-dir): the window never runs scratch against a data dir outside
# itself (a stand's live data dir lives outside). No host path is named here.
case "${MATRIX_HS_DATA_DIR:-}" in
  ""|"$WIN500_DIR"|"$WIN500_DIR"/*) ;;
  *)
    echo "GUARD REFUSE: ambient MATRIX_HS_DATA_DIR is outside the window dir" >&2; exit 10 ;;
esac

count_ours() { pgrep -f 'matrix-hs-74cc863' 2>/dev/null | wc -l | tr -d ' '; }

is_ours() { # $1 pid -> 0 when pid is this window's test server (by exact binary arg)
  [ -n "${1:-}" ] || return 1
  ps -o args= -p "$1" 2>/dev/null | grep -q 'matrix-hs-74cc863'
}

stop_pid() { # $1 pid $2 label: TERM, ~2 s, KILL; audit trail in .win500-kills.log
  is_ours "$1" || return 0
  ps -o pid,ppid,lstart,rss,args -p "$1" >> .win500-kills.log 2>/dev/null
  kill "$1" 2>/dev/null
  i=0; while is_ours "$1" && [ $i -lt 2 ]; do sleep 1; i=$((i+1)); done
  if is_ours "$1"; then kill -9 "$1" 2>/dev/null; fi
  echo "stopped $2 pid=$1"
}

sweep_old() { # every matrix-hs-74cc863 recorded in this dir's pidfiles is a previous generation
  OLD_KB=0
  for f in *.pid; do
    [ -f "$f" ] || continue
    P=$(cat "$f" 2>/dev/null)
    [ -n "$P" ] || continue
    if is_ours "$P"; then
      R=$(ps -o rss= -p "$P" 2>/dev/null | tr -d ' ')
      OLD_KB=$((OLD_KB + ${R:-0}))
      stop_pid "$P" "old:$f"
    fi
  done
  echo "$((OLD_KB / 1024))" > .win500-rss-last
  [ "$OLD_KB" -gt 0 ] && echo "PREV_WINDOW_RSS_MB=$((OLD_KB / 1024))"
}

free_mb() {
  PAGES=$(sysctl -n vm.stats.vm.v_free_count)
  PSZ=$(sysctl -n hw.pagesize)
  SWAP_MB=$(swapinfo -k | awk '/^Total/ {print int($4/1024)}')
  echo $(( PAGES * PSZ / 1048576 + ${SWAP_MB:-0} ))
}

cleanup() { # abnormal exit path only: UP_OK=1 (success) keeps the window for e2e
  [ "$UP_OK" = "1" ] && return 0
  [ "$CLEANED" = "1" ] && return 0
  CLEANED=1
  # own watchdogs first: they must not reap by stale pidfiles after we are gone
  [ -n "$WD_PID" ] && kill "$WD_PID" 2>/dev/null
  [ -n "$RSW_PID" ] && kill "$RSW_PID" 2>/dev/null
  rm -f .win500-live
  for P in $LEG_PIDS; do
    stop_pid "$P" leg
  done
  # group-scoped net: anything of ours left in THIS run's process group
  PG=$(ps -o pgid= -p $$ 2>/dev/null | tr -d ' ')
  if [ -n "$PG" ]; then
    ps -axo pid=,pgid=,args= 2>/dev/null | awk -v g="$PG" '$2==g && /matrix-hs-74cc863/ {print $1}' | \
    while IFS= read -r P; do stop_pid "$P" group-sweep; done
  fi
  echo "WIN500_AFTER=$(count_ours)"
  [ -n "$LEG_PIDS" ] && echo "HARNESS_CLEANUP own legs killed:$LEG_PIDS"
}
trap 'cleanup' 0
trap 'cleanup; exit 1' 1 2 15

echo "WIN500_BEFORE=$(count_ours)"
sweep_old

# memory gate: previous window's mature footprint +20% vs free ram + swap now
NEED_MB=$(cat .win500-rss-last 2>/dev/null || echo 0)
NEED_MB=$((NEED_MB * 12 / 10))
HAVE_MB=$(free_mb)
if [ "$HAVE_MB" -lt "$NEED_MB" ]; then
  echo "MEMORY_GATE_REFUSE need ~${NEED_MB}MB (prev window +20%), have ${HAVE_MB}MB (free ram + swap); start nothing"
  exit 1
fi
echo "MEMORY_GATE_PASS need ~${NEED_MB}MB, have ${HAVE_MB}MB"

cp -f "$WIN500_HS_BIN" ./matrix-hs-74cc863 || exit 9
chmod +x ./matrix-hs-74cc863

start_leg() { # $1 env $2 log $3 pidfile
  case "$(sed -n 's/^MATRIX_HS_DATA_DIR=//p' "./$1" 2>/dev/null)" in
    ""|"$WIN500_DIR"|"$WIN500_DIR"/*) ;;
    *)
      echo "GUARD REFUSE ($1): leg MATRIX_HS_DATA_DIR is outside the window dir" >&2; exit 10 ;;
  esac
  ( set -a; . "./$1"; set +a; nohup $BIN >> "$2" 2>&1 & echo $! > "$3" )
  LEG_PIDS="$LEG_PIDS $(cat "$3")"
}

align_line() { # $1 leg_name $2 data_dir
  python3 - "$1" "$2" <<'PY2'
import os,sys,urllib.parse,hmac,hashlib
ALPH=b"abcdefghijklmnopqrstuvwxyz234567"
def b32(b):
    out=[]; buf=0; bits=0
    for x in b:
        buf=(buf<<8)|x; bits+=8
        while bits>=5:
            bits-=5; out.append(ALPH[(buf>>bits)&31])
    if bits>0:
        out.append(ALPH[(buf<<(5-bits))&31])
    return bytes(out).decode()
def rh(secret,rid):
    d=hmac.new(secret,rid.encode(),hashlib.sha256).digest()
    return b32(d)[:26]
leg=sys.argv[1]; root=sys.argv[2]
rooms=os.path.join(root,'rooms')
best=None
if os.path.isdir(rooms):
    for fn in sorted(os.listdir(rooms)):
        if not fn.endswith('.secret'): continue
        rid=urllib.parse.unquote(fn[:-7])
        sec=open(os.path.join(rooms,fn),'rb').read()
        h=rh(sec,rid)
        if best is None:
            best=(h,rid,fn)
        elif os.path.exists(os.path.join(root,'.align_room_id')):
            want=open(os.path.join(root,'.align_room_id')).read().strip()
            if rid==want: best=(h,rid,fn)
if best:
    print('ALIGN leg=%s room_hash=%s room=%s' % (leg,best[0],best[1]))
else:
    print('ALIGN leg=%s room_hash=NONE room=NONE' % leg)
PY2
}

urlenc_py() { # $1 raw
  python3 -c "import urllib.parse,sys;print(urllib.parse.quote(sys.argv[1],safe=''))" "$1"
}

wait_http() { # $1 url $2 name
  i=0
  while [ $i -lt 30 ]; do
    curl -s --noproxy '*' -o /dev/null "$1" && return 0
    i=$((i+1)); sleep 1
  done
  echo "${2}_NOT_UP wait=${i}s"
  return 1
}

fresh_align_prepare() {
  echo "FRESH_ALIGN=1: wiping data dirs (clean start)"
  rm -rf ./a ./b ./w
  mkdir -p ./a ./b/data ./w/a2/data ./w/r/data
  rm -f a7.console.log b8.console.log r6.console.log a7-head.pid b8-head.pid r6-head.pid
  rm -f b2.token .a.token .a.test.token .b.test.token room.json reg.json reg2.json reg3.json
}

uia_register() { # $1=base_url $2=user $3=password $4=tag -> token on stdout
  # v7: two-step UIA (register.rs: challenge -> auth dummy+session) with retry:
  # a node joining a peer answers writes with M_LIMIT_EXCEEDED retry_after_ms
  # while its startup grow-set gate is armed (max 30000 ms) — honor the hint,
  # bounded tries (60 x >=1s: gate max 30000 ms ran 22 tries in 751i,
  # 30 was borderline), then the one login fallback for warm runs.
  URL="$1"; RUSER="$2"; RPASS="$3"; TAG="$4"
  TOK=""; TRY=0; REG=""; REG2=""
  while [ "$TRY" -lt 60 ]; do
    TRY=$((TRY+1))
    REG=$(curl -s --noproxy '*' -XPOST -H 'Content-Type: application/json' \
      -d "{\"username\":\"$RUSER\",\"password\":\"$RPASS\",\"device_id\":\"DEVICE1\"}" \
      "$URL/_matrix/client/r0/register")
    { echo "ALIGN_REG_$TAG=$(printf '%s' "$REG" | tr '\n' ' ' | head -c 220)" >&2; }
    TOK=$(printf '%s' "$REG" | python3 -c "import json,sys
try: print(json.load(sys.stdin).get('access_token',''))
except Exception: print('')" 2>/dev/null)
    if [ -z "$TOK" ]; then
      SESS=$(printf '%s' "$REG" | python3 -c "import json,sys
try: print(json.load(sys.stdin).get('session',''))
except Exception: print('')" 2>/dev/null)
      if [ -n "$SESS" ]; then
        REG2=$(curl -s --noproxy '*' -XPOST -H 'Content-Type: application/json' \
          -d "{\"username\":\"$RUSER\",\"password\":\"$RPASS\",\"device_id\":\"DEVICE1\",\"auth\":{\"type\":\"m.login.dummy\",\"session\":\"$SESS\"}}" \
          "$URL/_matrix/client/r0/register")
        { echo "ALIGN_REG2_$TAG=$(printf '%s' "$REG2" | tr '\n' ' ' | head -c 220)" >&2; }
        TOK=$(printf '%s' "$REG2" | python3 -c "import json,sys
try: print(json.load(sys.stdin).get('access_token',''))
except Exception: print('')" 2>/dev/null)
      fi
    fi
    [ -n "$TOK" ] && break
    LAST=$(printf '%s%s' "${REG:-}" "${REG2:-}" | tr '\n' ' ')
    case "$LAST" in
      *M_LIMIT_EXCEEDED*|*"starting up"*|*"catching up"*)
        RA=$(printf '%s' "$LAST" | sed -n 's/.*"retry_after_ms": *\([0-9][0-9]*\).*/\1/p' | head -1)
        S=1
        case "${RA:-}" in ''|*[!0-9]*) ;; *)
          [ "$RA" -ge 1000 ] && S=$((RA / 1000))
          [ "$S" -lt 1 ] && S=1 ;;
        esac
        echo "ALIGN_RETRY_$TAG try=$TRY sleep=${S}s retry_after_ms=${RA:-?} (startup gate/catch-up)" >&2
        sleep "$S"
        REG2=""
        continue ;;
    esac
    LOGIN=$(curl -s --noproxy '*' -XPOST -H 'Content-Type: application/json' \
      -d "{\"type\":\"m.login.password\",\"identifier\":{\"type\":\"m.id.user\",\"user\":\"$RUSER\"},\"password\":\"$RPASS\",\"device_id\":\"DEVICE1\"}" \
      "$URL/_matrix/client/r0/login")
    { echo "ALIGN_LOGIN_$TAG=$(printf '%s' "$LOGIN" | tr '\n' ' ' | head -c 220)" >&2; }
    TOK=$(printf '%s' "$LOGIN" | python3 -c "import json,sys
try: print(json.load(sys.stdin).get('access_token',''))
except Exception: print('')" 2>/dev/null)
    [ -n "$TOK" ] && break
    case "$LOGIN" in
      *M_LIMIT_EXCEEDED*|*"starting up"*|*"catching up"*) sleep 1; REG2=""; continue ;;
      *) break ;;
    esac
  done
  printf '%s' "$TOK"
}

fresh_align_register_a() { # after A is up: register A user only
  AURL=http://127.0.0.1:28558
  ATOK=$(uia_register "$AURL" acc2m_a acc2m_a_pw A)
  [ -n "$ATOK" ] || { echo "ALIGN FAIL:no A token"; return 1; }
  printf '%s' "$ATOK" > .a.token
  return 0
}

fresh_align_create_room() { # after BOTH users registered: room + invite now
  # v8: invite lands on a registered user. Publishing it before B's local
  # user exists gets it dropped receiver-side as non-local and never
  # redelivered (win500-up-751i.log: 4 receipts in first ~30s, all pre-register,
  # then ALIGN_B_SECRETS=0 after 180s), so both accounts come first.
  AURL=http://127.0.0.1:28558
  ATOK=$(cat .a.token)
  CR=$(curl -s --noproxy '*' -XPOST -H "Authorization: Bearer $ATOK" -H 'Content-Type: application/json' \
    "$AURL/_matrix/client/v3/createRoom" \
    -d '{"preset":"trusted_private_chat","name":"acc2m-win500","invite":["@acc2m_b:mrgd-b"],"initial_state":[{"type":"m.room.encryption","content":{"algorithm":"m.megolm.v1.aes-sha2"}}]}')
  echo "ALIGN_CREATE=$(echo "$CR" | tr '\n' ' ' | head -c 260)"
  RID=$(echo "$CR" | sed -n 's/.*"room_id":"\([^"]*\)".*/\1/p')
  [ -n "$RID" ] || { echo "ALIGN FAIL:no room_id"; return 1; }
  printf '{"room_id":"%s"}' "$RID" > room.json
  printf '%s' "$RID" > w/a2/data/.align_room_id
  echo "ALIGN room_id=$RID"
  i=0
  while [ $i -lt 20 ]; do
    FOUND=$(find w/a2/data/rooms -name '*.secret' 2>/dev/null | wc -l | tr -d ' ')
    [ "${FOUND:-0}" -ge 1 ] && break
    i=$((i+1)); sleep 1
  done
  echo "ALIGN_A_SECRETS=$FOUND wait=${i}s"
  [ "${FOUND:-0}" -ge 1 ] || { echo "ALIGN FAIL:A room secret not persisted"; return 1; }
  return 0
}

post_b_register() { # register B so token exists for e2e (two-step UIA)
  BURL=http://127.0.0.1:28459
  BTOK=$(uia_register "$BURL" acc2m_b acc2m_b_pw B)
  [ -n "$BTOK" ] || { echo "ALIGN FAIL:no B token"; return 1; }
  printf '%s' "$BTOK" > b2.token
  return 0
}

# --- main flow ---

if [ "$FRESH_ALIGN" = "1" ]; then
  fresh_align_prepare
fi

start_leg r.env r6.console.log r6-head.pid
i=0; while [ $i -lt 180 ]; do sockstat -4 -l | grep -q 27548 && break; i=$((i+1)); sleep 1; done
echo "R_WAIT_s=$i"
sockstat -4 -l | grep -E '28400|27548' || { echo R_NOT_UP; tail -5 r6.console.log; exit 1; }

# A starts first (must create room before B in fresh-align)
start_leg a.env a7.console.log a7-head.pid
i=0; while [ $i -lt 180 ]; do curl -s --noproxy '*' -o /dev/null http://127.0.0.1:28558/_matrix/client/versions && break; i=$((i+1)); sleep 1; done
echo "A_WAIT_s=$i"
curl -s --noproxy '*' -o /dev/null -w 'A_versions=%{http_code}\n' http://127.0.0.1:28558/_matrix/client/versions
tail -3 a7.console.log

if [ "$FRESH_ALIGN" = "1" ]; then
  fresh_align_register_a || { tail -20 a7.console.log; exit 1; }
fi

# print A ALIGN from existing data (warm; fresh: no room yet)
align_line A w/a2/data

# B starts after A is up; in fresh-align the room is created after B registers
start_leg b2.env b8.console.log b8-head.pid
i=0; while [ $i -lt 180 ]; do curl -s --noproxy '*' -o /dev/null http://127.0.0.1:28459/_matrix/client/versions && break; i=$((i+1)); sleep 1; done
echo "B_WAIT_s=$i"
curl -s --noproxy '*' -o /dev/null -w 'B_versions=%{http_code}\n' http://127.0.0.1:28459/_matrix/client/versions

if [ "$FRESH_ALIGN" = "1" ]; then
  post_b_register || { tail -20 b8.console.log; exit 1; }
  fresh_align_create_room || { tail -20 a7.console.log; exit 1; }
  # invite received live by B (user local now): secret persisted via note-invite
  i=0
  while [ $i -lt 180 ]; do
    FOUND=$(find b/data/rooms -name '*.secret' 2>/dev/null | wc -l | tr -d ' ')
    [ "${FOUND:-0}" -ge 1 ] && break
    i=$((i+1)); sleep 1
  done
  echo "ALIGN_B_SECRETS=$FOUND wait=${i}s"
fi

A_HASH=$(align_line A w/a2/data | sed -n 's/.*room_hash=\([^ ]*\).*/\1/p')

align_line B b/data
B_HASH=$(align_line B b/data | sed -n 's/.*room_hash=\([^ ]*\).*/\1/p')

# hash comparison gate (only meaningful when both have a room secret)
if [ -n "${A_HASH:-}" ] && [ -n "${B_HASH:-}" ] && [ "$A_HASH" != "NONE" ] && [ "$B_HASH" != "NONE" ]; then
  if [ "$A_HASH" = "$B_HASH" ]; then
    echo "ALIGN HASH OK hash=$A_HASH"
  else
    echo "ALIGN HASH MISMATCH a=$A_HASH b=$B_HASH"
    echo "--- A rooms ---"; ls -1 w/a2/data/rooms 2>/dev/null || true
    echo "--- B rooms ---"; ls -1 b/data/rooms 2>/dev/null || true
    tail -10 a7.console.log
    tail -10 b8.console.log
    exit 1
  fi
else
  echo "ALIGN HASH SKIP a=${A_HASH:-NONE} b=${B_HASH:-NONE}"
fi

sleep 4
UP_OK=1
# 2026-12-07 v3: TTL backstop. A window left without an e2e must not live
# forever: a detached watchdog reaps the legs (KILL - TERM is survived) if
# .win500-live goes stale past WINDOW_TTL_S (default 1800). e2e refreshes the
# marker at start and removes it in its exit trap, which also stops this
# watchdog. On FreeBSD, no disown: plain nohup background sh. v4: the wrapper
# tracks the watchdog pid and stops it on any abnormal exit.
touch .win500-live
WD="$(cd "$(dirname "$0")" && pwd)/win500-ttl-watch.sh"
WINDOW_TTL_S=${WINDOW_TTL_S:-1800} nohup sh "$WD" >/dev/null 2>&1 &
WD_PID=$!
echo "TTL_WATCHDOG pid=$WD_PID ttl=${WINDOW_TTL_S:-1800}s"
# 2026-12-07 v5: RSS ceiling per leg. A growing leg must fail the test, not the
# node: detached watchdog polls leg RSS by pidfile every 5 s; a leg over
# WINDOW_RSS_CAP_MB (default 2000) -> KILL -9 it and tear the whole window down
# (marker removed, all legs reaped, MEM_CEILING into .win500-kills.log).
RSSW="$(cd "$(dirname "$0")" && pwd)/win500-rss-watch.sh"
WINDOW_RSS_CAP_MB=${WINDOW_RSS_CAP_MB:-2000} nohup sh "$RSSW" >> .win500-kills.log 2>&1 &
RSW_PID=$!
echo "RSS_WATCHDOG pid=$RSW_PID cap=${WINDOW_RSS_CAP_MB:-2000}MB"
echo '--- B LOG TAIL ---'; tail -15 b8.console.log
echo '--- A LOG TAIL ---'; tail -5 a7.console.log
echo '--- PIDS ---'
cat r6-head.pid a7-head.pid b8-head.pid
echo "WIN500_READY fresh_align=$FRESH_ALIGN"
