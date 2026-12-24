#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/localpair-rehearse-selftest.sh
# PURPOSE: Self-test of the local pair rehearsal driver and of the local pair mode of pair-up/pair-down:
#          the driver runs against a stand-in HTTP server (two loopback ports) and stand-in step commands;
#          one case where both nodes share events (all stages PASS) and one where they do not (SERVERNAME
#          FAIL, final FAIL, pair still stopped). The pair-up/pair-down local layout is checked with a
#          stand-in daemon process and a stand-in original, nothing real is started or copied.
# DEPENDENCIES: sh, python3, curl, jq, mktemp, sibling localpair-rehearse.sh, pair-down.sh
# PUBLIC_API: script, no arguments; one line "SELFTEST localpair-rehearse result=ok|fail", rc 0|1
# END_AI_HEADER

set -u
HERE=$(cd "$(dirname "$0")" && pwd)
W=$(mktemp -d) || exit 1
SRV=""
trap 'kill $SRV 2>/dev/null; rm -rf "$W"' EXIT
OK=1

cat > "$W/fake.py" <<'EOS'
import json, sys, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
shared = sys.argv[1] == "shared"
stores = [[], [] if not shared else None]
stores[1] = stores[0] if shared else stores[1]
class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _send(self, code, obj):
        b = json.dumps(obj).encode()
        self.send_response(code); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)
    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n) or b"{}")
    def do_POST(self):
        d = self._body()
        if self.path.endswith("/register"):
            import re
            if not re.fullmatch(r"[a-z0-9_]+", d.get("username", "")): return self._send(400, {"errcode": "M_INVALID_USERNAME"})
            if "auth" not in d: return self._send(401, {"session": "s1"})
            return self._send(200, {"access_token": "tok"})
        if self.path.endswith("/createRoom"): return self._send(200, {"room_id": "!room1:node-a.test"})
        return self._send(200, {})
    def do_PUT(self):
        d = self._body(); self.server.store.append(d.get("body")); self._send(200, {"event_id": "$e"})
    def do_GET(self):
        self._send(200, {"chunk": [{"content": {"body": b}} for b in self.server.store]})
srvs = []
for i in range(2):
    s = ThreadingHTTPServer(("127.0.0.1", 0), H); s.store = stores[i]; srvs.append(s)
    threading.Thread(target=s.serve_forever, daemon=True).start()
open(sys.argv[2], "w").write("%d %d\n" % (srvs[0].server_address[1], srvs[1].server_address[1]))
threading.Event().wait()
EOS

# stand-in step commands
cat > "$W/up.sh" <<EOS
#!/bin/sh
echo "LOCALPAIR a_http=\$(cut -d' ' -f1 $W/ports) a_zenoh=1 b_http=\$(cut -d' ' -f2 $W/ports) b_zenoh=2"
EOS
cat > "$W/down.sh" <<EOS
#!/bin/sh
echo "\$PAIR_PURGE" > $W/down.marker
EOS
printf '#!/bin/sh\ncase "$*" in *"--duration 0") exec sleep 300 ;; esac\nexec sleep 1\n' > "$W/gen.sh"
printf '#!/bin/sh\necho "CONVERGE PASS files=3"\n' > "$W/conv.sh"
cat > "$W/watch.sh" <<EOS
#!/bin/sh
[ -n "\$SOAK_PEER_PID_FILE" ] && [ -n "\$SOAK_PEER_URL" ] && echo "SOAK verdict=PASS nodes=2 a=PASS b=PASS" || echo "SOAK verdict=FAIL nodes=1"
EOS

# run_case:start
#   purpose: run the driver once against the fake server in the given mode
#   input:   $1 shared|split
#   output:  $W/out.txt, $W/rc
#   sideEffects: starts and stops the fake server
# run_case:end
run_case() {
	rm -f "$W/ports" "$W/down.marker"
	python3 "$W/fake.py" "$1" "$W/ports" &
	SRV=$!
	_i=0; while [ ! -s "$W/ports" ] && [ $_i -lt 50 ]; do sleep 0.2; _i=$((_i + 1)); done
	# the stubbed pair has no other user: its token files are ours
	mkdir -p "$W/pair/a" "$W/pair/b"
	MRGD_REG_AS= PAIR_DIR="$W/pair" PAIR_STAND_PID=1 PAIR_STAND_SHA_PREFIX=x PAIR_USER=x PAIR_STAND_ZENOH_PORT=1 \
	REH_WORK="$W/run" REH_LOAD_S=1 REH_QUIET_S=0 REH_CONV_WAIT_S=1 REH_SOAK_S=1 REH_SEE_S=3 REH_JOIN_S=5 \
	REH_UP_CMD="sh $W/up.sh" REH_DOWN_CMD="sh $W/down.sh" REH_GEN_CMD="sh $W/gen.sh" \
	REH_CONVERGE_CMD="sh $W/conv.sh" REH_WATCH_CMD="sh $W/watch.sh" \
		sh "$HERE/localpair-rehearse.sh" > "$W/out.txt" 2>&1
	echo $? > "$W/rc"
	kill "$SRV" 2>/dev/null; wait "$SRV" 2>/dev/null; SRV=""
}

run_case shared
[ "$(cat "$W/rc")" = 0 ] || OK=0
grep -q '^SERVERNAME PASS ' "$W/out.txt" || OK=0
grep -q '^CONVERGE PASS' "$W/out.txt" || OK=0
grep -q '^SOAK PASS ' "$W/out.txt" || OK=0
tail -n 1 "$W/out.txt" | grep -q '^LOCALPAIR-REHEARSAL PASS ' || OK=0
[ "$(cat "$W/down.marker" 2>/dev/null)" = 1 ] || OK=0

run_case split
[ "$(cat "$W/rc")" = 1 ] || OK=0
grep -q '^SERVERNAME FAIL ' "$W/out.txt" || OK=0
tail -n 1 "$W/out.txt" | grep -q '^LOCALPAIR-REHEARSAL FAIL .*servername=FAIL' || OK=0
[ "$(cat "$W/down.marker" 2>/dev/null)" = 1 ] || OK=0

# pair-down, local layout: stops b then a from their own pidfiles only, purges on request,
# leaves an unrelated process alone
sleep 300 & PA=$!
sleep 300 & PB=$!
sleep 300 & PX=$!
mkdir -p "$W/lp/a/data" "$W/lp/b/data"
echo "$PA" > "$W/lp/a/pid"; echo "$PB" > "$W/lp/b/pid"; echo k > "$W/lp/test.psk"
PATH="$W/bin:$PATH"
mkdir -p "$W/bin"
printf '#!/bin/sh\nif [ "$1" = "-u" ]; then shift 2; fi\nexec "$@"\n' > "$W/bin/sudo"; chmod +x "$W/bin/sudo"
PAIR_LOCAL=1 PAIR_PURGE=1 PAIR_DIR="$W/lp" sh "$HERE/pair-down.sh" > "$W/down.txt" 2>&1 || OK=0
ps -p "$PA" >/dev/null 2>&1 && OK=0
ps -p "$PB" >/dev/null 2>&1 && OK=0
ps -p "$PX" >/dev/null 2>&1 || OK=0
[ ! -e "$W/lp/a/data" ] && [ ! -e "$W/lp/b/data" ] && [ ! -e "$W/lp/test.psk" ] && [ ! -e "$W/lp/a/pid" ] || OK=0
kill "$PX" 2>/dev/null

if [ "$OK" = 1 ]; then echo "SELFTEST localpair-rehearse result=ok"; exit 0; fi
echo "SELFTEST localpair-rehearse result=fail"; cat "$W/out.txt" >&2; cat "$W/down.txt" >&2
exit 1
