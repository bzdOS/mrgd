#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/stand-checks-selftest.sh
# PURPOSE: Self-test of stand-probe.sh and stand-checks.sh against a tiny local stub homeserver
#          (python3 http.server on a free loopback port, one 429 before registration). No real stand,
#          no sudo: the sockstat command is replaced by a stand-in. Checks the OK paths and the
#          probe failure path (closed port, exit 3), plus --help.
# DEPENDENCIES: sh, python3, curl, mktemp, grep, sibling stand-probe.sh and stand-checks.sh
# PUBLIC_API: script, no arguments; one line "SELFTEST stand-checks result=ok|fail", rc 0|1
# END_AI_HEADER

set -u
HERE=$(cd "$(dirname "$0")" && pwd)
W=$(mktemp -d) || exit 1
trap 'kill $SRV 2>/dev/null; rm -rf "$W"' EXIT
cat > "$W/stub.py" <<'EOP'
import http.server, json, sys
class H(http.server.BaseHTTPRequestHandler):
    n429 = [0]
    def log_message(self, *a): pass
    def send(self, code, obj):
        b = json.dumps(obj, separators=(",", ":")).encode()
        self.send_response(code); self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)
    def body(self):
        l = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(l) or b"{}")
    def do_GET(self):
        p = self.path
        if p.endswith("/versions"): return self.send(200, {"versions": ["v1.1"]})
        if p.endswith("/joined_rooms"): return self.send(200, {"joined_rooms": ["!r:stub"]})
        if "/messages" in p: return self.send(200, {"chunk": [{"type": "m.room.message"}]})
        self.send(404, {})
    def do_POST(self):
        b = self.body()
        if self.path.endswith("/login"):
            ok = b.get("password") == "pw"
            return self.send(200 if ok else 403, {"access_token": "tok"} if ok else {})
        if self.path.endswith("/register"):
            if H.n429[0] == 0:
                H.n429[0] = 1; return self.send(429, {"retry_after_ms": 1000})
            if "auth" not in b: return self.send(401, {"session": "s1"})
            return self.send(200, {"access_token": "utok"})
        if self.path.endswith("/deactivate"): return self.send(200, {})
        self.send(404, {})
s = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
print(s.server_address[1], flush=True)
s.serve_forever()
EOP
python3 "$W/stub.py" > "$W/port" &
SRV=$!
i=0; while [ ! -s "$W/port" ] && [ $i -lt 50 ]; do sleep 0.1; i=$((i+1)); done
PORT=$(cat "$W/port")
echo "$SRV" > "$W/pid"; echo "thread ok" > "$W/svc.log"
# stand-in for sockstat: the "process" listens on the expected pair
printf '#!/bin/sh\necho "u cmd %s tcp4 *:1 127.0.0.1:7447 x"\necho "u cmd %s tcp4 *:1 127.0.0.1:8448 x"\n' "$SRV" "$SRV" > "$W/ss.sh"; chmod +x "$W/ss.sh"
export STAND_WORK="$W/work" MRGD_REG_TOKEN_FILE="$W/reg.token"
OK=1
STAND_URL="http://127.0.0.1:$PORT" STAND_SUDO= STAND_PID_FILE="$W/pid" STAND_LOG_FILE="$W/svc.log" STAND_SOCKSTAT="sh $W/ss.sh" \
	sh "$HERE/stand-checks.sh" > "$W/chk.txt" 2>&1; RC=$?
[ "$RC" = 0 ] || OK=0
grep -q '^CHECKS login=ok history=ok reg=ok reg_wait_s=[0-9]* user=chk_[0-9]* deact=200 pid=[0-9]* listen=\[127.0.0.1:7447 127.0.0.1:8448 \] ok panics=0$' "$W/chk.txt" || OK=0
# wrong listener set and wrong password must be reported
STAND_URL="http://127.0.0.1:$PORT" STAND_SUDO= STAND_PID_FILE="$W/pid" STAND_LOG_FILE="$W/svc.log" STAND_SOCKSTAT="sh $W/ss.sh" \
	STAND_LISTEN_EXPECT="127.0.0.1:1" STAND_LOGIN_PASSWORD=bad sh "$HERE/stand-checks.sh" 2>&1 | grep -q 'login=fail:403 .* fail panics=0$' || OK=0
STAND_URL="http://127.0.0.1:$PORT" STAND_PROBE_S=1 sh "$HERE/stand-probe.sh" 3 > "$W/p1.txt" 2>&1; R1=$?
[ "$R1" = 0 ] && grep -q '^PROBE PASS probes=[0-9]* bad=0$' "$W/p1.txt" || OK=0
kill $SRV; wait $SRV 2>/dev/null
STAND_URL="http://127.0.0.1:$PORT" STAND_PROBE_S=1 sh "$HERE/stand-probe.sh" 30 > "$W/p2.txt" 2>&1; R2=$?
[ "$R2" = 3 ] && grep -q '^PROBE FAIL 3-in-a-row' "$W/p2.txt" || OK=0
sh "$HERE/stand-probe.sh" --help | grep -q '^Usage:' || OK=0
sh "$HERE/stand-checks.sh" --help | grep -q '^Usage:' || OK=0
if [ "$OK" = 1 ]; then echo "SELFTEST stand-checks result=ok"; exit 0; fi
echo "SELFTEST stand-checks result=fail chk_rc=$RC probe_rc=$R1/$R2" >&2; cat "$W/chk.txt" "$W/p1.txt" "$W/p2.txt" >&2
exit 1
