#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/e2e-obfs-close.sh
# PURPOSE: E0-loopback obfs/zenoh session-close logging (mesh-up.sh, MESH_N=3):
#          bring up 3 loopback nodes, forcibly break node b's link (SIGUSR1 asks
#          that node to close its zenoh session = initiator), and verify the
#          initiator logs one CLOSE-REASON initiator line while non-initiator
#          nodes (a, c) log CLOSE-REASON replica lines. Prints one verdict line.
# DEPENDENCIES: sh, curl, jq, sockstat, stat, nice, nohup, od, base64, sha256sum, awk,
#               git, mkdir, cat, kill, grep; sibling scripts mesh-up.sh, mesh-down.sh
# PUBLIC_API: script (env: MESH_BIN, MESH_N (default 3), MESH_TARGET_DIR, MESH_ROOT,
#             MESH_WAIT_S, MESH_STEP_S, MESH_MAX_LOG_MB);
#             acceptance: MESH_N=3 sh scripts/e2e-obfs-close.sh 2>&1 | tee outbox/e0-obfs-close.log
#             && grep -q '^CLOSE-REASON initiator' outbox/e0-obfs-close.log
#             && grep -q '^CLOSE-REASON replica' outbox/e0-obfs-close.log
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
N=${MESH_N:-3}
log() { echo "e2e-obfs-close: $*" >&2; }
cleanup() {
    if [ -n "${ROOT:-}" ] && [ -d "$ROOT" ]; then
        MESH_ROOT=$ROOT sh "$HERE/mesh-down.sh" >/dev/null 2>&1
        ROOT=""
    fi
}
trap 'cleanup' EXIT
verdict() {
    echo "E2E $1 $2"
    [ "$1" = PASS ] && exit 0
    exit 1
}
for _t in curl kill sockstat stat grep; do
    command -v "$_t" >/dev/null 2>&1 || verdict FAIL "missing-tool-$_t"
done
# Scenario binary is built by mesh-up into MESH_TARGET_DIR (a separate CARGO_TARGET_DIR,
# never the shared test target). Default it when the caller did not provide one.
if [ -z "${MESH_TARGET_DIR:-}" ]; then
    MESH_TARGET_DIR="${TMPDIR:-/tmp}/mrgd-e2e-obfs-close/mesh"
fi
export MESH_TARGET_DIR
# Close-reason lines are opt-in: MRGD_OBSERV gates the line, MRGD_CLOSE_DIAG arms
# the SIGUSR1 initiator-close handler. mesh-up.sh propagates both into node.env.
export MRGD_OBSERV=1
export MRGD_CLOSE_DIAG=1
UP_ERR=$(mktemp "${TMPDIR:-/tmp}/e2eobfs-close.err.XXXXXX")
UP_OUT=$(MESH_N=$N sh "$HERE/mesh-up.sh" 2>"$UP_ERR"); UP_RC=$?
ROOT=$(sed -n 's/.*mesh-root=//p' "$UP_ERR" | tail -1); rm -f "$UP_ERR"
[ "$UP_RC" = 0 ] || verdict FAIL "mesh-up-did-not-pass"
case $UP_OUT in
    *"MESH PASS"*) ;;
    *) verdict FAIL "mesh-up-verdict-unreadable" ;;
esac
[ -n "$ROOT" ] && [ -d "$ROOT" ] || verdict FAIL "mesh-root-unknown"
port_of() { sed -n "s/.*MATRIX_HS_LISTEN='127\.0.0\.1:\([0-9]*\)'.*/\1/p" "$ROOT/$1/node.env" | head -1; }
H_A=$(port_of a); H_B=$(port_of b); H_C=$(port_of c)
[ -n "$H_A" ] && [ -n "$H_B" ] && [ -n "$H_C" ] || verdict FAIL "node-ports-unknown"
PID_A=$(cat "$ROOT/a/pid"); [ -n "$PID_A" ] || verdict FAIL "node-a-pid-unknown"
PID_B=$(cat "$ROOT/b/pid"); [ -n "$PID_B" ] || verdict FAIL "node-b-pid-unknown"
# Let every node's peer watcher take its baseline (it sleeps 5 s after startup
# before the first snapshot): a node broken before its peers' baseline never
# appears in their known set, so no loss is ever observed.
sleep 8
# Forcibly break node b's link: SIGUSR1 asks node b to close its zenoh session (initiator).
kill -USR1 "$PID_B" 2>/dev/null || verdict FAIL "node-b-sigusr1-failed"
# Listener-side case: same SIGUSR1 close path on node a, the mesh listener.
kill -USR1 "$PID_A" 2>/dev/null || verdict FAIL "node-a-sigusr1-failed"
# Wait for a non-initiator node (a or c) to observe the peer loss and log it,
# up to ~25 s.
_i=0
while [ "$_i" -lt 25 ]; do
    if grep -q '^CLOSE-REASON replica' "$ROOT/a/log" "$ROOT/c/log" 2>/dev/null; then
        break
    fi
    sleep 1
    _i=$((_i + 1))
done
# Print every CLOSE-REASON line from all node logs (these become the tee'd acceptance log).
# No brace expansion: the script runs under /bin/sh, which does not expand {a,b,c}.
cat "$ROOT/a/log" "$ROOT/b/log" "$ROOT/c/log" 2>/dev/null | grep '^CLOSE-REASON' || true
# grep -c prints "0" AND exits 1 when nothing matched; `|| echo 0` then appends a
# second "0" and N_CR becomes "0\n0", which every integer test reads as a bad number.
# Count inside awk (always exits 0) instead, so an empty log yields exactly "0".
# The initiator's own log is excluded from the replica count: after its own close
# it sees former peers vanish, which is not a replica observation.
count_cr() { cat "$ROOT/a/log" "$ROOT/b/log" "$ROOT/c/log" 2>/dev/null | awk '/^CLOSE-REASON/{n++} END{print n+0}'; }
count_all() { cat "$ROOT/a/log" "$ROOT/b/log" "$ROOT/c/log" 2>/dev/null | awk -v s="^CLOSE-REASON $1" '$0 ~ s{n++} END{print n+0}'; }
count_noninit() { cat "$ROOT/a/log" "$ROOT/c/log" 2>/dev/null | awk -v s="^CLOSE-REASON $1" '$0 ~ s{n++} END{print n+0}'; }
N_CR=$(count_cr)
N_INITIATOR=$(count_all initiator)
N_REPLICA=$(count_noninit replica)
[ "$N_REPLICA" -ge 1 ] || verdict FAIL "no-replica-line initiator=$N_INITIATOR replica_noninit=$N_REPLICA total=$N_CR"
[ "$N_INITIATOR" -ge 1 ] || verdict FAIL "no-initiator-line initiator=$N_INITIATOR replica_noninit=$N_REPLICA total=$N_CR"
grep -q 'CloseInner shutdown -> FIN' "$ROOT/a/log" 2>/dev/null || verdict FAIL "no-close-inner-line-in-a"
verdict PASS "nodes=$N total=$N_CR initiator=$N_INITIATOR replica_noninit=$N_REPLICA"
