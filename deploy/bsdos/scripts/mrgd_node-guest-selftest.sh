#!/bin/sh
# START_AI_HEADER
# MODULE: deploy/bsdos/scripts/mrgd_node-guest-selftest.sh
# VERSION: 1
# PURPOSE: Rootless selftest of rc.d/mrgd_node_guest-a and _guest-b: a second
#          start keeps exactly one supervisor, stop clears every supervisor.
# INTENT: Reproduce the double-start defect (six supervisors on one node, OOM)
#         without installing or starting the real service: the start/stop
#         functions are cut out of the rc script with the settings overridden.
#
# START_INVARIANTS
# - only tmp dirs are touched; /etc, /usr/local/etc and the service are never used
# - the child is a copy of sleep named matrix-hs; pid files and log live in tmp
# - exit 0 only when every case gave the expected result; the last line is
#   "OK: all guest rc cases as expected"
# END_INVARIANTS
#
# START_DEPENDENCIES
# - deploy/bsdos/rc.d/mrgd_node_guest-a, deploy/bsdos/rc.d/mrgd_node_guest-b
# - mktemp, awk, grep, ps, daemon(8)
# END_DEPENDENCIES
#
# START_PUBLIC_API
# - sh mrgd_node-guest-selftest.sh [path-to-rc-script]
#     -> rc 0 ok / 1 fail / 2 setup error; every case line is printed
# END_PUBLIC_API
# END_AI_HEADER
set -eu
HERE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
RC=${1:-$HERE/../rc.d/mrgd_node_guest-a}
[ -r "$RC" ] || { echo "selftest: no rc script at $RC" >&2; exit 2; }

T=$(mktemp -d "${TMPDIR:-/tmp}/mrgd-node-guest.XXXXXX")
_cleanup() {
	# daemon(8) rewrites its title: a supervisor is the parent of a child that
	# carries the binary path (kill both, the parent first leaves the child)
	for _p in $(ps -ww -axo pid= -o ppid= -o command= | BIN="${mrgd_node_bin-}" awk '!index($0, "daemon: ") && index(" "$0" ", " " ENVIRON["BIN"]) {print $2, $1}'); do
		kill -9 "$_p" 2>/dev/null || true
	done
	for _f in "$T/sup.pid" "$T/node.pid"; do
		[ -f "$_f" ] && kill -9 "$(cat "$_f")" 2>/dev/null || true
	done
	rm -rf "$T"
}
trap _cleanup EXIT INT TERM

awk '/^mrgd_node_start\(\)/{p=1} /^# mrgd_node_start:end/{p=0} p' "$RC" > "$T/funcs.sh"
awk '/^mrgd_node_stop\(\)/{p=1} /^# mrgd_node_stop:end/{p=0} p' "$RC" >> "$T/funcs.sh"
grep -q mrgd_node_start "$T/funcs.sh" && grep -q mrgd_node_stop "$T/funcs.sh" \
	|| { echo "selftest: start/stop not found in $RC" >&2; exit 2; }

name=mrgd_node
sup_pidfile="$T/sup.pid"
pidfile="$T/node.pid"
mrgd_node_user=$(id -un)
mrgd_node_bin="$T/matrix-hs"
mrgd_node_config="$T/mhs.env"
mrgd_node_log="$T/mhs.log"
# keep the shell in the child's command line (sh execs a last command):
# a supervisor is then the parent of a process that names this binary
printf '%s\n' '#!/bin/sh' 'sleep 300 &' 'wait' > "$mrgd_node_bin"
chmod +x "$mrgd_node_bin"
printf '%s\n' 'MATRIX_HS_LISTEN=127.0.0.1:8123' > "$mrgd_node_config"

# shellcheck disable=SC1090
. "$T/funcs.sh"

fail=0
sups() { # number of daemon supervisors: distinct parents of our children
	ps -ww -axo pid= -o ppid= -o command= | BIN="${mrgd_node_bin}" awk '!index($0, "daemon: ") && index(" "$0" ", " " ENVIRON["BIN"]) {print $2}' | sort -u | wc -l | tr -d ' '
}

# first start raises one supervisor; output goes to a file because the
# daemon(8) supervisor inherits stdout and a pipe would never see EOF
mrgd_node_start > "$T/out1" 2>&1
sleep 1
_out=$(cat "$T/out1")
S1=$(cat "$sup_pidfile" 2>/dev/null || true); C1=$(cat "$pidfile" 2>/dev/null || true)
N1=$(sups)
echo "(start 1) out=[$_out] sup=$S1 child=$C1 supervisors=$N1"
[ -n "$S1" ] && [ -n "$C1" ] && [ "$N1" -eq 1 ] || { echo "  FAIL: first start did not raise one pair" >&2; fail=1; }

# second start: already running, no new supervisor, pid files untouched
mrgd_node_start > "$T/out2" 2>&1
sleep 1
_out=$(cat "$T/out2")
S2=$(cat "$sup_pidfile" 2>/dev/null || true); C2=$(cat "$pidfile" 2>/dev/null || true)
N2=$(sups)
echo "(start 2) out=[$_out] sup=$S2 child=$C2 supervisors=$N2"
[ "$S1" = "$S2" ] && [ "$C1" = "$C2" ] || { echo "  FAIL: second start overwrote the pid files" >&2; fail=1; }
[ "$N2" -eq 1 ] || { echo "  FAIL: second start left $N2 supervisors, want 1" >&2; fail=1; }
case "$_out" in *"already running"*) ;; *) echo "  FAIL: second start did not say already running" >&2; fail=1 ;; esac

# an orphan supervisor of the old code: the pid files are gone (stale start),
# a second daemon writes its own pair over them, the first one is unreferenced
rm -f "$sup_pidfile" "$pidfile"
/usr/sbin/daemon -r -R 5 -P "$sup_pidfile" -p "$pidfile" -o "$mrgd_node_log" "$mrgd_node_bin" >/dev/null 2>&1 </dev/null
sleep 1
N3=$(sups)
echo "(orphan) supervisors=$N3"
[ "$N3" -eq 2 ] || { echo "  FAIL: orphan pair not raised ($N3 supervisors)" >&2; fail=1; }

# stop clears every supervisor, not only the pid file's
mrgd_node_stop > "$T/out3" 2>&1
sleep 1
_out=$(cat "$T/out3")
N4=$(sups)
echo "(stop) supervisors=$N4"
[ "$N4" -eq 0 ] || { echo "  FAIL: stop left $N4 supervisors" >&2; fail=1; }
{ [ ! -e "$sup_pidfile" ] && [ ! -e "$pidfile" ]; } || { echo "  FAIL: stop left a pid file" >&2; fail=1; }

[ "$fail" -eq 0 ] || { echo "FAIL: guest rc cases failed" >&2; exit 1; }
echo "OK: all guest rc cases as expected"
