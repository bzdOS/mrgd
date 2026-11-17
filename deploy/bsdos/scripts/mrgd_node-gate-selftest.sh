#!/bin/sh
# START_AI_HEADER
# MODULE: deploy/bsdos/scripts/mrgd_node-gate-selftest.sh
# VERSION: 1
# PURPOSE: Rootless selftest of the gates in rc.d/mrgd_node (hubd bridge, Zenoh
#          allow-list, MATRIX_HS_LISTEN, rotation wiring).
# INTENT: Prove every refusal and every allowed case without installing or starting
#         anything: the gate functions are cut out of the rc script and sourced here.
#
# START_INVARIANTS
# - only tmp dirs are touched; /etc, /usr/local/etc and services are never used
# - exit 0 only when every case gave the expected rc; the last line is
#   "OK: all gate cases as expected"
# - the cut range is mrgd_node_envval up to (not including) mrgd_node_precheck in the rc script
# END_INVARIANTS
#
# START_DEPENDENCIES
# - deploy/bsdos/rc.d/mrgd_node, deploy/bsdos/newsyslog.d/mrgd_node.conf
# - mktemp, awk, grep, sed
# END_DEPENDENCIES
#
# START_PUBLIC_API
# - sh mrgd_node-gate-selftest.sh [path-to-rc-script]  -> rc 0 ok / 1 fail / 2 setup error
# END_PUBLIC_API
# END_AI_HEADER
# Selftest of the hubd-bridge gate in rc.d/mrgd_node (mrgd_node_hubd_gate and its
# helpers), run without root and without starting anything: the functions are cut
# out of the rc script and sourced here; `warn` is stubbed. Only tmp dirs are used.
#
#   sh deploy/bsdos/scripts/mrgd_node-gate-selftest.sh
#
# Cases (live = a tmp dir listed as the live hub, copy = another tmp dir):
#   live + READONLY=1            -> allowed
#   live, no flag / 0 / true     -> refused (only exactly "1" is the flag)
#   copy, no flag                -> allowed
#   copy + READONLY=1            -> allowed
#   READONLY=1, cursor dir inside the hub or its parent, or missing -> refused
#   empty live list: refused without the flag (fail-safe), allowed with it
#   the flag is parsed from the env file as data (comment, quotes, last wins)
#   Zenoh allow-list (LISTEN and CONNECT, per comma element): obfs/ tls/ quic/
#     with a named host ok; tcp/ ok only on loopback; udp/ ws/ unixsock-stream/
#     serial/ vsock/ unknown, empty element, wildcard in LISTEN -> refused
#   MATRIX_HS_LISTEN: 0.0.0.0 [::] * :: 0 *:p [::]:p empty, and the hosts of
#     mrgd_node_forbidden_listen_hosts (space or ':' list) -> refused
#   rotation wiring: daemon -H, newsyslog line signals the supervisor pid file
set -eu
HERE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
RC=${1:-$HERE/../rc.d/mrgd_node}
[ -r "$RC" ] || { echo "selftest: no rc script at $RC" >&2; exit 2; }

T=$(mktemp -d "${TMPDIR:-/tmp}/mrgd-node-gate.XXXXXX")
trap 'rm -rf "$T"' EXIT INT TERM

# warn:start
#   purpose: Stub of the rc.subr warn(), so the sourced gate functions can report.
#   input:
#     $*: message text
#   output: none
#   sideEffects: writes "warn: <message>" to stderr
# START_WARN_BODY
warn() { echo "warn: $*" >&2; }
# END_WARN_BODY
# warn:end
awk '/^mrgd_node_envval\(\)/{p=1} /^mrgd_node_precheck\(\)/{p=0} p' "$RC" > "$T/funcs.sh"
grep -q mrgd_node_hubd_gate "$T/funcs.sh" || { echo "selftest: gate functions not found in $RC" >&2; exit 2; }
# shellcheck disable=SC1090
. "$T/funcs.sh"

LIVE="$T/live/hub"; COPY="$T/copy/hub"; DATA="$T/data"
mkdir -p "$LIVE/queues" "$LIVE/state" "$COPY/queues" "$DATA"
fail=0
# check:start
#   purpose: Run mrgd_node_hubd_gate on one case and compare its rc with the expected one.
#   input:
#     $1: case name
#     $2: expected rc
#     $3: live hub paths (mrgd_node_live_hub_paths)
#     $4: READONLY flag
#     $5: cursor dir
#     $6: hub dir
#     $7: queues dir
#   output: stdout case line "(name) rc=N <last warning>"; sets fail=1 on mismatch
#   sideEffects: sets mrgd_node_live_hub_paths; writes $T/err; prints FAIL to stderr
check() {
	mrgd_node_live_hub_paths=$3
	set +e
	mrgd_node_hubd_gate "$7" "$6" "$4" "$5" 2> "$T/err"
	_rc=$?
	set -e
	echo "($1) rc=$_rc $(tail -n 1 "$T/err")"
	[ "$_rc" -eq "$2" ] || { echo "  FAIL: expected rc=$2" >&2; fail=1; }
}
# check:end

# START_HUBD_CASES
check live-ro        0 "$LIVE" 1     "$DATA" "$LIVE" "$LIVE/queues"
check live-noflag    1 "$LIVE" ""    "$DATA" "$LIVE" "$LIVE/queues"
check live-flag0     1 "$LIVE" 0     "$DATA" "$LIVE" "$LIVE/queues"
check live-flagtrue  1 "$LIVE" true  "$DATA" "$LIVE" "$LIVE/queues"
check copy-noflag    0 "$LIVE" ""    "$DATA" "$COPY" "$COPY/queues"
check copy-ro        0 "$LIVE" 1     "$DATA" "$COPY" "$COPY/queues"
check ro-cursor-in-hub    1 "$LIVE" 1 "$LIVE/state" "$LIVE" "$LIVE/queues"
check ro-cursor-in-parent 1 "$LIVE" 1 "$T/live"     "$LIVE" "$LIVE/queues"
check ro-no-cursor-dir    1 "$LIVE" 1 ""            "$LIVE" "$LIVE/queues"
check ro-cursor-missing   1 "$LIVE" 1 "$T/nope"     "$LIVE" "$LIVE/queues"
check empty-live-noflag   1 ""    ""  "$DATA" "$COPY" "$COPY/queues"
check empty-live-ro       0 ""    1   "$DATA" "$LIVE" "$LIVE/queues"
check ro-queues-outside   1 "$LIVE" 1 "$DATA" "$COPY" "$T/data"

# END_HUBD_CASES

# START_ENVVAL_CASES
# the flag as precheck reads it: parsed data, last assignment wins
mrgd_node_config="$T/env"
printf 'MATRIX_HS_HUBD_READONLY=0\nexport MATRIX_HS_HUBD_READONLY="1"  # note\n' > "$mrgd_node_config"
[ "$(mrgd_node_envval MATRIX_HS_HUBD_READONLY)" = 1 ] || { echo "  FAIL: envval did not yield 1" >&2; fail=1; }
printf 'MATRIX_HS_HUBD_READONLY=1\nMATRIX_HS_HUBD_READONLY=yes\n' > "$mrgd_node_config"
[ "$(mrgd_node_envval MATRIX_HS_HUBD_READONLY)" = yes ] || { echo "  FAIL: envval last-wins" >&2; fail=1; }

# END_ENVVAL_CASES

# zcheck:start
#   purpose: Run mrgd_node_zenoh_gate on one case, compare rc and (optionally) a warning substring.
#   input:
#     $1: case name
#     $2: expected rc (0 ok / 1 refused)
#     $3: kind (listen|connect)
#     $4: endpoint list value
#     $5: expected warn substring (optional)
#   output: stdout case line; sets fail=1 on mismatch
#   sideEffects: writes $T/err; prints FAIL to stderr
zcheck() {
	set +e
	mrgd_node_zenoh_gate "ZV" "$3" "$4" 2> "$T/err"
	_rc=$?
	set -e
	echo "(zenoh $1 $3) rc=$_rc $(tail -n 1 "$T/err")"
	[ "$_rc" -eq "$2" ] || { echo "  FAIL: expected rc=$2" >&2; fail=1; }
	if [ -n "${5:-}" ]; then
		grep -qF -- "$5" "$T/err" || { echo "  FAIL: no '$5' in warning" >&2; fail=1; }
	fi
}
# zcheck:end

# START_ZENOH_CASES
for k in listen connect; do
	zcheck udp           1 $k 'udp/203.0.113.1:7447'              "'udp/203.0.113.1:7447'"
	zcheck ws            1 $k 'ws/203.0.113.1:7447'               "'ws/203.0.113.1:7447'"
	zcheck unixsock      1 $k 'unixsock-stream//tmp/z.sock'    "'unixsock-stream//tmp/z.sock'"
	zcheck serial        1 $k 'serial//dev/ttyS0#baudrate=9600' "'serial//dev/ttyS0#baudrate=9600'"
	zcheck vsock         1 $k 'vsock/2:7447'                   "'vsock/2:7447'"
	zcheck unknown       1 $k 'carrier-pigeon/203.0.113.1:1'      "'carrier-pigeon/203.0.113.1:1'"
	zcheck noscheme      1 $k '203.0.113.1:7447'                  "'203.0.113.1:7447'"
	zcheck empty-mid     1 $k 'obfs/203.0.113.1:7447,,tls/h.example:7447' "empty endpoint element"
	zcheck empty-trail   1 $k 'obfs/203.0.113.1:7447,'            "empty endpoint element"
	zcheck empty-lead    1 $k ',obfs/203.0.113.1:7447'            "empty endpoint element"
	zcheck bad-in-list   1 $k 'obfs/203.0.113.1:7447,udp/203.0.113.4:1' "'udp/203.0.113.4:1'"
	zcheck tcp-public    1 $k 'tcp/203.0.113.1:7447'              "'tcp/203.0.113.1:7447'"
	zcheck tcp-wild      1 $k 'tcp/0.0.0.0:7447'               "plaintext tcp/"
	zcheck tcp-prefix    1 $k 'tcp/127.0.0.1.evil.example:7447' "plaintext tcp/"
	zcheck tcp-noport    1 $k 'tcp/127.0.0.1'                  "plaintext tcp/"
	zcheck tcp-lo4       0 $k 'tcp/127.0.0.1:7447'
	zcheck tcp-lo6       0 $k 'tcp/[::1]:7447'
	zcheck tcp-localhost 0 $k 'tcp/localhost:7447'
	zcheck tls-ok        0 $k 'tls/host.example:7447#root_ca_certificate=/x.pem'
	zcheck quic-ok       0 $k 'quic/203.0.113.3:7447'
	zcheck obfs-ok       0 $k 'obfs/203.0.113.3:7447#obfs_psk_base64=AAECAw=='
	zcheck obfs-v6-ok    0 $k 'obfs/[fd00::5]:7447'
	zcheck mixed-ok      0 $k 'tcp/127.0.0.1:7447, obfs/203.0.113.3:7448,tls/h.example:1'
	zcheck obfs-noport   1 $k 'obfs/203.0.113.3'                  "<host>:<port>"
	zcheck obfs-nohost   1 $k 'obfs/:7447'
done
zcheck obfs-wild     1 listen  'obfs/0.0.0.0:7447'            "listens on all interfaces"
zcheck tls-wild6     1 listen  'tls/[::]:7447'                "listens on all interfaces"
zcheck quic-star     1 listen  'quic/*:7447'                  "listens on all interfaces"
zcheck obfs-wild-c   0 connect 'obfs/0.0.0.0:7447'
# END_ZENOH_CASES

# lcheck:start
#   purpose: Run mrgd_node_listen_gate on one MATRIX_HS_LISTEN value and compare its rc.
#   input:
#     $1: case name
#     $2: expected rc
#     $3: MATRIX_HS_LISTEN value
#     $4: forbidden hosts list (mrgd_node_forbidden_listen_hosts)
#   output: stdout case line; sets fail=1 on mismatch
#   sideEffects: sets mrgd_node_forbidden_listen_hosts; writes $T/err; prints FAIL to stderr
lcheck() {
	mrgd_node_forbidden_listen_hosts=$4
	set +e
	mrgd_node_listen_gate "$3" 2> "$T/err"
	_rc=$?
	set -e
	echo "(listen $1) rc=$_rc $(tail -n 1 "$T/err")"
	[ "$_rc" -eq "$2" ] || { echo "  FAIL: expected rc=$2" >&2; fail=1; }
}
# lcheck:end

# START_LISTEN_CASES
lcheck l-0000     1 '0.0.0.0:8008' ''
lcheck l-v6       1 '[::]:8008' ''
lcheck l-v6-bare  1 '[::]' ''
lcheck l-star     1 '*' ''
lcheck l-star-p   1 '*:8008' ''
lcheck l-dcolon   1 '::' ''
lcheck l-dcolon-p 1 ':::8008' ''
lcheck l-zero     1 '0' ''
lcheck l-zero-p   1 '0:8008' ''
lcheck l-empty    1 '' ''
lcheck l-noport-h 1 ':8008' ''
lcheck l-lo       0 '127.0.0.1:8008' ''
lcheck l-lo6      0 '[::1]:8008' ''
lcheck l-priv     0 '203.0.113.7:8008' ''
lcheck l-forb     1 '203.0.113.7:8008' '203.0.113.7'
lcheck l-forb-sp  1 '203.0.113.7:8008' '192.0.2.1 203.0.113.7'
lcheck l-forb-col 1 '203.0.113.7:8008' '192.0.2.1:203.0.113.7'
lcheck l-forb-v6  1 '[fd00::7]:8008' 'x.example [fd00::7]'
lcheck l-forb-glob 0 '203.0.113.7:8008' '*'
lcheck l-forb-oth 0 '203.0.113.7:8008' '192.0.2.1:198.51.100.2'

# END_LISTEN_CASES

# START_ROTATION_WIRING
# rotation wiring (static): daemon -H, newsyslog signals the supervisor pid file
grep -Eq 'daemon -r -R 5' "$RC" && awk '/\/usr\/sbin\/daemon/{p=1} p&&/-H /{f=1} /mrgd_node "\$\{mrgd_node_config\}"/{p=0} END{exit !f}' "$RC" \
	|| { echo "  FAIL: daemon is not started with -H" >&2; fail=1; }
NSL=$HERE/../newsyslog.d/mrgd_node.conf
SUP=$(sed -n 's/^sup_pidfile="\(.*\)"/\1/p' "$RC")
_line=$(grep -v '^[[:space:]]*#' "$NSL" | grep -v '^[[:space:]]*$')
echo "(newsyslog) $_line"
set -f; set -- $_line; set +f
{ [ "$#" -eq 9 ] && [ "$2" = root:mrgd ] && [ "$3" = 640 ] && [ "$8" = "$SUP" ] && [ "$9" = SIGHUP ]; } \
	|| { echo "  FAIL: newsyslog line is not '<log> root:mrgd 640 .. flags $SUP SIGHUP'" >&2; fail=1; }
case "$7" in *N*) echo "  FAIL: N flag still set" >&2; fail=1 ;; esac
# END_ROTATION_WIRING

# START_PF_FILLER_ROTATION
# pf-filler newsyslog fragment: static fields, then newsyslog -n on a copy aimed at a scratch log
PFN=$HERE/../newsyslog.d/pf-filler.conf
_pl=$(grep -v "^[[:space:]]*#" "$PFN" | grep -v "^[[:space:]]*$")
echo "(newsyslog pf-filler) $_pl"
set -f; set -- $_pl; set +f
{ [ "$#" -eq 7 ] && [ "$3" = 664 ] && [ "$4" = 2 ] && [ "$5" = 4096 ] && [ "$7" = J ]; } \
	|| { echo "  FAIL: pf-filler line is not 7 fields with mode 664, count 2, size 4096, flag J" >&2; fail=1; }
_nsb="/var/tmp/mrgd-""dev"
PFD="$_nsb/nslog-selftest-$$"
mkdir -p "$PFD" && {
	: >"$PFD/scratch.log"
	grep -v "^[[:space:]]*#" "$PFN" | sed "s#^[^ ]*#$PFD/scratch.log#" >"$PFD/pf.conf"
	if newsyslog -n -f "$PFD/pf.conf" >"$PFD/out" 2>&1; then echo "(newsyslog -n) rc=0: $(tr "\n" " " <"$PFD/out")"
	else echo "  FAIL: newsyslog -n rejected the pf-filler fragment: $(cat "$PFD/out")" >&2; fail=1; fi
	rm -rf "$PFD"
}
# END_PF_FILLER_ROTATION

# START_VERDICT
if [ "$fail" -eq 0 ]; then echo "OK: all gate cases as expected"; else echo "FAIL" >&2; fi
exit "$fail"
# END_VERDICT
