#!/bin/sh
# START_AI_HEADER
# MODULE: deploy/bsdos/scripts/mrgd_node-gate-selftest.sh
# VERSION: 3
# PURPOSE: Rootless selftest of the gates in rc.d/mrgd_node (hubd bridge, Zenoh
#          allow-list, MATRIX_HS_LISTEN, rotation wiring).
# INTENT: Prove every refusal and every allowed case without installing or starting
#         anything: the gate functions are cut out of the rc script and sourced here.
#
# START_INVARIANTS
# - only tmp dirs are touched; /etc, /usr/local/etc and services are never used
# - exit 0 only when every case gave the expected rc; the last line is
#   "OK: all gate cases as expected"
# - the cut range is mrgd_node_envval up to (not including) mrgd_node_precheck in the rc script;
#   mrgd_node_precheck itself is cut and sourced separately for the live-state cases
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
#   Zenoh LISTEN endpoint on a host of that list (any scheme, any element,
#     case-insensitive) -> refused; CONNECT and other hosts pass
#   rotation wiring: daemon -H, newsyslog line signals the supervisor pid file
#   PSK gate: cluster (endpoint, client mode, scouting) without PSK, empty/0644/symlink/
#     foreign-owner file refused; inline vs file order; single node passes
#   rc.conf mrgd_node_psk_file: ok; missing/0644/foreign-owner/empty/symlink refused;
#     env inline key and env PSK_FILE take priority; no variable and no key -> refused
#   (check_psk cases that mention the variable set mrgd_node_psk_file; it is empty by default)
#   named instance (MRGD_NODE_INSTANCE + MRGD_NODE_INSTANCE_CONF): refused with one line: a pid file,
#     supervisor pid file or log equal to the unnamed service's (default or configured), a data dir that
#     equals or nests with the unnamed service's home (sysrc is a stub), no conf, an empty or malformed
#     name, a conf without a name or a name without a conf, no user; at start a listener host:port that
#     sockstat (a stub) shows taken, a wildcard listener on the same port, sockstat failing; an obfs key
#     file that is missing, a symlink, not 0600, foreign-owned or empty (no knob passes); accepted: name
#     + conf -> its own derived or configured paths; the enable switch keeps the rc.conf-style value
#     already in the shell (what load_rc_config leaves) and only falls back to the conf; neither
#     variable -> the historical paths,
#     unchanged; the env file of the unnamed service is never read; stop of an instance ends only its
#     own pair and removes only its own pid files
#   boot of one enabled instance with neither env variable set (the rc(8) boot
#     call): exactly one mrgd_node_inst_<name>_enable=YES in rc.conf enters that
#     instance via its mrgd_node_inst_<name>_conf; none enabled stays the unnamed
#     service; several enabled refuse with one line; the unnamed service enabled wins
#   precheck live-state resolution (the daemon(8) wedge): the start wrapper counts
#     as our child; sup + child binary is already running (exit 0, daemon not
#     reached); sup + empty or still-wrapper child is unwedged (only the pids from
#     our pid files, both files removed, start proceeds, one recovery warn line);
#     a foreign pid stays refused; a dead sup pid file with a live child is already
#     running with a warning
#   user gate (top of precheck): root or an empty account refused with one warning;
#     an unprivileged account passes without a warning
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

# START_PSK_CASES
# PSK gate: cluster mode (endpoint, client mode, scouting) needs an inline key or a 0600
# regular file of the service user. Keys are random test values made here; never printed.
# check_psk:start
#   purpose: Write an env file, run mrgd_node_psk_gate and compare rc and (optionally) a warning substring.
#   input:
#     $1: case name
#     $2: expected rc
#     $3: env file body (printf format, no key values leak: only names are printed)
#     $4: expected warn substring (optional)
#   output: stdout case line; sets fail=1 on mismatch
#   sideEffects: writes $T/penv and $T/err; sets mrgd_node_config; prints FAIL to stderr
check_psk() {
	mrgd_node_config="$T/penv"
	printf '%s\n' "$3" > "$mrgd_node_config"
	set +e
	mrgd_node_psk_gate 2> "$T/err"
	_rc=$?
	set -e
	echo "(psk $1) rc=$_rc $(tail -n 1 "$T/err")"
	[ "$_rc" -eq "$2" ] || { echo "  FAIL: expected rc=$2" >&2; fail=1; }
	if [ -n "${4:-}" ]; then
		grep -qF -- "$4" "$T/err" || { echo "  FAIL: no '$4' in warning" >&2; fail=1; }
	fi
	if grep -qF -- "$PSKV" "$T/err" 2>/dev/null; then
		echo "  FAIL: key value leaked into output" >&2; fail=1
	fi
}
# check_psk:end
PSKV=$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
PSKF=$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
PD="$T/psk"; mkdir -p "$PD"
mrgd_node_user=$(id -un)
mrgd_node_psk_file=""
if [ "$mrgd_node_user" = root ]; then _other=nobody; else _other=root; fi
printf '%s\n' "$PSKF" > "$PD/good";   chmod 0600 "$PD/good"
: > "$PD/empty";                      chmod 0600 "$PD/empty"
printf ' \n\n' > "$PD/blank";         chmod 0600 "$PD/blank"
printf '%s\n' "$PSKF" > "$PD/loose";  chmod 0644 "$PD/loose"
ln -s "$PD/good" "$PD/link"
CL='MATRIX_HS_ZENOH_LISTEN=obfs/203.0.113.7:7447'
check_psk single-nopsk      0 'MATRIX_HS_LISTEN=127.0.0.1:8008'
check_psk empty-listen-nopsk 1 'MATRIX_HS_ZENOH_LISTEN=' MATRIX_HS_KEYS_PSK
check_psk empty-connect-nopsk 1 'export MATRIX_HS_ZENOH_CONNECT=""' MATRIX_HS_KEYS_PSK
check_psk commented-ep-single 0 '# MATRIX_HS_ZENOH_LISTEN=x'
check_psk cluster-nopsk     1 "$CL" MATRIX_HS_KEYS_PSK
check_psk connect-nopsk     1 'MATRIX_HS_ZENOH_CONNECT=obfs/203.0.113.7:7447' MATRIX_HS_KEYS_PSK
check_psk client-nopsk      1 'MATRIX_HS_ZENOH_MODE= Client ' MATRIX_HS_KEYS_PSK
check_psk scouting-off-nopsk 1 'MATRIX_HS_ZENOH_SCOUTING=off' MATRIX_HS_KEYS_PSK
check_psk scouting-on-nopsk 1 'MATRIX_HS_ZENOH_SCOUTING=on' MATRIX_HS_KEYS_PSK
check_psk peer-mode-single  0 'MATRIX_HS_ZENOH_MODE=peer'
check_psk inline-ok         0 "$CL
MATRIX_HS_KEYS_PSK=$PSKV"
check_psk inline-blank      1 "$CL
MATRIX_HS_KEYS_PSK=\"   \"" MATRIX_HS_KEYS_PSK
check_psk file-ok           0 "$CL
MATRIX_HS_KEYS_PSK_FILE=$PD/good"
check_psk file-empty        1 "$CL
MATRIX_HS_KEYS_PSK_FILE=$PD/empty" MATRIX_HS_KEYS_PSK_FILE
check_psk file-blank        1 "$CL
MATRIX_HS_KEYS_PSK_FILE=$PD/blank" MATRIX_HS_KEYS_PSK_FILE
check_psk file-0644         1 "$CL
MATRIX_HS_KEYS_PSK_FILE=$PD/loose" MATRIX_HS_KEYS_PSK_FILE
check_psk file-symlink      1 "$CL
MATRIX_HS_KEYS_PSK_FILE=$PD/link" MATRIX_HS_KEYS_PSK_FILE
check_psk file-missing      1 "$CL
MATRIX_HS_KEYS_PSK_FILE=$PD/none" MATRIX_HS_KEYS_PSK_FILE
check_psk file-dir          1 "$CL
MATRIX_HS_KEYS_PSK_FILE=$PD" MATRIX_HS_KEYS_PSK_FILE
# foreign owner without root: the file is ours, the gate is told another service user
_me=$mrgd_node_user; mrgd_node_user=$_other
check_psk file-foreign-owner 1 "$CL
MATRIX_HS_KEYS_PSK_FILE=$PD/good" MATRIX_HS_KEYS_PSK_FILE
mrgd_node_user=$_me
# inline against file: inline wins (bad file ignored), blank inline falls to the file
check_psk inline-over-badfile 0 "$CL
MATRIX_HS_KEYS_PSK=$PSKV
MATRIX_HS_KEYS_PSK_FILE=$PD/empty"
check_psk blank-inline-goodfile 0 "$CL
MATRIX_HS_KEYS_PSK=
MATRIX_HS_KEYS_PSK_FILE=$PD/good"
check_psk blank-inline-badfile 1 "$CL
MATRIX_HS_KEYS_PSK=
MATRIX_HS_KEYS_PSK_FILE=$PD/loose" MATRIX_HS_KEYS_PSK_FILE
# process side: the same inline-first order, run as the rc start script does (no daemon)
# rc.conf variable mrgd_node_psk_file (empty by default); env keys take priority
check_psk rcvar-default-empty 1 "$CL" MATRIX_HS_KEYS_PSK
mrgd_node_psk_file="$PD/good"
check_psk rcvar-ok          0 "$CL"
check_psk rcvar-ok-nokey-in-env-blank 0 "$CL
MATRIX_HS_KEYS_PSK=
MATRIX_HS_KEYS_PSK_FILE="
mrgd_node_psk_file="$PD/none"
check_psk rcvar-missing     1 "$CL" mrgd_node_psk_file
mrgd_node_psk_file="$PD/loose"
check_psk rcvar-0644        1 "$CL" mrgd_node_psk_file
mrgd_node_psk_file="$PD/empty"
check_psk rcvar-empty       1 "$CL" mrgd_node_psk_file
mrgd_node_psk_file="$PD/link"
check_psk rcvar-symlink     1 "$CL" mrgd_node_psk_file
mrgd_node_psk_file="$PD/good"
_me=$mrgd_node_user; mrgd_node_user=$_other
check_psk rcvar-foreign-owner 1 "$CL" mrgd_node_psk_file
mrgd_node_user=$_me
# env priority: inline key and env PSK_FILE both beat the rc.conf file
mrgd_node_psk_file="$PD/loose"
check_psk rcvar-inline-wins 0 "$CL
MATRIX_HS_KEYS_PSK=$PSKV"
mrgd_node_psk_file="$PD/good"
check_psk rcvar-envfile-wins-bad 1 "$CL
MATRIX_HS_KEYS_PSK_FILE=$PD/loose" MATRIX_HS_KEYS_PSK_FILE
check_psk rcvar-envfile-wins-good 0 "$CL
MATRIX_HS_KEYS_PSK_FILE=$PD/good"
# negative control: variable unset again and no key in env -> refused
mrgd_node_psk_file=""
check_psk rcvar-negative-control 1 "$CL" MATRIX_HS_KEYS_PSK
_pfn='_f=${MATRIX_HS_KEYS_PSK_FILE-}; [ -n "$_f" ] || _f=${MRGD_NODE_PSK_FILE-}; if [ -z "$(printf %s "${MATRIX_HS_KEYS_PSK-}" | tr -d "[:space:]")" ] && [ -n "$_f" ] && [ -f "$_f" ] && [ ! -L "$_f" ] && [ -r "$_f" ]; then MATRIX_HS_KEYS_PSK=$(cat "$_f"); export MATRIX_HS_KEYS_PSK; fi'
printf 'MATRIX_HS_KEYS_PSK_FILE=%s\n' "$PD/good" > "$T/penv2"
_got=$(sh -c 'set -a; . "$1"; set +a; '"$_pfn"'; printf %s "${MATRIX_HS_KEYS_PSK-}"' x "$T/penv2")
[ "$_got" = "$PSKF" ] || { echo "  FAIL: process-side file export" >&2; fail=1; }
printf 'MATRIX_HS_KEYS_PSK=%s\nMATRIX_HS_KEYS_PSK_FILE=%s\n' "$PSKV" "$PD/good" > "$T/penv2"
_got=$(sh -c 'set -a; . "$1"; set +a; '"$_pfn"'; printf %s "${MATRIX_HS_KEYS_PSK-}"' x "$T/penv2")
[ "$_got" = "$PSKV" ] || { echo "  FAIL: process-side inline precedence" >&2; fail=1; }
printf 'MATRIX_HS_ZENOH_LISTEN=x\n' > "$T/penv2"
_got=$(MRGD_NODE_PSK_FILE="$PD/good" sh -c 'set -a; . "$1"; set +a; '"$_pfn"'; printf %s "${MATRIX_HS_KEYS_PSK-}"' x "$T/penv2")
[ "$_got" = "$PSKF" ] || { echo "  FAIL: process-side rc.conf file export" >&2; fail=1; }
printf 'MATRIX_HS_KEYS_PSK_FILE=%s\n' "$PD/good" > "$T/penv2"
_got=$(MRGD_NODE_PSK_FILE="$PD/empty" sh -c 'set -a; . "$1"; set +a; '"$_pfn"'; printf %s "${MATRIX_HS_KEYS_PSK-}"' x "$T/penv2")
[ "$_got" = "$PSKF" ] || { echo "  FAIL: process-side env file must beat rc.conf file" >&2; fail=1; }
echo "(psk process-side) inline-first and file export checked"
# the snippet tested above must be the one in the rc script
grep -qF 'MATRIX_HS_KEYS_PSK=$(cat "$_f"); export MATRIX_HS_KEYS_PSK' "$RC" \
	|| { echo "  FAIL: rc start has no PSK export from file" >&2; fail=1; }
# END_PSK_CASES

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
mrgd_node_forbidden_listen_hosts=''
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
# a forbidden host is refused in any LISTEN endpoint (any scheme, any element), never in CONNECT
mrgd_node_forbidden_listen_hosts='203.0.113.9 [fd00::9] LO.example localhost'
zcheck forb-obfs     1 listen  'obfs/203.0.113.9:7447'            "is in mrgd_node_forbidden_listen_hosts"
zcheck forb-2nd      1 listen  'tls/h.example:7447,quic/203.0.113.9:7448' "is in mrgd_node_forbidden_listen_hosts"
zcheck forb-v6       1 listen  'obfs/[fd00::9]:7447'            "is in mrgd_node_forbidden_listen_hosts"
zcheck forb-case     1 listen  'tls/lo.EXAMPLE:7447'            "is in mrgd_node_forbidden_listen_hosts"
zcheck forb-frag     1 listen  'obfs/203.0.113.9:7447#iface=lo' "is in mrgd_node_forbidden_listen_hosts"
zcheck forb-tcp      1 listen  'tcp/localhost:7447'             "is in mrgd_node_forbidden_listen_hosts"
zcheck forb-ok       0 listen  'obfs/203.0.113.3:7447,tls/h.example:1'
zcheck forb-lo4-ok   0 listen  'tcp/127.0.0.1:7447'
zcheck forb-conn-ok  0 connect 'obfs/203.0.113.9:7447'
mrgd_node_forbidden_listen_hosts=''
zcheck forb-empty-ok 0 listen  'obfs/203.0.113.9:7447'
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
SUP=$(sed -n 's/^: \${mrgd_node_sup_pidfile:="\(.*\)"}/\1/p' "$RC")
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
PFD="$(mktemp -d)" && [ -d "$PFD" ] || { echo "  FAIL: mktemp -d for the newsyslog scratch dir" >&2; fail=1; PFD=; }
[ -n "$PFD" ] && {
	: >"$PFD/scratch.log"
	grep -v "^[[:space:]]*#" "$PFN" | sed "s#^[^ ]*#$PFD/scratch.log#" >"$PFD/pf.conf"
	if newsyslog -n -f "$PFD/pf.conf" >"$PFD/out" 2>&1; then echo "(newsyslog -n) rc=0: $(tr "\n" " " <"$PFD/out")"
	else echo "  FAIL: newsyslog -n rejected the pf-filler fragment: $(cat "$PFD/out")" >&2; fail=1; fi
	rm -rf "$PFD"
}
# END_PF_FILLER_ROTATION

# START_INSTANCE_PATHS
# Defaults: with no rc.conf variables every path is the historical one; overrides take effect.
# The config block of the rc script (load_rc_config .. command=) is cut out and run with rc.subr stubbed.
awk '/^: \$\{mrgd_node_pidfile:=/{p=1} p{print} /^command=/{p=0}' "$RC" > "$T/cfg.sh"
grep -q 'sup_pidfile=' "$T/cfg.sh" || { echo "selftest: config block not found in $RC" >&2; exit 2; }
cfg_run() {
	# $1: env assignments (space separated), prints "pid sup log bin config memprobe"
	( unset mrgd_node_pidfile mrgd_node_sup_pidfile mrgd_node_log mrgd_node_bin mrgd_node_config mrgd_node_memprobe mrgd_node_user
	  mrgd_node_home=/h
	  eval "$1"
	  . "$T/cfg.sh"
	  echo "${pidfile} ${sup_pidfile} ${mrgd_node_log} ${mrgd_node_bin} ${mrgd_node_config} ${mrgd_node_memprobe}" )
}
_got=$(cfg_run :)
_want="/var/run/mrgd-node.pid /var/run/mrgd-node.sup.pid /var/log/mrgd_node.log /h/bin/matrix-hs /h/mrgd.env /h/memprobe.csv"
echo "(paths default) $_got"
[ "$_got" = "$_want" ] || { echo "  FAIL: default paths changed; want: $_want" >&2; fail=1; }
_got=$(cfg_run 'mrgd_node_pidfile=/p/a.pid; mrgd_node_sup_pidfile=/p/a.sup.pid; mrgd_node_log=/p/a.log; mrgd_node_config=/p/a.env; mrgd_node_memprobe=/p/a.csv; mrgd_node_bin=/p/bin')
echo "(paths override) $_got"
[ "$_got" = "/p/a.pid /p/a.sup.pid /p/a.log /p/bin /p/a.env /p/a.csv" ] || { echo "  FAIL: overrides not honoured" >&2; fail=1; }
# END_INSTANCE_PATHS

# START_PID_SAFEGUARD
# foreign-process safeguard on fake pid files; the "foreign process" is our own sleep
awk '/^mrgd_node_ours\(\)/{p=1} /^mrgd_node_precheck\(\)/{p=0} p' "$RC" > "$T/own.sh"
awk '/^mrgd_node_waitgone\(\)/{p=1} /^# mrgd_node_stop:end/{p=0} p' "$RC" > "$T/stop.sh"
grep -q mrgd_node_pidfile_foreign "$T/own.sh" && grep -q mrgd_node_stop "$T/stop.sh" || { echo "selftest: safeguard functions not found in $RC" >&2; exit 2; }
name=mrgd_node
mrgd_node_user=$(id -un)
mrgd_node_bin=/nonexistent/matrix-hs
# shellcheck disable=SC1090
. "$T/own.sh"; . "$T/stop.sh"
sleep 300 & SP1=$!
sleep 300 & SP2=$!
echo "$SP1" > "$T/sup.pid"; echo "$SP2" > "$T/node.pid"
fcheck() { # name expected-rc kind file
	set +e; mrgd_node_pidfile_foreign "$3" "$4"; _r=$?; set -e
	echo "($1) foreign-rc=$_r"
	[ "$_r" -eq "$2" ] || { echo "  FAIL: expected $2" >&2; fail=1; }
}
fcheck sup-is-sleep       0 sup   "$T/sup.pid"
fcheck child-is-sleep     0 child "$T/node.pid"
mrgd_node_bin=$(command -v sleep)
fcheck child-bin-matches  1 child "$T/node.pid"
mrgd_node_user=nobody-else-x
fcheck child-wrong-user   0 child "$T/node.pid"
mrgd_node_user=$(id -un)
mrgd_node_bin=/nonexistent/matrix-hs
echo 999999 > "$T/dead.pid"; echo junk > "$T/junk.pid"; : > "$T/empty.pid"
fcheck dead-pid           1 child "$T/dead.pid"
fcheck junk-pid           1 child "$T/junk.pid"
fcheck empty-pid          1 child "$T/empty.pid"
fcheck missing-pid        1 child "$T/none.pid"
# stop must not signal a foreign pid
sup_pidfile="$T/sup.pid"; pidfile="$T/node.pid"
set +e; mrgd_node_stop 2> "$T/err"; set -e
echo "(stop foreign) $(tail -n 1 "$T/err")"
kill -0 "$SP1" 2>/dev/null && kill -0 "$SP2" 2>/dev/null \
	|| { echo "  FAIL: stop signalled a foreign process" >&2; fail=1; }
# stop signals its own pid (child whose command matches the binary)
mrgd_node_bin=$(command -v sleep)
echo "$SP2" > "$T/node.pid"; echo 999999 > "$T/sup.pid"
set +e; mrgd_node_stop 2> "$T/err"; set -e
sleep 1
if kill -0 "$SP2" 2>/dev/null; then echo "  FAIL: stop did not stop its own pid" >&2; fail=1; else echo "(stop own) stopped"; fi
kill -0 "$SP1" 2>/dev/null || { echo "  FAIL: stop touched an unrelated pid" >&2; fail=1; }
kill "$SP1" 2>/dev/null || true
wait 2>/dev/null || true
# start -> stop on a real daemon(8) pair: the child is a copy of sleep named matrix-hs
mkdir "$T/ss"
cp "$(command -v sleep)" "$T/ss/matrix-hs"
mrgd_node_bin="$T/ss/matrix-hs"
sup_pidfile="$T/ss/sup.pid"; pidfile="$T/ss/node.pid"
/usr/sbin/daemon -r -R 5 -H -P "$sup_pidfile" -p "$pidfile" "$mrgd_node_bin" 300 >/dev/null 2>&1 </dev/null
sleep 1
SS1=$(cat "$sup_pidfile" 2>/dev/null || true); SS2=$(cat "$pidfile" 2>/dev/null || true)
set +e; mrgd_node_stop 2> "$T/err"; _r=$?; set -e
echo "(start-stop) rc=$_r warn=[$(tail -n 1 "$T/err")]"
[ -n "$SS1" ] && [ -n "$SS2" ] || { echo "  FAIL: daemon did not write both pid files" >&2; fail=1; }
[ "$_r" -eq 0 ] || { echo "  FAIL: start-stop rc not 0" >&2; fail=1; }
[ ! -s "$T/err" ] || { echo "  FAIL: start-stop warned" >&2; fail=1; }
if kill -0 "${SS1:-999999}" 2>/dev/null || kill -0 "${SS2:-999999}" 2>/dev/null; then echo "  FAIL: start-stop left a process" >&2; fail=1; fi
{ [ ! -e "$sup_pidfile" ] && [ ! -e "$pidfile" ]; } || { echo "  FAIL: start-stop left a pid file" >&2; fail=1; }
kill "${SS1:-999999}" "${SS2:-999999}" 2>/dev/null || true
# a foreign pid in the child pid file: not signalled, stop reports failure
sleep 300 & SP3=$!
echo "$SP3" > "$pidfile"
set +e; mrgd_node_stop 2> "$T/err"; _r=$?; set -e
echo "(stop foreign rc) rc=$_r"
[ "$_r" -ne 0 ] || { echo "  FAIL: stop of a foreign pid returned 0" >&2; fail=1; }
kill -0 "$SP3" 2>/dev/null || { echo "  FAIL: stop signalled a foreign pid" >&2; fail=1; }
kill "$SP3" 2>/dev/null || true
rm -f "$T/ss/matrix-hs"
wait 2>/dev/null || true
# END_PID_SAFEGUARD

# START_NAMED_INSTANCE
# Named instance: the config block of the rc script is run as the unnamed service (rc.conf-style
# overrides; sysrc and sockstat are shell stubs, the env file of the unnamed service does not exist),
# then the instance is applied on top.
# A refusal must be exactly one warning line; an accepted case prints the paths it would use.
_me=$(id -un)
SENV="$T/stand.env"; IH="$T/ihome"
mkdir -p "$IH" "$T/shome" "$T/idata"
sysrc() { [ -n "${SYSRC_HOME-}" ] || return 1; printf '%s\n' "$SYSRC_HOME"; }
sockstat() { [ -z "${SS_FAIL-}" ] || return 1; printf '%s\n' "${SS_OUT-}"; }
IBASE=$(printf '%s\n' 'mrgd_node_inst_b_enable="YES"' "mrgd_node_inst_b_user=$_me" "mrgd_node_inst_b_home=$IH" \
	'MATRIX_HS_LISTEN=127.0.0.1:8010' 'MATRIX_HS_ZENOH_LISTEN=obfs/203.0.113.8:7448' "MATRIX_HS_DATA_DIR=$T/idata")
# icase:start
#   purpose: Run the config block and mrgd_node_instance_init in a subshell on one case and compare rc and output.
#   input:
#     $1: case name
#     $2: expected rc (0 accepted, 1 refused)
#     $3: extra conf lines appended to the base instance conf (last assignment wins)
#     $4: shell assignments for the unnamed service (rc.conf-style), run before the config block
#     $5: rc 0: expected "pid|sup|log|memprobe|config|user|rcvar"; rc 1: a substring of the warning
#     $6: value of MRGD_NODE_INSTANCE (default b; UNSET = not set)
#     $7: value of MRGD_NODE_INSTANCE_CONF (default the case conf; UNSET = not set)
#   output: stdout case line; sets fail=1 on mismatch
#   sideEffects: writes $T/i.conf and $T/err; prints FAIL to stderr
icase() {
	printf '%s\n' "$IBASE" > "$T/i.conf"
	[ -z "$3" ] || printf '%s\n' "$3" >> "$T/i.conf"
	_tn=${6-b}; _tc=${7-$T/i.conf}
	set +e
	_o=$( ( unset pidfile sup_pidfile rcvar mrgd_node_pidfile mrgd_node_sup_pidfile mrgd_node_log mrgd_node_bin mrgd_node_config \
	        mrgd_node_memprobe mrgd_node_user mrgd_node_home mrgd_node_psk_file mrgd_node_live_hub_paths \
	        mrgd_node_forbidden_listen_hosts mrgd_node_enable mrgd_node_inst_b_enable MRGD_NODE_INSTANCE MRGD_NODE_INSTANCE_CONF
	      mrgd_node_home=/h; mrgd_node_user=$_me; mrgd_node_config=$SENV
	      eval "$4"
	      . "$T/cfg.sh"
	      if [ "$_tn" != UNSET ]; then MRGD_NODE_INSTANCE=$_tn; export MRGD_NODE_INSTANCE; fi
	      if [ "$_tc" != UNSET ]; then MRGD_NODE_INSTANCE_CONF=$_tc; export MRGD_NODE_INSTANCE_CONF; fi
	      mrgd_node_instance_init || exit 1
	      _rv=
	      if [ -n "${rcvar-}" ]; then _rv="${rcvar}=$(eval "printf %s \"\${${rcvar}-}\"")"; fi
	      echo "${pidfile}|${sup_pidfile}|${mrgd_node_log}|${mrgd_node_memprobe}|${mrgd_node_config}|${mrgd_node_user}|${_rv}" ) 2> "$T/err" )
	_rc=$?
	set -e
	echo "(instance $1) rc=$_rc ${_o:-$(tail -n 1 "$T/err")}"
	[ "$_rc" -eq "$2" ] || { echo "  FAIL: expected rc=$2" >&2; fail=1; }
	if [ "$2" -eq 0 ]; then
		[ "$_o" = "$5" ] || { echo "  FAIL: want $5" >&2; fail=1; }
	else
		grep -qF -- "$5" "$T/err" || { echo "  FAIL: no '$5' in warning" >&2; fail=1; }
		[ "$(wc -l < "$T/err" | tr -d ' ')" -eq 1 ] || { echo "  FAIL: refusal is not one line" >&2; fail=1; }
	fi
}
# icase:end
# accepted
icase named-derived    0 '' '' "/var/run/mrgd-node-b.pid|/var/run/mrgd-node-b.sup.pid|/var/log/mrgd_node_b.log|$IH/memprobe-b.csv|$T/i.conf|$_me|mrgd_node_inst_b_enable=YES"
icase named-own-paths  0 "mrgd_node_inst_b_pidfile=$T/o.pid
mrgd_node_inst_b_sup_pidfile=$T/o.sup
mrgd_node_inst_b_log=$T/o.log
mrgd_node_inst_b_memprobe=$T/o.csv" '' "$T/o.pid|$T/o.sup|$T/o.log|$T/o.csv|$T/i.conf|$_me|mrgd_node_inst_b_enable=YES"
icase named-ignores-rcconf 0 '' 'mrgd_node_pidfile=/p/x.pid; mrgd_node_log=/p/x.log; mrgd_node_psk_file=/p/x.psk' "/var/run/mrgd-node-b.pid|/var/run/mrgd-node-b.sup.pid|/var/log/mrgd_node_b.log|$IH/memprobe-b.csv|$T/i.conf|$_me|mrgd_node_inst_b_enable=YES"
# the enable switch is rc.conf's (what load_rc_config leaves in the shell): it wins over the conf
icase enable-rcconf-wins 0 'mrgd_node_inst_b_enable=NO' 'mrgd_node_inst_b_enable=YES' "/var/run/mrgd-node-b.pid|/var/run/mrgd-node-b.sup.pid|/var/log/mrgd_node_b.log|$IH/memprobe-b.csv|$T/i.conf|$_me|mrgd_node_inst_b_enable=YES"
icase unnamed-unchanged 0 '' '' "/var/run/mrgd-node.pid|/var/run/mrgd-node.sup.pid|/var/log/mrgd_node.log|/h/memprobe.csv|$SENV|$_me|" UNSET UNSET
icase unnamed-rcconf   0 '' 'mrgd_node_pidfile=/p/x.pid; mrgd_node_log=/p/x.log' "/p/x.pid|/var/run/mrgd-node.sup.pid|/p/x.log|/h/memprobe.csv|$SENV|$_me|" UNSET UNSET
# refused: paths of the unnamed service
icase pid-default      1 'mrgd_node_inst_b_pidfile=/var/run/mrgd-node.pid' '' 'pid file'
icase sup-default      1 'mrgd_node_inst_b_sup_pidfile=/var/run/mrgd-node.sup.pid' '' 'pid file'
icase pid-is-sup-def   1 'mrgd_node_inst_b_pidfile=/var/run/mrgd-node.sup.pid' '' 'pid file'
icase pid-rcconf       1 'mrgd_node_inst_b_pidfile=/var/run/x.pid' 'mrgd_node_pidfile=/var/run/x.pid' 'pid file'
icase sup-rcconf       1 'mrgd_node_inst_b_sup_pidfile=/var/run/x.sup' 'mrgd_node_sup_pidfile=/var/run/x.sup' 'pid file'
icase log-default      1 'mrgd_node_inst_b_log=/var/log/mrgd_node.log' '' 'log '
icase log-rcconf       1 "mrgd_node_inst_b_log=$T/s.log" "mrgd_node_log=$T/s.log" 'log '
icase pid-eq-sup       1 "mrgd_node_inst_b_pidfile=$T/p
mrgd_node_inst_b_sup_pidfile=$T/p" '' 'same file'
# data dir against the home of the unnamed service (sysrc stub; without it the value of the script, /h here)
icase data-same-home   1 "MATRIX_HS_DATA_DIR=$T/shome" "SYSRC_HOME=$T/shome" 'data dir'
icase data-in-home     1 "MATRIX_HS_DATA_DIR=$T/shome/d" "SYSRC_HOME=$T/shome" 'data dir'
icase data-parent      1 "MATRIX_HS_DATA_DIR=$T" "SYSRC_HOME=$T/shome" 'data dir'
icase data-fallback    1 'MATRIX_HS_DATA_DIR=/h/data' '' 'data dir'
icase data-ok-sysrc    0 '' "SYSRC_HOME=$T/shome" "/var/run/mrgd-node-b.pid|/var/run/mrgd-node-b.sup.pid|/var/log/mrgd_node_b.log|$IH/memprobe-b.csv|$T/i.conf|$_me|mrgd_node_inst_b_enable=YES"
icase data-unset       1 'MATRIX_HS_DATA_DIR=' '' 'MATRIX_HS_DATA_DIR'
# refused: name, conf, user
icase no-conf-file     1 '' '' 'not a readable regular file' b "$T/none.conf"
icase conf-unset       1 '' '' 'MRGD_NODE_INSTANCE_CONF is not set' b UNSET
icase conf-relative    1 '' '' 'absolute path' b 'i.conf'
icase empty-name-conf  1 '' '' 'MRGD_NODE_INSTANCE is empty' ''
icase name-unset-conf  1 '' '' 'MRGD_NODE_INSTANCE is empty' UNSET
icase name-upper       1 '' '' 'instance name' B
icase name-hyphen      1 '' '' 'may only use' x-y
icase name-digit-first 1 '' '' 'instance name' 1b
icase name-long        1 '' '' 'longer than 24' abcdefghijklmnopqrstuvwxy
icase no-user          1 'mrgd_node_inst_b_user=' '' '_user'
# listeners at start, by exact host:port from sockstat -l (stub); a wildcard listener on the same port counts
# bcase:start
#   purpose: Apply the instance and run mrgd_node_instance_listen_gate against a canned sockstat output.
#   input:
#     $1: case name
#     $2: expected rc
#     $3: sockstat output (SS_OUT)
#     $4: non-empty makes the sockstat stub fail (SS_FAIL)
#     $5: warning substring (rc 1)
#   output: stdout case line; sets fail=1 on mismatch
#   sideEffects: writes $T/i.conf and $T/err; prints FAIL to stderr
bcase() {
	printf '%s\n' "$IBASE" > "$T/i.conf"
	set +e
	( unset pidfile sup_pidfile mrgd_node_pidfile mrgd_node_sup_pidfile mrgd_node_log
	  mrgd_node_home=/h; mrgd_node_user=$_me; mrgd_node_config=$SENV
	  . "$T/cfg.sh"
	  MRGD_NODE_INSTANCE=b; MRGD_NODE_INSTANCE_CONF=$T/i.conf; export MRGD_NODE_INSTANCE MRGD_NODE_INSTANCE_CONF
	  mrgd_node_instance_init || exit 9
	  SS_OUT=$3; SS_FAIL=$4
	  mrgd_node_instance_listen_gate ) 2> "$T/err"
	_rc=$?
	set -e
	echo "(listeners $1) rc=$_rc $(tail -n 1 "$T/err")"
	[ "$_rc" -eq "$2" ] || { echo "  FAIL: expected rc=$2" >&2; fail=1; }
	if [ "$2" -eq 1 ]; then
		grep -qF -- "$5" "$T/err" || { echo "  FAIL: no '$5' in warning" >&2; fail=1; }
		[ "$(wc -l < "$T/err" | tr -d ' ')" -eq 1 ] || { echo "  FAIL: refusal is not one line" >&2; fail=1; }
	fi
}
# bcase:end
SSH='USER     COMMAND    PID   FD PROTO  LOCAL ADDRESS         FOREIGN ADDRESS'
bcase free              0 "$SSH" '' ''
bcase http-taken        1 "$SSH
x node 11 3 tcp4 127.0.0.1:8010 *:*" '' 'already taken'
bcase zenoh-taken       1 "$SSH
x node 11 3 tcp4 203.0.113.8:7448 *:*" '' 'already taken'
bcase other-host-ok     0 "$SSH
x node 11 3 tcp4 127.0.0.1:7448 *:*
x node 11 4 tcp4 203.0.113.9:7448 *:*" '' ''
bcase wild-same-port    1 "$SSH
x node 11 3 tcp4 *:7448 *:*" '' 'already taken'
bcase wild-http         1 "$SSH
x node 11 3 tcp6 *:8010 *:*" '' 'already taken'
bcase v6-other-ok       0 "$SSH
x node 11 3 tcp6 ::1:8010 *:*" '' ''
bcase udp-ignored       0 "$SSH
x node 11 3 udp4 203.0.113.8:7448 *:*" '' ''
bcase foreign-port-only 0 "$SSH
x node 11 3 tcp4 127.0.0.1:50000 127.0.0.1:8010" '' ''
bcase sockstat-fails    1 '' 1 'sockstat failed'
# obfs key file of an instance: no knob passes; missing, directory, symlink, 0644, empty, foreign owner refuse
OD="$T/obfs"; mkdir -p "$OD"
OKEY=$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
printf '%s\n' "$OKEY" > "$OD/good"; chmod 0600 "$OD/good"
printf '%s\n' "$OKEY" > "$OD/loose"; chmod 0644 "$OD/loose"
: > "$OD/empty"; chmod 0600 "$OD/empty"
ln -s "$OD/good" "$OD/link"
# ocase:start
#   purpose: Run mrgd_node_obfs_psk_gate on one key file and user; the key value and the path must not appear in the output.
#   input:
#     $1: case name
#     $2: expected rc
#     $3: key file path (empty = no knob)
#     $4: service user
#   output: stdout case line; sets fail=1 on mismatch or a leak
#   sideEffects: writes $T/err; prints FAIL to stderr
ocase() {
	set +e
	( mrgd_node_obfs_psk_file=$3; mrgd_node_user=$4; mrgd_node_obfs_psk_gate ) 2> "$T/err"
	_rc=$?
	set -e
	echo "(obfs $1) rc=$_rc $(tail -n 1 "$T/err")"
	[ "$_rc" -eq "$2" ] || { echo "  FAIL: expected rc=$2" >&2; fail=1; }
	if grep -qF -- "$OKEY" "$T/err" || grep -qF -- "$OD" "$T/err"; then echo "  FAIL: key or path leaked into output" >&2; fail=1; fi
}
# ocase:end
ocase no-knob       0 ''            "$_me"
ocase good          0 "$OD/good"    "$_me"
ocase missing       1 "$OD/none"    "$_me"
ocase directory     1 "$OD"         "$_me"
ocase symlink       1 "$OD/link"    "$_me"
ocase mode-0644     1 "$OD/loose"   "$_me"
ocase empty         1 "$OD/empty"   "$_me"
ocase foreign-owner 1 "$OD/good"    "$_other"
# process side: the same inline-first order as the rc start script, no daemon
_ofn='_o=${MRGD_NODE_OBFS_PSK_FILE-}; if [ -z "$(printf %s "${BSDOS_OBFS_PSK-}" | tr -d "[:space:]")" ] && [ -n "$_o" ] && [ -f "$_o" ] && [ ! -L "$_o" ] && [ -r "$_o" ]; then BSDOS_OBFS_PSK=$(cat "$_o"); export BSDOS_OBFS_PSK; fi'
printf 'X=1\n' > "$T/oenv"
_got=$(MRGD_NODE_OBFS_PSK_FILE="$OD/good" sh -c 'set -a; . "$1"; set +a; '"$_ofn"'; printf %s "${BSDOS_OBFS_PSK-}"' x "$T/oenv")
[ "$_got" = "$OKEY" ] || { echo "  FAIL: process-side obfs file export" >&2; fail=1; }
_got=$(sh -c 'set -a; . "$1"; set +a; '"$_ofn"'; printf %s "${BSDOS_OBFS_PSK-}"' x "$T/oenv")
[ -z "$_got" ] || { echo "  FAIL: process side exported an obfs key without a file" >&2; fail=1; }
printf 'BSDOS_OBFS_PSK=inline-test\n' > "$T/oenv"
_got=$(MRGD_NODE_OBFS_PSK_FILE="$OD/good" sh -c 'set -a; . "$1"; set +a; '"$_ofn"'; printf %s "${BSDOS_OBFS_PSK-}"' x "$T/oenv")
[ "$_got" = inline-test ] || { echo "  FAIL: process-side inline obfs key must win" >&2; fail=1; }
echo "(obfs process-side) file export and inline precedence checked"
# the instance reads the knob; the unnamed service has none
printf '%s\n' "$IBASE" "mrgd_node_inst_b_obfs_psk_file=$OD/good" > "$T/i.conf"
_got=$( ( unset pidfile sup_pidfile mrgd_node_pidfile mrgd_node_sup_pidfile mrgd_node_log mrgd_node_obfs_psk_file
	  mrgd_node_home=/h; mrgd_node_user=$_me; mrgd_node_config=$SENV
	  . "$T/cfg.sh"
	  MRGD_NODE_INSTANCE=b; MRGD_NODE_INSTANCE_CONF=$T/i.conf; export MRGD_NODE_INSTANCE MRGD_NODE_INSTANCE_CONF
	  mrgd_node_instance_init || exit 1
	  printf %s "${mrgd_node_obfs_psk_file-}" ) 2>/dev/null )
[ "$_got" = "$OD/good" ] || { echo "  FAIL: instance did not read its obfs key file knob" >&2; fail=1; }
_got=$( ( unset MRGD_NODE_INSTANCE MRGD_NODE_INSTANCE_CONF mrgd_node_obfs_psk_file
	  mrgd_node_home=/h
	  . "$T/cfg.sh"
	  mrgd_node_instance_init || exit 1
	  printf %s "${mrgd_node_obfs_psk_file-}" ) 2>/dev/null )
[ -z "$_got" ] || { echo "  FAIL: unnamed service got an obfs key file" >&2; fail=1; }
for _w in 'mrgd_node_obfs_psk_gate || return 1' 'mrgd_node_instance_listen_gate || return 1' 'MRGD_NODE_OBFS_PSK_FILE="${mrgd_node_obfs_psk_file:-}"' 'BSDOS_OBFS_PSK=$(cat "$_o"); export BSDOS_OBFS_PSK'; do
	grep -qF -- "$_w" "$RC" || { echo "  FAIL: rc script lacks: $_w" >&2; fail=1; }
done
# the call is wired in the rc script before run_rc_command
grep -qxF 'mrgd_node_instance_init || exit 1' "$RC" \
	|| { echo "  FAIL: rc script does not call mrgd_node_instance_init" >&2; fail=1; }
# stop of an instance: full roundtrip — onestart -> both pidfiles non-empty
# -> onestop -> instance LISTEN gone (sockstat) and pidfiles clean
# -> onestart again raises the instance. Unnamed service pid files stay.
mkdir "$T/ist"
cp "$(command -v sleep)" "$T/ist/matrix-hs"
{ printf '%s\n' "$IBASE"; printf '%s\n' "mrgd_node_inst_b_bin=$T/ist/matrix-hs" "mrgd_node_inst_b_pidfile=$T/ist/node.pid" "mrgd_node_inst_b_sup_pidfile=$T/ist/sup.pid"; } > "$T/i.conf"
sleep 300 & BY=$!
echo "$BY" > "$T/st.pid"; echo 999999 > "$T/st.sup.pid"
# ist_round:start
#   purpose: Run one named-instance start/stop roundtrip phase inside a subshell with rc config sourced.
#   input:
#     $1: phase (start|stop)
#     $2: sockstat stub output (SS_OUT) for the phase
#   output: stdout phase rc and pids/status; sets globals via files in $T/ist
#   sideEffects: starts/stops daemon(8) pair in $T/ist; writes $T/ist/pids and $T/err
ist_round() {
	_iph=$1; _iss=$2
	set +e
	( unset rcvar mrgd_node_bin mrgd_node_psk_file mrgd_node_live_hub_paths mrgd_node_forbidden_listen_hosts SS_FAIL
	  mrgd_node_pidfile="$T/st.pid"; mrgd_node_sup_pidfile="$T/st.sup.pid"; mrgd_node_config=$SENV; mrgd_node_home=/h; mrgd_node_user=$_me
	  SS_OUT=$_iss
	  . "$T/cfg.sh"
	  MRGD_NODE_INSTANCE=b; MRGD_NODE_INSTANCE_CONF=$T/i.conf; export MRGD_NODE_INSTANCE MRGD_NODE_INSTANCE_CONF
	  mrgd_node_instance_init || exit 3
	  case "$_iph" in
	  start)
	  	/usr/sbin/daemon -r -R 5 -H -P "$sup_pidfile" -p "$pidfile" "$mrgd_node_bin" 300 >/dev/null 2>&1 </dev/null
	  	sleep 1
	  	{ cat "$sup_pidfile"; echo; cat "$pidfile"; echo; } > "$T/ist/pids"
	  	;;
	  stop)
	  	mrgd_node_stop
	  	;;
	  esac ) 2> "$T/err"
	echo $?
}
# ist_round:end
# first onestart: both pidfiles must be non-empty
_rc=$(ist_round start "$SSH")
IS1=$(sed -n 1p "$T/ist/pids" 2>/dev/null || true); IS2=$(sed -n 2p "$T/ist/pids" 2>/dev/null || true)
echo "(instance start 1) rc=$_rc sup=${IS1:-} node=${IS2:-}"
[ "$_rc" -eq 0 ] || { echo "  FAIL: instance start 1 rc not 0" >&2; fail=1; }
[ -n "$IS1" ] && [ -s "$T/ist/sup.pid" ] || { echo "  FAIL: instance start 1 sup pidfile empty/missing" >&2; fail=1; }
[ -n "$IS2" ] && [ -s "$T/ist/node.pid" ] || { echo "  FAIL: instance start 1 node pidfile empty/missing" >&2; fail=1; }
# onestop: LISTEN gone (sockstat reports free) and pidfiles clean
_rc=$(ist_round stop "$SSH")
echo "(instance stop 1) rc=$_rc warn=[$(tail -n 1 "$T/err")]"
[ "$_rc" -eq 0 ] || { echo "  FAIL: instance stop 1 rc not 0" >&2; fail=1; }
if kill -0 "${IS1:-999999}" 2>/dev/null || kill -0 "${IS2:-999999}" 2>/dev/null; then echo "  FAIL: instance stop 1 left a process" >&2; fail=1; fi
{ [ ! -e "$T/ist/sup.pid" ] && [ ! -e "$T/ist/node.pid" ]; } || { echo "  FAIL: instance stop 1 left a pid file" >&2; fail=1; }
SS_OUT=$SSH
if mrgd_node_busy 127.0.0.1 8010; then _b1=0; else _b1=$?; fi
if mrgd_node_busy 203.0.113.8 7448; then _b2=0; else _b2=$?; fi
echo "(instance stop listen) http=$_b1 zenoh=$_b2"
[ "$_b1" -eq 1 ] || { echo "  FAIL: instance LISTEN 127.0.0.1:8010 still taken after stop" >&2; fail=1; }
[ "$_b2" -eq 1 ] || { echo "  FAIL: instance LISTEN 203.0.113.8:7448 still taken after stop" >&2; fail=1; }
# unnamed service pid files untouched by instance roundtrip
kill -0 "$BY" 2>/dev/null || { echo "  FAIL: instance roundtrip touched the unnamed service's process" >&2; fail=1; }
{ [ -e "$T/st.pid" ] && [ -e "$T/st.sup.pid" ]; } || { echo "  FAIL: instance roundtrip removed the unnamed service's pid files" >&2; fail=1; }
# repeated onestart raises the instance again
_rc=$(ist_round start "$SSH")
IS3=$(sed -n 1p "$T/ist/pids" 2>/dev/null || true); IS4=$(sed -n 2p "$T/ist/pids" 2>/dev/null || true)
echo "(instance start 2) rc=$_rc sup=${IS3:-} node=${IS4:-}"
[ "$_rc" -eq 0 ] || { echo "  FAIL: instance start 2 rc not 0" >&2; fail=1; }
[ -n "$IS3" ] && [ -s "$T/ist/sup.pid" ] || { echo "  FAIL: instance start 2 sup pidfile empty/missing" >&2; fail=1; }
[ -n "$IS4" ] && [ -s "$T/ist/node.pid" ] || { echo "  FAIL: instance start 2 node pidfile empty/missing" >&2; fail=1; }
# cleanup second start
_rc=$(ist_round stop "$SSH")
echo "(instance stop 2) rc=$_rc warn=[$(tail -n 1 "$T/err")]"
[ "$_rc" -eq 0 ] || { echo "  FAIL: instance stop 2 rc not 0" >&2; fail=1; }
kill -0 "$BY" 2>/dev/null || { echo "  FAIL: instance stop 2 touched the unnamed service's process" >&2; fail=1; }
{ [ -e "$T/st.pid" ] && [ -e "$T/st.sup.pid" ]; } || { echo "  FAIL: instance stop 2 removed the unnamed service's pid files" >&2; fail=1; }
kill "${IS1:-999999}" "${IS2:-999999}" "${IS3:-999999}" "${IS4:-999999}" 2>/dev/null || true
kill "$BY" 2>/dev/null || true
rm -f "$T/ist/matrix-hs"
wait 2>/dev/null || true
# END_NAMED_INSTANCE

# START_BOOT_INSTANCE
# Boot discovery: with neither MRGD_NODE_INSTANCE nor MRGD_NODE_INSTANCE_CONF set
# (the rc(8) boot call), one mrgd_node_inst_<name>_enable=YES in rc.conf enters
# that instance via its mrgd_node_inst_<name>_conf — no env of the caller needed.
# bcase-style helper on the config block + instance_init in a subshell.
# bcase2:start
#   purpose: Boot discovery of one enabled instance: the unnamed service disabled,
#     rc.conf-style enables given as assignments, no env of the instance set.
#   input:
#     $1: case name
#     $2: expected rc (0 accepted, 1 refused)
#     $3: shell assignments for enables (rc.conf-style), run before the config block
#     $4: rc 0: expected "name|conf"; rc 1: a substring of the warning
#   output: stdout case line; sets fail=1 on mismatch
#   sideEffects: writes $T/err; prints FAIL to stderr
bcase2() {
	set +e
	_o=$( ( unset pidfile sup_pidfile rcvar mrgd_node_pidfile mrgd_node_sup_pidfile mrgd_node_log mrgd_node_bin mrgd_node_config \
	        mrgd_node_memprobe mrgd_node_user mrgd_node_home mrgd_node_psk_file mrgd_node_live_hub_paths \
	        mrgd_node_forbidden_listen_hosts mrgd_node_enable mrgd_node_inst_b_enable mrgd_node_inst_b_conf \
	        mrgd_node_inst_c_enable mrgd_node_inst_c_conf MRGD_NODE_INSTANCE MRGD_NODE_INSTANCE_CONF
	      mrgd_node_home=/h; mrgd_node_user=$_me; mrgd_node_enable=NO; mrgd_node_config=$SENV
	      eval "$3"
	      . "$T/cfg.sh"
	      mrgd_node_instance_init || exit 1
	      echo "${MRGD_NODE_INSTANCE-}|${MRGD_NODE_INSTANCE_CONF:-$mrgd_node_config}|${pidfile}|${mrgd_node_log}" ) 2> "$T/err" )
	_rc=$?
	set -e
	echo "(boot $1) rc=$_rc ${_o:-$(tail -n 1 "$T/err")}"
	[ "$_rc" -eq "$2" ] || { echo "  FAIL: expected rc=$2" >&2; fail=1; }
	if [ "$2" -eq 0 ]; then
		[ "$_o" = "$4" ] || { echo "  FAIL: want $4" >&2; fail=1; }
	else
		grep -qF -- "$4" "$T/err" || { echo "  FAIL: no '$4' in warning" >&2; fail=1; }
		[ "$(wc -l < "$T/err" | tr -d ' ')" -eq 1 ] || { echo "  FAIL: refusal is not one line" >&2; fail=1; }
	fi
}
# bcase2:end
printf '%s\n' "$IBASE" "mrgd_node_inst_b_user=$_me" "mrgd_node_inst_b_home=$IH" "mrgd_node_inst_b_conf=$T/i.conf" "MATRIX_HS_DATA_DIR=$T/idata" > "$T/i.conf"
bcase2 boot-one-enable 0 'mrgd_node_inst_b_enable=YES; mrgd_node_inst_b_conf=$T/i.conf' "b|$T/i.conf|/var/run/mrgd-node-b.pid|/var/log/mrgd_node_b.log"
bcase2 boot-none-enable 0 '' "|$SENV|/var/run/mrgd-node.pid|/var/log/mrgd_node.log"
bcase2 boot-several-refuse 1 'mrgd_node_inst_b_enable=YES; mrgd_node_inst_c_enable=YES' 'several named instances'
bcase2 boot-unnamed-wins 0 'mrgd_node_enable=YES; mrgd_node_inst_b_enable=YES; mrgd_node_inst_b_conf=$T/i.conf' "|$SENV|/var/run/mrgd-node.pid|/var/log/mrgd_node.log"
# END_BOOT_INSTANCE

# START_PRECHECK_STATE
# Live-state resolution in mrgd_node_precheck (rc(8) wedge, VERSION 2 of the rc
# script): the daemon(8) start wrapper (/bin/sh -c <body> mrgd_node <conf> <bin>
# <memprobe>) counts as our own child; live supervisor + live child binary is
# "already running" and exits 0 before daemon(8) is reached; live supervisor
# without a live child (empty or still-wrapper child pid file) is unwedged by
# signalling only the pids named by our own pid files, both files are removed
# and start proceeds; a foreign pid stays refused; a dead supervisor pid file
# with a live child is "already running" with a warning. All processes are real
# (a copy of sleep named matrix-hs, daemon(8) pairs); pid files live in tmp.
awk '/^mrgd_node_precheck\(\)/{p=1} /^# mrgd_node_precheck:end/{p=0} p' "$RC" > "$T/pc.sh"
grep -q mrgd_node_precheck "$T/pc.sh" || { echo "selftest: mrgd_node_precheck not found in $RC" >&2; exit 2; }
# shellcheck disable=SC1090
. "$T/pc.sh"
mkdir -p "$T/ss2"
cp "$(command -v sleep)" "$T/ss2/matrix-hs"
printf '%s\n' 'MATRIX_HS_LISTEN=127.0.0.1:8123' > "$T/pc.env"
name=mrgd_node
mrgd_node_user=$(id -un)
mrgd_node_bin="$T/ss2/matrix-hs"
mrgd_node_config="$T/pc.env"
mrgd_node_memprobe="$T/mem.csv"
wcheck() { # name expected-rc user cmdline
	set +e; mrgd_node_ours child "$3" "$4"; _r=$?; set -e
	echo "(ours $1) rc=$_r"
	[ "$_r" -eq "$2" ] || { echo "  FAIL: expected $2" >&2; fail=1; }
}
_WR='/bin/sh -c set -a; . "$1"; set +a
			exec "$2"'
wcheck wrapper-is-ours 0 "$(id -un)" "$_WR mrgd_node $T/pc.env $T/ss2/matrix-hs $T/mem.csv"
wcheck wrapper-other-conf 1 "$(id -un)" "$_WR mrgd_node $T/other.env $T/ss2/matrix-hs $T/mem.csv"
wcheck wrapper-other-bin 1 "$(id -un)" "$_WR mrgd_node $T/pc.env /elsewhere/matrix-hs $T/mem.csv"
wcheck wrapper-wrong-user 1 root "$_WR mrgd_node $T/pc.env $T/ss2/matrix-hs $T/mem.csv"
wcheck plain-sh-not-ours 1 "$(id -un)" '/bin/sh -c sleep 300'
wcheck binary-is-ours 0 "$(id -un)" "$T/ss2/matrix-hs 300"

pstate() { # name: run precheck in a subshell, capture rc/stdout/stderr
	set +e
	_po=$( ( mrgd_node_precheck || exit 1; echo REACHED ) 2> "$T/perr" )
	_pr=$?
	set -e
	echo "(state $1) rc=$_pr out[$_po] warn[$(tr '\n' '|' < "$T/perr")]"
}
gone() { # pid... : 0 when all are dead (up to ~3 s grace)
	_gn=0
	while [ "${_gn}" -lt 15 ]; do
		_gl=0
		for _gp in "$@"; do
			kill -0 "${_gp}" 2>/dev/null && _gl=1
		done
		[ "${_gl}" = 1 ] || return 0
		sleep 0.2
		_gn=$((_gn + 1))
	done
	return 1
}

# a real pair whose child is still the pre-exec wrapper: ours, and a wedge to clear
WSP="$T/wr-sup.pid"; WCH="$T/wr-node.pid"
/usr/sbin/daemon -r -R 5 -H -P "$WSP" -p "$WCH" /bin/sh -c 'sleep 8; exec "$2" 300' \
	mrgd_node "$T/pc.env" "$T/ss2/matrix-hs" "$T/mem.csv" >/dev/null 2>&1 </dev/null
sleep 1
_wp_sup=$(cat "$WSP" 2>/dev/null || true); _wp_ch=$(cat "$WCH" 2>/dev/null || true)
set +e; mrgd_node_pidfile_live child "$WCH"; _r=$?; set -e
_wrp=1; mrgd_node_our_wrapper "${_lc:-}" || _wrp=0
echo "(live wrapper) ours-rc=$_r wrapper=$_wrp"
[ "$_r" -eq 0 ] && [ "$_wrp" -eq 1 ] || { echo "  FAIL: live wrapper not ours" >&2; fail=1; }
sup_pidfile="$WSP"; pidfile="$WCH"
pstate sup-alive-child-wrapper
[ "$_pr" -eq 0 ] || { echo "  FAIL: wrapper wedge must continue start" >&2; fail=1; }
case "$_po" in *REACHED*) ;; *) echo "  FAIL: wrapper wedge did not reach the gates" >&2; fail=1;; esac
[ "$(grep -c 'recovery' "$T/perr")" -eq 1 ] || { echo "  FAIL: recovery must warn exactly once" >&2; fail=1; }
{ [ ! -e "$WSP" ] && [ ! -e "$WCH" ]; } || { echo "  FAIL: wedge recovery left a pid file" >&2; fail=1; }
gone "${_wp_sup:-0}" "${_wp_ch:-0}" || { echo "  FAIL: wedge recovery left a process" >&2; fail=1; }

# a healthy pair truncated to an empty child pid file — the observed boot wedge
ESP="$T/e-sup.pid"; ECH="$T/e-node.pid"
/usr/sbin/daemon -r -R 5 -H -P "$ESP" -p "$ECH" "$mrgd_node_bin" 300 >/dev/null 2>&1 </dev/null
sleep 1
_es_sup=$(cat "$ESP" 2>/dev/null || true); _es_ch=$(cat "$ECH" 2>/dev/null || true)
: > "$ECH"
sup_pidfile="$ESP"; pidfile="$ECH"
pstate sup-alive-child-empty
[ "$_pr" -eq 0 ] || { echo "  FAIL: empty child file must continue start" >&2; fail=1; }
case "$_po" in *REACHED*) ;; *) echo "  FAIL: empty-child wedge did not reach the gates" >&2; fail=1;; esac
[ "$(grep -c 'recovery' "$T/perr")" -eq 1 ] || { echo "  FAIL: empty-child recovery warn" >&2; fail=1; }
{ [ ! -e "$ESP" ] && [ ! -e "$ECH" ]; } || { echo "  FAIL: empty-child wedge left a pid file" >&2; fail=1; }
gone "${_es_sup:-0}" "${_es_ch:-0}" || { echo "  FAIL: empty-child wedge left a process" >&2; fail=1; }

# a fully healthy pair: already running, daemon(8) never reached
ASP="$T/a-sup.pid"; ACH="$T/a-node.pid"
/usr/sbin/daemon -r -R 5 -H -P "$ASP" -p "$ACH" "$mrgd_node_bin" 300 >/dev/null 2>&1 </dev/null
sleep 1
_as_sup=$(cat "$ASP" 2>/dev/null || true); _as_ch=$(cat "$ACH" 2>/dev/null || true)
sup_pidfile="$ASP"; pidfile="$ACH"
pstate already-running-sup-child
[ "$_pr" -eq 0 ] || { echo "  FAIL: already-running must exit 0" >&2; fail=1; }
case "$_po" in *REACHED*) echo "  FAIL: already-running reached daemon" >&2; fail=1;; esac
case "$_po" in *"supervisor pid ${_as_sup}"*) ;; *) echo "  FAIL: already-running line" >&2; fail=1;; esac
[ ! -s "$T/perr" ] || { echo "  FAIL: already-running warned" >&2; fail=1; }
kill -0 "${_as_sup:-0}" 2>/dev/null || { echo "  FAIL: already-running killed the node" >&2; fail=1; }
{ [ -e "$ASP" ] && [ -e "$ACH" ]; } || { echo "  FAIL: already-running removed pid files" >&2; fail=1; }
kill "${_as_sup:-0}" "${_as_ch:-0}" 2>/dev/null || true
gone "${_as_sup:-0}" "${_as_ch:-0}" || { echo "  FAIL: already-running cleanup" >&2; fail=1; }
rm -f "$ASP" "$ACH"

# foreign stays refused, nothing is signalled
sleep 300 & FX=$!
echo "$FX" > "$T/fx.pid"
sup_pidfile="$T/fx.pid"; pidfile="$T/fx-node.pid"
pstate foreign-refuse
[ "$_pr" -eq 1 ] || { echo "  FAIL: foreign pid must refuse" >&2; fail=1; }
grep -q 'is not mrgd_node — refusing' "$T/perr" || { echo "  FAIL: foreign refuse line" >&2; fail=1; }
kill -0 "$FX" 2>/dev/null || { echo "  FAIL: foreign pid was signalled" >&2; fail=1; }
kill "$FX" 2>/dev/null || true

# dead supervisor pid file with a live child: already running, with a warning
$mrgd_node_bin 300 & CS=$!
echo 999999 > "$T/dsup.pid"; echo "$CS" > "$T/dchild.pid"
sup_pidfile="$T/dsup.pid"; pidfile="$T/dchild.pid"
pstate sup-dead-child-alive
[ "$_pr" -eq 0 ] || { echo "  FAIL: dead sup + live child must exit 0" >&2; fail=1; }
case "$_po" in *REACHED*) echo "  FAIL: dead sup reached daemon" >&2; fail=1;; esac
grep -q 'dead or stale' "$T/perr" || { echo "  FAIL: dead sup pid file not warned" >&2; fail=1; }
kill -0 "$CS" 2>/dev/null || { echo "  FAIL: dead sup case killed the child" >&2; fail=1; }
kill "$CS" 2>/dev/null || true
wait 2>/dev/null || true
rm -f "$T/ss2/matrix-hs"
# END_PRECHECK_STATE

# START_USER_GATE
# The root guard at the top of mrgd_node_precheck: a root-run stand once wrote
# root-owned files into its own data dir and the node could not persist on later
# starts. The gate block is cut by its sema markers and sourced in a subshell:
# root or an empty account refuses (rc 1, one warning), an unprivileged account
# passes (rc 0, no warning).
awk '/# mrgd_node_user_gate:start/{p=1} p{print} /# mrgd_node_user_gate:end/{exit}' "$RC" > "$T/ug.sh"
grep -q mrgd_node_user_gate "$T/ug.sh" || { echo "selftest: mrgd_node_user_gate not found in $RC" >&2; exit 2; }
ucase() { # name expected-rc user: run the gate with one account, compare rc and the warning
	set +e
	( mrgd_node_user=$3; . "$T/ug.sh" ) 2> "$T/uerr"
	_ur=$?
	set -e
	echo "(user $1) rc=$_ur warn[$(tr '\n' '|' < "$T/uerr")]"
	[ "$_ur" -eq "$2" ] || { echo "  FAIL: expected rc=$2" >&2; fail=1; }
	if [ "$_ur" -eq 0 ]; then
		[ ! -s "$T/uerr" ] || { echo "  FAIL: pass case warned" >&2; fail=1; }
	else
		grep -qF 'must run as an unprivileged account' "$T/uerr" || { echo "  FAIL: no refusal warning" >&2; fail=1; }
		[ "$(wc -l < "$T/uerr" | tr -d ' ')" -eq 1 ] || { echo "  FAIL: refusal is not one line" >&2; fail=1; }
	fi
}
ucase root-refuse 1 root
ucase empty-refuse 1 ''
ucase mrgd-pass 0 mrgd
# END_USER_GATE

# START_VERDICT
if [ "$fail" -eq 0 ]; then echo "OK: all gate cases as expected"; else echo "FAIL" >&2; fi
exit "$fail"
# END_VERDICT
