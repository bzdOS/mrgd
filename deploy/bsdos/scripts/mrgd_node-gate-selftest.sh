#!/bin/sh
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
set -eu
HERE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
RC=${1:-$HERE/../rc.d/mrgd_node}
[ -r "$RC" ] || { echo "selftest: no rc script at $RC" >&2; exit 2; }

T=$(mktemp -d "${TMPDIR:-/tmp}/mrgd-node-gate.XXXXXX")
trap 'rm -rf "$T"' EXIT INT TERM

warn() { echo "warn: $*" >&2; }
awk '/^mrgd_node_envval\(\)/{p=1} /^mrgd_node_precheck\(\)/{p=0} p' "$RC" > "$T/funcs.sh"
grep -q mrgd_node_hubd_gate "$T/funcs.sh" || { echo "selftest: gate functions not found in $RC" >&2; exit 2; }
# shellcheck disable=SC1090
. "$T/funcs.sh"

LIVE="$T/live/hub"; COPY="$T/copy/hub"; DATA="$T/data"
mkdir -p "$LIVE/queues" "$LIVE/state" "$COPY/queues" "$DATA"
fail=0
check() { # name, expected rc, live paths, ro flag, cursor dir, hub dir, queues dir
	mrgd_node_live_hub_paths=$3
	set +e
	mrgd_node_hubd_gate "$7" "$6" "$4" "$5" 2> "$T/err"
	_rc=$?
	set -e
	echo "($1) rc=$_rc $(tail -n 1 "$T/err")"
	[ "$_rc" -eq "$2" ] || { echo "  FAIL: expected rc=$2" >&2; fail=1; }
}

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

# the flag as precheck reads it: parsed data, last assignment wins
mrgd_node_config="$T/env"
printf 'MATRIX_HS_HUBD_READONLY=0\nexport MATRIX_HS_HUBD_READONLY="1"  # note\n' > "$mrgd_node_config"
[ "$(mrgd_node_envval MATRIX_HS_HUBD_READONLY)" = 1 ] || { echo "  FAIL: envval did not yield 1" >&2; fail=1; }
printf 'MATRIX_HS_HUBD_READONLY=1\nMATRIX_HS_HUBD_READONLY=yes\n' > "$mrgd_node_config"
[ "$(mrgd_node_envval MATRIX_HS_HUBD_READONLY)" = yes ] || { echo "  FAIL: envval last-wins" >&2; fail=1; }

if [ "$fail" -eq 0 ]; then echo "OK: all gate cases as expected"; else echo "FAIL" >&2; fi
exit "$fail"
