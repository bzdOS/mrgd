#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/rehearse-env-selftest.sh
# PURPOSE: Prove that the env built for the rehearsal node never invents a peer address: without
#          MATRIX_HS_ZENOH_CONNECT in the env file none is set; with one it is passed through (host forced
#          to loopback, scheme kept). No network, no node binary is started.
# DEPENDENCIES: sh, mktemp, stall-lib.sh
# PUBLIC_API: script (exit 0 all cases pass, 1 a case failed)
# END_AI_HEADER

# rehearse-env-selftest.sh — runs loopback_env from stall-lib.sh on two small env files.

set -u
D=$(dirname "$0")
T=$(mktemp -d) || exit 1
trap 'rm -rf "$T"' EXIT
PORT=18461
die() { echo "FAIL: $*" >&2; exit 1; }
. "$D/stall-lib.sh"

# probe_env:start
#   purpose: source an env file in a subshell, apply loopback_env, print the resulting CONNECT state
#   input:   $1 env file
#   output:  "unset" or "set=<value>" on stdout
#   sideEffects: none (subshell)
# probe_env:end
probe_env() {
	(
		set -a; . "$1"; set +a
		loopback_env "$T/data"
		if [ "${MATRIX_HS_ZENOH_CONNECT+x}" ]; then echo "set=$MATRIX_HS_ZENOH_CONNECT"; else echo unset; fi
	)
}

printf 'MATRIX_HS_ZENOH_LISTEN=obfs/127.0.0.1:7447\n' > "$T/noconn.env"
printf 'MATRIX_HS_ZENOH_LISTEN=obfs/127.0.0.1:7447\nMATRIX_HS_ZENOH_CONNECT=obfs/peer.example:7447\n' > "$T/conn.env"

r=$(probe_env "$T/noconn.env")
[ "$r" = unset ] || die "env without CONNECT: got $r"
echo "ok: no CONNECT in env file -> none set"

r=$(probe_env "$T/conn.env")
[ "$r" = "set=obfs/127.0.0.1:$((PORT+2000))" ] || die "env with CONNECT: got $r"
echo "ok: CONNECT in env file -> passed through (loopback, scheme kept)"

echo "rehearse-env-selftest: PASS"
