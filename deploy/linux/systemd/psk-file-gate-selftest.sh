#!/bin/sh
# START_AI_HEADER
# MODULE: deploy/linux/systemd/psk-file-gate-selftest.sh
# PURPOSE: Rootless selftest of psk-file-gate.sh on copies of .env.example: a good
#          0600 file passes; a missing file, a foreign expected owner and an empty
#          file are refused with a message naming the variable; the inline key
#          wins over a missing file; 0644 and a symlink are refused.
# INTENT: Prove every refusal and the allowed case without installing anything or
#         touching a real PSK: the env file is a copy in a temp dir and the key is
#         a random test value that must never reach the output.
# DEPENDENCIES: sh, mktemp, cp, od, chmod, ln, grep
# PUBLIC_API: sh psk-file-gate-selftest.sh [path-to-gate] [path-to-env-example]
# END_AI_HEADER
set -eu
HERE=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
GATE=${1:-$HERE/psk-file-gate.sh}
BASE_ENV=${2:-$HERE/../../../.env.example}
[ -r "$GATE" ] || { echo "selftest: no gate at $GATE" >&2; exit 2; }
[ -r "$BASE_ENV" ] || { echo "selftest: no env example at $BASE_ENV" >&2; exit 2; }

T=$(mktemp -d "${TMPDIR:-/tmp}/mrgd-psk-gate.XXXXXX")
trap 'rm -rf "$T"' EXIT INT TERM

# A random test key and a fixed one: neither is a real secret, both must stay out of the output.
PSKV=$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')
ME=$(id -un)
if [ "$ME" = root ]; then OTHER=nobody; else OTHER=root; fi

PD="$T/psk"; mkdir -p "$PD"
printf '%s\n' "$PSKV" > "$PD/good"; chmod 0600 "$PD/good"
: > "$PD/empty"; chmod 0600 "$PD/empty"
printf '%s\n' "$PSKV" > "$PD/loose"; chmod 0644 "$PD/loose"
ln -s "$PD/good" "$PD/link"

fail=0
# check:start
#   purpose: Build one env copy, run the gate on it and compare rc, message substring
#     and the absence of the key value in the output.
#   input:
#     $1: case name
#     $2: expected rc
#     $3: expected message substring (optional)
#     $4: service-user argument (optional; none = the gate's default)
#     $5: extra env lines appended to the copy (printf body)
#   output: stdout case line "name rc=N last line"; sets fail=1 on mismatch
#   sideEffects: writes $T/case.env and $T/err
# check:end
check() {
	_name=$1
	_want=$2
	_msg=${3:-}
	_user=${4:-}
	_extra=${5:-}
	cp "$BASE_ENV" "$T/case.env"
	if [ -n "$_extra" ]; then printf '%s\n' "$_extra" >> "$T/case.env"; fi
	set +e
	if [ -n "$_user" ]; then
		sh "$GATE" "$T/case.env" "$_user" > /dev/null 2> "$T/err"
	else
		sh "$GATE" "$T/case.env" > /dev/null 2> "$T/err"
	fi
	_rc=$?
	set -e
	echo "(${_name}) rc=${_rc} $(tail -n 1 "$T/err")"
	[ "$_rc" -eq "$_want" ] || { echo "  FAIL: expected rc=$_want" >&2; fail=1; }
	if [ -n "$_msg" ]; then
		grep -qF -- "$_msg" "$T/err" || { echo "  FAIL: no '$_msg' in the message" >&2; fail=1; }
	fi
	if grep -qF -- "$PSKV" "$T/err" 2>/dev/null; then
		echo "  FAIL: the key value leaked into the output" >&2
		fail=1
	fi
}

# START_PSK_FILE_CASES
check good-file       0 ""            ""   "MATRIX_HS_KEYS_PSK=
MATRIX_HS_KEYS_PSK_FILE=$PD/good"
check missing-file    1 "does not exist" "" "MATRIX_HS_KEYS_PSK=
MATRIX_HS_KEYS_PSK_FILE=$T/nope"
check foreign-owner   1 "not owned"  "$OTHER" "MATRIX_HS_KEYS_PSK=
MATRIX_HS_KEYS_PSK_FILE=$PD/good"
check empty-file      1 "empty"       ""   "MATRIX_HS_KEYS_PSK=
MATRIX_HS_KEYS_PSK_FILE=$PD/empty"
check loose-mode      1 "0600"        ""   "MATRIX_HS_KEYS_PSK=
MATRIX_HS_KEYS_PSK_FILE=$PD/loose"
check symlink         1 "symlink"     ""   "MATRIX_HS_KEYS_PSK=
MATRIX_HS_KEYS_PSK_FILE=$PD/link"
check inline-wins     0 ""            ""   "MATRIX_HS_KEYS_PSK=$PSKV
MATRIX_HS_KEYS_PSK_FILE=$T/nope"
check no-psk-file     0 ""            ""   "MATRIX_HS_KEYS_PSK=
MATRIX_HS_KEYS_PSK_FILE="
# END_PSK_FILE_CASES

[ "$fail" -eq 0 ] || { echo "FAIL: some cases did not match" >&2; exit 1; }
echo "OK: all PSK file gate cases as expected"
