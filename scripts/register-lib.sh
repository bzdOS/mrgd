#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/register-lib.sh
# PURPOSE: The one way a harness creates an account. A serving node registers
#          nobody without a registration token file; this writes a fresh
#          one-time token into the node's file and presents it. Sourced, never
#          run on its own.
# DEPENDENCIES: sh, curl, od, sed, tee, tr
# PUBLIC_API: mrgd_register (env: MRGD_REG_AS — command prefix that may write the
#             token file of a node run by another user, e.g. "sudo -u <user>")
# END_AI_HEADER

# mrgd_register:start
#   purpose: register USER on the node at BASE through m.login.registration_token
#   input:   $1 base url, $2 the node's MATRIX_HS_REGISTRATION_TOKEN_FILE, $3 user,
#            $4 password, $5 file that receives the body of the last answer
#   output:  the HTTP status of the last answer on stdout (no-token-file or
#            token-file-unwritable when nothing was sent); exit 0 on 200
#   sideEffects: overwrites the token file; up to two requests; the node empties
#                the file when it creates the account
# mrgd_register:end
mrgd_register() {
	[ -n "$2" ] || { echo "mrgd_register: the node has no registration token file" >&2; echo no-token-file; return 1; }
	_mr_t=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
	# shellcheck disable=SC2086
	(umask 077; printf '%s\n' "$_mr_t" | ${MRGD_REG_AS:-} tee "$2" >/dev/null) || { echo token-file-unwritable; return 1; }
	_mr_c=$(_mrgd_register_post "$1" "{\"username\":\"$3\",\"password\":\"$4\"}" "$5")
	if [ "$_mr_c" = 401 ]; then
		_mr_s=$(sed -n 's/.*"session":"\([^"]*\)".*/\1/p' "$5")
		_mr_c=$(_mrgd_register_post "$1" \
			"{\"username\":\"$3\",\"password\":\"$4\",\"auth\":{\"type\":\"m.login.registration_token\",\"token\":\"$_mr_t\",\"session\":\"$_mr_s\"}}" "$5")
	fi
	echo "$_mr_c"
	[ "$_mr_c" = 200 ]
}

# CONTRACT: One /register request; the body goes over stdin, not the command line.
_mrgd_register_post() {
	printf '%s' "$2" | curl --noproxy '*' -s -m 30 -o "$3" -w '%{http_code}' \
		-H 'Content-Type: application/json' --data-binary @- "$1/_matrix/client/v3/register" 2>/dev/null
}
