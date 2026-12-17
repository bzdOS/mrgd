#!/bin/sh
# START_AI_HEADER
# MODULE: deploy/linux/systemd/psk-file-gate.sh
# PURPOSE: ExecStartPre gate for a systemd unit: when the unit env sets
#          MATRIX_HS_KEYS_PSK_FILE and not MATRIX_HS_KEYS_PSK, the file behind the
#          path must be a regular file (not a symlink), owned by the service user,
#          mode 0600 and not empty; otherwise the start is refused with a clear
#          error. The inline key wins and the file is not looked at then.
# INTENT: An env that names a PSK file which is not there (or is unusable) is the
#         defect class this closes: fail at start with the variable and the path in
#         the message, instead of running without the key or failing later with a
#         bare "PSK is not set".
# DEPENDENCIES: sh, sed, tail, stat (GNU or BSD), id, grep
# PUBLIC_API: sh psk-file-gate.sh <env-file> [service-user]
# END_AI_HEADER
#
# Usage in a unit (see matrix-hs.service.d/psk-file-gate.conf):
#   [Service]
#   ExecStartPre=/usr/local/libexec/fleet/psk-file-gate.sh /etc/fleet/matrix-hs.env
#
# The env file is parsed as data and never sourced. The service user defaults to
# the user running the gate; systemd runs ExecStartPre as the unit's User=.
# The key value is never printed: only the variable name and the path.

# psk_envval:start
#   purpose: Print the value of one KEY from the env file, parsing it as data.
#     Last assignment wins; an optional leading `export`, a trailing "  # comment"
#     and one pair of surrounding quotes are stripped. Empty output means unset.
#   input:
#     $1: KEY
#     $2: env file path
#   output: stdout: the value, or nothing when the key is unset or empty
#   sideEffects: reads the env file; never sources it
#   usedBy:
#     main
#     external:deploy/linux/systemd/psk-file-gate-selftest.sh
psk_envval()
{
	sed -n -E "s/^[[:space:]]*(export[[:space:]]+)?$1=//p" "$2" \
		| tail -n 1 \
		| sed -E "s/[[:space:]]+#.*\$//; s/^[\"']//; s/[\"']\$//"
}
# psk_envval:end

# psk_warn:start
#   purpose: Print one refusal line to stderr, prefixed with the gate name.
#   input:
#     $*: message text
#   output: none
#   sideEffects: writes to stderr
#   usedBy:
#     psk_file_gate
psk_warn() { echo "psk-file-gate: $*" >&2; }
# psk_warn:end

# psk_file_gate:start
#   purpose: Apply the file checks to one PSK path: exists, regular file, not a
#     symlink, owned by the expected user, mode 0600, readable and not only
#     whitespace. Refuses on the first failed check.
#   input:
#     $1: path (the value of MATRIX_HS_KEYS_PSK_FILE)
#     $2: expected owner (the service user)
#     $3: variable label for the message (default MATRIX_HS_KEYS_PSK_FILE)
#   output: rc 0 when the file may be used, rc 1 on refusal (message on stderr)
#   sideEffects: stats, tests and reads the file
#   usedBy:
#     main
#     external:deploy/linux/systemd/psk-file-gate-selftest.sh
psk_file_gate()
{
	_pf=$1
	_pu=$2
	_pn=${3:-MATRIX_HS_KEYS_PSK_FILE}
	if [ -L "${_pf}" ]; then
		psk_warn "${_pn} (${_pf}) is a symlink — refusing."
		return 1
	fi
	if [ ! -e "${_pf}" ]; then
		psk_warn "${_pn} (${_pf}) is set but the file does not exist — refusing."
		return 1
	fi
	if [ ! -f "${_pf}" ]; then
		psk_warn "${_pn} (${_pf}) is not a regular file — refusing."
		return 1
	fi
	_pst=$(stat -c '%U %a' -- "${_pf}" 2>/dev/null) \
		|| _pst=$(stat -f '%Su %Lp' -- "${_pf}" 2>/dev/null) \
		|| { psk_warn "cannot stat ${_pn} (${_pf}) — refusing."; return 1; }
	if [ "${_pst% *}" != "${_pu}" ]; then
		psk_warn "${_pn} (${_pf}) is not owned by the service user ${_pu} — refusing."
		return 1
	fi
	if [ "${_pst#* }" != 600 ]; then
		psk_warn "${_pn} (${_pf}) mode is not 0600 — refusing."
		return 1
	fi
	if ! grep -q '[^[:space:]]' -- "${_pf}" 2>/dev/null; then
		psk_warn "${_pn} (${_pf}) is empty or unreadable — refusing."
		return 1
	fi
	return 0
}
# psk_file_gate:end

# main:start
#   purpose: Read the PSK variables from the env file and gate the file only when
#     it is what the unit would use: inline key empty and PSK_FILE set.
#   input:
#     $1: env file path (required)
#     $2: service user (optional; default the user running the gate)
#   output: rc 0 when there is nothing to check or the file passes, rc 1 on refusal
#   sideEffects: reads the env file; psk_file_gate's stat and read
#   usedBy:
#     systemd ExecStartPre
main()
{
	_envf=${1:-}
	[ -n "${_envf}" ] || { psk_warn "usage: psk-file-gate.sh <env-file> [service-user]"; return 2; }
	[ -r "${_envf}" ] || { psk_warn "cannot read env file ${_envf}"; return 2; }
	if [ -n "$(psk_envval MATRIX_HS_KEYS_PSK "${_envf}" | tr -d '[:space:]')" ]; then
		return 0
	fi
	_pf=$(psk_envval MATRIX_HS_KEYS_PSK_FILE "${_envf}")
	[ -n "${_pf}" ] || return 0
	_pu=${2:-$(id -un)}
	psk_file_gate "${_pf}" "${_pu}"
}
# main:end

main "$@"
