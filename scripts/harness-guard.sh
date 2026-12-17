#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/harness-guard.sh
# PURPOSE: One guard for every scripts/ harness that LAUNCHES matrix-hs: refuse to
#          start a node as root, with an unset/empty MATRIX_HS_DATA_DIR, or with a
#          data dir that already exists and belongs to another uid. Sourced, never
#          run on its own (except --selftest).
# DEPENDENCIES: sh, mktemp, mkdir, chmod, id, stat
# PUBLIC_API: mrgd_harness_guard (refuses with exit 2; reads MATRIX_HS_DATA_DIR, and
#             HARNESS_GUARD_REFUSE=return to come back instead of exiting);
#             sh scripts/harness-guard.sh --selftest → 3 PASS lines, exit 0.
# END_AI_HEADER

# mrgd_harness_guard:start
#   purpose: refuse to launch matrix-hs in the three known-bad shapes of the harness
#            (root launch, no data dir, foreign-owned data dir); the class this
#            guards is "node running as root / against someone else's data"
#   input:   MATRIX_HS_DATA_DIR (required); HARNESS_GUARD_REFUSE=return (optional)
#   output:  one line "harness-guard: refuse <reason>" on stderr when refusing
#   sideEffects: reads env and one stat of the data dir; starts nothing, creates nothing
#   exit:    0 to continue; 2 on refusal (or returns 2 when HARNESS_GUARD_REFUSE=return)
# mrgd_harness_guard:end
mrgd_harness_guard() {
	_hg_uid=$(id -u 2>/dev/null) || _hg_uid=?
	if [ "$_hg_uid" = 0 ]; then
		_harness_guard_refuse "running as root (uid 0): matrix-hs must run as the data owner"
		return $?
	fi
	if [ -z "${MATRIX_HS_DATA_DIR:-}" ]; then
		_harness_guard_refuse "MATRIX_HS_DATA_DIR is unset or empty"
		return $?
	fi
	if [ -e "$MATRIX_HS_DATA_DIR" ]; then
		_hg_owner=$(ls -nd "$MATRIX_HS_DATA_DIR" 2>/dev/null | awk '{print $3}')
		if [ -n "$_hg_owner" ] && [ "$_hg_owner" != "$_hg_uid" ]; then
			_harness_guard_refuse "data dir $MATRIX_HS_DATA_DIR is owned by uid $_hg_owner, not by me (uid $_hg_uid)"
			return $?
		fi
	fi
	return 0
}

# _harness_guard_refuse:start
#   purpose: emit the refusal line once and exit 2 (or return 2 for self-tests)
#   input:   $1 reason; HARNESS_GUARD_REFUSE
#   output:  "harness-guard: refuse <reason>" on stderr
#   sideEffects: exits the caller unless HARNESS_GUARD_REFUSE=return
# _harness_guard_refuse:end
_harness_guard_refuse() {
	echo "harness-guard: refuse $1" >&2
	if [ "${HARNESS_GUARD_REFUSE:-}" = return ]; then
		return 2
	fi
	exit 2
}

# _hg_selftest:start
#   purpose: prove the guard passes a clean own dir and refuses the two bad shapes
#   input:   none (makes its own mktemp tree)
#   output:  one "<case> PASS" line per case, then a summary; exit 0 only when all pass
#   sideEffects: creates and removes one temp dir
# _hg_selftest:end
_hg_selftest() {
	_hs_t=$(mktemp -d "${TMPDIR:-/tmp}/harness-guard.XXXXXX") || { echo "harness-guard: no mktemp" >&2; return 2; }
	# shellcheck disable=SC2064
	trap "rm -rf '$_hs_t'" EXIT INT TERM
	_hs_ok=0
	_hs_n=0

	# 1. own fresh dir, non-root: continue (0)
	_hs_n=$((_hs_n + 1))
	MATRIX_HS_DATA_DIR="$_hs_t/mine" HARNESS_GUARD_REFUSE=return mrgd_harness_guard >"$_hs_t/o1" 2>&1
	_hs_rc=$?
	if [ "$_hs_rc" -eq 0 ]; then echo "own-dir: PASS"; _hs_ok=$((_hs_ok + 1)); else echo "own-dir: FAIL rc=$_hs_rc $(head -1 "$_hs_t/o1")"; fi

	# 2. empty data dir: refuse (2) with the refuse line
	_hs_n=$((_hs_n + 1))
	MATRIX_HS_DATA_DIR= HARNESS_GUARD_REFUSE=return mrgd_harness_guard >"$_hs_t/o2" 2>&1
	_hs_rc=$?
	if [ "$_hs_rc" -eq 2 ] && grep -q '^harness-guard: refuse ' "$_hs_t/o2"; then echo "empty-dir: PASS"; _hs_ok=$((_hs_ok + 1)); else echo "empty-dir: FAIL rc=$_hs_rc $(head -1 "$_hs_t/o2")"; fi

	# 3. dir owned by another uid: refuse (2). The owner check compares against
	#    `id -u`; inside a subshell a shell function shadows id, so "my uid"
	#    differs from the real owner of the dir without chown or sudo.
	_hs_n=$((_hs_n + 1))
	mkdir -p "$_hs_t/foreign"
	(
		id() { echo 4242; }
		MATRIX_HS_DATA_DIR="$_hs_t/foreign"
		HARNESS_GUARD_REFUSE=return
		export MATRIX_HS_DATA_DIR HARNESS_GUARD_REFUSE
		mrgd_harness_guard >"$_hs_t/o3" 2>&1
		echo $? >"$_hs_t/rc3"
	)
	_hs_rc=$(cat "$_hs_t/rc3")
	if [ "$_hs_rc" -eq 2 ] && grep -q '^harness-guard: refuse ' "$_hs_t/o3"; then echo "foreign-dir: PASS"; _hs_ok=$((_hs_ok + 1)); else echo "foreign-dir: FAIL rc=$_hs_rc $(head -1 "$_hs_t/o3")"; fi

	# root-launch refusal is not exercised here: the selftest cannot change its own uid.
	if [ "$_hs_ok" -eq "$_hs_n" ]; then
		echo "harness-guard: selftest OK ($_hs_ok/$_hs_n)"
		return 0
	fi
	echo "harness-guard: selftest FAILED ($_hs_ok/$_hs_n)" >&2
	return 1
}

# harness_guard_dispatch:start
#   purpose: act on the arguments only when RUN as a script; a sourced guard must
#            not read the caller's "$1" as its own (a sourced dev.sh privgate was
#            swallowed by the usage branch and exited 2)
#   input:   $0 (script name), $1 (--selftest when run)
#   output:  selftest lines; usage on stderr with status 2 for an unknown argument
#   sideEffects: as the selftest
# harness_guard_dispatch:end
case "${0##*/}" in
harness-guard.sh)
	case "${1:-}" in
	--selftest) _hg_selftest ;;
	"") : ;;
	*) echo "usage: sh scripts/harness-guard.sh --selftest  (or: . scripts/harness-guard.sh)" >&2; exit 2 ;;
	esac
	;;
esac
