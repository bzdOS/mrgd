#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/mesh-down.sh
# PURPOSE: Stop the loopback mesh started by mesh-up.sh: signals only the pids written to its own
#          pid files, then removes its temp root (only if it carries the mesh marker file).
# DEPENDENCIES: sh, kill, rm
# PUBLIC_API: script (env: MESH_ROOT*); exit 0 done, 2 usage or refusal
# END_AI_HEADER
set -u
ROOT=${MESH_ROOT:-}
[ -n "$ROOT" ] && [ -d "$ROOT" ] || { echo "mesh-down: MESH_ROOT must name an existing dir" >&2; exit 2; }
[ -f "$ROOT/.mesh-marker" ] || { echo "mesh-down: $ROOT is not a mesh root (no marker)" >&2; exit 2; }

# stop_one:start
#   purpose: stop the process named by one pid file, kill -9 after 15 s
#   input:   $1 pid file
#   output:  one line on stdout
#   sideEffects: signals exactly the pid in that file
# stop_one:end
stop_one() {
	[ -f "$1" ] || return 0
	_pid=$(cat "$1" 2>/dev/null)
	case $_pid in ''|*[!0-9]*|0|1) echo "mesh-down: bad pid file $1" >&2; return 0 ;; esac
	kill "$_pid" 2>/dev/null
	_n=0
	while kill -0 "$_pid" 2>/dev/null && [ $_n -lt 15 ]; do sleep 1; _n=$((_n + 1)); done
	kill -0 "$_pid" 2>/dev/null && kill -9 "$_pid" 2>/dev/null
	rm -f "$1"
	echo "mesh-down: stopped pid=$_pid"
}
for _n in c b a; do stop_one "$ROOT/$_n/pid"; done
rm -rf "$ROOT"
echo "mesh-down: removed root"
