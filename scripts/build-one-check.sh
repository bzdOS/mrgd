#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/build-one-check.sh
# PURPOSE: Checks the BUILD-ONE rule: build scripts use one fixed target dir and
#          no script creates hash- or date-named target dirs. Prints one line:
#          BUILD-ONE verdict=PASS|FAIL default=<dir> legacy=N bad=N
# VARIABLES: BO_ROOT     target root to count legacy dirs in (default: KO_TARGET_ROOT of paths.conf); BO_SCRIPTS dir of scripts (default: this dir)
# PUBLIC_API: script; exit 0 on PASS, 1 on FAIL
# END_AI_HEADER
set -u
HERE="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
SCRIPTS="${BO_SCRIPTS:-$HERE}"
# Default root: KO_TARGET_ROOT (env, else paths.conf), the same key and rules as dev.sh; no default.
if [ -z "${BO_ROOT:-}" ] && [ -z "${KO_TARGET_ROOT:-}" ]; then
  PATHS_CONF="${XDG_CONFIG_HOME:-$HOME/.config}/mrgd/paths.conf"
  if [ ! -f "$PATHS_CONF" ]; then
    echo "build-one-check: FAIL: node paths config missing: $PATHS_CONF (see scripts/paths.conf.example)" >&2
    exit 2
  fi
  while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in KO_TARGET_ROOT=*) KO_TARGET_ROOT="${line#*=}"; case "$KO_TARGET_ROOT" in \"*\") KO_TARGET_ROOT="${KO_TARGET_ROOT#\"}"; KO_TARGET_ROOT="${KO_TARGET_ROOT%\"}" ;; esac; break ;; esac
  done <"$PATHS_CONF"
  if [ -z "${KO_TARGET_ROOT:-}" ]; then
    echo "build-one-check: FAIL: key KO_TARGET_ROOT is not set in $PATHS_CONF" >&2
    exit 2
  fi
fi
ROOT="${BO_ROOT:-$KO_TARGET_ROOT}"
bad=0
why=""
# 1. dev.sh must default CARGO_TARGET_DIR to a fixed <root>/hrc and export it.
grep -q 'CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-${DEV_TARGET_ROOT}/hrc}"' "$SCRIPTS/dev.sh" \
  || { bad=$((bad+1)); why="$why dev.sh-default-not-fixed"; }
grep -q '^export CARGO_TARGET_DIR' "$SCRIPTS/dev.sh" \
  || { bad=$((bad+1)); why="$why dev.sh-no-export"; }
# 2. no script assigns a target dir built from a command substitution, sha,
#    date, hash, timestamp or pid.
hits=$(grep -nE '(CARGO_TARGET_DIR|--target-dir)[=[:space:]]*"?[^ ;]*(\$\(|`|\$\{?(SHA|REV|HASH|DATE|TS|STAMP|\$))' "$SCRIPTS"/*.sh 2>/dev/null \
  | grep -v 'build-one-check.sh' | grep -vE '^[^:]+:[0-9]+:[[:space:]]*#' | wc -l | tr -d ' ')
[ "$hits" -eq 0 ] || { bad=$((bad+hits)); why="$why dynamic-target-dir($hits)"; }
# legacy: other target dirs under the root (informational only)
legacy=0
if [ -d "$ROOT" ]; then
  for d in "$ROOT"/*/; do
    n=$(basename "$d")
    case "$n" in hrc|tmp) ;; *) legacy=$((legacy+1)) ;; esac
  done
fi
v=PASS; [ "$bad" -eq 0 ] || v=FAIL
echo "BUILD-ONE verdict=$v default=$ROOT/hrc legacy=$legacy bad=$bad${why:+ why=$why}"
[ "$v" = PASS ]
