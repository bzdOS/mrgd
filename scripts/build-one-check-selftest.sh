#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/build-one-check-selftest.sh
# PURPOSE: Selftest of build-one-check.sh root lookup: no config and no key must be rc 2 (never PASS),
#          a config with KO_TARGET_ROOT must give default=<that root>/hrc. Prints one verdict line.
# VARIABLES: none (everything runs in a mktemp dir that is removed at the end)
# PUBLIC_API: script; exit 0 on PASS, 1 on FAIL
# END_AI_HEADER
set -u
HERE="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
T="$(mktemp -d "${TMPDIR:-/tmp}/bo-selftest.XXXXXX")" || { echo "BUILD-ONE-SELFTEST verdict=FAIL (mktemp)"; exit 1; }
FAILS=""
mkdir "$T/cfg" "$T/cfg/mrgd" "$T/tgt" "$T/cfg2" "$T/cfg2/mrgd"
# 1. no config file: rc 2
o="$(env -u KO_TARGET_ROOT -u BO_ROOT XDG_CONFIG_HOME="$T/none" sh "$HERE/build-one-check.sh" 2>&1)"; rc=$?
{ [ "$rc" = 2 ] && printf '%s\n' "$o" | grep -q 'FAIL'; } || FAILS="$FAILS no-config(rc=$rc)"
# 2. config without the key: rc 2
printf '%s\n' 'KO_WT_ROOT=wt-unused' >"$T/cfg2/mrgd/paths.conf"
o="$(env -u KO_TARGET_ROOT -u BO_ROOT XDG_CONFIG_HOME="$T/cfg2" sh "$HERE/build-one-check.sh" 2>&1)"; rc=$?
{ [ "$rc" = 2 ] && printf '%s\n' "$o" | grep -q 'KO_TARGET_ROOT is not set'; } || FAILS="$FAILS no-key(rc=$rc)"
# 3. config with the key: default=<root>/hrc
printf '%s\n' "KO_TARGET_ROOT=$T/tgt" >"$T/cfg/mrgd/paths.conf"
o="$(env -u KO_TARGET_ROOT -u BO_ROOT XDG_CONFIG_HOME="$T/cfg" sh "$HERE/build-one-check.sh" 2>&1)"; rc=$?
{ [ "$rc" = 0 ] && printf '%s\n' "$o" | grep -qF "default=$T/tgt/hrc "; } || FAILS="$FAILS with-key(rc=$rc)"
# 4. env key wins over a config without it
o="$(env -u BO_ROOT KO_TARGET_ROOT="$T/tgt" XDG_CONFIG_HOME="$T/none" sh "$HERE/build-one-check.sh" 2>&1)"; rc=$?
{ [ "$rc" = 0 ] && printf '%s\n' "$o" | grep -qF "default=$T/tgt/hrc "; } || FAILS="$FAILS env-key(rc=$rc)"
rm -rf "$T"
if [ -z "$FAILS" ]; then echo "BUILD-ONE-SELFTEST verdict=PASS (missing config and missing key are rc 2; key gives default=<root>/hrc)"; exit 0; fi
echo "BUILD-ONE-SELFTEST verdict=FAIL ($FAILS )"; exit 1
