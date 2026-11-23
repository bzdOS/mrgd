#!/usr/bin/env bash
# e2e-target-selftest.sh — checks how e2e.sh resolves the build dir (KO_TARGET_ROOT).
# Runs only on fixtures in its own mktemp dir. No fixture has an executable binary,
# so e2e.sh stops at "Binary not found" (rc 1) and never starts a server.
set -u
HERE="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
E2E="$HERE/e2e.sh"
T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT
fail=0
ck() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: want [$2] got [$3]"; fail=1; fi; }

mkdir -p "$T/xdg/mrgd" "$T/xdg-empty/mrgd" "$T/xdg-none"
printf '%s\n' '# fixture' 'KO_TARGET_ROOT="'"$T"'/confroot"' >"$T/xdg/mrgd/paths.conf"
printf '%s\n' '# fixture' 'KO_OTHER=/x' >"$T/xdg-empty/mrgd/paths.conf"

# 1. env set, config has another value: env wins
out="$(env -u CARGO_TARGET_DIR -u DEV_TARGET_ROOT XDG_CONFIG_HOME="$T/xdg" KO_TARGET_ROOT="$T/envroot" "$E2E" 2>&1)"; rc=$?
ck "env: rc" 1 "$rc"
case "$out" in *"$T/envroot/hrc/debug/matrix-hs"*) ck "env: path" y y ;; *) ck "env: path" y n ;; esac

# 2. env unset, key in paths.conf
out="$(env -u CARGO_TARGET_DIR -u DEV_TARGET_ROOT -u KO_TARGET_ROOT XDG_CONFIG_HOME="$T/xdg" "$E2E" 2>&1)"; rc=$?
ck "conf: rc" 1 "$rc"
case "$out" in *"$T/confroot/hrc/debug/matrix-hs"*) ck "conf: path" y y ;; *) ck "conf: path" y n ;; esac

# 3. nothing: no file
env -u CARGO_TARGET_DIR -u DEV_TARGET_ROOT -u KO_TARGET_ROOT XDG_CONFIG_HOME="$T/xdg-none" "$E2E" >/dev/null 2>&1; ck "no file: rc" 2 "$?"

# 4. nothing: file without the key
env -u CARGO_TARGET_DIR -u DEV_TARGET_ROOT -u KO_TARGET_ROOT XDG_CONFIG_HOME="$T/xdg-empty" "$E2E" >/dev/null 2>&1; ck "no key: rc" 2 "$?"

if [ "$fail" = 0 ]; then echo "e2e-target-selftest: PASS"; else echo "e2e-target-selftest: FAIL"; exit 1; fi
