#!/bin/sh
# Selftest of scripts/check_no_private.py against fixtures in a mktemp dir. Invented names
# only; no real list is read (MRGD_PRIVATE_NAMES points at a fixture file). Usage: sh scripts/privgate-selftest.sh
set -u
HERE="$(CDPATH= cd -- "$(dirname "$0")" && pwd)"
CHK="$HERE/check_no_private.py"
T="$(mktemp -d "${TMPDIR:-/var/tmp}/privgate-selftest.XXXXXX")" || exit 2
trap 'rm -rf "$T"' EXIT INT TERM
fails=0
ok() { echo "ok   $1"; }
no() { echo "FAIL $1"; fails=$((fails + 1)); }

R="$T/repo"
mkdir -p "$R/soak-pending"
git -C "$R" init -q
git -C "$R" config user.name t
git -C "$R" config user.email t@example.invalid
echo base >"$R/base.txt"
git -C "$R" add base.txt
git -C "$R" commit -q -m base
git -C "$R" update-ref refs/remotes/origin/main HEAD
echo "run on zebrafix-7 now" >"$R/notes.txt"
echo "zebrafix-7 again" >"$R/soak-pending/leak.txt"
git -C "$R" add notes.txt soak-pending/leak.txt
git -C "$R" commit -q -m "add files"

NAMES="$T/names.conf"
printf 'rule\tfixture name\t\\bzebrafix-\\d+\\b\n' >"$NAMES"
run() { (cd "$R" && MRGD_PRIVATE_NAMES="$1" python3 "$CHK" 2>&1); }

# 1. no file: refusal, rc 2
out="$(run "$T/absent.conf")"; rc=$?
if [ "$rc" -eq 2 ] && printf '%s' "$out" | grep -q 'FAIL: private-names file missing'; then ok "missing file refuses (rc 2)"; else no "missing file: rc=$rc"; fi

# 2. file present, name in code: finding
out="$(run "$NAMES")"; rc=$?
if [ "$rc" -eq 1 ] && printf '%s' "$out" | grep -q '^notes.txt:1: '; then ok "name in code is a finding"; else no "name in code: rc=$rc"; fi

# 3. exception by exact path: not a finding for that path
printf 'allow\tnotes.txt\n' >>"$NAMES"
out="$(run "$NAMES")"
if printf '%s' "$out" | grep -q '^notes.txt:'; then no "named path still reported"; else ok "named path is not a finding"; fi

# 4. foreign soak-pending path is still a finding
if printf '%s' "$out" | grep -q '^soak-pending/leak.txt:1: '; then ok "soak-pending path is a finding"; else no "soak-pending path not reported"; fi

# 5. a pattern-style exception does not widen
printf 'allow\t^soak-pending/\n' >>"$NAMES"
out="$(run "$NAMES")"
if printf '%s' "$out" | grep -q '^soak-pending/leak.txt:1: '; then ok "pattern exception does not match"; else no "pattern exception widened"; fi

[ "$fails" -eq 0 ] && { echo "privgate-selftest: PASS"; exit 0; }
echo "privgate-selftest: FAIL ($fails)"
exit 1
