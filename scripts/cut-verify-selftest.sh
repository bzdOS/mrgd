#!/bin/sh
# cut-verify-selftest.sh [BASE_REF]: negative and positive self-test of cut-verify.sh.
# Makes a temporary worktree of HEAD, runs cut-verify on it unchanged (must PASS),
# then after changing one line in a moved function (must FAIL, mismatched>=1).
# The worktree lives in CUTSELF_TMP_ROOT (env; must be an existing directory) or, when
# unset, in a fresh mktemp directory. It is removed on exit.
# Prints: CUTSELF verdict=PASS|FAIL neg=<verdict> pos=<verdict>
set -eu
base="${1:-main}"
here="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
tmp="$(mktemp -d "${CUTSELF_TMP_ROOT:-${TMPDIR:-/tmp}}/cut-selftest.XXXXXX")"
git -C "$here" worktree add --detach "$tmp" HEAD >/dev/null 2>&1
trap 'git -C "$here" worktree remove --force "$tmp" >/dev/null 2>&1 || true' EXIT
pos_line="$(cd "$tmp" && sh scripts/cut-verify.sh "$base")"
f="$tmp/src/state/replication.rs"
python3 - "$f" <<'PY'
import sys
p = sys.argv[1]
s = open(p).read()
i = s.index("pub fn hlc_now")
j = s.index("self.hlc", i)
open(p, "w").write(s[:j] + "self.hlc_changed" + s[j + len("self.hlc"):])
PY
neg_line="$(cd "$tmp" && sh scripts/cut-verify.sh "$base")"
pos=$(echo "$pos_line" | sed -n 's/.*verdict=\([A-Z]*\).*/\1/p')
neg=$(echo "$neg_line" | sed -n 's/.*verdict=\([A-Z]*\).*/\1/p')
mm=$(echo "$neg_line" | sed -n 's/.*mismatched=\([0-9]*\).*/\1/p')
v=FAIL
[ "$pos" = PASS ] && [ "$neg" = FAIL ] && [ "${mm:-0}" -ge 1 ] && v=PASS
echo "CUTSELF verdict=$v neg=$neg pos=$pos"
[ "$v" = PASS ]
