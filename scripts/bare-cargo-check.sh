#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/bare-cargo-check.sh
# PURPOSE: Gate against "bare cargo into the shared target": scan the repo scripts for a
#          direct cargo build|test|check|run call outside scripts/dev.sh. dev.sh is
#          allow-listed (it takes the build lock). A justified exception carries the
#          marker comment "bare-cargo-ok: <reason>" on the same line or within the three
#          lines above the call.
#          Usage: sh scripts/bare-cargo-check.sh [repo-root]
# OUTPUT:  one line "BARE-CARGO verdict=PASS n=<findings>" or "BARE-CARGO verdict=FAIL n=<N>"
#          (offending file:line entries go to stderr). Exit 0 on PASS, 1 on FAIL.
# DEPENDENCIES: awk, find
# END_AI_HEADER
set -u
ROOT="${1:-$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)}"
# Pieces assembled so this file does not match its own pattern.
_c=car""go
found="$(find "$ROOT/scripts" "$ROOT" -maxdepth 1 -type f \( -name '*.sh' \) 2>/dev/null | sort -u |
    while read -r f; do
        case "$f" in */scripts/dev.sh|*/scripts/bare-cargo-check.sh) continue ;; esac
        awk -v f="$f" -v c="$_c" '
            { line[NR] = $0 }
            END {
                pat = "(^|[;&|(`]|\\$\\()[ \t]*(env +)?([A-Za-z_]+=[^ ]+ +)*" c " +(build|test|check|run)([ \t;&|)]|$)"
                for (i = 1; i <= NR; i++) {
                    if (line[i] ~ /^[ \t]*#/) continue
                    if (line[i] !~ pat) continue
                    ok = 0
                    for (k = i; k >= 1 && k >= i - 3; k--) if (line[k] ~ /bare-cargo-ok:/) ok = 1
                    if (!ok) print f ":" i ": " line[i]
                }
            }' "$f"
    done)"
n=0
[ -n "$found" ] && n="$(printf '%s\n' "$found" | wc -l | tr -d ' ')"
[ -n "$found" ] && printf '%s\n' "$found" >&2
if [ "$n" -eq 0 ]; then
    echo "BARE-CARGO verdict=PASS n=0"
else
    echo "BARE-CARGO verdict=FAIL n=$n"
    exit 1
fi
