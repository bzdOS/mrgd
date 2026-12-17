#!/bin/sh
# cut-verify.sh [BASE_REF]: checks that the state/main split moved code verbatim.
# Lines are normalised (use/mod lines dropped, "pub(crate) " stripped, whitespace
# removed, bare "}" and blank lines ignored). The lines removed from the old
# files must equal, as a multiset, the lines of the new module files.
# Prints: CUT verdict=PASS|FAIL moved=<n> mismatched=<m>
set -eu
base="${1:-main}"
python3 - "$base" <<'PY'
import re, subprocess, sys
from collections import Counter
base = sys.argv[1]
def old(p):
    return subprocess.run(["git", "show", f"{base}:{p}"], check=True,
                          capture_output=True, text=True).stdout
def norm(text):
    c = Counter()
    lines = text.split("\n")
    glue = r"^(pub(\(crate\))? )?(use|mod) "
    for i, l in enumerate(lines):
        t = l.strip()
        if re.match(glue, t):
            continue
        if t == '#[cfg(feature = "cluster")]' and i + 1 < len(lines) \
                and re.match(glue, lines[i + 1].strip()):
            continue
        s = re.sub(r"\bpub\(crate\) ", "", t)
        s = re.sub(r"\s+", "", s)
        if not s or s == "}" or s == "implAppState{":
            continue
        c[s] += 1
    return c
def new(p):
    return open(p).read()
old_all = (norm(old("src/state/mod.rs")) + norm(old("src/main.rs"))
           + norm(old("src/state/roomlog.rs")) + norm(old("src/state/node_keys.rs"))
           + norm(old("src/state/replication.rs")) + norm(old("src/zenoh_session.rs")))
kept = norm(new("src/state/mod.rs")) + norm(new("src/main.rs"))
removed = old_all - kept
extra_kept = kept - old_all  # kept-side lines that did not exist before
added = Counter()
for p in ("src/state/roomlog.rs", "src/state/node_keys.rs",
          "src/state/replication.rs", "src/zenoh_session.rs"):
    added += norm(new(p))
mism = sum(((removed - added) + (added - removed)).values()) + sum(extra_kept.values())
moved = sum(removed.values())
print(f"CUT verdict={'PASS' if mism == 0 else 'FAIL'} moved={moved} mismatched={mism}")
PY
