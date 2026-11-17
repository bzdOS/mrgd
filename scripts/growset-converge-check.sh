#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/growset-converge-check.sh
# PURPOSE: Decide whether two nodes' replicated state has converged by comparing their data dirs
#          order-independently (every record file reduced to a hash of its sorted lines).
# DEPENDENCIES: sh, find, sort, sha256 or sha256sum, awk, diff, mktemp
# PUBLIC_API: script <data-dir-A> <data-dir-B> (env: CONVERGE_SKIP); prints one line CONVERGE PASS|FAIL <details> (FAIL names the differing files); rc 0/1 (2 usage)
# END_AI_HEADER

# growset-converge-check.sh <dirA> <dirB>
# State files compared: everything under the dirs except key material (*.key), to_device.jsonl and
# the media dir (blobs are fetched lazily). Records are JSON lines; replication order differs between
# nodes, so lines are sorted before hashing. CONVERGE_SKIP is an optional space separated list of file
# names (base names, any directory) that are left out as node-local; the PASS line then names them.
# Why accounts.jsonl may be skipped: docs/WIRE.md section 3.1 (line 75-83) lists every replicated key, and none carries account records;
# section 5.4 (line 212-219, domain(sender) == signer_node) homes each user on one node; docs/node-identity-tofu.md:68 calls accounts.jsonl
# local client state; src/persist.rs:1172 (persist_user) only appends locally. Only the username claim replicates (docs/WIRE.md:503).
# Nodes keep their own registered accounts (accounts.jsonl) and do not replicate them. PASS means same file set and same per-file digests.
set -u
if [ $# -ne 2 ] || [ ! -d "$1" ] || [ ! -d "$2" ]; then
	echo "CONVERGE FAIL usage: need two readable data dirs"; exit 2
fi
T=$(mktemp -d) || exit 2
trap 'rm -rf "$T"' EXIT
H=sha256; command -v sha256 >/dev/null 2>&1 || H="sha256sum"

# digest_dir:start
#   purpose: list "relative-path digest-of-sorted-lines" for the state files of a dir
#   input:   $1 dir, $2 output file
#   output:  sorted listing in $2
#   sideEffects: none
# digest_dir:end
digest_dir() {
	( cd "$1" && find . -type f ! -name '*.key' ! -name to_device.jsonl ! -path './media/*' | sort ) |
	if [ -n "${CONVERGE_SKIP:-}" ]; then grep -vE "/($(echo "$CONVERGE_SKIP" | sed 's/[. ]/\\&/g; s/\\ /|/g'))\$"; else cat; fi |
	while read -r f; do
		d=$(sort "$1/$f" | $H | awk '{print $1}')
		echo "$f $d"
	done >"$2"
}
digest_dir "$1" "$T/a"
digest_dir "$2" "$T/b"
NA=$(wc -l <"$T/a" | tr -d ' '); NB=$(wc -l <"$T/b" | tr -d ' ')
DIFFN=$(diff "$T/a" "$T/b" | grep -c '^<')
ONLYB=$(diff "$T/a" "$T/b" | grep -c '^>')
if [ "$DIFFN" -eq 0 ] && [ "$ONLYB" -eq 0 ]; then
	echo "CONVERGE PASS files=$NA${CONVERGE_SKIP:+ skipped=$(echo "$CONVERGE_SKIP" | tr ' ' ',')}"; exit 0
fi
# names of the files whose digest differs (diff lines look like "< path digest")
NAMES=$(diff "$T/a" "$T/b" | awk '/^[<>]/{print $2}' | sort -u | tr '\n' ',' | sed 's/,$//')
echo "CONVERGE FAIL files_a=$NA files_b=$NB differing_in_a=$DIFFN differing_in_b=$ONLYB files=$NAMES"
exit 1
