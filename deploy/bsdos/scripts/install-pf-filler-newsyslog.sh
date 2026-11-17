#!/bin/sh
# START_AI_HEADER
# MODULE: deploy/bsdos/scripts/install-pf-filler-newsyslog.sh
# VERSION: 1
# PURPOSE: Install (or roll back) the repo newsyslog fragment pf-filler.conf into the
#          system newsyslog.conf.d, with the real log path substituted in.
# INTENT: One reviewable deploy step. Default is dry-run. It restarts nothing and signals
#         nothing; the writer is a cron job that appends, so no process holds the log.
#
# START_INVARIANTS
# - the real log path comes only from PF_FILLER_LOG, never from the repo
# - dry-run (default) changes nothing
# - --apply writes exactly one file, mode 644, and never overwrites a differing file
# - --remove deletes only that file and only when its content equals what would be installed
# - refuses when the log does not exist; the last line is NEWSYSLOG-INSTALL verdict=...
# - never touches the writer script, cron, firewall tables or other newsyslog fragments
# END_INVARIANTS
#
# START_DEPENDENCIES
# - deploy/bsdos/newsyslog.d/pf-filler.conf
# - newsyslog(8) (-n -f: parse only), awk, cmp, mktemp, install
# END_DEPENDENCIES
#
# START_PUBLIC_API
# - PF_FILLER_LOG=<path> sh install-pf-filler-newsyslog.sh [--apply|--remove]
# - NEWSYSLOG_CONF_DIR overrides /usr/local/etc/newsyslog.conf.d
# - rc 0 PASS / 1 FAIL
# END_PUBLIC_API
# END_AI_HEADER
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
FRAG="$HERE/../newsyslog.d/pf-filler.conf"
DIR="${NEWSYSLOG_CONF_DIR:-/usr/local/etc/newsyslog.conf.d}"
LOG="${PF_FILLER_LOG:-}"
MODE=dry
for a in "$@"; do
  case "$a" in
    --apply) MODE=apply ;;
    --remove) MODE=remove ;;
    --dry-run) MODE=dry ;;
    *) echo "usage: PF_FILLER_LOG=<path> $0 [--apply|--remove]" >&2; MODE=bad ;;
  esac
done
TARGET="$DIR/pf-filler.conf"
TMP=""
cleanup() { [ -n "$TMP" ] && rm -f "$TMP"; }
trap cleanup EXIT INT TERM

# finish <PASS|FAIL> <note>
finish() {
  echo "NEWSYSLOG-INSTALL verdict=$1 mode=$MODE target=$TARGET note=$2"
  [ "$1" = PASS ]; exit $?
}

[ "$MODE" = bad ] && finish FAIL bad-usage
[ -n "$LOG" ] || finish FAIL log-not-set
[ -r "$FRAG" ] || finish FAIL fragment-missing
[ -f "$LOG" ] || finish FAIL log-missing
case "$LOG" in *[[:space:]]*) finish FAIL log-has-space ;; esac

TMP=$(mktemp "${TMPDIR:-/tmp}/pf-filler-nsl.XXXXXX") || finish FAIL mktemp
# replace the first field of the (single) non-comment line
awk -v lg="$LOG" '/^[ \t]*#/ || /^[ \t]*$/ { print; next } { sub(/^[^ \t]+/, lg); print }' "$FRAG" > "$TMP"

# syntax check: parse only, rotates nothing
NS_OUT=$(newsyslog -n -f "$TMP" 2>&1); NS_RC=$?
echo "newsyslog -n rc=$NS_RC"
echo "$NS_OUT"
[ "$NS_RC" -eq 0 ] || finish FAIL newsyslog-syntax

if [ "$MODE" = remove ]; then
  [ -f "$TARGET" ] || finish FAIL not-installed
  cmp -s "$TMP" "$TARGET" || finish FAIL content-differs-refusing-remove
  rm -f "$TARGET" || finish FAIL rm-failed
  finish PASS removed
fi

EXISTS=no
if [ -e "$TARGET" ]; then
  cmp -s "$TMP" "$TARGET" || finish FAIL target-exists-and-differs
  EXISTS=same
fi

if [ "$MODE" = dry ]; then
  echo "--- would install to $TARGET (mode 644) ---"
  cat "$TMP"
  echo "--- end ---"
  [ "$EXISTS" = same ] && finish PASS already-installed
  finish PASS dry-run-nothing-changed
fi

# apply
[ "$EXISTS" = same ] && finish PASS already-installed
[ -d "$DIR" ] || finish FAIL target-dir-missing
install -m 644 "$TMP" "$TARGET" || finish FAIL install-failed
finish PASS installed
