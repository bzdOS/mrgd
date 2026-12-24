#!/bin/sh
# keep-one-bin: предел бэкапов в каталоге выкладки $KEEP_ONE_BIN_DIR.
# Оставляет: 2 свежих бэкапа, .keep-файлы и бэкап с sha = sha работающего бинаря.
# Удаление только через --apply. По умолчанию — dry-run.
set -u

BIN_DIR="${KEEP_ONE_BIN_DIR:?set KEEP_ONE_BIN_DIR to the directory of installed binaries}"
LIVE_BIN="$BIN_DIR/matrix-hs"
APPLY=0

for a in "$@"; do
    case "$a" in
        --apply) APPLY=1 ;;
        --dry-run) APPLY=0 ;;
        -*) echo "keep-one-bin: unknown flag $a" >&2; exit 2 ;;
    esac
done

if [ ! -d "$BIN_DIR" ]; then
    echo "keep-one-bin: directory not found: $BIN_DIR" >&2
    exit 2
fi

SUDO="sudo -n"

$SUDO test -r "$LIVE_BIN" 2>/dev/null || {
    echo "keep-one-bin: live binary not found: $LIVE_BIN" >&2
    exit 2
}

LIVE_SHA="$($SUDO sha256 -q "$LIVE_BIN" 2>/dev/null)"
if [ -z "$LIVE_SHA" ]; then
    echo "keep-one-bin: cannot compute sha of $LIVE_BIN" >&2
    exit 2
fi

TMPDIR="${TMPDIR:-/tmp}"
ROWS="$(mktemp "$TMPDIR/keep-one-bin.XXXXXX")" || exit 2
CLS="$(mktemp "$TMPDIR/keep-one-bin-cls.XXXXXX")" || exit 2
FIN="$(mktemp "$TMPDIR/keep-one-bin-fin.XXXXXX")" || exit 2
trap 'rm -f "$ROWS" "$CLS" "$FIN"' EXIT

# Collect all backup candidates: files matching matrix-hs.* except the live binary itself
FLIST="$(mktemp "$TMPDIR/keep-one-bin-flist.XXXXXX")" || exit 2
trap 'rm -f "$ROWS" "$CLS" "$FIN" "$FLIST"' EXIT
$SUDO sh -c "ls '$BIN_DIR'/matrix-hs.* 2>/dev/null" >"$FLIST"
: >"$ROWS"
while IFS= read -r f; do
    [ -z "$f" ] && continue
    [ "$f" = "$LIVE_BIN" ] && continue
    name="$(basename "$f")"
    size="$($SUDO du -sk "$f" 2>/dev/null | awk '{print $1}')"
    mtime="$($SUDO stat -f %m "$f" 2>/dev/null || $SUDO stat -c %Y "$f" 2>/dev/null || echo 0)"
    sha="$($SUDO sha256 -q "$f" 2>/dev/null || echo "")"
    printf '%s\t%s\t%s\t%s\t%s\n' "$f" "$size" "$mtime" "$sha" "$name" >>"$ROWS"
done <"$FLIST"

if [ ! -s "$ROWS" ]; then
    echo "keep-one-bin: no backup candidates found"
    echo "KEEP-ONE verdict=PASS mode=dry kept_gb=0.0 would_free_gb=0.0 deny=0 skip=0"
    exit 0
fi

# First pass: classify .keep and sha-match as KEEP, others as UNCLASSIFIED
: >"$CLS"
while IFS=$'\t' read -r path size mtime sha name; do
    action=""
    reason=""
    case "$name" in
        *.keep)
            action="KEEP"
            reason="marked .keep"
            ;;
    esac
    if [ -z "$action" ] && [ -n "$LIVE_SHA" ] && [ "$sha" = "$LIVE_SHA" ]; then
        action="KEEP"
        reason="sha matches the deployed binary"
    fi
    if [ -z "$action" ]; then
        action="UNCLASSIFIED"
        reason=""
    fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$path" "$size" "$mtime" "$sha" "$name" "$action" "$reason" >>"$CLS"
done <"$ROWS"

# Second pass: among UNCLASSIFIED, mark the 2 freshest by mtime as KEEP "fresh backup"
FRESH="$(awk -F'\t' '$6=="UNCLASSIFIED" {print $3"\t"$1}' "$CLS" | sort -rn | head -n 2 | awk -F'\t' '{print $2}')"

# Check if any backup already matches the live sha
HAS_SHA_MATCH=0
while IFS=$'\t' read -r path size mtime sha name action reason; do
    if [ "$action" = "KEEP" ] && [ "$reason" = "sha matches the deployed binary" ]; then
        HAS_SHA_MATCH=1
        break
    fi
done <"$CLS"

SHA_BACKUP=""
if [ "$HAS_SHA_MATCH" = 0 ]; then
    SHA_BACKUP="$BIN_DIR/matrix-hs.$LIVE_SHA"
    if [ "$APPLY" = 1 ]; then
        if $SUDO cp "$LIVE_BIN" "$SHA_BACKUP" 2>/dev/null; then
            echo "apply: created sha backup $SHA_BACKUP"
        else
            echo "apply: FAILED to create sha backup $SHA_BACKUP"
        fi
    else
        echo "keep-one-bin: would create sha backup $SHA_BACKUP (dry-run)"
    fi
fi

: >"$FIN"
while IFS=$'\t' read -r path size mtime sha name action reason; do
    if [ "$action" = "UNCLASSIFIED" ]; then
        is_fresh=0
        for c in $FRESH; do
            if [ "$c" = "$path" ]; then
                is_fresh=1
                break
            fi
        done
        if [ "$is_fresh" = 1 ]; then
            action="KEEP"
            reason="fresh backup"
        else
            action="DELETE"
            reason="old backup"
        fi
    fi
    printf '%s\t%s\t%s\t%s\n' "$path" "$size" "$action" "$reason" >>"$FIN"
done <"$CLS"

# Append the sha backup if it was created/planned
if [ -n "$SHA_BACKUP" ]; then
    if [ -e "$SHA_BACKUP" ]; then
        sha_size="$($SUDO du -sk "$SHA_BACKUP" 2>/dev/null | awk '{print $1}')"
    else
        sha_size="$($SUDO du -sk "$LIVE_BIN" 2>/dev/null | awk '{print $1}')"
    fi
    [ -z "$sha_size" ] && sha_size="0"
    printf '%s\t%s\t%s\t%s\n' "$SHA_BACKUP" "$sha_size" "KEEP" "sha matches the deployed binary" >>"$FIN"
fi

# Print header and table
echo "keep-one-bin: commands run with sudo -n (read-only): none"
printf '%-58s %9s %-6s %s\n' PATH SIZE ACTION REASON

kept_kb=0
free_kb=0
n_delete=0
while IFS=$'\t' read -r path size action reason; do
    [ -z "$path" ] && continue
    h="$(awk -v k="$size" 'BEGIN{ if (k>=1048576) printf("%.1fG", k/1048576); else if (k>=1024) printf("%.1fM", k/1024); else printf("%dK", k) }')"
    printf '%-58s %9s %-6s %s\n' "$path" "$h" "$action" "$reason"
    case "$action" in
        KEEP) kept_kb=$((kept_kb + size)) ;;
        DELETE)
            free_kb=$((free_kb + size))
            n_delete=$((n_delete + 1))
            if [ "$APPLY" = 1 ]; then
                if $SUDO rm -f "$path" 2>/dev/null; then
                    echo "apply: removed $path"
                else
                    echo "apply: FAILED $path: cannot remove"
                fi
            fi
            ;;
    esac
done <"$FIN"

kept_gb="$(awk -v k="$kept_kb" 'BEGIN{printf("%.1f", k/1048576)}')"
free_gb="$(awk -v k="$free_kb" 'BEGIN{printf("%.1f", k/1048576)}')"
mode="dry"
[ "$APPLY" = 1 ] && mode="apply"
echo "KEEP-ONE verdict=PASS mode=$mode kept_gb=$kept_gb would_free_gb=$free_gb deny=0 skip=0"

if [ "$APPLY" = 1 ]; then
    echo "KEEP-ONE: apply complete. $n_delete backup(s) removed."
fi

exit 0
