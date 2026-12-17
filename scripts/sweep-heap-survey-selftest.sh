#!/bin/sh
# sweep-heap-survey-selftest.sh — regression self-test of the copy step of
# sweep-heap-survey.sh: a fixture source (root dir 0700, rooms/ 0700,
# rooms/state.db 0600, node_ed25519.key 0600) is copied by the script's own
# copy step (dummy bin, one no-op profile, --keep); no entry of the copy may
# be wider than its source entry (copy dir ≤0700, key ≤0600, no group/other
# bit anywhere). Prints: ls -la of the source (before) and of the source and
# the copy (after), one "name: source=<mode> copy=<mode> wider=<bits>" line
# per entry, then one verdict line: SWEEPSELFTEST verdict=PASS|FAIL ...
set -u

here=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
SWEEP="$here/scripts/sweep-heap-survey.sh"
tmp="$(mktemp -d "${SWEEPSELFTEST_TMP_ROOT:-${TMPDIR:-/tmp}}/sweep-selftest.XXXXXX")" || exit 1
trap 'rm -rf "$tmp"' EXIT

SRC="$tmp/src"
WORK="$tmp/work"
mkdir -p "$SRC/rooms" || exit 1
chmod 700 "$SRC" "$SRC/rooms" || exit 1
echo k >"$SRC/node_ed25519.key" || exit 1
chmod 600 "$SRC/node_ed25519.key" || exit 1
echo db >"$SRC/rooms/state.db" || exit 1
chmod 600 "$SRC/rooms/state.db" || exit 1

DUMMY=
for c in /usr/bin/true /bin/true; do
    if [ -x "$c" ]; then DUMMY=$c; break; fi
done
if [ -z "$DUMMY" ]; then
    echo "SWEEPSELFTEST verdict=FAIL no dummy bin" >&2
    exit 1
fi

echo "ls -la source (before copy):"
ls -la "$SRC"

if ! (cd "$tmp" && sh "$SWEEP" --src "$SRC" --bin "$DUMMY" --profiles 0 --work "$WORK" --keep) >"$tmp/run.log" 2>&1; then
    echo "SWEEPSELFTEST verdict=FAIL copy step rc nonzero"
    cat "$tmp/run.log"
    exit 1
fi

echo "ls -la source (after copy):"
ls -la "$SRC"
echo "ls -la copy (after copy):"
ls -la "$WORK"

# START_SWEEP_COPY_SELFTEST
# CONTRACT: mode_bits prints a path's permission bits in octal (GNU stat, else
# BSD stat). check_pair prints one named line
# "name: source=<mode> copy=<mode> wider=<bits> group_other=<bits>" and returns
# 0 only when the copy has no permission bit the source lacks and no
# group/other bit; entries and bad are bumped in the caller via globals.
mode_bits() {
    _mb=$(stat -c '%a' "$1" 2>/dev/null) || _mb=
    case $_mb in
    '' | *[!0-7]*) _mb=$(stat -f '%Lp' "$1" 2>/dev/null) ;;
    esac
    echo "$_mb"
}

check_pair() { # source copy
    _s=$(mode_bits "$1")
    _c=$(mode_bits "$2")
    if [ -z "$_s" ] || [ -z "$_c" ]; then
        echo "$2: source=$_s copy=$_c wider=na group_other=na"
        bad=$((bad + 1))
        return 1
    fi
    _w=$((0$_c & ~0$_s & 0777))
    _g=$((0$_c & 077))
    echo "$2: source=$_s copy=$_c wider=$_w group_other=$_g"
    entries=$((entries + 1))
    if [ "$_w" -ne 0 ] || [ "$_g" -ne 0 ]; then
        bad=$((bad + 1))
        return 1
    fi
    return 0
}
# END_SWEEP_COPY_SELFTEST

entries=0
bad=0
IFS='
'
for c in $(find "$WORK"); do
    check_pair "$SRC${c#"$WORK"}" "$c" || :
done
unset IFS

if [ -e "$WORK.tar" ]; then
    _t=$(mode_bits "$WORK.tar")
    _tg=$((0$_t & 077))
    echo "$WORK.tar: source=<none> copy=$_t wider=na group_other=$_tg"
    entries=$((entries + 1))
    [ "$_tg" -eq 0 ] || bad=$((bad + 1))
else
    echo "$WORK.tar: missing"
    bad=$((bad + 1))
fi

if [ "$entries" -eq 0 ] || [ "$bad" -ne 0 ]; then
    echo "SWEEPSELFTEST verdict=FAIL entries=$entries bad=$bad"
    exit 1
fi
echo "SWEEPSELFTEST verdict=PASS entries=$entries bad=0"
