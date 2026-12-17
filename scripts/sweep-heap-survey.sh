#!/bin/sh
# sweep-heap-survey.sh — heap-survey cap sweep over a copy of node data, with a residue guard.
#
# WHAT IT IS. Runs `matrix-hs probe heap-survey` once per RAM-window profile on a COPY of
# node data (read-only on the copy; no live node touched), writes the raw results and a
# verdict table, and then removes the copy and its tarball in the SAME run.
#
# WHY THE GUARD. A production-sized sweep copy is ~2 GB and its tarball as much again: an
# unguarded run left 4.5 GB behind in a slot and the next run would have piled up another
# 4.5 GB. The residue is removed only AFTER the verdict is written, so a sweep that dies
# early can still be read from its data; the removal line carries the sizes and the df
# before/after, so the disk acceptance is checkable from the log alone.
#
# Usage:
#   scripts/sweep-heap-survey.sh --src DIR [--bin PATH] [--profiles "N ..."] \
#                                [--work DIR] [--src-user NAME] [--keep] [--no-tar]
#
# --src is required (or SWEEP_SRC): the node data directory to copy.
# Defaults: --bin matrix-hs (a PATH name or an absolute path), --profiles
# "0 64 128 256", --work $PWD/.sweep-data, artifacts
# $PWD/sweep-heap-survey.results.txt and $PWD/sweep-heap-survey.verdict.txt.
# The source is copied without its media/ directory (the survey does not read media).
# --src-user reads the source through `sudo -n -u NAME` (the node data may belong to the
# service user); --keep keeps the residue on purpose for a debug run; --no-tar skips the
# tarball and only the directory is made and removed.
#
# Exit: the last nonzero profile rc, or the first setup error.
set -u
umask 077

SRC=${SWEEP_SRC:-}
BIN=${SWEEP_BIN:-matrix-hs}
PROFILES="0 64 128 256"
WORK=$PWD/.sweep-data
SRC_USER=
KEEP=0
MAKE_TAR=1

while [ $# -gt 0 ]; do
    case $1 in
    --src) SRC=$2; shift 2 ;;
    --bin) BIN=$2; shift 2 ;;
    --profiles) PROFILES=$2; shift 2 ;;
    --work) WORK=$2; shift 2 ;;
    --src-user) SRC_USER=$2; shift 2 ;;
    --keep) KEEP=1; shift ;;
    --no-tar) MAKE_TAR=0; shift ;;
    -h | --help)
        sed -n '2,/^set -u/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'
        exit 0
        ;;
    *)
        echo "sweep-heap-survey: unknown option $1" >&2
        exit 2
        ;;
    esac
done

TARBALL=$WORK.tar
OUT=$PWD/sweep-heap-survey.results.txt
VERDICT=$PWD/sweep-heap-survey.verdict.txt

df_kb() { df -k "$1" | awk 'NR == 2 { print $4 }'; }
kin() { du -sk "$1" | awk '{ print $1 }'; }

# START_SWEEP_RESIDUE_GUARD
# CONTRACT: residue_kb prints the KiB held by the tarball and the copy (0 when absent).
residue_kb() {
    _kb=0
    if [ -e "$TARBALL" ]; then _kb=$((_kb + $(kin "$TARBALL"))); fi
    if [ -d "$WORK" ]; then _kb=$((_kb + $(kin "$WORK"))); fi
    echo "$_kb"
}

# CONTRACT: sweep_residue_guard removes the tarball and the copy AFTER the verdict was
# written to the log, and prints one line with the freed KiB and the df before/after.
# --keep leaves them on purpose and says so. Called from the EXIT trap, so the removal
# line is always the last line of the run's log, never before the verdict.
sweep_residue_guard() {
    if [ ! -e "$TARBALL" ] && [ ! -d "$WORK" ]; then return 0; fi
    if [ "$KEEP" -eq 1 ]; then
        echo "residue kept on purpose (--keep): $TARBALL + $WORK, $(residue_kb) KiB"
        return 0
    fi
    _kb=$(residue_kb)
    _df_before=$(df_kb "$PWD")
    rm -rf "$TARBALL" "$WORK"
    _df_after=$(df_kb "$PWD")
    echo "residue removed after verdict: $TARBALL + $WORK = $_kb KiB freed; df $_df_before -> $_df_after KiB avail (delta $((_df_after - _df_before)) KiB)"
}
# END_SWEEP_RESIDUE_GUARD

VERDICT_WRITTEN=0
on_exit() {
    _rc=$?
    if [ "$VERDICT_WRITTEN" -eq 0 ]; then
        echo "verdict: run ended before the verdict table (rc=$_rc)"
    fi
    sweep_residue_guard
    exit "$_rc"
}
trap on_exit EXIT

# CONTRACT: prepare_copy fills $WORK from $SRC without media/; an existing copy is reused.
prepare_copy() {
    if [ -d "$WORK/rooms" ]; then
        echo "copy: reusing $WORK ($(kin "$WORK") KiB)"
        return 0
    fi
    mkdir -p "$WORK" || return 1
    echo "copy: $SRC -> $WORK (without media/) start $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    if [ -n "$SRC_USER" ]; then
        sudo -n -u "$SRC_USER" tar -C "$SRC" -cf - --exclude media . | (cd "$WORK" && tar -xf -)
    else
        (cd "$SRC" && tar -cf - --exclude media .) | (cd "$WORK" && tar -xf -)
    fi
    if [ ! -d "$WORK/rooms" ]; then
        echo "copy: failed, no $WORK/rooms" >&2
        return 1
    fi
    echo "copy: done $(kin "$WORK") KiB"
}

# CONTRACT: make_tar snapshots the copy into $TARBALL (skipped with --no-tar).
make_tar() {
    if [ "$MAKE_TAR" -ne 1 ]; then
        echo "tar: skipped (--no-tar)"
        return 0
    fi
    echo "tar: $TARBALL start $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    tar -cf "$TARBALL" -C "$WORK" . || return 1
    echo "tar: done $(kin "$TARBALL") KiB"
}

# CONTRACT: run_profiles runs every profile into $OUT and returns the last nonzero rc.
run_profiles() {
    {
        echo "# heap-survey cap sweep, $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "# BIN=$BIN sha256=$(sha256sum "$BIN" | cut -d' ' -f1)"
        echo "# DATA=$WORK (copy of $SRC, media excluded)"
        echo "# CMD: MATRIX_HS_TIMELINE_MAX_EVENTS=2000 MATRIX_HS_REDACTIONS_MAX_ENTRIES=10000 MATRIX_HS_ROOMLOG_RAM_WINDOW=N $BIN probe heap-survey $WORK ram_window=N"
    } >"$OUT"
    _rc_all=0
    for N in $PROFILES; do
        echo "=== N=$N start $(date -u +%Y-%m-%dT%H:%M:%SZ)" >>"$OUT"
        MATRIX_HS_TIMELINE_MAX_EVENTS=2000 \
            MATRIX_HS_REDACTIONS_MAX_ENTRIES=10000 \
            MATRIX_HS_ROOMLOG_RAM_WINDOW=$N \
            "$BIN" probe heap-survey "$WORK" "ram_window=$N" >>"$OUT" 2>&1
        _rc=$?
        [ "$_rc" -eq 0 ] || _rc_all=$_rc
        echo "=== N=$N rc=$_rc" >>"$OUT"
        echo "profile N=$N rc=$_rc"
    done
    echo "SWEEP_RC=$_rc_all" >>"$OUT"
    return "$_rc_all"
}

# START_SWEEP_VERDICT
# CONTRACT: write_verdict turns $OUT into the profile table (structural MB, peak RSS,
# RoomLog MB, rc) and writes it to $VERDICT and to the log; VERDICT_WRITTEN flips only
# after both writes, so the guard can tell a finished run from an interrupted one.
write_verdict() {
    {
        echo "# heap-survey verdict, $(date -u +%Y-%m-%dT%H:%M:%SZ)"
        echo "# BIN=$BIN sha256=$(sha256sum "$BIN" | cut -d' ' -f1)"
        echo "# N    SUM_STRUCTURAL_MB  PEAK_RSS_MB  RoomLog_MB  rc"
        awk '
            /^=== N=[0-9]+ start/ { n = $2; sub("N=", "", n); sum = "na"; peak = "na"; rl = "na"; next }
            /^=== N=[0-9]+ rc=/ { rc = $3; sub("rc=", "", rc); printf "%-4s %-17s %-11s %-10s %s\n", n, sum, peak, rl, rc; next }
            $1 == "SUM_STRUCTURAL" { sum = $NF }
            $1 == "PEAK_RSS_MB" { peak = $NF }
            $1 == "RoomLog" && rl == "na" { rl = $NF }
        ' "$OUT"
    } >"$VERDICT"
    while IFS= read -r _line; do echo "$_line"; done <"$VERDICT"
    VERDICT_WRITTEN=1
    echo "verdict: $VERDICT"
}
# END_SWEEP_VERDICT

[ -n "$SRC" ] || {
    echo "sweep-heap-survey: no source, pass --src DIR or SWEEP_SRC" >&2
    exit 2
}
if [ ! -x "$BIN" ]; then
    BIN=$(command -v "$BIN") || {
        echo "sweep-heap-survey: BIN not found: $BIN" >&2
        exit 1
    }
fi

echo "df: $(df_kb "$PWD") KiB available before"
prepare_copy || exit 1
make_tar || exit 1
run_profiles
_rc=$?
write_verdict
exit "$_rc"
