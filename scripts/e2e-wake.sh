#!/bin/sh
# START_AI_HEADER
# MODULE: scripts/e2e-wake.sh
# PURPOSE: Wake-mailbox loopback acceptance (wake-mailbox task).
#          Builds the wake-e0 scenario binary into a separate CARGO_TARGET_DIR
#          (per fleet law), runs it on loopback zenoh: sender deposits a sealed
#          envelope to the relay mailbox while the recipient is down, the relay
#          sends an empty POST UnifiedPush (no content/room_id) to a mock push
#          gateway, the recipient wakes and catches up.
#          Prints "WAKE PASS" and "CATCHUP PASS" on success.
# PUBLIC_API: script (env: CARGO_TARGET_DIR override); acceptance:
#             sh scripts/e2e-wake.sh 2>&1 | tee /var/tmp/e314-wake.log;
#             grep -q 'WAKE PASS' /var/tmp/e314-wake.log &&
#             grep -q 'CATCHUP PASS' /var/tmp/e314-wake.log
# END_AI_HEADER
set -u
umask 077
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
. "$HERE/harness-guard.sh"

# Fleet law: scenaric binaries build into a separate CARGO_TARGET_DIR.
TGT=${WAKE_E0_TARGET_DIR:-/var/tmp/tgt-wake-e0}
mkdir -p "$TGT"

echo "e2e-wake: building wake-e0 into $TGT" >&2
if ! (cd "$REPO" && CARGO_TARGET_DIR="$TGT" cargo build -q --features cluster --bin matrix-hs) > "$TGT/wake-e0-build.log" 2>&1; then
    cat "$TGT/wake-e0-build.log" >&2
    echo "e2e-wake: FAIL build" >&2
    exit 1
fi

BIN="$TGT/debug/matrix-hs"
[ -x "$BIN" ] || { echo "e2e-wake: FAIL binary missing at $BIN" >&2; exit 1; }

echo "e2e-wake: running wake-e0 loopback scenario" >&2
MATRIX_HS_DATA_DIR="${WAKE_E0_DIR:-/var/tmp/wake-e0}" mrgd_harness_guard
"$BIN" probe wake-e0
RC=$?
if [ "$RC" = 0 ]; then
    echo "e2e-wake: OK"
else
    echo "e2e-wake: FAIL rc=$RC" >&2
    exit "$RC"
fi
