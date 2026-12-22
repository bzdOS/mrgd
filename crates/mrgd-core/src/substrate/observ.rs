// START_AI_HEADER
// MODULE: mrgd/src/observ.rs
// PURPOSE: Lightweight structured observability emitter for the CRDT data-plane.
//          Emits single-line structured events to stderr, gated by the MRGD_OBSERV
//          environment variable.  Zero allocation / zero overhead when disabled.
//          Events are keyed by a content hash (first 8 hex chars of FNV-1a-64) so
//          that a publish on node A can be correlated with a receive on node B.
//
//          Design invariants:
//            - MRGD_OBSERV unset or empty → `enabled()` returns false (OnceLock, checked once).
//            - All emit calls return immediately when !enabled() with NO heap allocation.
//            - emit() prints ONE line: "OBSERV <event> node=<id> <k=v...> mono=<millis> wall=<unix_secs>".
//            - mono is milliseconds since process start; wall is the UTC unix epoch second —
//              together they bind a relative order to an absolute instant.
//            - content_id() is a pure function of the bytes: same bytes → same id on any node.
//            - No external crates; no unsafe; no unwrap() outside the OnceLock init helper.
//
// INTENT: Observability increment to diagnose CRDT data-plane publish/receive issues.
//
// DEPENDENCIES: std only
// PUBLIC_API: enabled, emit, content_id, stamp, wall_format!, wall_eprintln!, wall_println!
// END_AI_HEADER

use std::sync::OnceLock;
use std::time::Instant;

// ── Gate ─────────────────────────────────────────────────────────────────────

// enabled:start
//   purpose: Return true iff MRGD_OBSERV is set to a non-empty value.
//            Result is cached in a OnceLock so the env lookup happens at most once
//            per process.  This makes every call in the hot path a single atomic
//            load — no heap, no syscall.
//   input:  none (reads MRGD_OBSERV env at first call)
//   output: bool
//   sideEffects: reads MRGD_OBSERV env once on first invocation; cached thereafter
// enabled:end
pub fn enabled() -> bool {
    static GATE: OnceLock<bool> = OnceLock::new();
    *GATE.get_or_init(|| {
        std::env::var("MRGD_OBSERV")
            .map(|v| !v.is_empty())
            .unwrap_or(false)
    })
}

// ── Monotonic clock ───────────────────────────────────────────────────────────

// mono_millis:start
//   purpose: Return milliseconds since process start as a u64.
//            Used as the `mono` field in emitted lines — gives relative ordering
//            within a single node's log without relying on wall clock.
//   input:  none
//   output: u64 milliseconds since first call (process start proxy)
//   sideEffects: initialises start Instant on first call (OnceLock)
// mono_millis:end
pub(crate) fn mono_millis() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    let start = START.get_or_init(Instant::now);
    start.elapsed().as_millis() as u64
}

// ── Wall clock ──────────────────────────────────────────────────────────────────

// wall_unix_secs:start
//   purpose: Return the current UTC unix epoch second as a u64.
//            Emitted next to `mono` so a process-start-relative order can be tied to
//            an absolute instant — the wall second is what lets events from two nodes
//            or two processes be put on one timeline.
//   input:  none
//   output: u64 seconds since the unix epoch
//   sideEffects: reads the system clock (std::time::SystemTime); no caching
// wall_unix_secs:end
pub fn wall_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

// ── Wall mark on log lines ──────────────────────────────────────────────────────

// stamp:start
//   purpose: The one place a log line gets its absolute time: append
//            " wall=<unix_secs>" so lines of one log, or of two nodes, can be put
//            on a timeline after an incident.
//   input:  line — the rendered line, no trailing newline
//   output: String "<line> wall=<unix_secs>"
//   sideEffects: reads the system clock
// stamp:end
pub fn stamp(line: impl std::fmt::Display) -> String {
    format!("{line} wall={}", wall_unix_secs())
}

/// `format!` for a log line: the rendered line carries its wall mark.
#[macro_export]
macro_rules! wall_format {
    ($($arg:tt)*) => {
        $crate::substrate::observ::stamp(format_args!($($arg)*))
    };
}

/// `eprintln!` for a server log line: same arguments, plus the wall mark.
#[macro_export]
macro_rules! wall_eprintln {
    ($($arg:tt)*) => {
        eprintln!("{}", $crate::wall_format!($($arg)*))
    };
}

/// `println!` for a server log line: same arguments, plus the wall mark.
#[macro_export]
macro_rules! wall_println {
    ($($arg:tt)*) => {
        println!("{}", $crate::wall_format!($($arg)*))
    };
}

// ── Node identity ─────────────────────────────────────────────────────────────

// node_id:start
//   purpose: Return the node identifier for this process.
//            Reads MRGD_NODE_ID first; falls back to MATRIX_HS_NODE_ID
//            (matrix-hs sets this early in main); falls back to "?".
//            Cached in a OnceLock.
//   input:  none
//   output: &'static str
//   sideEffects: reads env vars once on first call
// node_id:end
fn node_id() -> &'static str {
    static ID: OnceLock<String> = OnceLock::new();
    ID.get_or_init(|| {
        std::env::var("MRGD_NODE_ID")
            .or_else(|_| std::env::var("MATRIX_HS_NODE_ID"))
            .unwrap_or_else(|_| "?".to_string())
    })
    .as_str()
}

// ── Emitter ───────────────────────────────────────────────────────────────────

// emit:start
//   purpose: Write ONE structured line to stderr if observability is enabled.
//            Format: "OBSERV <event> node=<id> <k=v ...> mono=<millis> wall=<unix_secs>"
//            All k=v pairs are joined with spaces on a single line so the output
//            is grep-friendly (each event == one line, no multi-line blobs).
//            Returns immediately (no-op) when !enabled() — callers should also
//            guard with `if observ::enabled() { ... }` to skip building field
//            strings in the hot path.
//   input:  event  — short dot-separated event name (e.g. "crdt.publish")
//           fields — slice of (key, value) string pairs
//   output: none
//   sideEffects: writes one line to stderr when enabled
// emit:end
pub fn emit(event: &str, fields: &[(&str, &str)]) {
    if !enabled() {
        return;
    }
    eprintln!("{}", event_line(event, fields));
}

// event_line:start
//   purpose: Render the line emit() prints.
//   input:  event, fields — as for emit()
//   output: "OBSERV <event> node=<id> <k=v ...> mono=<millis> wall=<unix_secs>"
//   sideEffects: reads the clocks and, once, the node id env
// event_line:end
fn event_line(event: &str, fields: &[(&str, &str)]) -> String {
    let mut buf = String::with_capacity(256);
    buf.push_str("OBSERV ");
    buf.push_str(event);
    buf.push_str(" node=");
    buf.push_str(node_id());
    for (k, v) in fields {
        buf.push(' ');
        buf.push_str(k);
        buf.push('=');
        buf.push_str(v);
    }
    buf.push_str(" mono=");
    buf.push_str(&mono_millis().to_string());
    stamp(buf)
}

// ── Content identifier ─────────────────────────────────────────────────────────

// content_id:start
//   purpose: Produce a short, stable content-address for a byte slice.
//            Uses FNV-1a-64 hash.
//            Returns the first 8 hex characters of the 64-bit hash (32-bit of
//            entropy — sufficient for cross-node correlation in debug sessions).
//            Deterministic: same bytes → same id on any node.
//   input:  bytes — byte slice to hash (the serialised CRDT delta blob)
//   output: String of exactly 8 lowercase hex characters
//   sideEffects: none
// content_id:end
pub fn content_id(bytes: &[u8]) -> String {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut h: u64 = OFFSET;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(PRIME);
    }
    format!("{:08x}", (h >> 32) as u32)
}

// ═══════════════════════════════════════════════════════════════════════════════
// Tests
// ═══════════════════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    // content_id:stable:start
    //   purpose: Same bytes always yield the same id (deterministic hash).
    //   input:  two identical calls
    //   output: equal strings
    //   sideEffects: none
    // content_id:stable:end
    #[test]
    fn content_id_stable_same_bytes() {
        let id1 = content_id(b"hello, mrgd CRDT");
        let id2 = content_id(b"hello, mrgd CRDT");
        assert_eq!(id1, id2, "same bytes must produce same id");
        assert_eq!(id1.len(), 8, "id must be exactly 8 hex chars");
    }

    // content_id:differs:start
    //   purpose: Different bytes yield different ids.
    //   input:  two distinct byte slices
    //   output: different strings (with overwhelming probability)
    //   sideEffects: none
    // content_id:differs:end
    #[test]
    fn content_id_differs_for_different_bytes() {
        let id1 = content_id(b"payload-A");
        let id2 = content_id(b"payload-B");
        assert_ne!(id1, id2, "different bytes should produce different ids");
    }

    // content_id:empty:start
    //   purpose: Empty slice produces a stable id (the FNV offset basis).
    //   input:  empty slice, called twice
    //   output: same 8-char string both times
    //   sideEffects: none
    // content_id:empty:end
    #[test]
    fn content_id_empty_is_stable() {
        let id1 = content_id(b"");
        let id2 = content_id(b"");
        assert_eq!(id1, id2);
        assert_eq!(id1.len(), 8);
    }

    // enabled_gate:start
    //   purpose: enabled() is a bool that is consistent with process env.
    //   input:  none
    //   output: bool (value depends on test environment)
    //   sideEffects: none
    // enabled_gate:end
    #[test]
    fn enabled_returns_bool_without_panic() {
        let _ = enabled();
        let v1 = enabled();
        let v2 = enabled();
        assert_eq!(v1, v2, "enabled() must be idempotent");
    }

    // emit_noop_when_disabled:start
    //   purpose: emit() returns without writing when observability is disabled.
    //   input:  call emit() regardless of gate
    //   output: no panic
    //   sideEffects: may write to stderr if MRGD_OBSERV is set in test env
    // emit_noop_when_disabled:end
    #[test]
    fn emit_does_not_panic() {
        emit(
            "crdt.test",
            &[("key", "test/crdt/test"), ("id", "ab12cd34")],
        );
    }

    // mono_millis:non_decreasing:start
    //   purpose: mono_millis() is non-decreasing across two calls.
    //   input:  two consecutive calls
    //   output: second >= first
    //   sideEffects: none
    // mono_millis:non_decreasing:end
    #[test]
    fn mono_millis_non_decreasing() {
        let t1 = mono_millis();
        let t2 = mono_millis();
        assert!(t2 >= t1, "mono_millis must be non-decreasing");
    }

    // wall_unix_secs_test:start
    //   purpose: wall_unix_secs() returns a unix epoch second in the plausible era.
    //   input:  none
    //   output: u64 seconds since the unix epoch, within [1.5e9, 4e9]
    //   sideEffects: none
    // wall_unix_secs_test:end
    #[test]
    fn wall_unix_secs_is_unix_epoch_seconds() {
        let w = wall_unix_secs();
        assert!(w > 1_500_000_000 && w < 4_000_000_000, "wall_unix_secs must be a unix epoch second: {w}");
    }

    // observ_wall_tests:start
    //   purpose: Every line format of this module ends in " wall=<unix_secs>".
    //   input:  stamp, wall_format!, event_line
    //   output: assertions on the rendered suffix
    //   sideEffects: none
    // observ_wall_tests:end
    fn assert_wall(line: &str, body: &str) {
        let (head, wall) = line.rsplit_once(" wall=").expect("line has a wall mark");
        assert!(head.starts_with(body), "body kept: {line}");
        let w: u64 = wall.parse().expect("wall is a number");
        assert!(w > 1_500_000_000 && w <= wall_unix_secs(), "wall is now: {line}");
    }

    #[test]
    fn observ_wall_stamp_and_format() {
        assert_wall(&stamp("[matrix-hs] hubd-bridge: x"), "[matrix-hs] hubd-bridge: x");
        let label = "full";
        assert_wall(
            &crate::wall_format!("[matrix-hs] replic progress [{label}]: rooms={}", 3),
            "[matrix-hs] replic progress [full]: rooms=3",
        );
        assert_wall(
            &crate::wall_format!("cluster mode: {label}: {} room(s) answered", 1),
            "cluster mode: full: 1 room(s) answered",
        );
    }

    #[test]
    fn observ_wall_event_line_keeps_mono() {
        let line = event_line("crdt.test", &[("id", "ab12cd34")]);
        assert_wall(&line, "OBSERV crdt.test node=");
        assert!(line.contains(" id=ab12cd34 mono="), "{line}");
    }
}
