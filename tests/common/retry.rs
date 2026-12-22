// START_AI_HEADER
// MODULE: tests/common/retry.rs
// PURPOSE: One deadline loop for setup/probe requests in the integration tests: repeat the
//          ATTEMPT (never the read timeout of a single attempt) until it yields a value, with
//          the wait_up pattern (30 s deadline, 100 ms step). The panic and the last-error
//          variants share this loop, so tests/ has one retry semantics, not a variant per file.
// DEPENDENCIES: std
// PUBLIC_API: DEADLINE, STEP, retry_until, retry, retry_result
// END_AI_HEADER

// Each test binary includes this module separately and uses only the variants it
// needs; an item unused by one binary is not dead.
#![allow(dead_code)]

use std::time::{Duration, Instant};

// The wait_up pattern: a setup/probe request gets 30 s and is retried every 100 ms.
pub const DEADLINE: Duration = Duration::from_secs(30);
pub const STEP: Duration = Duration::from_millis(100);

// START_RETRY_LOOP
// CONTRACT: retry_until calls `attempt` until it returns Some, or DEADLINE passes (None).
//           Between attempts it sleeps STEP. It never changes the read timeout of one
//           attempt: the caller's request keeps its own timeout.
pub fn retry_until<T>(mut attempt: impl FnMut() -> Option<T>) -> Option<T> {
    let t0 = Instant::now();
    loop {
        if let Some(v) = attempt() {
            return Some(v);
        }
        if t0.elapsed() >= DEADLINE {
            return None;
        }
        std::thread::sleep(STEP);
    }
}
// END_RETRY_LOOP

// retry: retry_until, panicking with the step's name when the deadline passes.
pub fn retry<T>(what: &str, attempt: impl FnMut() -> Option<T>) -> T {
    retry_until(attempt).unwrap_or_else(|| panic!("{what}: no valid answer within {DEADLINE:?}"))
}

// retry_result: the same loop for a fallible ATTEMPT; at the deadline the attempt's own
// last error is returned, for helpers that report the last response instead of panicking.
pub fn retry_result<T, E>(mut attempt: impl FnMut() -> Result<T, E>) -> Result<T, E> {
    let mut last: Option<E> = None;
    let out = retry_until(|| match attempt() {
        Ok(v) => Some(Ok(v)),
        Err(e) => {
            last = Some(e);
            None
        }
    });
    match out {
        Some(r) => r,
        None => Err(last.expect("retry_result: the attempt never ran")),
    }
}
