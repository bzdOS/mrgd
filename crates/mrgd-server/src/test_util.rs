// Test-only helpers for the inline `#[cfg(test)]` modules in this crate. The
// zenoh lock and the private-mesh opener stay in mrgd-core; re-exported so the
// old `crate::test_util::` paths keep working.

pub use mrgd_core::test_util::{
    assert_loopback_endpoint, free_loopback_addr, free_loopback_port, open_at, open_mesh,
    ZENOH_TEST_LOCK,
};

use std::sync::atomic::{AtomicU32, Ordering};

// unique_prefix:start
//   purpose: A key prefix that cannot collide with any other Zenoh participant.
//   input:  a human-readable base
//   output: base + "/run<pid>-<n>", n unique within this process
//   sideEffects: bumps a process-local counter
// unique_prefix:end
pub fn unique_prefix(base: &str) -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{base}/run{}-{}", std::process::id(), n)
}
