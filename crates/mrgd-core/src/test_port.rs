// START_AI_HEADER
// MODULE: mrgd-core/src/test_port.rs
// PURPOSE: A loopback port for a test that has to name it before something else
//          binds it. Taken from below the kernel's ephemeral range: a port from
//          bind(0) can be handed to any outgoing connection or port-0 listener
//          on the host between the probe and the bind.
// PUBLIC_API: free_loopback_port
// DEPENDENCIES: std
// END_AI_HEADER

use std::sync::atomic::{AtomicU32, Ordering};

const FIRST: u32 = 20_000;
const COUNT: u32 = 12_000;

// free_loopback_port:start
//   purpose: The next port nothing listens on. No two calls in a process get the
//            same one, and processes start at different places. Another process
//            can still take it by naming it.
//   input:  none
//   output: u16 in 20000..32000
//   sideEffects: binds and immediately releases a loopback port
// free_loopback_port:end
pub fn free_loopback_port() -> u16 {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    for _ in 0..COUNT {
        let step = NEXT.fetch_add(1, Ordering::Relaxed);
        let port = (FIRST + (std::process::id().wrapping_mul(131).wrapping_add(step)) % COUNT) as u16;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    panic!("no free loopback port in {FIRST}..{}", FIRST + COUNT);
}
