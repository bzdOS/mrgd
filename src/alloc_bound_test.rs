// START_AI_HEADER
// MODULE: matrix-hs/src/alloc_bound_test.rs
// PURPOSE: Guards for alloc_bound: the "do not retain address space" policy must
//          actually reach jemalloc, and a transient allocation peak must leave
//          no retained address space behind. Both tests are FreeBSD-gated
//          because they read jemalloc's own counters, which exist only there.
// DEPENDENCIES: alloc_bound, libc (mallctl)
// END_AI_HEADER

#[cfg(target_os = "freebsd")]
use super::alloc_bound;

// retained_bytes:start
//   purpose: Read jemalloc's stats.retained through mallctl, renewing the epoch
//            first so the cached snapshot is not returned.
//   input:  none
//   output: u64 bytes retained, 0 when the counter is unavailable
//   sideEffects: none
// retained_bytes:end
#[cfg(target_os = "freebsd")]
fn retained_bytes() -> u64 {
    use std::os::raw::c_void;
    let name = |n: &str| std::ffi::CString::new(n).expect("mallctl name");
    unsafe {
        let epoch: u64 = 1;
        if libc::mallctl(
            name("epoch").as_ptr(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &epoch as *const u64 as *mut c_void,
            std::mem::size_of::<u64>(),
        ) != 0
        {
            return 0;
        }
        let mut out: u64 = 0;
        let mut len = std::mem::size_of::<u64>();
        if libc::mallctl(
            name("stats.retained").as_ptr(),
            &mut out as *mut u64 as *mut c_void,
            &mut len,
            std::ptr::null_mut(),
            0,
        ) != 0
        {
            return 0;
        }
        out
    }
}

// alloc_retain_policy_is_off:start
//   purpose: The virtual footprint is only bounded if jemalloc really runs with
//            retain:false; Some(true) (policy ignored) or None (not jemalloc)
//            means the whole mechanism silently stopped working.
//   input:  none
//   output: none
//   sideEffects: none
// alloc_retain_policy_is_off:end
#[test]
#[cfg(target_os = "freebsd")]
fn alloc_retain_policy_is_off() {
    assert_eq!(
        alloc_bound::retain_opt(),
        Some(false),
        "jemalloc must run with retain:false from the malloc_conf symbol; \
         Some(true)/None means address space stays reserved after every peak again"
    );
}

// alloc_bound_child:start
//   purpose: Child-process half of transient_peak_returns_virtual_footprint:
//            hold a 256 MiB peak, drop it, release, and print the retained size
//            afterwards. Returns immediately when the variable is unset, so an
//            ordinary suite run does nothing here.
//   input:  MRGD_ALLOC_BOUND_CHILD=1
//   output: ALLOC_BOUND_RETAINED_KB=<n> ALLOC_BOUND_DURING_KB=<n> on stderr
//   sideEffects: allocates and frees 256 MiB
// alloc_bound_child:end
#[test]
#[cfg(target_os = "freebsd")]
fn alloc_bound_child() {
    if std::env::var_os("MRGD_ALLOC_BOUND_CHILD").is_none() {
        return;
    }
    // vec![v; n] writes every byte, so the peak is touched, not just reserved.
    let peak: Vec<Vec<u8>> = (0..256).map(|i| vec![i as u8; 1 << 20]).collect();
    let during = retained_bytes();
    drop(peak);
    alloc_bound::release_retained_extents();
    eprintln!(
        "ALLOC_BOUND_RETAINED_KB={} ALLOC_BOUND_DURING_KB={}",
        retained_bytes() / 1024,
        during / 1024
    );
}

// transient_peak_returns_virtual_footprint:start
//   purpose: With the policy in place a 256 MiB peak must be gone from the
//            retained pool once it is freed and released; without it the pool
//            keeps the whole peak (measured 609 MiB retained after a 512 MiB
//            peak on the default policy). Runs in a child process so the test
//            harness's own allocations cannot pollute the counter.
//   input:  none
//   output: none
//   sideEffects: spawns the test binary once as a child
// transient_peak_returns_virtual_footprint:end
#[test]
#[cfg(target_os = "freebsd")]
fn transient_peak_returns_virtual_footprint() {
    if std::env::var_os("MRGD_ALLOC_BOUND_CHILD").is_some() {
        return; // this is the child invocation; alloc_bound_child does the work
    }
    let exe = std::env::current_exe().expect("current_exe");
    let out = std::process::Command::new(exe)
        .args(["alloc_bound_child", "--nocapture", "--test-threads=1"])
        .env("MRGD_ALLOC_BOUND_CHILD", "1")
        .output()
        .expect("spawn alloc-bound child");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let kb: u64 = text
        .lines()
        .find_map(|l| l.strip_prefix("ALLOC_BOUND_RETAINED_KB="))
        .and_then(|v| v.split_whitespace().next())
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("child printed no retained measurement:\n{text}"));
    assert!(
        kb < 16 * 1024,
        "after a 256 MiB transient peak the allocator still retains {kb} KiB of address \
         space (bound 16384 KiB): retain:false must return it"
    );
}
