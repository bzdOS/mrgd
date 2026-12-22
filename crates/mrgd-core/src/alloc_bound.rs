// START_AI_HEADER
// MODULE: matrix-hs/src/alloc_bound.rs
// PURPOSE: Bound the process's VIRTUAL footprint: address space used by a
//          transient allocation peak must go back to the OS instead of staying
//          in the allocator's retained pool for the life of the process.
//
// WHY THIS EXISTS, and why it is not a cap on the data. The stand held 7.7 GiB
// of anonymous swap-backed mappings with under 0.5 GiB resident: the virtual
// side kept everything it had ever touched, while RSS fell. That is jemalloc's
// retained pool (FreeBSD libc's jemalloc defaults to retain:true): a purged
// extent keeps its address space, and on FreeBSD the purge marks pages free
// without returning the swap behind them, so the virtual growth is exactly the
// swap growth (measured 1:1 on the stand). The live structures are bounded
// separately (timeline, RoomLog, redactions caps); this module bounds what the
// ALLOCATOR holds on top of them, and it does so for every allocation site at
// once instead of per caller.
//
// MEASURED ON THIS PLATFORM before writing it (C, same libc jemalloc): the
// default process, after allocating and freeing a 512 MiB peak, reports
// stats.retained = 609 MiB; the same program with the malloc_conf symbol below
// reports stats.retained = 0 and stats.mapped back at its 16 MiB baseline after
// arena.0.purge. opt.retain reads 1 by default and 0 with the symbol.
//
// DEPENDENCIES: libc (mallctl) — FreeBSD only: there jemalloc ships inside the
//          platform libc. On other platforms libc has no mallctl, so the
//          mallctl calls below compile only under target_os = "freebsd" and
//          the module keeps its documented "not jemalloc" behaviour:
//          retain_opt() -> None, release_retained_extents() -> nothing to
//          flush or purge. The malloc_conf policy symbol and the persist
//          callers stay platform-independent: one path on every platform.
// PUBLIC_API: release_retained_extents, retain_opt
// END_AI_HEADER

#[cfg(target_os = "freebsd")]
use std::os::raw::c_void;

// malloc_conf_retain_false:start
//   purpose: Hand the process allocator the policy "do not retain address
//            space". jemalloc reads the `malloc_conf` symbol of the main
//            program at init, before main() runs: with retain:false an extent
//            is unmapped once it is purged, instead of being kept in the
//            retained pool forever. Nothing else is tuned here: the default
//            decay still applies, so a peak is released within the decay
//            interval, or immediately by release_retained_extents().
//   input:  none
//   output: none
//   sideEffects: whole-process allocator policy, read before main()
// malloc_conf_retain_false:end
const MALLOC_CONF: &[u8] = b"retain:false\0";

/// The `const char *` jemalloc expects to find at the `malloc_conf` symbol.
#[repr(transparent)]
pub struct MallocConfPtr(*const u8);
// SAFETY: the pointee is an immutable NUL-terminated byte string in static
// storage; the pointer itself is never written.
unsafe impl Sync for MallocConfPtr {}

// `used` keeps the section through --gc-sections; `no_mangle` gives it the name
// jemalloc looks up. release_retained_extents also references it, so a linker
// that ignores `used` still cannot drop it.
#[used]
#[no_mangle]
pub static malloc_conf: MallocConfPtr = MallocConfPtr(MALLOC_CONF.as_ptr());

// retain_opt:start
//   purpose: Read the allocator's effective opt.retain, so "the policy did not
//            reach jemalloc" is a visible fact instead of a silent no-op.
//   input:  none
//   output: Some(true) = retaining address space, Some(false) = not,
//           None = this allocator has no such option (not jemalloc)
//   sideEffects: none
// retain_opt:end
pub fn retain_opt() -> Option<bool> {
    #[cfg(not(target_os = "freebsd"))]
    {
        // libc here is not jemalloc: no mallctl, no opt.retain.
        return None;
    }

    #[cfg(target_os = "freebsd")]
    {
        let name = std::ffi::CString::new("opt.retain").ok()?;
        // opt.retain is a C bool: one byte.
        let mut out: u8 = 0;
        let mut len = std::mem::size_of::<u8>();
        // SAFETY: name is NUL-terminated; out/len describe one writable byte, which
        // is the size of the option's value type.
        let rc = unsafe {
            libc::mallctl(
                name.as_ptr(),
                &mut out as *mut u8 as *mut c_void,
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc != 0 {
            return None;
        }
        return Some(out != 0);
    }
}

// release_retained_extents:start
//   purpose: Give the address space of a finished peak back now: flush this
//            thread's cache and force every arena to purge its unused pages, so
//            with retain:false they are unmapped at once instead of on the next
//            decay tick. Called after room replay, the process's largest
//            transient peak.
//   input:  none
//   output: none
//   sideEffects: mallctl writes; drops this thread's cached pages and purges arenas
// release_retained_extents:end
pub fn release_retained_extents() {
    // Keep the policy symbol reachable for the linker even where `used` is ignored.
    let _policy = &malloc_conf;
    static WARNED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    if retain_opt() == Some(true) {
        WARNED.get_or_init(|| {
            crate::wall_eprintln!(
                "[matrix-hs] alloc-bound: opt.retain is true — the malloc_conf policy did not \
                 reach jemalloc; address space will stay reserved after peaks"
            );
        });
    }
    let _ = mallctl_noarg("thread.tcache.flush");
    // Arenas are numbered contiguously from zero; the first missing one ends the walk.
    for i in 0..64 {
        if !mallctl_noarg(&format!("arena.{i}.purge")) {
            break;
        }
    }
}

fn mallctl_noarg(name: &str) -> bool {
    #[cfg(not(target_os = "freebsd"))]
    {
        // libc here is not jemalloc: nothing to flush or purge.
        let _ = name;
        return false;
    }

    #[cfg(target_os = "freebsd")]
    {
        let Ok(cname) = std::ffi::CString::new(name) else {
            return false;
        };
        // SAFETY: a no-argument mallctl write; cname is NUL-terminated and the
        // pointers are null exactly because this command takes no value.
        let hit = unsafe {
            libc::mallctl(
                cname.as_ptr(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                0,
            ) == 0
        };
        return hit;
    }
}
