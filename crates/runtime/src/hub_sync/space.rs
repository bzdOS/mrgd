// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/space.rs
// PURPOSE: The room left on the file system of a hub, asked before a step that
//          would fill it: libgit2 reports a full disk as a sentence only, so
//          the refusal is made here, with its kind.
// DEPENDENCIES: libc (unix), kernel32 (windows), crate::hub_error
// PUBLIC_API (crate): RESERVE, free, require
// END_AI_HEADER

use std::path::Path;

use crate::hub_error::{kind, HubError};

/// What an exchange must leave free: its commits, the merged files, the state.
pub(super) const RESERVE: u64 = 8 << 20;

// free:start
//   purpose: Bytes this process may still write under `dir`.
//   input:  existing directory
//   output: None where the system does not say
//   sideEffects: none
// free:end
#[cfg(unix)]
pub(super) fn free(dir: &Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: a terminated path and room for the answer, read only after success.
    let stat = unsafe {
        if libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) != 0 {
            return None;
        }
        stat.assume_init()
    };
    // The widths of the two fields differ between systems.
    #[allow(clippy::unnecessary_cast)]
    Some((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}

#[cfg(windows)]
pub(super) fn free(dir: &Path) -> Option<u64> {
    use std::os::windows::ffi::OsStrExt;
    #[link(name = "kernel32")]
    extern "system" {
        fn GetDiskFreeSpaceExW(
            dir: *const u16,
            to_caller: *mut u64,
            total: *mut u64,
            total_free: *mut u64,
        ) -> i32;
    }
    let path: Vec<u16> = dir.as_os_str().encode_wide().chain([0]).collect();
    let mut to_caller = 0;
    // SAFETY: a terminated path; the two answers not asked for are null.
    let done = unsafe {
        GetDiskFreeSpaceExW(
            path.as_ptr(),
            &mut to_caller,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    (done != 0).then_some(to_caller)
}

#[cfg(not(any(unix, windows)))]
pub(super) fn free(_dir: &Path) -> Option<u64> {
    None
}

// require:start
//   purpose: Refuse a step before it starts when it would not fit.
//   input:  hub directory, bytes the step writes beside the reserve
//   output: Ok, or "no-space"
//   sideEffects: none
// require:end
pub(super) fn require(dir: &Path, bytes: u64) -> Result<(), HubError> {
    let needed = bytes.saturating_add(RESERVE);
    match free(dir) {
        Some(free) if free < needed => Err(HubError::new(
            kind::NO_SPACE,
            format!("hub: not enough room: {needed} bytes are needed, {free} are free"),
        )),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // CONTRACT: What does not fit is "no-space" before it starts.
    #[test]
    fn what_does_not_fit_is_refused() {
        let dir = std::env::temp_dir();
        assert!(free(&dir).is_some_and(|bytes| bytes > 0));
        require(&dir, 0).expect("room for the reserve");
        let error = require(&dir, u64::MAX).expect_err("no room for that");
        assert_eq!(error.kind, kind::NO_SPACE, "{error}");
    }
}
