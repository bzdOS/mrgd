// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/space.rs
// PURPOSE: The room left on the file system of a hub, asked before a step that
//          would fill it: libgit2 reports a full disk as a sentence only, so
//          the refusal is made here, with its kind.
// DEPENDENCIES: libc (unix), kernel32 (windows), git2, crate::hub_error
// PUBLIC_API (crate): RESERVE, free, require, require_checkout
// END_AI_HEADER

use std::path::Path;

use git2::{Delta, Oid, Repository};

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

// require_checkout:start
//   purpose: Refuse before the worktree is moved from one commit to another
//            when the files that would be written do not fit.
//   input:  repository, the commit checked out (None for an empty worktree),
//           the commit to check out
//   output: Ok, or "no-space"
//   sideEffects: reads object headers
// require_checkout:end
pub(super) fn require_checkout(
    repo: &Repository,
    from: Option<Oid>,
    to: Oid,
) -> Result<(), HubError> {
    let dir = repo.workdir().unwrap_or_else(|| repo.path());
    let bytes = written(repo, from, to).map_err(|e| format!("hub: checkout: {e}"))?;
    require(dir, bytes)
}

// CONTRACT: The size of the files `to` has and `from` has not in that form.
fn written(repo: &Repository, from: Option<Oid>, to: Oid) -> Result<u64, git2::Error> {
    let tree = |id: Oid| repo.find_commit(id).and_then(|commit| commit.tree());
    let from = from.map(tree).transpose()?;
    let diff = repo.diff_tree_to_tree(from.as_ref(), Some(&tree(to)?), None)?;
    let odb = repo.odb()?;
    let mut bytes = 0;
    for delta in diff
        .deltas()
        .filter(|delta| delta.status() != Delta::Deleted)
    {
        // A submodule has no object here.
        let size = odb
            .read_header(delta.new_file().id())
            .map_or(0, |(size, _)| size);
        bytes += size as u64;
    }
    Ok(bytes)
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

    // CONTRACT: Only the files that change are counted.
    #[test]
    fn what_a_checkout_writes_is_counted() {
        let dir = std::env::temp_dir().join(format!("hub-space-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let repo = Repository::init_bare(&dir).expect("repository");
        let commit = |files: &[(&str, usize)]| {
            let mut tree = repo.treebuilder(None).expect("builder");
            for (name, size) in files {
                let blob = repo.blob(&vec![name.as_bytes()[0]; *size]).expect("blob");
                tree.insert(name, blob, 0o100644).expect("entry");
            }
            let tree = repo.find_tree(tree.write().expect("tree")).expect("tree");
            let who = git2::Signature::now("t", "t@example.invalid").expect("signature");
            repo.commit(None, &who, &who, "c", &tree, &[])
                .expect("commit")
        };
        let old = commit(&[("kept", 100), ("gone", 1000)]);
        let new = commit(&[("kept", 100), ("added", 10_000)]);
        assert_eq!(written(&repo, None, new).expect("all"), 10_100);
        assert_eq!(written(&repo, Some(old), new).expect("changed"), 10_000);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
