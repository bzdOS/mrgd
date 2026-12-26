// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/recover.rs
// PURPOSE: What a killed or stopped process leaves in a hub's repository and the
//          next writer must undo: git lock files, a half-received pack, and a
//          checkout cut off halfway.
// INTENT: The application is the only writer of a hub it joined or made itself,
//          while it holds .mxstate/owner.lock, so it clears every lock at start.
//          A node's hub has other writers: each write there is marked in
//          .git/mrgd-writing, and only what is newer than the mark of a writer
//          that died is cleared. A read-only hub is left exactly as it is.
// DEPENDENCIES: crate::hub_write, git2
//          A checkout that failed with an error (a full disk) is put back at
//          once, and until it is, nothing of the tree is committed.
// PUBLIC_API (crate): own, Owner, writing, checkout_marked, settle
// END_AI_HEADER

use std::fs::{File, OpenOptions, TryLockError};
use std::io::Write as _;
use std::path::Path;
use std::time::SystemTime;

use git2::build::CheckoutBuilder;
use git2::{Oid, Repository};

use crate::hub_error::HubError;
use crate::hub_write;

/// Holds the target tree of a checkout that has not finished.
pub(super) const MARKER: &str = "mrgd-checkout";
/// Not empty while a process is writing the repository.
const WRITING: &str = "mrgd-writing";
/// The marker of a checkout that answered with an error.
pub(super) const FAILED: &str = "mrgd-checkout-failed";

/// The owner lock, released when its node goes. Closing the file is not
/// enough: a process another thread is starting holds a copy of the descriptor
/// until its exec, and the lock stays with it.
pub(crate) struct Owner(File);

impl Drop for Owner {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

// own:start
//   purpose: Become the writer of the hub and clear what a killed one left.
//   input:  hub directory, whether its history is the application's
//   output: the held owner lock; None when the hub is not this process's
//   sideEffects: removes *.lock under .git, restores a cut checkout
// own:end
pub(crate) fn own(hub_dir: &Path, history_is_ours: bool) -> Result<Option<Owner>, HubError> {
    if hub_write::is_sealed(hub_dir) || !history_is_ours {
        return Ok(None);
    }
    let at = |e: std::io::Error| HubError::io(hub_dir, e);
    let state = hub_dir.join(".mxstate");
    hub_write::create_dir_all(&state).map_err(at)?;
    let owner = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(state.join("owner.lock"))
        .map_err(at)?;
    match owner.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => return Ok(None),
        // A system without file locks runs one instance of the application.
        Err(TryLockError::Error(e)) if e.kind() == std::io::ErrorKind::Unsupported => {}
        Err(TryLockError::Error(e)) => return Err(at(e)),
    }
    let git = hub_dir.join(".git");
    if git.is_dir() {
        clear(&git, None).map_err(at)?;
        undo_cut_checkout(hub_dir, true).map_err(|e| format!("hub: restore: {e}"))?;
    }
    Ok(Some(Owner(owner)))
}

/// Held by a writer of a repository, shared by the writers alive at once.
pub(crate) struct Writing(Option<File>);

impl Drop for Writing {
    fn drop(&mut self) {
        let Some(mark) = &self.0 else {
            return;
        };
        // The last one out takes the mark down.
        if mark.unlock().is_ok() && mark.try_lock().is_ok() {
            let _ = mark.set_len(0);
        }
    }
}

// writing:start
//   purpose: Mark the repository as being written; first clear what a writer
//            that was stopped or killed in the middle left behind.
//   input:  repository opened for writing
//   output: the mark, held for as long as the write takes
//   sideEffects: .git/mrgd-writing; after a dead writer removes the lock files
//           and packs newer than its mark and restores a cut checkout
// writing:end
pub(crate) fn writing(repo: &Repository) -> Result<Writing, String> {
    let git = repo.path();
    let path = git.join(WRITING);
    let at = |e: std::io::Error| format!("hub: {}: {e}", path.display());
    hub_write::check(&path).map_err(at)?;
    let mut mark = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .map_err(at)?;
    match mark.try_lock() {
        Ok(()) => {
            let left = mark.metadata().map_err(at)?;
            if left.len() > 0 {
                let since = left.modified().map_err(at)?;
                clear(git, Some(since)).map_err(at)?;
                if let Some(worktree) = repo.workdir() {
                    undo_cut_checkout(worktree, false).map_err(|e| format!("hub: restore: {e}"))?;
                }
            }
            mark.set_len(0).map_err(at)?;
            mark.write_all(b"1").map_err(at)?;
            mark.unlock().map_err(at)?;
        }
        Err(TryLockError::WouldBlock) => {}
        // Without file locks a dead writer cannot be told from a live one.
        Err(TryLockError::Error(e)) if e.kind() == std::io::ErrorKind::Unsupported => {
            return Ok(Writing(None))
        }
        Err(TryLockError::Error(e)) => return Err(at(e)),
    }
    mark.lock_shared().map_err(at)?;
    Ok(Writing(Some(mark)))
}

// CONTRACT: Lock files and half-received packs under `git`; with `since`, only
// those made at that time or later.
fn clear(git: &Path, since: Option<SystemTime>) -> std::io::Result<()> {
    for entry in crate::hub_write::read_dir(git)? {
        let path = entry?.path();
        if path.is_file() && path.extension().is_some_and(|e| e == "lock") {
            remove_left(&path, since)?;
        }
    }
    remove_locks(&git.join("refs"), since)?;
    remove_locks(&git.join("logs"), since)?;
    remove_cut_packs(&git.join("objects").join("pack"), since)
}

fn remove_left(path: &Path, since: Option<SystemTime>) -> std::io::Result<()> {
    if let Some(since) = since {
        if std::fs::metadata(path)?.modified()? < since {
            return Ok(());
        }
    }
    hub_write::remove_file(path)
}

fn remove_locks(dir: &Path, since: Option<SystemTime>) -> std::io::Result<()> {
    let entries = match crate::hub_write::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let path = entry?.path();
        if path.is_dir() {
            remove_locks(&path, since)?;
        } else if path.extension().is_some_and(|e| e == "lock") {
            remove_left(&path, since)?;
        }
    }
    Ok(())
}

// CONTRACT: The half-received pack of a killed fetch is never read and never
// removed by libgit2; it is as large as what had arrived.
fn remove_cut_packs(dir: &Path, since: Option<SystemTime>) -> std::io::Result<()> {
    let entries = match crate::hub_write::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("pack_git2_") || name.starts_with("tmp_") {
            remove_left(&entry.path(), since)?;
        }
    }
    Ok(())
}

// checkout_marked:start
//   purpose: Run a checkout so that a kill or an error in the middle of it
//            does not leave half a tree to be committed. Everything local is
//            committed when this is called.
//   input:  repository, tree being checked out, the checkout and the ref update
//   output: what `run` returned
//   sideEffects: .git/mrgd-checkout for the time `run` takes; after an error
//            what `run` wrote is put back, now or by the next `settle`
// checkout_marked:end
pub(crate) fn checkout_marked<T>(
    repo: &Repository,
    target: Oid,
    run: impl FnOnce() -> Result<T, String>,
) -> Result<T, String> {
    let marker = repo.path().join(MARKER);
    let at = |e: std::io::Error| format!("git checkout marker: {e}");
    hub_write::write(&marker, target.to_string()).map_err(at)?;
    let result = run();
    if result.is_ok() {
        hub_write::remove_file(&marker).map_err(at)?;
    } else {
        // A rename needs no room on the disk.
        hub_write::check(&marker).map_err(at)?;
        std::fs::rename(&marker, repo.path().join(FAILED)).map_err(at)?;
        // What cannot be put back now stops the next commit until it can.
        let _ = settle(repo);
    }
    result
}

// settle:start
//   purpose: Put back what a failed checkout touched: a file it wrote, wholly
//            or in part, or removed is as HEAD has it; a log keeps the whole
//            lines appended here since. Anything else was written since.
//   input:  repository opened for writing
//   output: Ok when no failed checkout is left; Err while it cannot be undone,
//           and the tree must not be committed then
//   sideEffects: rewrites worktree files, removes the marker
// settle:end
pub(crate) fn settle(repo: &Repository) -> Result<(), String> {
    let marker = repo.path().join(FAILED);
    let text = match crate::hub_write::read_to_string(&marker) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(format!("hub: {}: {e}", marker.display())),
    };
    let fail = |e: String| format!("hub: a failed checkout is not undone: {e}");
    let git = |e: git2::Error| fail(e.message().to_string());
    let root = repo.workdir().ok_or_else(|| fail("no worktree".into()))?;
    let target = Oid::from_str(text.trim()).and_then(|id| repo.find_tree(id));
    // Nothing is touched by the names of a tree that is refused.
    let target = target.ok().filter(|t| crate::git_sync::check_names(repo, t.id()).is_ok());
    if let Some(target) = target {
        let head = repo.head().and_then(|h| h.peel_to_tree()).map_err(git)?;
        let diff = repo
            .diff_tree_to_tree(Some(&head), Some(&target), None)
            .map_err(git)?;
        for delta in diff.deltas() {
            let Some(path) = delta.new_file().path().or(delta.old_file().path()) else {
                continue;
            };
            let content = |tree: &git2::Tree| {
                let entry = tree.get_path(path).ok()?;
                let blob = repo.find_blob(entry.id()).ok()?;
                Some(blob.content().to_vec())
            };
            let below = path.to_str().ok_or_else(|| fail("a path that is not text".into()))?;
            let file = hub_write::join_tree(root, below).map_err(|e| fail(e.to_string()))?;
            put_back(&file, content(&head), content(&target))
                .map_err(|e| fail(format!("{}: {e}", path.display())))?;
        }
    }
    hub_write::remove_file(&marker).map_err(|e| fail(e.to_string()))
}

// put_back:start
//   purpose: One path of a failed checkout (see settle).
//   input:  file, its content at HEAD and in the tree being checked out
//   output: Ok
//   sideEffects: rewrites or removes the file
// put_back:end
fn put_back(file: &Path, head: Option<Vec<u8>>, wanted: Option<Vec<u8>>) -> std::io::Result<()> {
    let now = match crate::hub_write::read(file) {
        Ok(now) => Some(now),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    let from_checkout = match (&now, &wanted) {
        (None, _) => true,
        (Some(now), Some(wanted)) => wanted.starts_with(now),
        (Some(_), None) => false,
    };
    let back = if from_checkout {
        head
    } else if file.extension().is_some_and(|e| e == "jsonl") {
        let lines = |data: &Option<Vec<u8>>| -> Vec<Vec<u8>> {
            let data = data.as_deref().unwrap_or_default();
            let lines = data.split(|b| *b == b'\n').filter(|line| !line.is_empty());
            lines.map(<[u8]>::to_vec).collect()
        };
        let theirs: std::collections::HashSet<Vec<u8>> =
            lines(&head).into_iter().chain(lines(&wanted)).collect();
        let mut back = head.unwrap_or_default();
        for line in lines(&now) {
            let whole = serde_json::from_slice::<serde::de::IgnoredAny>(&line).is_ok();
            if whole && !theirs.contains(&line) {
                if back.last().is_some_and(|b| *b != b'\n') {
                    back.push(b'\n');
                }
                back.extend_from_slice(&line);
                back.push(b'\n');
            }
        }
        Some(back)
    } else {
        return Ok(());
    };
    if back == now {
        return Ok(());
    }
    match back {
        Some(back) => hub_write::replace(file, back),
        None => hub_write::remove_file(file),
    }
}

// CONTRACT: What the cut checkout touched is put back as HEAD has it; the next
// sync then repeats the merge. A file cut short would otherwise be committed as
// a change of this hub. The only writer (`alone`) puts back every path of the
// checkout; elsewhere only what is missing or holds a beginning of what was
// being written, since anything else there was written by someone since.
pub(super) fn undo_cut_checkout(hub_dir: &Path, alone: bool) -> Result<(), String> {
    let marker = hub_dir.join(".git").join(MARKER);
    let Ok(text) = crate::hub_write::read_to_string(&marker) else {
        return Ok(());
    };
    let git = |e: git2::Error| e.message().to_string();
    let repo = Repository::open(hub_dir).map_err(git)?;
    crate::git_sync::no_links(&repo)?;
    // An unreadable marker was itself cut off: the checkout had not begun.
    if let Ok(target) = Oid::from_str(text.trim()) {
        let checked = crate::git_sync::check_names(&repo, target).is_ok();
        if let (true, Ok(target)) = (checked, repo.find_tree(target)) {
            let head = repo.head().and_then(|h| h.peel_to_tree()).map_err(git)?;
            let diff = repo
                .diff_tree_to_tree(Some(&head), Some(&target), None)
                .map_err(git)?;
            let mut back = CheckoutBuilder::new();
            back.force().disable_pathspec_match(true);
            let mut any = false;
            for delta in diff.deltas() {
                let Some(path) = delta.new_file().path().or(delta.old_file().path()) else {
                    continue;
                };
                let Some(file) = path.to_str().and_then(|below| hub_write::join_tree(hub_dir, below).ok()) else {
                    continue;
                };
                if !alone && !cut_short(&repo, &file, delta.new_file().id()) {
                    continue;
                }
                if head.get_path(path).is_ok() {
                    back.path(path);
                    any = true;
                } else if let Err(e) = hub_write::remove_file(&file) {
                    if e.kind() != std::io::ErrorKind::NotFound {
                        return Err(format!("{}: {e}", path.display()));
                    }
                }
            }
            if any {
                repo.checkout_tree(head.as_object(), Some(&mut back))
                    .map_err(git)?;
            }
        }
    }
    hub_write::remove_file(&marker).map_err(|e| e.to_string())
}

fn cut_short(repo: &Repository, path: &Path, wanted: Oid) -> bool {
    // Zero: the checkout was removing the path.
    if wanted.is_zero() {
        return false;
    }
    match crate::hub_write::read(path) {
        Ok(there) => repo.find_blob(wanted).is_ok_and(|blob| {
            there.len() < blob.content().len() && blob.content().starts_with(&there)
        }),
        Err(e) => e.kind() == std::io::ErrorKind::NotFound,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // CONTRACT: A node that is gone leaves the hub to the next one, although a
    // copy of its lock's descriptor is still open.
    #[test]
    fn a_dropped_owner_frees_the_hub_under_a_copy_of_its_descriptor() {
        let dir = test_dir::TestDir::new(format!("mrgd_owner_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let held = own(&dir, true).expect("own").expect("the first");
        // What a child process holds between fork and exec.
        let copy = held.0.try_clone().expect("copy");
        assert!(own(&dir, true).expect("own").is_none(), "two writers");
        drop(held);
        assert!(own(&dir, true).expect("own").is_some());
        drop(copy);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // CONTRACT: What a node's stop leaves in the middle of a commit does not
    // stop the next one, and a lock that is not its own stays.
    #[test]
    fn the_next_writer_clears_what_a_stopped_one_left() {
        let dir = test_dir::TestDir::new(format!("mrgd_writing_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let repo = Repository::init(&dir).expect("init");
        std::fs::write(dir.join("a.md"), "a\n").expect("file");
        let git = dir.join(".git");
        std::fs::write(git.join("older.lock"), "").expect("a lock of another");
        std::thread::sleep(std::time::Duration::from_millis(50));
        drop(writing(&repo).expect("mark"));
        assert!(git.join("older.lock").exists(), "no writer died here");
        // Stopped mid-write: the mark stays up, the index lock stays.
        std::fs::write(git.join(WRITING), "1").expect("mark");
        std::fs::write(git.join("index.lock"), "").expect("lock");
        crate::git_sync::commit_all(&dir, "n", "n@local", "records\n").expect("commit");
        assert!(!git.join("index.lock").exists());
        assert!(git.join("older.lock").exists());
        assert_eq!(std::fs::metadata(git.join(WRITING)).expect("mark").len(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    // CONTRACT: On a node's hub a cut checkout puts back only what it left cut;
    // what another writer has written since stays.
    #[test]
    fn a_nodes_cut_checkout_keeps_what_was_written_since() {
        let dir = test_dir::TestDir::new(format!("mrgd_cut_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let repo = Repository::init(&dir).expect("init");
        let put = |a: &str, b: &str| {
            std::fs::write(dir.join("a.md"), a).expect("a");
            std::fs::write(dir.join("b.md"), b).expect("b");
        };
        let commit = || {
            crate::git_sync::commit_all(&dir, "n", "n@local", "records\n").expect("commit");
            repo.head().and_then(|h| h.peel_to_commit()).expect("head")
        };
        put("one\n", "one\n");
        let first = commit();
        put("one\ntwo\n", "one\ntwo\n");
        let second = commit();
        let branch = repo.head().expect("head").name().expect("name").to_string();
        repo.reference(&branch, first.id(), true, "test")
            .expect("back");
        let git = dir.join(".git");
        std::fs::write(git.join(MARKER), second.tree_id().to_string()).expect("marker");
        std::fs::write(git.join(WRITING), "1").expect("mark");
        put("on", "written since\n");
        drop(writing(&repo).expect("mark"));
        let read = |name: &str| std::fs::read_to_string(dir.join(name)).expect("file");
        assert_eq!(read("a.md"), "one\n");
        assert_eq!(read("b.md"), "written since\n");
        assert!(!git.join(MARKER).exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
