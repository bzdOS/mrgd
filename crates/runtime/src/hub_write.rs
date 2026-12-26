// START_AI_HEADER
// MODULE: crates/runtime/src/hub_write.rs
// PURPOSE: The one gate in front of every write into the hub directory. With
//          MATRIX_HS_HUBD_READONLY=1 the hub belongs to someone else: nothing
//          under it is created, changed or removed. The mode is read here and
//          nowhere else. It belongs to a hub directory, not to the process: a
//          writable hub beside a sealed one is written as usual. One exception,
//          also here: append_owner_record. A hub is a repository other people
//          write to, so a symbolic link inside it is never followed: every read
//          and write of a hub file goes through here and refuses one.
// INTENT: A write that fails (a full disk) changes nothing: an appended line is
//          in the file whole or not at all, a replaced file keeps the old
//          content until the new one is on disk.
// DEPENDENCIES: std only.
// PUBLIC_API: ENV_READONLY, requested, seal, check, is_sealed, write, append,
//          replace, append_owner_record, create_dir_all, remove_file, remove_dir_all,
//          hold, plain, safe_name, join_tree, open, read, read_to_string, read_dir
// END_AI_HEADER

//! Writes outside a sealed directory pass through unchanged, so callers do not
//! need to know whether a path is the node's own state or the hub.

use std::borrow::Cow;
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use mrgd_core::sync::RwLock;

/// Ends the name of a file that is still being written; never committed.
pub(crate) const TMP_SUFFIX: &str = ".mrgdhub.tmp";

pub const ENV_READONLY: &str = "MATRIX_HS_HUBD_READONLY";

/// Hub directories the environment names; sealed when the mode is on.
const HUB_VARS: [&str; 2] = ["MATRIX_HS_HUBD_HUB_DIR", "MATRIX_HS_HUBD_QUEUES_DIR"];

/// Directories sealed by a configuration built from something else than the
/// process environment.
static SEALED: RwLock<Vec<PathBuf>> = RwLock::new(Vec::new());

/// Hub directories in which no symbolic link is followed, besides the ones the
/// environment names.
static HELD: RwLock<Vec<PathBuf>> = RwLock::new(Vec::new());

// requested:start
//   purpose: Whether the lookup asks for a read-only hub (exactly "1").
//   input:  env lookup
//   output: bool
//   sideEffects: none
// requested:end
pub fn requested(get: &dyn Fn(&str) -> Option<String>) -> bool {
    get(ENV_READONLY).is_some_and(|v| v.trim() == "1")
}

// seal:start
//   purpose: Refuse every later write under `dir` in this process.
//   input:  directory, existing or not
//   output: none
//   sideEffects: remembers the directory for the life of the process
// seal:end
pub fn seal(dir: &Path) {
    let dir = resolve_lenient(dir);
    let mut sealed = SEALED.write().unwrap_or_else(|e| e.into_inner());
    if !sealed.contains(&dir) {
        sealed.push(dir);
    }
}

// hold:start
//   purpose: Follow no symbolic link below `dir` for the rest of the process.
//            The directory itself may be one, or lie behind one.
//   input:  hub directory, existing or not
//   output: none
//   sideEffects: remembers the directory, as given and resolved
// hold:end
pub fn hold(dir: &Path) {
    let resolved = resolve_lenient(dir);
    let mut held = HELD.write().unwrap_or_else(|e| e.into_inner());
    for dir in [dir.to_path_buf(), resolved] {
        if !held.contains(&dir) {
            held.push(dir);
        }
    }
}

// plain:start
//   purpose: Refuse a path that reaches its file through a symbolic link below
//            a hub directory, the file itself included.
//   input:  path, existing or not
//   output: Ok, or PermissionDenied naming the link
//   sideEffects: reads the environment and the file system
// plain:end
pub fn plain(path: &Path) -> io::Result<()> {
    let climbs = |rest: &Path| {
        if !rest.components().any(|part| part == std::path::Component::ParentDir) {
            return Ok(());
        }
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("\"..\" in a path of the hub is refused: {}", path.display()),
        ))
    };
    let mut inside = false;
    let mut below = |root: &Path| {
        let Ok(rest) = path.strip_prefix(root) else {
            return Ok(());
        };
        inside = true;
        climbs(rest)?;
        let mut at = root.to_path_buf();
        for part in rest.components() {
            at.push(part);
            match std::fs::symlink_metadata(&at) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("a symbolic link in the hub is not followed: {}", at.display()),
                    ));
                }
                Ok(_) => {}
                // Nothing further down exists.
                Err(_) => break,
            }
        }
        Ok(())
    };
    for key in HUB_VARS {
        if let Some(dir) = std::env::var_os(key).filter(|dir| !dir.is_empty()) {
            below(Path::new(&dir))?;
        }
    }
    let held = HELD.read().unwrap_or_else(|e| e.into_inner());
    held.iter().try_for_each(|root| below(root))?;
    // Outside every hub known here nothing says where the root ends.
    if inside {
        return Ok(());
    }
    climbs(path)
}

// CONTRACT: Whether `name` is one ordinary file name of a hub: not empty, no
// separator or drive letter, not "." or "..", and no spelling of ".git" that
// NTFS or HFS+ would take for it.
pub fn safe_name(name: &str) -> bool {
    if name.contains(['/', '\\', '\0']) {
        return false;
    }
    if let [letter, b':', ..] = name.as_bytes() {
        if letter.is_ascii_alphabetic() {
            return false;
        }
    }
    // HFS+ skips these when it compares names.
    let seen: String = name
        .chars()
        .filter(|c| !matches!(c, '\u{200c}'..='\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{206a}'..='\u{206f}' | '\u{feff}'))
        .collect();
    // NTFS: a stream name, trailing dots and spaces are not part of the name.
    let stem = seen.split(':').next().unwrap_or("").trim_end_matches(['.', ' ']);
    !stem.is_empty() && !stem.eq_ignore_ascii_case(".git") && !stem.eq_ignore_ascii_case("git~1")
}

// CONTRACT: The one way a path is made from a name a repository gave: `relative`
// with "/" between safe names, below `root`.
pub fn join_tree(root: &Path, relative: &str) -> io::Result<PathBuf> {
    let mut path = root.to_path_buf();
    for name in relative.split('/') {
        if !safe_name(name) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("unsafe file name in the hub: {relative:?}"),
            ));
        }
        path.push(name);
    }
    Ok(path)
}

// CONTRACT: std::fs::File::open for a hub file.
pub fn open(path: impl AsRef<Path>) -> io::Result<std::fs::File> {
    plain(path.as_ref())?;
    std::fs::File::open(path)
}

// CONTRACT: std::fs::read for a hub file.
pub fn read(path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
    plain(path.as_ref())?;
    std::fs::read(path)
}

// CONTRACT: std::fs::read_to_string for a hub file.
pub fn read_to_string(path: impl AsRef<Path>) -> io::Result<String> {
    plain(path.as_ref())?;
    std::fs::read_to_string(path)
}

// CONTRACT: std::fs::read_dir for a hub directory.
pub fn read_dir(path: impl AsRef<Path>) -> io::Result<std::fs::ReadDir> {
    plain(path.as_ref())?;
    std::fs::read_dir(path)
}

// is_sealed:start
//   purpose: Whether `path` lies in a hub directory that must not be written.
//   input:  path, existing or not; symlinks are followed
//   output: bool
//   sideEffects: reads the environment and the file system
// is_sealed:end
pub fn is_sealed(path: &Path) -> bool {
    let env = |key: &str| std::env::var(key).ok();
    let from_env: Vec<PathBuf> = if requested(&env) {
        HUB_VARS
            .iter()
            .filter_map(|key| env(key))
            .filter(|dir| !dir.trim().is_empty())
            .map(|dir| resolve_lenient(Path::new(&dir)))
            .collect()
    } else {
        Vec::new()
    };
    let sealed = SEALED.read().unwrap_or_else(|e| e.into_inner());
    if from_env.is_empty() && sealed.is_empty() {
        return false;
    }
    let path = resolve_lenient(path);
    from_env
        .iter()
        .chain(sealed.iter())
        .any(|dir| path.starts_with(dir))
}

// check:start
//   purpose: The gate. Every write of this crate and of the node passes it.
//   input:  the path about to be written
//   output: Ok, or PermissionDenied naming the path and the mode
//   sideEffects: none
// check:end
pub fn check(path: &Path) -> io::Result<()> {
    plain(path)?;
    if is_sealed(path) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "the hub is read-only ({ENV_READONLY}=1): {}",
                path.display()
            ),
        ));
    }
    Ok(())
}

// append_owner_record:start
//   purpose: The only write a read-only hub takes. With MATRIX_HS_HUB_DECISIONS
//            on (the owner's word) operator decisions, role replies and plugin
//            answers are appended to this node's journal. Nothing else passes:
//            the file name is built here, and every other write of the same
//            file still goes through `check`.
//   input:  hub dir, node name, the owner switch, the line with its newline
//   output: Ok, PermissionDenied on a sealed hub with the switch off, or
//           InvalidInput for a node name that is not a single file name part
//   sideEffects: appends to <hub_dir>/journal.<node>.jsonl (creating both)
// append_owner_record:end
pub fn append_owner_record(
    hub_dir: &Path,
    node: &str,
    owner_switch: bool,
    line: &str,
) -> io::Result<()> {
    if node.is_empty() || node.contains(['/', '\\']) || node.contains("..") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("bad node name {node:?}"),
        ));
    }
    let journal = hub_dir.join(format!("journal.{node}.jsonl"));
    plain(&journal)?;
    if !owner_switch {
        check(&journal)?;
    }
    std::fs::create_dir_all(hub_dir)?;
    append_line(&journal, line.as_bytes()).map(|_| ())
}

// append_line:start
//   purpose: Add `bytes` at the end of a log as lines of their own, or not at
//            all. A tail without a newline (left by a killed process) is closed
//            first; a write that fails is cut back off, unless another writer
//            has added to the file meanwhile.
//   input:  path, content
//   output: the new length, or the io error
//   sideEffects: creates the file, appends to it
// append_line:end
fn append_line(path: &Path, bytes: &[u8]) -> io::Result<u64> {
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .open(path)?;
    let before = file.metadata()?.len();
    let mut last = [b'\n'];
    if before > 0 {
        file.seek(SeekFrom::End(-1))?;
        file.read_exact(&mut last)?;
    }
    let line = if last == [b'\n'] {
        Cow::Borrowed(bytes)
    } else {
        Cow::Owned([b"\n", bytes].concat())
    };
    let mut done = 0;
    while done < line.len() {
        let failed = match file.write(&line[done..]) {
            Ok(0) => io::Error::from(io::ErrorKind::WriteZero),
            Ok(n) => {
                done += n;
                continue;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => e,
        };
        if file.metadata()?.len() == before + done as u64 {
            // A handle of its own: one opened to append cannot truncate on Windows.
            std::fs::OpenOptions::new()
                .write(true)
                .open(path)?
                .set_len(before)?;
        }
        return Err(failed);
    }
    Ok(file.metadata()?.len())
}

// CONTRACT: std::fs::create_dir_all behind the gate.
pub fn create_dir_all(dir: &Path) -> io::Result<()> {
    check(dir)?;
    std::fs::create_dir_all(dir)
}

// write:start
//   purpose: std::fs::write behind the gate, all or nothing: a temporary
//            sibling, fsync, rename. A symlink keeps pointing at the file it
//            named, and the file keeps its permissions.
//   input:  path, content
//   output: Ok, or the io error with the old file untouched
//   sideEffects: writes the file
// write:end
pub fn write(path: &Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
    check(path)?;
    put(path, bytes.as_ref(), None)
}

// CONTRACT: `write` for a secret: the file is its owner's alone from the start.
#[cfg(feature = "hub-git")]
pub(crate) fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    check(path)?;
    put(path, bytes, Some(0o600))
}

// CONTRACT: The body of `write`; `mode` (unix) replaces the old file's.
fn put(path: &Path, bytes: &[u8], mode: Option<u32>) -> io::Result<()> {
    static SERIAL: AtomicU64 = AtomicU64::new(0);
    let target = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let old = std::fs::metadata(&target).ok();
    if old.as_ref().is_some_and(|m| m.permissions().readonly()) {
        return Err(io::Error::from(io::ErrorKind::PermissionDenied));
    }
    let tmp = target.with_file_name(format!(
        ".{}-{}{TMP_SUFFIX}",
        std::process::id(),
        SERIAL.fetch_add(1, Ordering::Relaxed)
    ));
    let written = (|| {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        if let Some(mode) = mode {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(mode);
        }
        let mut file = options.open(&tmp)?;
        if let (Some(old), None) = (&old, mode) {
            file.set_permissions(old.permissions())?;
        }
        file.write_all(bytes)?;
        file.sync_all()?;
        std::fs::rename(&tmp, &target)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written
}

// CONTRACT: `append_line` behind the gate.
pub fn append(path: &Path, bytes: impl AsRef<[u8]>) -> io::Result<u64> {
    check(path)?;
    append_line(path, bytes.as_ref())
}

// CONTRACT: `write`, creating the parents.
pub fn replace(path: &Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        create_dir_all(parent)?;
    }
    write(path, bytes)
}

// CONTRACT: std::fs::remove_file behind the gate.
pub fn remove_file(path: &Path) -> io::Result<()> {
    check(path)?;
    std::fs::remove_file(path)
}

// CONTRACT: std::fs::remove_dir_all behind the gate.
pub fn remove_dir_all(dir: &Path) -> io::Result<()> {
    check(dir)?;
    std::fs::remove_dir_all(dir)
}

// CONTRACT: Canonical form of a path that may not exist yet: the deepest
//    existing ancestor is resolved and the missing tail appended.
pub(crate) fn resolve_lenient(p: &Path) -> PathBuf {
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    let mut cur = p.to_path_buf();
    loop {
        if let Ok(c) = std::fs::canonicalize(&cur) {
            let mut out = c;
            for t in tail.iter().rev() {
                out.push(t);
            }
            return out;
        }
        match (cur.file_name().map(|f| f.to_os_string()), cur.parent()) {
            (Some(f), Some(par)) => {
                tail.push(f);
                cur = par.to_path_buf();
            }
            _ => return p.to_path_buf(),
        }
    }
}

#[cfg(test)]
mod hub_write_tests {
    use super::*;

    #[test]
    fn a_sealed_directory_refuses_every_write_and_its_neighbour_does_not() {
        let root = test_dir::TestDir::new(format!("mrgd-hubwrite-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("hub")).unwrap();
        std::fs::write(root.join("hub/card.md"), "x").unwrap();
        seal(&root.join("hub"));
        assert!(write(&root.join("hub/new"), "y").is_err());
        assert!(append(&root.join("hub/card.md"), "y").is_err());
        assert!(replace(&root.join("hub/deep/card.md"), "y").is_err());
        assert!(create_dir_all(&root.join("hub/.git")).is_err());
        assert!(remove_file(&root.join("hub/card.md")).is_err());
        assert!(remove_dir_all(&root.join("hub")).is_err());
        assert_eq!(
            std::fs::read_to_string(root.join("hub/card.md")).unwrap(),
            "x"
        );
        assert_eq!(std::fs::read_dir(root.join("hub")).unwrap().count(), 1);
        // The mode is the directory's: a second hub in the same process writes.
        create_dir_all(&root.join("own/projects")).unwrap();
        write(&root.join("own/projects/p.md"), "y").unwrap();
        write(&root.join("hub-state"), "y").unwrap();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_sealed_hub_takes_only_the_owner_records_of_its_own_journal() {
        let root = test_dir::TestDir::new(format!("mrgd-hubpass-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        seal(&root);
        let journal = root.join("journal.n.jsonl");
        assert!(append_owner_record(&root, "n", false, "no\n").is_err());
        assert!(!journal.exists());
        append_owner_record(&root, "n", true, "yes\n").unwrap();
        assert!(append(&journal, "plain\n").is_err());
        assert!(append_owner_record(&root, "../n", true, "x\n").is_err());
        assert_eq!(std::fs::read_to_string(&journal).unwrap(), "yes\n");
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 1);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn an_append_after_a_torn_line_is_a_line_of_its_own() {
        let root = test_dir::TestDir::new(format!("mrgd-hubtorn-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let journal = root.join("journal.n.jsonl");
        std::fs::write(&journal, "{\"a\":1}\n{\"n\":3").unwrap();
        append(&journal, "{\"b\":2}\n").unwrap();
        std::fs::write(root.join("journal.o.jsonl"), "{\"n\":3").unwrap();
        append_owner_record(&root, "o", true, "{\"b\":2}\n").unwrap();
        let read = |name: &str| std::fs::read_to_string(root.join(name)).unwrap();
        assert_eq!(read("journal.n.jsonl"), "{\"a\":1}\n{\"n\":3\n{\"b\":2}\n");
        assert_eq!(read("journal.o.jsonl"), "{\"n\":3\n{\"b\":2}\n");
        let _ = std::fs::remove_dir_all(&root);
    }

    // A full disk is played by the file size limit of a child process: the
    // write stops partway with an error, as on ENOSPC.
    #[cfg(unix)]
    #[test]
    fn a_write_the_disk_cuts_off_leaves_the_file_as_it_was() {
        const CHILD: &str = "MRGD_TEST_FULL_DISK";
        let big = "x".repeat(200_000);
        if let Ok(root) = std::env::var(CHILD) {
            let root = PathBuf::from(root);
            let journal = root.join("journal.n.jsonl");
            let card = root.join("card.md");
            assert!(append(&journal, &big).is_err());
            assert!(append_owner_record(&root, "n", true, &big).is_err());
            assert!(write(&card, &big).is_err());
            assert!(replace(&card, &big).is_err());
            #[cfg(feature = "hub-git")]
            assert!(write_private(&card, big.as_bytes()).is_err());
            assert_eq!(std::fs::read_to_string(&card).unwrap(), "old card\n");
            assert_eq!(std::fs::read_to_string(&journal).unwrap(), "{\"a\":1}\n");
            assert_eq!(std::fs::read_dir(&root).unwrap().count(), 2);
            append(&journal, "{\"b\":2}\n").unwrap();
            return;
        }
        let root = test_dir::TestDir::new(format!("mrgd-hubfull-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("journal.n.jsonl"), "{\"a\":1}\n").unwrap();
        std::fs::write(root.join("card.md"), "old card\n").unwrap();
        let name = "hub_write::hub_write_tests::a_write_the_disk_cuts_off_leaves_the_file_as_it_was";
        let child = std::process::Command::new("sh")
            .args(["-c", "trap '' XFSZ; ulimit -f 8; exec \"$0\" \"$@\""])
            .arg(std::env::current_exe().unwrap())
            .args(["--exact", name, "--nocapture"])
            .env(CHILD, &root)
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&child.stdout);
        assert!(
            child.status.success() && said.contains("1 passed"),
            "{said}{}",
            String::from_utf8_lossy(&child.stderr)
        );
        assert_eq!(
            std::fs::read_to_string(root.join("journal.n.jsonl")).unwrap(),
            "{\"a\":1}\n{\"b\":2}\n"
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
