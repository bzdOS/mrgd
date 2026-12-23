// START_AI_HEADER
// MODULE: crates/runtime/src/hub_write.rs
// PURPOSE: The one gate in front of every write into the hub directory. With
//          MATRIX_HS_HUBD_READONLY=1 the hub belongs to someone else: nothing
//          under it is created, changed or removed. The mode is read here and
//          nowhere else. It belongs to a hub directory, not to the process: a
//          writable hub beside a sealed one is written as usual. One exception,
//          also here: append_owner_record.
// DEPENDENCIES: std only.
// PUBLIC_API: ENV_READONLY, requested, seal, check, is_sealed, write, append,
//          replace, append_owner_record, create_dir_all, remove_file, remove_dir_all
// END_AI_HEADER

//! Writes outside a sealed directory pass through unchanged, so callers do not
//! need to know whether a path is the node's own state or the hub.

use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::RwLock;

pub const ENV_READONLY: &str = "MATRIX_HS_HUBD_READONLY";

/// Hub directories the environment names; sealed when the mode is on.
const HUB_VARS: [&str; 2] = ["MATRIX_HS_HUBD_HUB_DIR", "MATRIX_HS_HUBD_QUEUES_DIR"];

/// Directories sealed by a configuration built from something else than the
/// process environment.
static SEALED: RwLock<Vec<PathBuf>> = RwLock::new(Vec::new());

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
    if !owner_switch {
        check(&journal)?;
    }
    std::fs::create_dir_all(hub_dir)?;
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(journal)?
        .write_all(line.as_bytes())
}

// CONTRACT: std::fs::create_dir_all behind the gate.
pub fn create_dir_all(dir: &Path) -> io::Result<()> {
    check(dir)?;
    std::fs::create_dir_all(dir)
}

// CONTRACT: std::fs::write behind the gate.
pub fn write(path: &Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
    check(path)?;
    std::fs::write(path, bytes)
}

// CONTRACT: Append with one write, creating the file; returns the new length.
pub fn append(path: &Path, bytes: impl AsRef<[u8]>) -> io::Result<u64> {
    check(path)?;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    file.write_all(bytes.as_ref())?;
    file.flush()?;
    Ok(file.metadata()?.len())
}

// replace:start
//   purpose: Atomically replace a file: parents, a temporary sibling, rename.
//   input:  path, content
//   output: Ok, or the io error
//   sideEffects: writes the file
// replace:end
pub fn replace(path: &Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        create_dir_all(parent)?;
    }
    let tmp = path.with_extension("mrgdhub.tmp");
    write(&tmp, bytes)?;
    std::fs::rename(&tmp, path)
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
        let root = std::env::temp_dir().join(format!("mrgd-hubwrite-{}", std::process::id()));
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
        let root = std::env::temp_dir().join(format!("mrgd-hubpass-{}", std::process::id()));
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
}
