// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/pack.rs
// PURPOSE: Keep the number of packs of a joined hub bounded: every exchange
//          brings one and libgit2 never repacks.
// INTENT: Only the small packs are put together, object by object as their
//         indexes name them: nothing is judged reachable or not, so nothing can
//         be lost, and a large pack is never read again.
// DEPENDENCIES: crate::git_sync, crate::hub_write, git2
// PUBLIC_API (crate): tidy
// END_AI_HEADER

use std::path::{Path, PathBuf};

use git2::Oid;

use crate::{git_sync, hub_write};

/// A pack below this is small.
const SMALL: u64 = 8 << 20;
/// Small packs that are left alone.
const MANY: usize = 16;

// tidy:start
//   purpose: With more than MANY small packs, make one of them and remove them.
//   input:  hub directory, its writers locked
//   output: Ok, or why the new pack could not be written
//   sideEffects: .git/objects/pack
// tidy:end
pub(super) fn tidy(hub_dir: &Path) -> Result<(), String> {
    let repo = git_sync::open_to_write(hub_dir)?;
    let _writing = crate::hub_sync::recover::writing(&repo)?;
    let dir = repo.path().join("objects").join("pack");
    let small = small_packs(&dir).map_err(|e| format!("hub: packs: {e}"))?;
    if small.len() <= MANY {
        return Ok(());
    }
    let fail = |e: git2::Error| format!("hub: packs: {}", e.message());
    let mut builder = repo.packbuilder().map_err(fail)?;
    for index in &small {
        for id in ids(index).map_err(|e| format!("hub: {}: {e}", index.display()))? {
            builder.insert_object(id, None).map_err(fail)?;
        }
    }
    builder.write(&dir, 0).map_err(fail)?;
    let made = builder.name().map_err(fail)?.unwrap_or_default().to_owned();
    for index in small {
        if index.file_stem().is_some_and(|s| *s == *format!("pack-{made}")) {
            continue;
        }
        // The index first: a pack without one is not read. A file a reader
        // still holds (Windows) stays until the next time.
        for file in [index.clone(), index.with_extension("pack")] {
            let _ = hub_write::remove_file(&file);
        }
    }
    Ok(())
}

// CONTRACT: The indexes of the small packs nobody asked to keep.
fn small_packs(dir: &Path) -> std::io::Result<Vec<PathBuf>> {
    let entries = match crate::hub_write::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut found = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path.extension().is_none_or(|e| e != "idx") || path.with_extension("keep").exists() {
            continue;
        }
        let pack = std::fs::metadata(path.with_extension("pack"));
        if pack.is_ok_and(|m| m.len() < SMALL) {
            found.push(path);
        }
    }
    Ok(found)
}

// CONTRACT: The object names of a version 2 pack index: 8 bytes of header, 256
// counts of four bytes (the last is the number of objects), then the names.
fn ids(index: &Path) -> Result<Vec<Oid>, String> {
    let bytes = crate::hub_write::read(index).map_err(|e| e.to_string())?;
    let table = 8 + 256 * 4;
    if bytes.len() < table || bytes[..8] != [0xff, b't', b'O', b'c', 0, 0, 0, 2] {
        return Err("not a pack index".to_owned());
    }
    let count = u32::from_be_bytes([
        bytes[table - 4],
        bytes[table - 3],
        bytes[table - 2],
        bytes[table - 1],
    ]) as usize;
    let names = bytes
        .get(table..table + count * 20)
        .ok_or("a cut pack index")?;
    names
        .chunks_exact(20)
        .map(|id| Oid::from_bytes(id).map_err(|e| e.message().to_owned()))
        .collect()
}
