// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/unpack.rs
// PURPOSE: The first checkout of a joined hub with memory that does not grow with
//          its largest file.
// INTENT: libgit2 writes a file by holding the whole object, and has no stream
//         over a packed one. A node stores files of this size whole in the pack
//         (no delta), so they are inflated from the pack straight into the file;
//         everything else, and a large file that turns out to be a delta, goes
//         through libgit2. The indexer has already named every object by the
//         hash of its content.
// DEPENDENCIES: git2, flate2
// PUBLIC_API: checkout_first (crate only)
// END_AI_HEADER

use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;

use git2::build::CheckoutBuilder;
use git2::{IndexEntry, IndexTime, ObjectType, Oid, Repository, TreeWalkMode, TreeWalkResult};

const LARGE: usize = 16 << 20;
const BLOB: u8 = 3;

fn failed(what: impl std::fmt::Display) -> String {
    format!("checkout: {what}")
}

struct Large {
    path: String,
    id: Oid,
    mode: u32,
}

// checkout_first:start
//   purpose: Give a repository without commits its first branch and files.
//   input:  repository, branch, commit already in the object store, a watcher
//           of (files written, files in all)
//   output: Ok; an existing untracked file that differs is an error
//   sideEffects: writes the worktree, the index, the branch and HEAD
// checkout_first:end
pub(crate) fn checkout_first(
    repo: &Repository,
    branch: &str,
    tip: Oid,
    written: &dyn Fn(usize, usize),
) -> Result<(), String> {
    crate::git_sync::check_names(repo, tip)?;
    if let Err(e) = checkout(repo, tip, LARGE, written) {
        // A file cut short would stand in the way of every later try.
        remove_cut(repo, tip);
        return Err(e);
    }
    let refname = format!("refs/heads/{branch}");
    let dir = repo.workdir().unwrap_or_else(|| repo.path());
    crate::hub_write::check(dir).map_err(failed)?;
    repo.reference(&refname, tip, true, "mrgd: join")
        .map_err(failed)?;
    repo.set_head(&refname).map_err(failed)
}

// CONTRACT: Remove what holds only a beginning of its file in `tip`.
fn remove_cut(repo: &Repository, tip: Oid) {
    let (Some(root), Ok(tree)) = (
        repo.workdir(),
        repo.find_commit(tip).and_then(|commit| commit.tree()),
    ) else {
        return;
    };
    let _ = tree.walk(TreeWalkMode::PreOrder, |dir, entry| {
        if entry.kind() == Some(ObjectType::Blob) {
            if let (Ok(name), Ok(blob)) = (entry.name(), repo.find_blob(entry.id())) {
                let Ok(path) = crate::hub_write::join_tree(root, &format!("{dir}{name}")) else {
                    return TreeWalkResult::Ok;
                };
                let cut = crate::hub_write::read(&path).is_ok_and(|there| {
                    there.len() < blob.content().len() && blob.content().starts_with(&there)
                });
                if cut {
                    let _ = crate::hub_write::remove_file(&path);
                }
            }
        }
        TreeWalkResult::Ok
    });
}

// checkout:start
//   purpose: The files and the index of a commit, files over `large` bytes
//            written a buffer at a time.
//   input:  repository, commit, size above which a file is streamed, watcher
//   output: Ok once the worktree and the index hold the commit
//   sideEffects: writes the worktree and the index
// checkout:end
fn checkout(
    repo: &Repository,
    tip: Oid,
    large: usize,
    written: &dyn Fn(usize, usize),
) -> Result<(), String> {
    let commit = repo.find_commit(tip).map_err(failed)?;
    let tree = commit.tree().map_err(failed)?;
    let odb = repo.odb().map_err(failed)?;
    let mut big = Vec::new();
    let mut rest = Vec::new();
    tree.walk(TreeWalkMode::PreOrder, |dir, entry| {
        if entry.kind() == Some(ObjectType::Tree) {
            return TreeWalkResult::Ok;
        }
        let Ok(name) = entry.name() else {
            return TreeWalkResult::Ok;
        };
        let path = format!("{dir}{name}");
        let mode = entry.filemode() as u32;
        let size = odb.read_header(entry.id()).map_or(0, |(size, _)| size);
        if matches!(mode, 0o100644 | 0o100755) && size > large {
            big.push(Large {
                path,
                id: entry.id(),
                mode,
            });
        } else {
            rest.push(path);
        }
        TreeWalkResult::Ok
    })
    .map_err(failed)?;

    let mut options = CheckoutBuilder::new();
    options.safe();
    let (few, all) = (rest.len(), rest.len() + big.len());
    options.progress(move |_, done, _| written(done.min(few), all));
    if !big.is_empty() {
        options.disable_pathspec_match(true);
        for path in &rest {
            options.path(path.as_str());
        }
    }
    // No path named would mean every path.
    if big.is_empty() || !rest.is_empty() {
        repo.checkout_tree(commit.as_object(), Some(&mut options))
            .map_err(failed)?;
    }
    if big.is_empty() {
        return Ok(());
    }

    let root = repo.workdir().ok_or_else(|| failed("no worktree"))?;
    let mut index = repo.index().map_err(failed)?;
    for (before, file) in big.into_iter().enumerate() {
        written(few + before, all);
        let meta = write_large(repo, root, &file)?;
        index.add(&index_entry(&meta, &file)).map_err(failed)?;
    }
    index.write().map_err(failed)
}

// index_entry:start
//   purpose: The index line of a file written here, with the stat facts the
//            platform has.
//   input:  metadata of the written file, file of the tree
//   output: index entry
//   sideEffects: none
// index_entry:end
#[cfg(unix)]
fn index_entry(meta: &std::fs::Metadata, file: &Large) -> IndexEntry {
    use std::os::unix::fs::MetadataExt;
    IndexEntry {
        ctime: IndexTime::new(meta.ctime() as i32, meta.ctime_nsec() as u32),
        mtime: IndexTime::new(meta.mtime() as i32, meta.mtime_nsec() as u32),
        dev: meta.dev() as u32,
        ino: meta.ino() as u32,
        mode: file.mode,
        uid: meta.uid(),
        gid: meta.gid(),
        file_size: meta.len() as u32,
        id: file.id,
        flags: 0,
        flags_extended: 0,
        path: file.path.clone().into_bytes(),
    }
}

// Without a device, inode or owner; git compares what is there and rereads the rest.
#[cfg(not(unix))]
fn index_entry(meta: &std::fs::Metadata, file: &Large) -> IndexEntry {
    let stamp = |time: std::io::Result<std::time::SystemTime>| {
        let since = time
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .unwrap_or_default();
        IndexTime::new(since.as_secs() as i32, since.subsec_nanos())
    };
    IndexEntry {
        ctime: stamp(meta.created()),
        mtime: stamp(meta.modified()),
        dev: 0,
        ino: 0,
        mode: file.mode,
        uid: 0,
        gid: 0,
        file_size: meta.len() as u32,
        id: file.id,
        flags: 0,
        flags_extended: 0,
        path: file.path.clone().into_bytes(),
    }
}

// write_large:start
//   purpose: Put one large file of a tree into the worktree, refusing names that
//            leave it and never writing over content that differs.
//   input:  repository, worktree root, file of the tree
//   output: the written file's metadata
//   sideEffects: creates directories and the file
// write_large:end
fn write_large(repo: &Repository, root: &Path, file: &Large) -> Result<std::fs::Metadata, String> {
    let io = |e: std::io::Error| failed(format!("{}: {e}", file.path));
    let relative = Path::new(&file.path);
    let target = crate::hub_write::join_tree(root, &file.path).map_err(io)?;
    let mut dir = root.to_path_buf();
    for part in relative.parent().into_iter().flat_map(Path::components) {
        dir.push(part);
        match std::fs::symlink_metadata(&dir) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => return Err(failed(format!("{} is not a directory", dir.display()))),
            Err(_) => std::fs::create_dir(&dir).map_err(io)?,
        }
    }
    if let Ok(meta) = std::fs::symlink_metadata(&target) {
        let same =
            meta.is_file() && Oid::hash_file(ObjectType::Blob, &target).map_err(failed)? == file.id;
        return if same {
            Ok(meta)
        } else {
            Err(failed(format!("{} is in the way", file.path)))
        };
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(if file.mode == 0o100755 { 0o777 } else { 0o666 });
    }
    let mut out = options.open(&target).map_err(io)?;
    if !unpack_whole(repo.path(), file.id, &mut out)? {
        let blob = repo.find_blob(file.id).map_err(failed)?;
        out.write_all(blob.content()).map_err(io)?;
    }
    out.metadata().map_err(io)
}

fn word(bytes: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(bytes.get(at..at + 4)?.try_into().ok()?))
}

// offset_of:start
//   purpose: Where a pack holds an object, by its version 2 index.
//   input:  bytes of the .idx file, object id
//   output: offset in the pack, None when the object is not in it
//   sideEffects: none
// offset_of:end
fn offset_of(index: &[u8], id: Oid) -> Option<u64> {
    const NAMES: usize = 8 + 256 * 4;
    if !index.starts_with(b"\xfftOc\0\0\0\x02") {
        return None;
    }
    let first = id.as_bytes()[0] as usize;
    let count = word(index, NAMES - 4)? as usize;
    let mut low = if first == 0 {
        0
    } else {
        word(index, 8 + (first - 1) * 4)? as usize
    };
    let mut high = word(index, 8 + first * 4)? as usize;
    while low < high {
        let middle = (low + high) / 2;
        let name = index.get(NAMES + middle * 20..NAMES + middle * 20 + 20)?;
        match name.cmp(id.as_bytes()) {
            std::cmp::Ordering::Less => low = middle + 1,
            std::cmp::Ordering::Greater => high = middle,
            std::cmp::Ordering::Equal => {
                // Names, then checksums, then 4-byte offsets, then 8-byte ones.
                let offsets = NAMES + count * 24;
                let offset = word(index, offsets + middle * 4)?;
                if offset & 0x8000_0000 == 0 {
                    return Some(offset.into());
                }
                let at = offsets + count * 4 + (offset & 0x7fff_ffff) as usize * 8;
                return Some(u64::from_be_bytes(index.get(at..at + 8)?.try_into().ok()?));
            }
        }
    }
    None
}

// unpack_whole:start
//   purpose: Inflate a blob that a pack holds whole, a buffer at a time.
//   input:  git directory, object id, where to write
//   output: false when no pack holds it whole (a delta, or loose)
//   sideEffects: writes to `out`
// unpack_whole:end
fn unpack_whole(git_dir: &Path, id: Oid, out: &mut impl Write) -> Result<bool, String> {
    let io = |e: std::io::Error| failed(format!("pack: {e}"));
    let packs = git_dir.join("objects").join("pack");
    for entry in crate::hub_write::read_dir(&packs).map_err(io)?.flatten() {
        let path = entry.path();
        if path.extension().is_none_or(|e| e != "idx") {
            continue;
        }
        let Some(offset) = offset_of(&crate::hub_write::read(&path).map_err(io)?, id) else {
            continue;
        };
        let mut pack = crate::hub_write::open(path.with_extension("pack")).map_err(io)?;
        pack.seek(SeekFrom::Start(offset)).map_err(io)?;
        let mut pack = BufReader::new(pack);
        let mut byte = [0u8];
        pack.read_exact(&mut byte).map_err(io)?;
        if (byte[0] >> 4) & 7 != BLOB {
            return Ok(false);
        }
        let mut size = u64::from(byte[0] & 15);
        let mut shift = 4;
        while byte[0] & 0x80 != 0 {
            pack.read_exact(&mut byte).map_err(io)?;
            if shift > 56 {
                return Err(failed("pack: bad object size"));
            }
            size |= u64::from(byte[0] & 0x7f) << shift;
            shift += 7;
        }
        let mut content = flate2::bufread::ZlibDecoder::new(pack).take(size);
        if std::io::copy(&mut content, out).map_err(io)? != size {
            return Err(failed("pack: object cut short"));
        }
        return Ok(true);
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_large_file_is_not_written_under_a_name_of_the_git_directory() {
        let base = test_dir::TestDir::new(format!("hub-unpack-names-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let repo = Repository::init(&base).unwrap();
        let id = repo.blob(b"content").unwrap();
        for path in ["git~1/x", ".git./x", ".g\u{200c}it/x", "../x", "a\\b"] {
            let file = Large { path: path.to_string(), id, mode: 0o100644 };
            assert!(write_large(&repo, &base, &file).is_err(), "{path}");
        }
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn large_files_are_streamed_and_the_worktree_is_clean() {
        let base = test_dir::TestDir::new(format!("hub-unpack-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let from = Repository::init(base.join("from")).unwrap();
        // Contents unlike each other, so neither is stored as a delta.
        let big: Vec<u8> = (0..200_000u32).map(|i| (i * 7919 % 251) as u8).collect();
        std::fs::create_dir_all(base.join("from/deep/er")).unwrap();
        std::fs::write(base.join("from/deep/er/big.bin"), &big).unwrap();
        std::fs::write(base.join("from/small.txt"), "small\n").unwrap();
        let mut index = from.index().unwrap();
        index.add_path(Path::new("deep/er/big.bin")).unwrap();
        index.add_path(Path::new("small.txt")).unwrap();
        let tree = from.find_tree(index.write_tree().unwrap()).unwrap();
        let who = git2::Signature::now("t", "t@t").unwrap();
        let tip = from
            .commit(Some("HEAD"), &who, &who, "files", &tree, &[])
            .unwrap();
        let mut builder = from.packbuilder().unwrap();
        builder.insert_commit(tip).unwrap();
        let mut pack = git2::Buf::new();
        builder.write_buf(&mut pack).unwrap();

        let to = Repository::init(base.join("to")).unwrap();
        {
            let odb = to.odb().unwrap();
            let mut writer = odb.packwriter().unwrap();
            writer.write_all(&pack).unwrap();
            writer.commit().unwrap();
        }
        let blob = Oid::hash_object(ObjectType::Blob, &big).unwrap();
        let mut unpacked = Vec::new();
        assert!(unpack_whole(to.path(), blob, &mut unpacked).unwrap());
        assert_eq!(unpacked, big);

        let to = Repository::open(base.join("to")).unwrap();
        checkout_first(&to, "main", tip, &|_, _| ()).unwrap();
        assert_eq!(std::fs::read(base.join("to/deep/er/big.bin")).unwrap(), big);
        assert_eq!(
            std::fs::read(base.join("to/small.txt")).unwrap(),
            b"small\n"
        );
        assert!(to.statuses(None).unwrap().is_empty());
        // The same with the streaming path, over files already there.
        checkout(&to, tip, 1000, &|_, _| ()).unwrap();
        std::fs::remove_file(base.join("to/deep/er/big.bin")).unwrap();
        checkout(&to, tip, 1000, &|_, _| ()).unwrap();
        assert_eq!(std::fs::read(base.join("to/deep/er/big.bin")).unwrap(), big);
        assert!(to.statuses(None).unwrap().is_empty());
        std::fs::write(base.join("to/deep/er/big.bin"), "mine").unwrap();
        assert!(checkout(&to, tip, 1000, &|_, _| ()).is_err());
        let _ = std::fs::remove_dir_all(&base);
    }
}
