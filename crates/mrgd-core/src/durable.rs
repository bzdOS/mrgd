//! Replacing a file by a new content of it.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

// CONTRACT: A file these options create is readable and writable by its owner
// only (unix).
pub fn owner_only(options: &mut OpenOptions) -> &mut OpenOptions {
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(options, 0o600);
    options
}

// CONTRACT: The directory and any missing parent, for their owner only (unix).
pub fn create_private_dir(path: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(path)
}

// CONTRACT: Nothing in `dir`, nor `dir` itself, is left open to the group or to
// others (unix). The owner's own bits stay; no link below `dir` is followed.
// What cannot be closed (another account's) does not stop the rest: the error
// counts them and names the first.
pub fn close_to_others(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        close_with(dir, &|path, mode| fs::set_permissions(path, fs::Permissions::from_mode(mode)))
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
        Ok(())
    }
}

#[cfg(unix)]
fn close_with(dir: &Path, set_mode: &dyn Fn(&Path, u32) -> io::Result<()>) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let mut failed = 0usize;
    let mut first = None;
    let mut fail = |path: &Path, e: io::Error| {
        failed += 1;
        first.get_or_insert_with(|| format!("{}: {e}", path.display()));
    };
    let mut left = vec![dir.to_path_buf()];
    while let Some(path) = left.pop() {
        let meta = match fs::metadata(&path) {
            Ok(meta) => meta,
            Err(e) => {
                fail(&path, e);
                continue;
            }
        };
        let mode = meta.permissions().mode();
        if mode & 0o077 != 0 {
            if let Err(e) = set_mode(&path, mode & !0o077) {
                fail(&path, e);
            }
        }
        if !meta.is_dir() {
            continue;
        }
        let entries = match fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(e) => {
                fail(&path, e);
                continue;
            }
        };
        for entry in entries {
            match entry.and_then(|entry| Ok((entry.file_type()?, entry.path()))) {
                Ok((kind, below)) if !kind.is_symlink() => left.push(below),
                Ok(_) => {}
                Err(e) => fail(&path, e),
            }
        }
    }
    match first {
        None => Ok(()),
        Some(first) => Err(io::Error::other(format!(
            "{failed} left open to other accounts, the first: {first}"
        ))),
    }
}

// CONTRACT: The file is the old content or the whole new one: the new one is
// written beside it and synced, and takes its name only after both succeeded.
// `owner_only` creates it 0600 (unix). On an error the old file stays and
// nothing is left beside it.
pub fn replace_file(path: &Path, content: &[u8], owner_only: bool) -> io::Result<()> {
    static SERIAL: AtomicU64 = AtomicU64::new(0);
    let mut beside = path.as_os_str().to_owned();
    beside.push(format!(".{}-{}.tmp", std::process::id(), SERIAL.fetch_add(1, Ordering::Relaxed)));
    let tmp = Path::new(&beside);
    let written = write_synced(tmp, content, owner_only).and_then(|()| fs::rename(tmp, path));
    if written.is_err() {
        let _ = fs::remove_file(tmp);
    }
    written
}

// CONTRACT: A new file with exactly this content, on disk when this returns Ok.
fn write_synced(path: &Path, content: &[u8], owner_only: bool) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    if owner_only {
        self::owner_only(&mut options);
    }
    let mut file: File = options.open(path)?;
    file.write_all(content)?;
    file.sync_all()
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    #[test]
    fn what_cannot_be_closed_leaves_nothing_else_open() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("mrgd-close-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("a")).expect("dirs");
        std::fs::create_dir_all(dir.join("b")).expect("dirs");
        let files = ["a/1", "a/2", "b/1", "b/2", "c"].map(|f| dir.join(f));
        for file in &files {
            std::fs::write(file, b"x").expect("file");
            std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o644)).expect("mode");
        }
        // The first file met is another account's: its mode cannot be set.
        let stuck = std::cell::RefCell::new(None);
        let error = super::close_with(&dir, &|path, mode| {
            if path.is_file() && stuck.borrow_mut().get_or_insert_with(|| path.to_path_buf()) == path {
                return Err(std::io::ErrorKind::PermissionDenied.into());
            }
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
        })
        .expect_err("one is left");
        let stuck = stuck.into_inner().expect("a file was met");
        assert!(error.to_string().starts_with("1 left open"), "{error}");
        assert!(error.to_string().contains(&stuck.display().to_string()), "{error}");
        for file in files.iter().filter(|f| **f != stuck) {
            let mode = std::fs::metadata(file).expect("metadata").permissions().mode();
            assert_eq!(mode & 0o077, 0, "{}", file.display());
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    use super::replace_file;

    #[test]
    fn a_replacement_that_fails_leaves_the_old_file_and_nothing_beside_it() {
        let dir = std::env::temp_dir().join(format!("mrgd-durable-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("taken/inside")).expect("dirs");
        let path = dir.join("state");
        replace_file(&path, b"one", true).expect("write");
        replace_file(&path, b"two", true).expect("replace");
        assert_eq!(std::fs::read(&path).expect("read"), b"two");
        // A directory that is not empty cannot be renamed over.
        assert!(replace_file(&dir.join("taken"), b"three", false).is_err());
        let mut names: Vec<_> = std::fs::read_dir(&dir).expect("list").map(|e| e.expect("entry").file_name()).collect();
        names.sort();
        assert_eq!(names, ["state", "taken"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
