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
pub fn close_to_others(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let meta = fs::metadata(dir)?;
        let mode = meta.permissions().mode();
        if mode & 0o077 != 0 {
            fs::set_permissions(dir, fs::Permissions::from_mode(mode & !0o077))?;
        }
        if meta.is_dir() {
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                if !entry.file_type()?.is_symlink() {
                    close_to_others(&entry.path())?;
                }
            }
        }
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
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
