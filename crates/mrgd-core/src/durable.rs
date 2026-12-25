//! Replacing a file by a new content of it.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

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
    #[cfg(unix)]
    if owner_only {
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    }
    #[cfg(not(unix))]
    let _ = owner_only;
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
