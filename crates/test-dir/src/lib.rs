// START_AI_HEADER
// MODULE: crates/test-dir/src/lib.rs
// PURPOSE: The one owner of a test's temporary files: a path inside a private
//          directory of the system temp dir, removed with everything in it when
//          the owner is dropped, at the end of a test and while it unwinds from
//          a panic alike.
// DEPENDENCIES: std
// PUBLIC_API: TestDir, alone
// END_AI_HEADER

use std::ffi::OsStr;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

// TestDir:start
//   purpose: `path` is `<temp dir>/mt-<pid>-<n>/<name>` and does not exist yet:
//            the test makes it a directory or a file, or leaves it to the code
//            under test. Bind it to a name that lives as long as the files are
//            used, declared before whatever writes into them.
//   input:  name of the entry
//   output: TestDir, usable as the PathBuf it holds
//   sideEffects: creates the private directory; Drop removes it
// TestDir:end
#[derive(Debug)]
pub struct TestDir {
    root: PathBuf,
    path: PathBuf,
}

impl TestDir {
    pub fn new(name: impl AsRef<Path>) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let root = std::env::temp_dir().join(format!("mt-{}-{n}", std::process::id()));
            match std::fs::create_dir(&root) {
                Ok(()) => {
                    let path = root.join(name);
                    return Self { root, path };
                }
                // Left by an earlier run under the same pid: it is not ours.
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => panic!("test directory {}: {e}", root.display()),
            }
        }
    }
}

impl Deref for TestDir {
    type Target = PathBuf;

    fn deref(&self) -> &PathBuf {
        &self.path
    }
}

impl AsRef<Path> for TestDir {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl AsRef<OsStr> for TestDir {
    fn as_ref(&self) -> &OsStr {
        self.path.as_os_str()
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        match std::fs::remove_dir_all(&self.root) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => eprintln!("test directory {} stays: {e}", self.root.display()),
        }
    }
}

// alone:start
//   purpose: For a test that changes what its whole process shares (environment,
//            global counters): run that test again in a process of its own. The
//            first call returns false once the child has passed; in the child
//            it returns true and the test does its work.
//   input:  module_path!() of the caller, the test's name
//   output: bool
//   sideEffects: spawns this test program filtered to the one test; panics when
//            the child fails or runs no test
// alone:end
pub fn alone(module: &str, name: &str) -> bool {
    const CHILD: &str = "MRGD_TEST_ALONE";
    let test = match module.split_once("::") {
        Some((_crate, path)) => format!("{path}::{name}"),
        None => name.to_string(),
    };
    if std::env::var(CHILD).is_ok_and(|running| running == test) {
        return true;
    }
    let out = std::process::Command::new(std::env::current_exe().expect("test program"))
        .args([&test, "--exact", "--include-ignored", "--nocapture"])
        .env(CHILD, &test)
        .output()
        .expect("run the test alone");
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && said.contains(" 1 passed"),
        "{test} alone: {}\n{said}\n{}",
        out.status,
        String::from_utf8_lossy(&out.stderr)
    );
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_files_go_with_the_owner_also_when_the_test_panics() {
        for panics in [false, true] {
            let mut seen = PathBuf::new();
            let ran = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let dir = TestDir::new("data");
                assert!(!dir.exists() && dir.parent().is_some_and(Path::is_dir));
                std::fs::create_dir_all(dir.join("rooms")).unwrap();
                std::fs::write(dir.join("rooms/a.jsonl"), "x").unwrap();
                seen = dir.parent().unwrap().to_path_buf();
                assert!(!panics, "the panic under test");
            }));
            assert_eq!(ran.is_err(), panics);
            assert!(!seen.as_os_str().is_empty() && !seen.exists());
        }
    }
}
