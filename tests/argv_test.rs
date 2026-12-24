// START_AI_HEADER
// MODULE: tests/argv_test.rs
// PURPOSE: The built program answers --version and --help and refuses any other
//          word without starting a node: nothing appears where it would keep
//          its data.
// DEPENDENCIES: the matrix-hs binary
// END_AI_HEADER

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

// CONTRACT: Run the program in an empty directory that is also its HOME and
// holds its data dir-to-be; returns exit code and stdout. A program that stays
// running is killed and fails the test, as does anything left in the directory.
fn run(args: &[&str]) -> (i32, String) {
    let dir = std::env::temp_dir().join(format!(
        "argv-{}-{}",
        std::process::id(),
        args.join("_").replace('/', "_")
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    let mut child = Command::new(env!("CARGO_BIN_EXE_matrix-hs"))
        .args(args)
        .current_dir(&dir)
        .env("HOME", &dir)
        .env("MATRIX_HS_DATA_DIR", dir.join("data"))
        .env("MATRIX_HS_LISTEN", "127.0.0.1:0")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start");
    let started = Instant::now();
    while child.try_wait().expect("wait").is_none() {
        if started.elapsed() > Duration::from_secs(20) {
            let _ = child.kill();
            panic!("{args:?} started a node");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let out = child.wait_with_output().expect("output");
    let left: Vec<_> = std::fs::read_dir(&dir).expect("read").collect();
    assert!(left.is_empty(), "{args:?} left {left:?}");
    std::fs::remove_dir_all(&dir).expect("remove");
    (
        out.status.code().expect("code"),
        String::from_utf8(out.stdout).expect("utf-8"),
    )
}

#[test]
fn version_and_help_are_answered_and_nothing_is_started() {
    let (code, said) = run(&["--version"]);
    assert_eq!(code, 0);
    let words: Vec<_> = said.split_whitespace().collect();
    assert_eq!(words.len(), 3, "{said}");
    assert_eq!(words[..2], ["matrix-hs", env!("CARGO_PKG_VERSION")]);

    let (code, said) = run(&["--help"]);
    assert_eq!(code, 0);
    assert_eq!(said.lines().count(), 1, "{said}");
}

// git runs the program under this name with the remote's name and URL.
#[cfg(unix)]
#[test]
fn under_the_git_helper_name_an_option_is_answered_too() {
    let dir = std::env::temp_dir().join(format!("argv-helper-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    let helper = dir.join("git-remote-mrgd");
    std::os::unix::fs::symlink(env!("CARGO_BIN_EXE_matrix-hs"), &helper).expect("link");
    for (argument, code) in [("--version", 0), ("--verison", 2)] {
        let status = Command::new(&helper)
            .arg(argument)
            .current_dir(&dir)
            .env("MRGD_GIT_SERVE", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("start");
        assert_eq!(status.code(), Some(code), "{argument}");
    }
    std::fs::remove_dir_all(&dir).expect("remove");
}

#[test]
fn an_unknown_argument_is_refused_before_anything_is_opened() {
    for args in [
        &["--verison"][..],
        &["serve"],
        &["--version", "x"],
        &["--data-dir", "/x"],
    ] {
        assert_eq!(run(args), (2, String::new()), "{args:?}");
    }
}
