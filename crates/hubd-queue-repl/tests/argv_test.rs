// START_AI_HEADER
// MODULE: hubd-queue-repl/tests/argv_test.rs
// PURPOSE: The built program answers --version and refuses a word it does not
//          know without opening anything where it would work.
// DEPENDENCIES: the two binaries
// END_AI_HEADER

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

// CONTRACT: Run the program in an empty directory that its variables point
// into; returns exit code and stdout. Staying up or leaving anything fails.
fn run(program: &str, name: &str, argument: &str) -> (i32, String) {
    let dir = std::env::temp_dir().join(format!("argv-{name}{argument}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("dir");
    let mut child = Command::new(program)
        .arg(argument)
        .current_dir(&dir)
        .env("HUBD_TEAM_DIR", dir.join("team"))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("start");
    let started = Instant::now();
    while child.try_wait().expect("wait").is_none() {
        if started.elapsed() > Duration::from_secs(20) {
            let _ = child.kill();
            panic!("{argument} started {name}");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let out = child.wait_with_output().expect("output");
    let left: Vec<_> = std::fs::read_dir(&dir).expect("read").collect();
    assert!(left.is_empty(), "{argument} left {left:?}");
    std::fs::remove_dir_all(&dir).expect("remove");
    (
        out.status.code().expect("code"),
        String::from_utf8(out.stdout).expect("utf-8"),
    )
}

fn check(program: &str, name: &str) {
    let (code, said) = run(program, name, "--version");
    assert_eq!(code, 0);
    assert!(said.starts_with(&format!("{name} ")), "{said}");
    assert_eq!(run(program, name, "nonsense"), (2, String::new()));
}

#[test]
fn hubd_queue_repl_answers_and_refuses_without_starting() {
    check(env!("CARGO_BIN_EXE_hubd-queue-repl"), "hubd-queue-repl");
}

#[test]
fn router_answers_and_refuses_without_starting() {
    check(env!("CARGO_BIN_EXE_router"), "router");
}
