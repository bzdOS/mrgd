#![cfg(all(unix, feature = "http-client"))]
//! Guard: `git-remote-mrgd` must work when entered from an existing tokio runtime
//! (matrix-hs's `#[tokio::main]` calls the sync `run()`), which was the defect:
//! `Runtime::new().block_on` on the caller's thread panics with
//! "Cannot start a runtime from within a runtime … block_on attempted to block".

use crate::common;

// START_AI_HEADER
// MODULE: src/git_remote_runtime_guard_test.rs
// PURPOSE: Guard for the class "run() is called from inside a foreign tokio runtime":
//          the git-remote-mrgd mode of matrix-hs is started from within this test's
//          own runtime (the test is async), and the child must answer the helper
//          protocol instead of dying with the runtime-in-runtime panic.
// DEPENDENCIES: matrix-hs binary (common::matrix_hs_bin), std, tokio (test macro)
// PUBLIC_API: run_inside_foreign_runtime_does_not_panic
// END_AI_HEADER

use std::io::Write;
use std::process::{Command, Stdio};

// run_inside_foreign_runtime_does_not_panic:start
//   purpose: Start the real binary as git-remote-mrgd from under THIS test's tokio
//            runtime; the helper path gets `capabilities` then EOF on stdin and a
//            homeserver address nothing listens on, so it is quick. Red on the old
//            code (child panics "Cannot start a runtime from within a runtime"),
//            green on the fixed code (capabilities answered `fetch`, then FATAL
//            from the unreachable homeserver on the next command, or a clean exit).
//   input:  built matrix-hs binary
//   output: none; panics when the guard class fires
//   sideEffects: spawns, feeds and reaps one child; removes its own temp dir
// run_inside_foreign_runtime_does_not_panic:end
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_inside_foreign_runtime_does_not_panic() {
    let bin = common::matrix_hs_bin();
    let dir = test_dir::TestDir::new(format!("mrgd-runtime-guard-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("guard tmp dir");
    // argv[0] selects the git-remote mode: the binary must be named git-remote-mrgd.
    let link = dir.join("git-remote-mrgd");
    let _ = std::fs::remove_file(&link);
    std::os::unix::fs::symlink(&bin, &link).expect("symlink git-remote-mrgd");

    let mut c = Command::new(&link);
    c.arg("origin")
        .arg("mrgd://peer/hub")
        // port 1 on loopback: nothing listens there, the helper fails fast
        .env("MRGD_GIT_HS", "http://127.0.0.1:1")
        .env("MRGD_GIT_USER", "@guard:guard.test")
        .env("MRGD_GIT_TOKEN", "guard-token")
        .env("MRGD_GIT_ROOM", "guard-room")
        .env("MRGD_GIT_SELF", "guard")
        .env_remove("MRGD_GIT_SERVE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = crate::common::test_child::ChildGuard::spawn(&mut c);
    {
        let stdin = child.child().stdin.as_mut().expect("child stdin");
        stdin.write_all(b"capabilities\n\n").expect("write capabilities");
    }
    let out = child.take().expect("child").wait_with_output().expect("wait git-remote-mrgd");
    let stderr = String::from_utf8_lossy(&out.stderr);
    let stdout = String::from_utf8_lossy(&out.stdout);
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        !stderr.contains("Cannot start a runtime from within a runtime"),
        "guard class fired: run() did block_on inside the caller's runtime; stderr:\n{stderr}"
    );
    assert!(
        stdout.contains("fetch"),
        "helper did not answer capabilities with 'fetch': stdout={stdout:?} stderr={stderr}"
    );
}

