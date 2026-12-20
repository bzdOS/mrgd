#![cfg(unix)]
//! PSK rule at process level. Loopback only; PSK is generated per run and never printed.

mod common;

// START_AI_HEADER
// MODULE: tests/psk_required.rs
// PURPOSE: Integration test for the key-announcement PSK rule: single-node mode starts without a
//          PSK, cluster mode starts with one, cluster mode without one is refused without a panic.
// DEPENDENCIES: matrix-hs binary (common::matrix_hs_bin()), std
// PUBLIC_API: single_node_without_psk_starts, cluster_with_psk_starts, cluster_without_psk_is_refused
// END_AI_HEADER

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn versions_status(port: u16) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    s.write_all(b"GET /_matrix/client/versions HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").ok()?;
    let mut b = String::new();
    let _ = s.read_to_string(&mut b);
    b.lines().next().map(|l| l.to_string())
}

fn spawn(tag: &str, port: u16, extra: &[(&str, String)]) -> (crate::common::test_child::ChildGuard, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("mrgd-psk-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut c = Command::new(common::matrix_hs_bin());
    c.env_remove("MATRIX_HS_KEYS_PSK")
        .env_remove("MATRIX_HS_ZENOH_CONNECT")
        .env_remove("MATRIX_HS_ZENOH_LISTEN")
        .env_remove("MATRIX_HS_ZENOH_SCOUTING")
        .env_remove("MATRIX_HS_ZENOH_MODE")
        .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
        .env("MATRIX_HS_DATA_DIR", &dir)
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    for (k, v) in extra {
        c.env(k, v);
    }
    (crate::common::test_child::ChildGuard::spawn(&mut c), dir)
}

// stop:start
//   purpose: Stop the child (SIGTERM), return its stderr, clean its own data dir.
//   input:  child — spawned matrix-hs; dir — its temp data dir.
//   output: the child's stderr text.
//   sideEffects: signals and reaps the child, removes dir.
// stop:end
fn stop(mut child: crate::common::test_child::ChildGuard, dir: std::path::PathBuf) -> String {
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    // Take the pipe before the wait: a timed-out wait_timeout() terminates and
    // reaps the Child, and child() would then panic "child already taken".
    let stderr_pipe = child.child().stderr.take();
    let _ = child.wait_timeout(Duration::from_secs(20));
    let mut err = String::new();
    if let Some(mut se) = stderr_pipe {
        let _ = se.read_to_string(&mut err);
    }
    let _ = std::fs::remove_dir_all(&dir);
    err
}

fn wait_up(child: &mut crate::common::test_child::ChildGuard, port: u16) {
    let t0 = Instant::now();
    loop {
        if versions_status(port).is_some_and(|l| l.contains(" 200")) {
            return;
        }
        assert!(child.try_wait().unwrap().is_none(), "process exited before serving");
        assert!(t0.elapsed() < Duration::from_secs(30), "server did not start");
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn test_psk() -> String {
    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("t{:x}-{:x}", std::process::id(), n)
}

fn cluster_env(psk: Option<String>) -> Vec<(&'static str, String)> {
    let mut v = vec![
        ("MATRIX_HS_ZENOH_LISTEN", format!("tcp/127.0.0.1:{}", free_port())),
        ("MATRIX_HS_ZENOH_SCOUTING", "off".to_string()),
    ];
    if let Some(p) = psk {
        v.push(("MATRIX_HS_KEYS_PSK", p));
    }
    v
}

#[test]
fn single_node_without_psk_starts() {
    let port = free_port();
    let (mut child, dir) = spawn("single", port, &[]);
    wait_up(&mut child, port);
    let err = stop(child, dir);
    assert!(!err.contains("panicked"), "stderr: {err}");
}

#[test]
fn cluster_with_psk_starts() {
    let port = free_port();
    let (mut child, dir) = spawn("cluster", port, &cluster_env(Some(test_psk())));
    wait_up(&mut child, port);
    let err = stop(child, dir);
    assert!(!err.contains("panicked"), "stderr: {err}");
}

// wait_exit_or_dump:start
//   purpose: Wait for a spawned server to exit; on timeout SIGKILL it (SIGTERM is not reaped by
//            this binary), drain its piped stderr, remove the temp dir, and panic with that stderr.
//   input:  child — spawned matrix-hs; dir — its temp data dir; secs — wait budget in seconds.
//   output: the child ExitStatus if it exited; otherwise panics after reaping the child.
//   sideEffects: on timeout, kills the child by SIGKILL, waits, reads buffered stderr, removes dir.
// wait_exit_or_dump:end
fn wait_exit_or_dump(child: &mut crate::common::test_child::ChildGuard, dir: &std::path::Path, secs: u64) -> std::process::ExitStatus {
    let t0 = Instant::now();
    loop {
        if let Some(s) = child.try_wait().unwrap() {
            return s;
        }
        if t0.elapsed() >= Duration::from_secs(secs) {
            // Take the stderr pipe before terminate(): it reaps the Child, so
            // child() afterwards would panic "child already taken".
            let stderr_pipe = child.child().stderr.take();
            child.terminate();
            let mut err = String::new();
            if let Some(mut se) = stderr_pipe {
                let _ = se.read_to_string(&mut err);
            }
            let _ = std::fs::remove_dir_all(dir);
            panic!("process did not exit within {secs}s; child stderr:\n{err}");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn cluster_without_psk_is_refused() {
    let port = free_port();
    let (mut child, dir) = spawn("refuse", port, &cluster_env(None));
    let status = wait_exit_or_dump(&mut child, &dir, 30);
    let err = stop(child, dir);
    assert!(!status.success(), "must exit non-zero");
    assert_ne!(status.code(), Some(101), "panic exit code; stderr: {err}");
    assert!(!err.contains("panicked"), "stderr: {err}");
    assert!(err.contains("MATRIX_HS_KEYS_PSK"), "stderr: {err}");
}
