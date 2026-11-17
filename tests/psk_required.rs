// START_AI_HEADER
// MODULE: tests/psk_required.rs
// PURPOSE: Integration test for the key-announcement PSK rule: single-node mode starts without a
//          PSK, cluster mode starts with one, cluster mode without one is refused without a panic.
// DEPENDENCIES: matrix-hs binary (CARGO_BIN_EXE), std
// PUBLIC_API: single_node_without_psk_starts, cluster_with_psk_starts, cluster_without_psk_is_refused
// END_AI_HEADER

//! PSK rule at process level. Loopback only; PSK is generated per run and never printed.
#![cfg(unix)]
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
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

fn spawn(tag: &str, port: u16, extra: &[(&str, String)]) -> (Child, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("mrgd-psk-{tag}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut c = Command::new(env!("CARGO_BIN_EXE_matrix-hs"));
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
    (c.spawn().unwrap(), dir)
}

// Stops the child (SIGTERM), returns its stderr, cleans its own data dir.
fn stop(mut child: Child, dir: std::path::PathBuf) -> String {
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    let _ = child.wait();
    let mut err = String::new();
    let _ = child.stderr.take().unwrap().read_to_string(&mut err);
    let _ = std::fs::remove_dir_all(&dir);
    err
}

fn wait_up(child: &mut Child, port: u16) {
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

#[test]
fn cluster_without_psk_is_refused() {
    let port = free_port();
    let (mut child, dir) = spawn("refuse", port, &cluster_env(None));
    let t0 = Instant::now();
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        assert!(t0.elapsed() < Duration::from_secs(30), "process did not exit");
        std::thread::sleep(Duration::from_millis(100));
    };
    let err = stop(child, dir);
    assert!(!status.success(), "must exit non-zero");
    assert_ne!(status.code(), Some(101), "panic exit code; stderr: {err}");
    assert!(!err.contains("panicked"), "stderr: {err}");
    assert!(err.contains("MATRIX_HS_KEYS_PSK"), "stderr: {err}");
}
