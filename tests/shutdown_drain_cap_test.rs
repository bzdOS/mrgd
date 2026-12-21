#![cfg(unix)]
//! Drain ceiling at process level. Loopback only; no cluster, no data reuse.

mod common;

// START_AI_HEADER
// MODULE: tests/shutdown_drain_cap.rs
// PURPOSE: The drain after SIGTERM has a ceiling: with an open long-poll /sync the
//          process exits within SHUTDOWN_DRAIN_SECS plus slack instead of waiting
//          out the subscriber's full timeout.
// DEPENDENCIES: matrix-hs binary (common::matrix_hs_bin()), std
// PUBLIC_API: drain_cap_bounds_open_longpoll
// END_AI_HEADER

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn get(port: u16, path: &str, token: Option<&str>) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    let mut req = format!("GET {path} HTTP/1.1\r\nHost: x\r\n");
    if let Some(t) = token {
        req.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    req.push_str("Connection: close\r\n\r\n");
    s.write_all(req.as_bytes()).ok()?;
    let mut b = String::new();
    let _ = s.read_to_string(&mut b);
    // Full response, status line included: body_json() needs the body, and a
    // caller wanting the status takes lines().next() itself.
    Some(b)
}

fn post(port: u16, path: &str, body: &str, token: Option<&str>) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(t) = token {
        req.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    req.push_str("Connection: close\r\n\r\n");
    req.push_str(body);
    s.write_all(req.as_bytes()).ok()?;
    let mut b = String::new();
    let _ = s.read_to_string(&mut b);
    Some(b)
}

fn body_json(raw: &str) -> serde_json::Value {
    let body = raw.split("\r\n\r\n").nth(1).unwrap_or(raw);
    serde_json::from_str(body).unwrap_or(serde_json::Value::Null)
}

// retry: setup/probe requests repeat the ATTEMPT (30 s deadline, 100 ms step)
// until the answer carries what the step needs; the read timeout of one attempt
// stays as it is in get()/post(). A measured request is never wrapped in it.
fn retry<T>(what: &str, mut attempt: impl FnMut() -> Option<T>) -> T {
    let t0 = Instant::now();
    loop {
        if let Some(v) = attempt() {
            return v;
        }
        assert!(t0.elapsed() < Duration::from_secs(30), "{what}: no valid answer within 30s");
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn wait_up(child: &mut crate::common::test_child::ChildGuard, port: u16) {
    let t0 = Instant::now();
    loop {
        if get(port, "/_matrix/client/versions", None)
            .is_some_and(|r| r.lines().next().is_some_and(|l| l.contains(" 200")))
        {
            return;
        }
        assert!(child.try_wait().unwrap().is_none(), "process exited before serving");
        assert!(t0.elapsed() < Duration::from_secs(30), "server did not start");
        std::thread::sleep(Duration::from_millis(100));
    }
}

// drain_cap_bounds_open_longpoll:start
//   purpose: With one long-poll /sync (timeout=30s) open, SIGTERM must take the
//            process down within the drain cap (2 s here) plus slack (8 s), not
//            the subscriber's full 30 s wait.
//   input:  none (spawns its own node on a free loopback port)
//   output: asserts exit latency and status; fails red on an uncapped drain
//   sideEffects: spawns and stops a matrix-hs child, removes its data dir
// drain_cap_bounds_open_longpoll:end
#[test]
fn drain_cap_bounds_open_longpoll() {
    let port = free_port();
    let dir = std::env::temp_dir().join(format!("mrgd-drain-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    // The server binary closes self-registration by default (Closed gate); the
    // token file env opens the one-time-token path this test registers through.
    let tokfile = std::env::temp_dir().join(format!("mrgd-drain-tok-{}.tok", std::process::id()));
    std::fs::write(&tokfile, "drain-test-token").unwrap();
    let mut c = Command::new(common::matrix_hs_bin());
    c.env_remove("MATRIX_HS_KEYS_PSK")
        .env_remove("MATRIX_HS_ZENOH_CONNECT")
        .env_remove("MATRIX_HS_ZENOH_LISTEN")
        .env_remove("MATRIX_HS_ZENOH_SCOUTING")
        .env_remove("MATRIX_HS_ZENOH_MODE")
        .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
        .env("MATRIX_HS_DATA_DIR", &dir)
        .env("MATRIX_HS_SHUTDOWN_DRAIN_SECS", "2")
        .env("MATRIX_HS_REGISTRATION_TOKEN_FILE", &tokfile)
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = crate::common::test_child::ChildGuard::spawn(&mut c);
    wait_up(&mut child, port);

    // Register through the one-time token gate, log in, take the initial sync position.
    let sess = retry("register session", || {
        post(port, "/_matrix/client/v3/register", r#"{"username":"u","password":"pw"}"#, None)
            .and_then(|raw| body_json(&raw)["session"].as_str().map(str::to_string))
    });
    let token = retry("register access_token", || {
        post(
            port,
            "/_matrix/client/v3/register",
            &format!(r#"{{"username":"u","password":"pw","auth":{{"type":"m.login.registration_token","token":"drain-test-token","session":"{sess}"}}}}"#),
            None,
        )
        .and_then(|raw| body_json(&raw)["access_token"].as_str().map(str::to_string))
    });
    let since = retry("initial sync next_batch", || {
        get(port, "/_matrix/client/v3/sync?timeout=0", Some(&token))
            .and_then(|raw| body_json(&raw)["next_batch"].as_str().map(str::to_string))
    });

    // Hold one long-poll /sync open (30 s server-side wait).
    let lp_port = port;
    let lp_token = token.clone();
    let lp_since = since.clone();
    let lp_done = std::sync::Arc::new(std::sync::Mutex::new(None::<Instant>));
    let lp_done2 = lp_done.clone();
    let lp = std::thread::spawn(move || {
        let mut s = TcpStream::connect(("127.0.0.1", lp_port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(45))).unwrap();
        let req = format!(
            "GET /_matrix/client/v3/sync?timeout=30000&since={lp_since} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {lp_token}\r\nConnection: close\r\n\r\n"
        );
        let _ = s.write_all(req.as_bytes());
        let mut b = String::new();
        let _ = s.read_to_string(&mut b);
        *lp_done2.lock().unwrap() = Some(Instant::now());
        b
    });
    std::thread::sleep(Duration::from_millis(1500));

    // SIGTERM, then measure the exit latency.
    let t0 = Instant::now();
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    let status = child
        .wait_timeout(Duration::from_secs(10))
        .expect("process did not exit within cap+slack");
    let elapsed = t0.elapsed();
    let mut err = String::new();
    let _ = child.child().stderr.take().unwrap().read_to_string(&mut err);
    let lp_res = lp.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&tokfile);
    assert!(status.success(), "exit status: {status:?}; stderr: {err}");
    assert!(
        elapsed < Duration::from_secs(10),
        "drain took {elapsed:?}, cap is 2 s; stderr: {err}"
    );
    assert!(err.contains("drain cap 2s reached"), "stderr: {err}");
    // The premise of the cap: a subscriber was still waiting when the signal
    // landed. A long-poll answered before SIGTERM leaves the drain empty, and
    // an empty drain says nothing about the cap.
    assert!(
        lp_done
            .lock()
            .unwrap()
            .is_some_and(|d| d.checked_duration_since(t0).is_some()),
        "long-poll /sync answered before SIGTERM ({} bytes), nothing held the drain; response: {lp_res}",
        lp_res.len()
    );
}
