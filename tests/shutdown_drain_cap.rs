// START_AI_HEADER
// MODULE: tests/shutdown_drain_cap.rs
// PURPOSE: The drain after SIGTERM has a ceiling: with an open long-poll /sync the
//          process exits within SHUTDOWN_DRAIN_SECS plus slack instead of waiting
//          out the subscriber's full timeout.
// DEPENDENCIES: matrix-hs binary (CARGO_BIN_EXE), std
// PUBLIC_API: drain_cap_bounds_open_longpoll
// END_AI_HEADER

//! Drain ceiling at process level. Loopback only; no cluster, no data reuse.
#![cfg(unix)]
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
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
    b.lines().next().map(|l| l.to_string())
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

fn wait_up(child: &mut Child, port: u16) {
    let t0 = Instant::now();
    loop {
        if get(port, "/_matrix/client/versions", None).is_some_and(|l| l.contains(" 200")) {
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
    let mut c = Command::new(env!("CARGO_BIN_EXE_matrix-hs"));
    c.env_remove("MATRIX_HS_KEYS_PSK")
        .env_remove("MATRIX_HS_ZENOH_CONNECT")
        .env_remove("MATRIX_HS_ZENOH_LISTEN")
        .env_remove("MATRIX_HS_ZENOH_SCOUTING")
        .env_remove("MATRIX_HS_ZENOH_MODE")
        .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
        .env("MATRIX_HS_DATA_DIR", &dir)
        .env("MATRIX_HS_SHUTDOWN_DRAIN_SECS", "2")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = c.spawn().unwrap();
    wait_up(&mut child, port);

    // Register, log in, take the initial sync position.
    let ch = post(port, "/_matrix/client/v3/register", r#"{"username":"u","password":"pw"}"#, None).unwrap();
    let sess = body_json(&ch)["session"].as_str().unwrap().to_string();
    let reg = post(
        port,
        "/_matrix/client/v3/register",
        &format!(r#"{{"username":"u","password":"pw","auth":{{"type":"m.login.dummy","session":"{sess}"}}}}"#),
        None,
    )
    .unwrap();
    let token = body_json(&reg)["access_token"].as_str().unwrap().to_string();
    let s0 = get(port, "/_matrix/client/v3/sync?timeout=0", Some(&token)).unwrap();
    let since = body_json(&s0)["next_batch"].as_str().unwrap_or("s1").to_string();

    // Hold one long-poll /sync open (30 s server-side wait).
    let lp_port = port;
    let lp_token = token.clone();
    let lp_since = since.clone();
    let lp = std::thread::spawn(move || {
        let mut s = TcpStream::connect(("127.0.0.1", lp_port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(45))).unwrap();
        let req = format!(
            "GET /_matrix/client/v3/sync?timeout=30000&since={lp_since} HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {lp_token}\r\nConnection: close\r\n\r\n"
        );
        let _ = s.write_all(req.as_bytes());
        let mut b = String::new();
        let _ = s.read_to_string(&mut b);
        b
    });
    std::thread::sleep(Duration::from_millis(1500));

    // SIGTERM, then measure the exit latency.
    let t0 = Instant::now();
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        assert!(t0.elapsed() < Duration::from_secs(10), "process did not exit within cap+slack");
        std::thread::sleep(Duration::from_millis(100));
    };
    let elapsed = t0.elapsed();
    let mut err = String::new();
    let _ = child.stderr.take().unwrap().read_to_string(&mut err);
    let _ = lp.join();
    let _ = std::fs::remove_dir_all(&dir);
    assert!(status.success(), "exit status: {status:?}; stderr: {err}");
    assert!(
        elapsed < Duration::from_secs(10),
        "drain took {elapsed:?}, cap is 2 s; stderr: {err}"
    );
    assert!(err.contains("drain cap 2s reached"), "stderr: {err}");
}
