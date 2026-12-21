//! Long-poll budget test — loopback only; no cluster, no data reuse.

mod common;

// START_AI_HEADER
// MODULE: tests/sync_longpoll_budget.rs
// PURPOSE: Long-poll /sync must answer inside the nginx 60s proxy budget. The test
//          holds the long-poll premise (the wait is actually taken) and asserts the
//          response lands below the 55s total budget (60s nginx minus 5s margin).
// DEPENDENCIES: matrix-hs binary (common::matrix_hs_bin()), std
// PUBLIC_API: longpoll_timeout30_responds_within_budget
// END_AI_HEADER

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn get(port: u16, path: &str, token: Option<&str>, read_timeout: Duration) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(read_timeout)).ok()?;
    let mut req = format!("GET {path} HTTP/1.1\r\nHost: x\r\n");
    if let Some(t) = token {
        req.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    req.push_str("Connection: close\r\n\r\n");
    s.write_all(req.as_bytes()).ok()?;
    let mut b = String::new();
    match s.read_to_string(&mut b) {
        Ok(_) => Some(b),
        Err(_) if !b.is_empty() => Some(b),
        Err(_) => None,
    }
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

// Setup requests go through the same retry as wait_up: under a full gate load a
// single short read can time out, so retry the ATTEMPT (30 s deadline, 100 ms
// step) until the response carries the field the step needs. The read timeout of
// one attempt stays as it is in post()/get().
fn post_retry(port: u16, path: &str, body: &str, token: Option<&str>, field: &str, what: &str) -> Result<serde_json::Value, String> {
    let t0 = Instant::now();
    let mut last = String::from("<no response>");
    loop {
        if let Some(raw) = post(port, path, body, token) {
            let v = body_json(&raw);
            if v.get(field).is_some() {
                return Ok(v);
            }
            last = raw;
        }
        if t0.elapsed() >= Duration::from_secs(30) {
            return Err(format!("{what}: no {field} within 30s, last response: {last}"));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn get_retry(port: u16, path: &str, token: Option<&str>, field: &str, what: &str) -> Result<serde_json::Value, String> {
    let t0 = Instant::now();
    let mut last = String::from("<no response>");
    loop {
        if let Some(raw) = get(port, path, token, Duration::from_secs(5)) {
            let v = body_json(&raw);
            if v.get(field).is_some() {
                return Ok(v);
            }
            last = raw;
        }
        if t0.elapsed() >= Duration::from_secs(30) {
            return Err(format!("{what}: no {field} within 30s, last response: {last}"));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

// register_token: register through the one-time token gate. The whole attempt
// repeats (30 s deadline, 100 ms step): one attempt's 5 s read can time out
// under a full gate load. A registration whose response was lost has already
// consumed the one-time token, so a refused retry is answered by logging in as
// the same account instead of retrying the consumed token.
fn register_token(port: u16) -> Result<String, String> {
    let t0 = Instant::now();
    let mut last = String::from("<no response>");
    loop {
        if let Some(raw) =
            post(port, "/_matrix/client/v3/register", r#"{"username":"budgetu","password":"pw"}"#, None)
        {
            match body_json(&raw).get("session").and_then(|v| v.as_str()) {
                Some(sess) => {
                    let body = format!(
                        r#"{{"username":"budgetu","password":"pw","auth":{{"type":"m.login.registration_token","token":"budget-test-token","session":"{sess}"}}}}"#
                    );
                    if let Some(raw) = post(port, "/_matrix/client/v3/register", &body, None) {
                        if let Some(t) = body_json(&raw).get("access_token").and_then(|v| v.as_str()) {
                            return Ok(t.to_string());
                        }
                        last = raw;
                    }
                }
                None => last = raw,
            }
        }
        if let Some(raw) = post(
            port,
            "/_matrix/client/v3/login",
            r#"{"type":"m.login.password","identifier":{"type":"m.id.user","user":"budgetu"},"password":"pw"}"#,
            None,
        ) {
            if let Some(t) = body_json(&raw).get("access_token").and_then(|v| v.as_str()) {
                return Ok(t.to_string());
            }
            last = raw;
        }
        if t0.elapsed() >= Duration::from_secs(30) {
            return Err(format!("register access_token: none within 30s, last response: {last}"));
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn wait_up(child: &mut crate::common::test_child::ChildGuard, port: u16) {
    let t0 = Instant::now();
    loop {
        if get(port, "/_matrix/client/versions", None, Duration::from_secs(2))
            .is_some_and(|l| l.contains(" 200"))
        {
            return;
        }
        assert!(child.try_wait().unwrap().is_none(), "process exited before serving");
        assert!(t0.elapsed() < Duration::from_secs(30), "server did not start");
        std::thread::sleep(Duration::from_millis(100));
    }
}

// longpoll_timeout30_responds_within_budget:start
//   purpose: Guard the sync handler's budget rule end-to-end. A fresh single-node
//            long-poll with timeout=30000 (the production client value) must hold
//            the wait (premise check: answer later than 29 s) and must complete
//            under the 55 s total budget (60 s nginx proxy_read_timeout minus 5 s
//            margin), with a valid JSON body carrying next_batch.
//   input:  none (spawns its own node on a free loopback port)
//   output: asserts HTTP 200, next_batch present, elapsed within (29 s, 55 s)
//   sideEffects: spawns and stops a matrix-hs child, removes its data dir
// longpoll_timeout30_responds_within_budget:end
#[test]
fn longpoll_timeout30_responds_within_budget() {
    let port = free_port();
    let dir = std::env::temp_dir().join(format!("mrgd-longpoll-budget-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    // The server binary closes self-registration by default; the token file env
    // opens the one-time-token path this test registers through.
    let tokfile = std::env::temp_dir().join(format!("mrgd-budget-tok-{}.tok", std::process::id()));
    std::fs::write(&tokfile, "budget-test-token").unwrap();
    let mut c = Command::new(common::matrix_hs_bin());
    c.env_remove("MATRIX_HS_KEYS_PSK")
        .env_remove("MATRIX_HS_ZENOH_CONNECT")
        .env_remove("MATRIX_HS_ZENOH_LISTEN")
        .env_remove("MATRIX_HS_ZENOH_SCOUTING")
        .env_remove("MATRIX_HS_ZENOH_MODE")
        .env_remove("MATRIX_HS_CARRIERS")
        .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
        .env("MATRIX_HS_DATA_DIR", &dir)
        .env("MATRIX_HS_REGISTRATION_TOKEN_FILE", &tokfile)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = crate::common::test_child::ChildGuard::spawn(&mut c);
    wait_up(&mut child, port);

    let outcome = run_budget_case(port, &tokfile, &dir, &mut child);

    // Take the stderr pipe before stopping the server: terminate() reaps the
    // Child, so child() afterwards would panic "child already taken". Read it
    // after the stop: read_to_string on a live child's stderr blocks until EOF.
    let stderr_pipe = child.child().stderr.take();
    child.terminate();
    let mut stderr = String::new();
    if let Some(mut e) = stderr_pipe {
        let _ = e.read_to_string(&mut stderr);
    }
    if let Err(msg) = outcome {
        panic!("{msg}\nServer stderr:\n{stderr}");
    }

    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&tokfile);
}

fn run_budget_case(
    port: u16,
    tokfile: &std::path::Path,
    _dir: &std::path::Path,
    _child: &mut crate::common::test_child::ChildGuard,
) -> Result<(), String> {
    // Register through the one-time token gate, create a room, take the sync position.
    let token = register_token(port)?;

    let _create = post_retry(
        port,
        "/_matrix/client/v3/createRoom",
        r#"{"name":"budget-test-room"}"#,
        Some(&token),
        "room_id",
        "createRoom",
    )?;

    let s0 = get_retry(port, "/_matrix/client/v3/sync?timeout=0", Some(&token), "next_batch", "initial sync")?;
    let since = s0
        .get("next_batch")
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("next_batch is not a string in initial sync: {s0}"))?
        .to_string();

    // Long-poll at the production client timeout. Read timeout stays above the
    // 55 s budget so a budget breach is measured, not cut off by the client.
    let t0 = Instant::now();
    let resp = get(
        port,
        &format!("/_matrix/client/v3/sync?timeout=30000&since={since}"),
        Some(&token),
        Duration::from_secs(70),
    );
    let elapsed = t0.elapsed();

    let resp = resp.ok_or_else(|| format!("long-poll sync got no response, waited {elapsed:?}"))?;
    if !resp.lines().next().is_some_and(|l| l.contains(" 200")) {
        return Err(format!("long-poll sync not 200: {}", resp.lines().next().unwrap_or("<empty>")));
    }
    if body_json(&resp).get("next_batch").is_none() {
        return Err(format!("response missing next_batch: {resp}"));
    }
    if elapsed >= Duration::from_secs(55) {
        return Err(format!("long-poll took {elapsed:?}, expected < 55s nginx budget"));
    }
    if elapsed <= Duration::from_secs(29) {
        return Err(format!(
            "long-poll premise not held: answered at {elapsed:?}, expected the 30s wait to be taken"
        ));
    }
    eprintln!("budget check passed: long-poll answered at {elapsed:?} (< 55s, wait held)");
    Ok(())
}
