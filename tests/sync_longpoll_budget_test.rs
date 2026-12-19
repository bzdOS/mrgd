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
    let ch = match post(port, "/_matrix/client/v3/register", r#"{"username":"budgetu","password":"pw"}"#, None) {
        Some(v) => v,
        None => return Err("register request failed".to_string()),
    };
    let sess = body_json(&ch)
        .get("session")
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("no session in register response: {ch}"))?
        .to_string();
    let reg = match post(
        port,
        "/_matrix/client/v3/register",
        &format!(
            r#"{{"username":"budgetu","password":"pw","auth":{{"type":"m.login.registration_token","token":"budget-test-token","session":"{sess}"}}}}"#
        ),
        None,
    ) {
        Some(v) => v,
        None => return Err("register completion failed".to_string()),
    };
    let token = body_json(&reg)
        .get("access_token")
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("no access_token in register response: {reg}"))?
        .to_string();

    let create = match post(
        port,
        "/_matrix/client/v3/createRoom",
        r#"{"name":"budget-test-room"}"#,
        Some(&token),
    ) {
        Some(v) => v,
        None => return Err("createRoom failed".to_string()),
    };
    if body_json(&create).get("room_id").is_none() {
        return Err(format!("no room_id in createRoom response: {create}"));
    }

    let s0 = match get(port, "/_matrix/client/v3/sync?timeout=0", Some(&token), Duration::from_secs(5)) {
        Some(v) => v,
        None => return Err("initial sync failed".to_string()),
    };
    let since = body_json(&s0)
        .get("next_batch")
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("no next_batch in initial sync: {s0}"))?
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
