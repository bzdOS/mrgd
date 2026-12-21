//! Loopback only; no cluster, no shared data dir, one test process at a time.

mod common;

// START_AI_HEADER
// MODULE: matrix-hs/src/device_keys_persist_test.rs
// PURPOSE: Integration test for durable E2EE device state: upload device_keys and
//          one_time_keys, restart the real node process on the same data dir, and
//          keys/query must return the same device blob and OTK counts; a claimed
//          OTK must stay gone after the next restart. Also covers the empty-map
//          rule of keys/query: an unknown user is OMITTED from the answer, never
//          returned as an empty device map.
// DEPENDENCIES: matrix-hs binary (common::matrix_hs_bin()), serde_json, std
// PUBLIC_API: device_keys_and_otks_survive_restart, device_with_keys_listed_after_restart
// END_AI_HEADER

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

// free_port:start
//   purpose: Reserve-then-release one loopback port so the spawned node can bind it.
//   input:  none
//   output: u16 port
//   sideEffects: briefly binds and releases the port
// free_port:end
fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

// get:start
//   purpose: One raw HTTP GET over loopback, optional bearer token.
//   input:  port; path; token
//   output: Some(raw response) or None when the connection failed
//   sideEffects: opens one TCP connection
// get:end
fn get(port: u16, path: &str, token: Option<&str>) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(5))).ok()?;
    let mut req = format!("GET {path} HTTP/1.1\r\nHost: x\r\n");
    if let Some(t) = token {
        req.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    req.push_str("Connection: close\r\n\r\n");
    s.write_all(req.as_bytes()).ok()?;
    let mut b = String::new();
    let _ = s.read_to_string(&mut b);
    Some(b)
}

// post:start
//   purpose: One raw HTTP POST with a JSON body over loopback, optional bearer token.
//   input:  port; path; body; token
//   output: Some(raw response) or None when the connection failed
//   sideEffects: opens one TCP connection
// post:end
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

// body_json:start
//   purpose: Parse the JSON body out of a raw HTTP response (after the blank line).
//   input:  raw
//   output: serde_json::Value (Null when unparsable)
//   sideEffects: none
// body_json:end
fn body_json(raw: &str) -> serde_json::Value {
    let body = raw.split("\r\n\r\n").nth(1).unwrap_or(raw);
    serde_json::from_str(body).unwrap_or(serde_json::Value::Null)
}

// retry:start
//   purpose: Repeat a setup/probe ATTEMPT (30 s deadline, 100 ms step) until it yields a
//            value; the read timeout of one attempt stays as it is in get()/post().
//   input:  what — label for the panic; attempt — closure returning Some(value) on success
//   output: the first value produced within the deadline
//   sideEffects: whatever one attempt does
// retry:end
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

const REG_TOKEN: &str = "dk-persist-test-token";

// reg_token_file:start
//   purpose: The registration token file of a test node, inside its data dir.
//   input:  dir — the node's data dir (created)
//   output: path of the token file holding REG_TOKEN
//   sideEffects: writes the file
// reg_token_file:end
fn reg_token_file(dir: &std::path::Path) -> std::path::PathBuf {
    let f = dir.join("registration.tok");
    std::fs::write(&f, REG_TOKEN).unwrap();
    f
}

// spawn_node:start
//   purpose: Start the real matrix-hs binary on a loopback port with a persistent data
//            dir (the restart keeps it) and no cluster env, so a restart replays journals.
//   input:  port; dir
//   output: Child
//   sideEffects: creates the data dir; spawns a process
// spawn_node:end
fn spawn_node(port: u16, dir: &std::path::Path) -> crate::common::test_child::ChildGuard {
    std::fs::create_dir_all(dir).unwrap();
    let mut c = Command::new(common::matrix_hs_bin());
    c.env_remove("MATRIX_HS_KEYS_PSK")
        .env_remove("MATRIX_HS_ZENOH_CONNECT")
        .env_remove("MATRIX_HS_ZENOH_LISTEN")
        .env_remove("MATRIX_HS_ZENOH_SCOUTING")
        .env_remove("MATRIX_HS_ZENOH_MODE")
        .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
        .env("MATRIX_HS_DATA_DIR", dir)
        // Self-registration is closed by default (1eb05ebd, 26.11); the token file opens the
        // one-time-token path register_user goes through. Without it every test here died on
        // "registration is disabled" and none of the restart checks ran.
        .env("MATRIX_HS_REGISTRATION_TOKEN_FILE", reg_token_file(dir))
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    crate::common::test_child::ChildGuard::spawn(&mut c)
}

// wait_up:start
//   purpose: Poll /versions until the node answers 200; fail fast if it exits.
//   input:  child; port
//   output: none (panics on exit or after 30 s)
//   sideEffects: none beyond the polls
// wait_up:end
fn wait_up(child: &mut crate::common::test_child::ChildGuard, port: u16) {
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

// stop_node:start
//   purpose: Stop the node under test by its exact pid: SIGTERM, wait up to 30 s,
//            SIGKILL on a hang, then reap. Never touches any other process.
//   input:  child
//   output: none
//   sideEffects: terminates and reaps the child
// stop_node:end
fn stop_node(child: &mut crate::common::test_child::ChildGuard) {
    let pid = child.id();
    unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
    let _ = child.wait_timeout(Duration::from_secs(30));
}

// register_user:start
//   purpose: Two-step UIA (m.login.dummy) registration; returns (user_id, device_id, token).
//   input:  port; username
//   output: (String, String, String)
//   sideEffects: two register requests
// register_user:end
fn register_user(port: u16, username: &str) -> (String, String, String) {
    let step1 = format!(r#"{{"username":"{username}","password":"pw"}}"#);
    let sess = retry("register session", || {
        post(port, "/_matrix/client/v3/register", &step1, None)
            .and_then(|raw| body_json(&raw)["session"].as_str().map(str::to_string))
    });
    let step2 = format!(
        r#"{{"username":"{username}","password":"pw","auth":{{"type":"m.login.registration_token","token":"{REG_TOKEN}","session":"{sess}"}}}}"#
    );
    let reg = retry("register response", || {
        post(port, "/_matrix/client/v3/register", &step2, None).filter(|raw| {
            let v = body_json(raw);
            v["user_id"].as_str().is_some()
                && v["device_id"].as_str().is_some()
                && v["access_token"].as_str().is_some()
        })
    });
    let v = body_json(&reg);
    let user_id = v["user_id"].as_str().unwrap_or_else(|| panic!("no user_id: {reg}")).to_string();
    let device_id = v["device_id"].as_str().unwrap_or_else(|| panic!("no device_id: {reg}")).to_string();
    let token = v["access_token"].as_str().unwrap_or_else(|| panic!("no access_token: {reg}")).to_string();
    (user_id, device_id, token)
}

// login:start
//   purpose: Log the same account back in after a restart with the SAME device_id, so the
//            test keeps talking about one device slot (access tokens are not persisted,
//            so every restart needs a fresh one).
//   input:  port; username; device_id
//   output: access token String
//   sideEffects: one POST /login
// login:end
fn login(port: u16, username: &str, device_id: &str) -> String {
    let body = format!(
        r#"{{"type":"m.login.password","identifier":{{"type":"m.id.user","user":"{username}"}},"password":"pw","device_id":"{device_id}"}}"#
    );
    let resp = retry("login access_token", || {
        post(port, "/_matrix/client/v3/login", &body, None)
            .filter(|raw| body_json(raw)["access_token"].as_str().is_some())
    });
    body_json(&resp)["access_token"]
        .as_str()
        .unwrap_or_else(|| panic!("login: no access_token: {resp}"))
        .to_string()
}

// device_keys_and_otks_survive_restart:start
//   purpose: Upload a device blob + 2 OTKs, restart the node, keys/query must return the
//            same blob and count 2; claim one OTK, restart again, count must be 1 (the
//            claimed key never comes back); an unknown user must be omitted, not {}.
//   input:  temp data dir
//   output: all assertions pass
//   sideEffects: spawns/stops nodes, writes journals in the temp dir, removes it at the end
// device_keys_and_otks_survive_restart:end
#[test]
fn device_keys_and_otks_survive_restart() {
    let port = free_port();
    let dir = std::env::temp_dir().join(format!("e2ee-keys-persist-{}", std::process::id()));
    let result = device_keys_and_otks_survive_restart_inner(port, &dir);
    if result.is_ok() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    result.expect("device_keys_and_otks_survive_restart failed");
}

fn device_keys_and_otks_survive_restart_inner(
    port: u16,
    dir: &std::path::Path,
) -> Result<(), String> {
    let mut child = spawn_node(port, dir);
    wait_up(&mut child, port);

    let (user_id, device_id, token) = register_user(port, "dkpersist");

    let dk_blob = serde_json::json!({
        "user_id": &user_id,
        "device_id": &device_id,
        "algorithms": ["m.olm.v1.curve25519-aes-sha2", "m.megolm.v1.aes-sha2"],
        "keys": { format!("curve25519:{device_id}"): "curve_pub", format!("ed25519:{device_id}"): "ed_pub" },
        "signatures": { &user_id: { format!("ed25519:{device_id}"): "sig" } }
    });
    let upload = serde_json::json!({
        "device_keys": dk_blob,
        "one_time_keys": {
            "signed_curve25519:AAAAAA": {"key": "otk_a"},
            "signed_curve25519:BBBBBB": {"key": "otk_b"}
        }
    });
    let up = post(port, "/_matrix/client/v3/keys/upload", &upload.to_string(), Some(&token))
        .ok_or("keys/upload: no response")?;
    let up_v = body_json(&up);
    if up_v["one_time_key_counts"]["signed_curve25519"].as_u64() != Some(2) {
        return Err(format!("upload counts != 2: {up}"));
    }

    let query_body = serde_json::json!({ "device_keys": { &user_id: [] } }).to_string();
    let q1 = body_json(
        &post(port, "/_matrix/client/v3/keys/query", &query_body, Some(&token))
            .ok_or("keys/query: no response")?,
    );
    if q1["device_keys"][&user_id][&device_id] != dk_blob {
        return Err(format!("pre-restart query lost the device blob: {q1}"));
    }
    if q1["one_time_key_counts"]["signed_curve25519"].as_u64() != Some(2) {
        return Err(format!("pre-restart counts != 2: {q1}"));
    }

    // ── restart 1: everything must come back ────────────────────────────────
    stop_node(&mut child);
    child = spawn_node(port, dir);
    wait_up(&mut child, port);
    let token = login(port, "dkpersist", &device_id);

    let q2 = body_json(
        &post(port, "/_matrix/client/v3/keys/query", &query_body, Some(&token))
            .ok_or("keys/query after restart: no response")?,
    );
    if q2["device_keys"][&user_id][&device_id] != dk_blob {
        return Err(format!("device_keys did NOT survive restart: {q2}"));
    }
    if q2["one_time_key_counts"]["signed_curve25519"].as_u64() != Some(2) {
        return Err(format!("OTK count did NOT survive restart (expected 2): {q2}"));
    }

    // An unknown user must be OMITTED, not answered with an empty device map.
    let ghost = serde_json::json!({ "device_keys": { "@ghost:nowhere.invalid": [] } }).to_string();
    let qg = body_json(
        &post(port, "/_matrix/client/v3/keys/query", &ghost, Some(&token))
            .ok_or("keys/query ghost: no response")?,
    );
    if qg["device_keys"].get("@ghost:nowhere.invalid").is_some() {
        return Err(format!("unknown user answered as an empty map (must be omitted): {qg}"));
    }

    // ── claim one OTK, restart 2: the claimed key must not come back ────────
    let claim_body =
        serde_json::json!({ "one_time_keys": { &user_id: { &device_id: "signed_curve25519" } } })
            .to_string();
    let cl = body_json(
        &post(port, "/_matrix/client/v3/keys/claim", &claim_body, None)
            .ok_or("keys/claim: no response")?,
    );
    if cl["one_time_keys"][&user_id][&device_id].as_object().map(|m| m.len()) != Some(1) {
        return Err(format!("claim returned no key: {cl}"));
    }

    stop_node(&mut child);
    child = spawn_node(port, dir);
    wait_up(&mut child, port);
    let token = login(port, "dkpersist", &device_id);

    let q3 = body_json(
        &post(port, "/_matrix/client/v3/keys/query", &query_body, Some(&token))
            .ok_or("keys/query after restart 2: no response")?,
    );
    if q3["one_time_key_counts"]["signed_curve25519"].as_u64() != Some(1) {
        return Err(format!("claimed OTK was resurrected by restart (expected 1): {q3}"));
    }

    stop_node(&mut child);
    Ok(())
}

// deleted_device_vanishes_from_keys_query:start
//   purpose: A device deleted via DELETE /devices/{id} must disappear from BOTH
//            GET /devices and keys/query, and stay gone after a restart (the
//            delete record replays over the earlier device_keys/otks blob).
//   input:  temp data dir
//   output: all assertions pass
//   sideEffects: spawns/stops nodes, writes journals in the temp dir, removes it at the end
// deleted_device_vanishes_from_keys_query:end
#[test]
fn deleted_device_vanishes_from_keys_query() {
    let port = free_port();
    let dir = std::env::temp_dir().join(format!("e2ee-keys-delete-{}", std::process::id()));
    let result = deleted_device_vanishes_from_keys_query_inner(port, &dir);
    if result.is_ok() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    result.expect("deleted_device_vanishes_from_keys_query failed");
}

fn deleted_device_vanishes_from_keys_query_inner(
    port: u16,
    dir: &std::path::Path,
) -> Result<(), String> {
    use std::io::{Read, Write};

    let mut child = spawn_node(port, dir);
    wait_up(&mut child, port);

    let (user_id, device_id, token) = register_user(port, "dkdelete");

    let dk_blob = serde_json::json!({
        "user_id": &user_id,
        "device_id": &device_id,
        "algorithms": ["m.olm.v1.curve25519-aes-sha2", "m.megolm.v1.aes-sha2"],
        "keys": { format!("curve25519:{device_id}"): "curve_pub", format!("ed25519:{device_id}"): "ed_pub" },
        "signatures": { &user_id: { format!("ed25519:{device_id}"): "sig" } }
    });
    let upload = serde_json::json!({
        "device_keys": dk_blob,
        "one_time_keys": { "signed_curve25519:AAAAAA": {"key": "otk_a"} }
    });
    post(port, "/_matrix/client/v3/keys/upload", &upload.to_string(), Some(&token))
        .ok_or("keys/upload: no response")?;

    let query_body = serde_json::json!({ "device_keys": { &user_id: [] } }).to_string();
    let q1 = body_json(
        &post(port, "/_matrix/client/v3/keys/query", &query_body, Some(&token))
            .ok_or("keys/query pre-delete: no response")?,
    );
    if q1["device_keys"][&user_id][&device_id] != dk_blob {
        return Err(format!("pre-delete query lost the device blob: {q1}"));
    }

    // UIA-gated DELETE /devices/{id}: first call answers the challenge, second
    // carries m.login.password + session.
    let path = format!("/_matrix/client/v3/devices/{device_id}");
    let addr = format!("127.0.0.1:{port}");
    let raw_delete = |body: &str| -> Option<String> {
        let mut stream = std::net::TcpStream::connect(&addr).ok()?;
        let req = format!(
            "DELETE {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(req.as_bytes()).ok()?;
        let mut buf = String::new();
        stream.read_to_string(&mut buf).ok()?;
        buf.split("\r\n\r\n").nth(1).map(|s| s.to_string())
    };
    let challenge = body_json(&raw_delete("{}").ok_or("DELETE devices: no response")?);
    let session = challenge["session"].as_str().ok_or("DELETE devices: no UIA session")?.to_string();
    let auth = serde_json::json!({
        "auth": { "type": "m.login.password", "session": session, "password": "pw" }
    });
    let done = raw_delete(&auth.to_string()).ok_or("DELETE devices (auth): no response")?;
    if !done.contains("{}") {
        return Err(format!("DELETE devices did not answer 200 {{}}: {done}"));
    }

    let devs = body_json(&get(port, "/_matrix/client/v3/devices", Some(&token))
        .ok_or("GET /devices: no response")?);
    if devs["devices"].as_array().map(|a| a.iter().any(|d| d["device_id"] == device_id)).unwrap_or(false) {
        return Err(format!("deleted device still listed by GET /devices: {devs}"));
    }

    let q2 = body_json(
        &post(port, "/_matrix/client/v3/keys/query", &query_body, Some(&token))
            .ok_or("keys/query post-delete: no response")?,
    );
    if q2["device_keys"][&user_id].get(&device_id).is_some() {
        return Err(format!("deleted device still returned by keys/query: {q2}"));
    }

    // ── restart: the delete record must beat the earlier blob on replay ──────
    stop_node(&mut child);
    child = spawn_node(port, dir);
    wait_up(&mut child, port);
    let token = login(port, "dkdelete", &device_id);
    let q3 = body_json(
        &post(port, "/_matrix/client/v3/keys/query", &query_body, Some(&token))
            .ok_or("keys/query after restart: no response")?,
    );
    if q3["device_keys"][&user_id].get(&device_id).is_some() {
        return Err(format!("deleted device resurrected by restart: {q3}"));
    }

    stop_node(&mut child);
    Ok(())
}

// device_with_keys_listed_after_restart:start
//   purpose: A second device that uploaded keys must still be listed by GET /devices
//            after a restart and be deletable there; before, the device list was not
//            restored, its keys stayed in keys/query forever and senders shared room
//            keys with every dead device of the account (BareChat media send timed out).
//   input:  temp data dir
//   output: all assertions pass
//   sideEffects: spawns/stops nodes, writes journals in the temp dir, removes it at the end
// device_with_keys_listed_after_restart:end
#[test]
fn device_with_keys_listed_after_restart() {
    let port = free_port();
    let dir = std::env::temp_dir().join(format!("e2ee-keys-listed-{}", std::process::id()));
    let result = device_with_keys_listed_after_restart_inner(port, &dir);
    if result.is_ok() {
        let _ = std::fs::remove_dir_all(&dir);
    }
    result.expect("device_with_keys_listed_after_restart failed");
}

fn device_with_keys_listed_after_restart_inner(
    port: u16,
    dir: &std::path::Path,
) -> Result<(), String> {
    let mut child = spawn_node(port, dir);
    wait_up(&mut child, port);
    let (user_id, _first, _t0) = register_user(port, "dklisted");
    let ghost = "GHOSTDEV1";
    let gtoken = login(port, "dklisted", ghost);
    let dk_blob = serde_json::json!({
        "user_id": &user_id,
        "device_id": ghost,
        "algorithms": ["m.olm.v1.curve25519-aes-sha2", "m.megolm.v1.aes-sha2"],
        "keys": { format!("curve25519:{ghost}"): "curve_pub", format!("ed25519:{ghost}"): "ed_pub" },
        "signatures": { &user_id: { format!("ed25519:{ghost}"): "sig" } }
    });
    post(port, "/_matrix/client/v3/keys/upload",
         &serde_json::json!({ "device_keys": dk_blob }).to_string(), Some(&gtoken))
        .ok_or("keys/upload: no response")?;

    stop_node(&mut child);
    child = spawn_node(port, dir);
    wait_up(&mut child, port);
    let token = login(port, "dklisted", "FRESHDEV1");

    let devs = body_json(&get(port, "/_matrix/client/v3/devices", Some(&token))
        .ok_or("GET /devices: no response")?);
    let listed = |v: &serde_json::Value| v["devices"].as_array()
        .map(|a| a.iter().any(|d| d["device_id"] == ghost)).unwrap_or(false);
    if !listed(&devs) {
        return Err(format!("device with keys on disk not listed after restart: {devs}"));
    }

    let path = format!("/_matrix/client/v3/devices/{ghost}");
    let addr = format!("127.0.0.1:{port}");
    let raw_delete = |body: &str| -> Option<String> {
        let mut stream = std::net::TcpStream::connect(&addr).ok()?;
        let req = format!(
            "DELETE {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(req.as_bytes()).ok()?;
        let mut buf = String::new();
        stream.read_to_string(&mut buf).ok()?;
        buf.split("\r\n\r\n").nth(1).map(|s| s.to_string())
    };
    let challenge = body_json(&raw_delete("{}").ok_or("DELETE devices: no response")?);
    let session = challenge["session"].as_str().ok_or("DELETE devices: no UIA session")?.to_string();
    let auth = serde_json::json!({
        "auth": { "type": "m.login.password", "session": session, "password": "pw" }
    });
    raw_delete(&auth.to_string()).ok_or("DELETE devices (auth): no response")?;

    let query_body = serde_json::json!({ "device_keys": { &user_id: [] } }).to_string();
    let q = body_json(&post(port, "/_matrix/client/v3/keys/query", &query_body, Some(&token))
        .ok_or("keys/query: no response")?);
    if q["device_keys"][&user_id].get(ghost).is_some() {
        return Err(format!("deleted restored device still in keys/query: {q}"));
    }
    stop_node(&mut child);
    Ok(())
}
