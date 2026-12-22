//! Sync filter respect — loopback only; no cluster, no data reuse.

mod common;

// START_AI_HEADER
// MODULE: tests/sync_timeline_limit.rs
// PURPOSE: Verify that initial /sync respects room.timeline.limit from the
//          sync filter JSON, returns full snapshots when no filter is given,
//          and incremental sync does not duplicate events.
// DEPENDENCIES: matrix-hs binary (common::matrix_hs_bin()), serde_json, std
// PUBLIC_API: none (test binary)
// END_AI_HEADER

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

/// Serializes process start-up in this module. The three tests run as parallel
/// threads of one process; free_port() alone lets two of them pick the same
/// ephemeral port before either server has bound it, so one test would talk to
/// the other test's server. The lock is held for the whole test, which also
/// keeps at most one matrix-hs alive at a time.
static SERVER_LOCK: Mutex<()> = Mutex::new(());

fn lock_server() -> MutexGuard<'static, ()> {
    SERVER_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn get(port: u16, path: &str, token: Option<&str>) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(60))).ok()?;
    let mut req = format!("GET {path} HTTP/1.1\r\nHost: x\r\n");
    if let Some(t) = token {
        req.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    req.push_str("Connection: close\r\n\r\n");
    s.write_all(req.as_bytes()).ok()?;
    let mut b = String::new();
    if let Err(e) = s.read_to_string(&mut b) {
        panic!("GET {path}: read failed after {} bytes: {e}", b.len());
    }
    Some(b)
}

fn post(port: u16, path: &str, body: &str, token: Option<&str>) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(60))).ok()?;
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
    if let Err(e) = s.read_to_string(&mut b) {
        panic!("POST {path}: read failed after {} bytes: {e}", b.len());
    }
    Some(b)
}

/// PUT helper (same as POST but with PUT method).
fn put(port: u16, path: &str, body: &str, token: Option<&str>) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(60))).ok()?;
    let mut req = format!(
        "PUT {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(t) = token {
        req.push_str(&format!("Authorization: Bearer {t}\r\n"));
    }
    req.push_str("Connection: close\r\n\r\n");
    req.push_str(body);
    s.write_all(req.as_bytes()).ok()?;
    let mut b = String::new();
    if let Err(e) = s.read_to_string(&mut b) {
        panic!("PUT {path}: read failed after {} bytes: {e}", b.len());
    }
    Some(b)
}

fn body_json(raw: &str) -> serde_json::Value {
    let body = raw.split("\r\n\r\n").nth(1).unwrap_or(raw);
    serde_json::from_str(body).unwrap_or(serde_json::Value::Null)
}

// Setup requests repeat the ATTEMPT through the common retry (30 s deadline,
// 100 ms step); the read timeout of one attempt stays 60 s in get()/post()/put().
// Measured /sync calls are never wrapped.
fn post_ok(port: u16, path: &str, body: &str, token: Option<&str>) -> String {
    crate::common::retry::retry(&format!("POST {path} 200"), || {
        post(port, path, body, token).filter(|raw| raw.lines().next().is_some_and(|l| l.contains(" 200")))
    })
}

fn put_ok(port: u16, path: &str, body: &str, token: Option<&str>) -> String {
    crate::common::retry::retry(&format!("PUT {path} 200"), || {
        put(port, path, body, token).filter(|raw| raw.lines().next().is_some_and(|l| l.contains(" 200")))
    })
}

fn get_ok(port: u16, path: &str, token: Option<&str>) -> String {
    crate::common::retry::retry(&format!("GET {path} 200"), || {
        get(port, path, token).filter(|raw| raw.lines().next().is_some_and(|l| l.contains(" 200")))
    })
}

// json_str:start
//   purpose: One string field of an HTTP JSON response, or a panic that carries the raw response.
//   input:  raw — the HTTP response text; field — the JSON key to read.
//   output: the field as a String; panics with `raw` when the body is not JSON or the field is absent or not a string.
//   sideEffects: none.
// json_str:end
fn json_str(raw: &str, field: &str) -> String {
    body_json(raw)
        .get(field)
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .unwrap_or_else(|| panic!("no {field} in response; raw HTTP response:\n{raw}"))
}

// register_user_token:start
//   purpose: One-time-token registration for a fresh user, returning the access token.
//   input:  port — loopback server port; username — localpart to register; token_file — path to token file.
//   output: access token String; panics with the raw HTTP status and body on any failed/missing field.
//   sideEffects: two POST /_matrix/client/v3/register requests over loopback; no data reuse.
// register_user_token:end
fn register_user_token(port: u16, username: &str, token_value: &str) -> String {
    let step1 = format!(r#"{{"username":"{username}","password":"pw"}}"#);
    let sess = crate::common::retry::retry(&format!("register step1 {username} session"), || {
        body_json(&post(port, "/_matrix/client/v3/register", &step1, None)?)["session"]
            .as_str()
            .map(str::to_string)
    });
    let step2 = format!(
        r#"{{"username":"{username}","password":"pw","auth":{{"type":"m.login.registration_token","token":"{token_value}","session":"{sess}"}}}}"#
    );
    crate::common::retry::retry(&format!("register step2 {username} access_token"), || {
        body_json(&post(port, "/_matrix/client/v3/register", &step2, None)?)["access_token"]
            .as_str()
            .map(str::to_string)
    })
}

fn child_stderr(child: &mut Child) -> String {
    match child.stderr.take() {
        Some(mut se) => {
            let mut err = String::new();
            let _ = se.read_to_string(&mut err);
            err
        }
        None => String::new(),
    }
}

// test_server:start
//   purpose: One live matrix-hs for a process test, owning its temp data dir,
//            its registration token file and the module-wide start-up lock;
//            killed and reaped (and its files removed) on drop, panic included.
//   input:  tag — temp dir suffix; token — one-time registration token written in-test.
//   output: TestServer whose `.port` serves /_matrix/client/versions.
//   sideEffects: spawns matrix-hs on loopback; serialized by SERVER_LOCK.
// test_server:end
struct TestServer {
    port: u16,
    child: Option<crate::common::test_child::ChildGuard>,
    dir: PathBuf,
    tokfile: PathBuf,
    _guard: MutexGuard<'static, ()>,
}

impl TestServer {
    fn spawn(tag: &str, token: &str) -> TestServer {
        let guard = lock_server();
        let port = free_port();
        let dir = std::env::temp_dir().join(format!("mrgd-sync-{tag}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let tokfile = dir.join("registration.token");
        std::fs::write(&tokfile, token).unwrap();
        let mut c = Command::new(common::matrix_hs_bin());
        c.env_remove("MATRIX_HS_KEYS_PSK")
            .env_remove("MATRIX_HS_ZENOH_CONNECT")
            .env_remove("MATRIX_HS_ZENOH_LISTEN")
            .env_remove("MATRIX_HS_ZENOH_SCOUTING")
            .env_remove("MATRIX_HS_ZENOH_MODE")
            .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
            .env("MATRIX_HS_DATA_DIR", &dir)
            .env("MATRIX_HS_REGISTRATION_TOKEN_FILE", &tokfile)
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let child = crate::common::test_child::ChildGuard::spawn(&mut c);
        let mut server = TestServer { port, child: Some(child), dir, tokfile, _guard: guard };
        server.wait_up();
        server
    }

    fn wait_up(&mut self) {
        let port = self.port;
        let child = self.child.as_mut().unwrap();
        crate::common::retry::retry("server did not start", || {
            if get(port, "/_matrix/client/versions", None).is_some_and(|l| l.contains(" 200")) {
                return Some(());
            }
            match child.try_wait() {
                Ok(Some(_)) => panic!("process exited before serving; child stderr:\n{}", child_stderr(child.child())),
                Ok(None) => {}
                Err(e) => panic!("wait_up: try_wait failed: {e}"),
            }
            None
        });
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some(child) = self.child.take() {
            drop(child);
        }
        let _ = std::fs::remove_file(&self.tokfile);
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Helper: send a single message event to a room for an authenticated user.
fn send_message(port: u16, token: &str, room_id: &str, msg_body: &str) {
    let ev = format!(
        r#"{{"msgtype":"m.text","body":"{}"}}"#,
        msg_body
    );
    // PUT not POST; requires txnId in path.
    let txn_id = format!("txn-{}", msg_body.replace('-', "_"));
    put_ok(
        port,
        &format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/{txn_id}"),
        &ev,
        Some(token),
    );
}

/// Count timeline.events in a join room of the sync response.
fn timeline_event_count(resp_raw: &str) -> usize {
    let resp = body_json(resp_raw);
    let rooms = resp.get("rooms").and_then(|r| r.get("join")).unwrap_or(&serde_json::Value::Null);
    let mut total = 0usize;
    if let serde_json::Value::Object(room_map) = rooms {
        for (_room_id, room_val) in room_map {
            if let Some(events) = room_val.get("timeline").and_then(|t| t.get("events")) {
                if let serde_json::Value::Array(arr) = events {
                    total += arr.len();
                }
            }
        }
    }
    total
}

/// Get next_batch token from sync response.
fn next_batch(resp_raw: &str) -> Option<String> {
    body_json(resp_raw)
        .get("next_batch")
        .and_then(|v| v.as_str())
        .map(String::from)
}

// sync_initial_filtered_returns_no_timeline:start
//   purpose: initial /sync with lazy_load_members returns the room skeleton with an
//            empty timeline and limited=true; history is paged through /messages.
//   input:  none (loopback matrix-hs on a free port; one-time registration token written in-test)
//   output: timeline_event_count(sync response) == 0 and room.timeline.limited == true
//   sideEffects: spawns matrix-hs on loopback; the child is killed and reaped before the temp dir is removed
// sync_initial_filtered_returns_no_timeline:end
/// TEST 1: initial sync with a lazy-load filter returns a skeleton, no timeline.
#[test]
fn sync_initial_filtered_returns_no_timeline() {
    let server = TestServer::spawn("filter", "sync-filter-test-token");
    let port = server.port;

    // One-time-token registration.
    let token = register_user_token(port, "syncu", "sync-filter-test-token");

    // Create a room.
    let create = post_ok(
        port,
        "/_matrix/client/v3/createRoom",
        r#"{"name":"filter-test-room"}"#,
        Some(&token),
    );
    let room_id = json_str(&create, "room_id");

    // Send 5 messages.
    for i in 1..=5 {
        send_message(port, &token, &room_id, &format!("msg-{i}"));
    }

    // Initial sync WITH filter: room.timeline.limit=1.
    let filter = serde_json::json!({
        "room": {
            "timeline": { "limit": 1 },
            "state": { "lazy_load_members": true }
        }
    });
    let filter_str = filter.to_string();
    let sync_filtered = get(
        port,
        &format!("/_matrix/client/v3/sync?filter={}", urlencoding_encode(&filter_str)),
        Some(&token),
    ).unwrap();
    let count_with_limit = timeline_event_count(&sync_filtered);
    assert_eq!(
        count_with_limit, 0,
        "the filtered initial snapshot must carry no timeline events, got {count_with_limit}"
    );
    let resp = body_json(&sync_filtered);
    let timeline = &resp["rooms"]["join"][&room_id]["timeline"];
    assert_eq!(
        timeline["limited"],
        serde_json::json!(true),
        "an empty snapshot must tell the client the history is not complete; got {timeline}"
    );
}

/// URL-encode a string (minimal subset for JSON filter params).
fn urlencoding_encode(s: &str) -> String {
    use std::fmt::Write;
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => {
                write!(out, "%{:02X}", b).unwrap();
            }
        }
    }
    out
}

// sync_initial_no_filter_returns_full:start
//   purpose: initial /sync without a filter returns the full snapshot of all message events.
//   input:  none (loopback matrix-hs on a free port; one-time registration token written in-test)
//   output: timeline_event_count(sync response) == 3 (all sent messages)
//   sideEffects: spawns matrix-hs on loopback; the child is killed and reaped before the temp dir is removed
// sync_initial_no_filter_returns_full:end
/// TEST 2: initial sync WITHOUT filter returns all messages (full snapshot).
#[test]
fn sync_initial_no_filter_returns_full() {
    let server = TestServer::spawn("full", "sync-full-test-token");
    let port = server.port;

    // One-time-token registration.
    let token = register_user_token(port, "fullu", "sync-full-test-token");

    // Create room + send 3 messages.
    let create = post_ok(
        port,
        "/_matrix/client/v3/createRoom",
        r#"{"name":"full-snapshot-room"}"#,
        Some(&token),
    );
    let room_id = json_str(&create, "room_id");
    for i in 1..=3 {
        send_message(port, &token, &room_id, &format!("full-msg-{i}"));
    }

    // Initial sync WITHOUT filter — should return all 3 messages.
    let sync_no_filter = get(
        port,
        "/_matrix/client/v3/sync?timeout=0",
        Some(&token),
    ).unwrap();
    let count_without = timeline_event_count(&sync_no_filter);
    assert_eq!(count_without, 3, "without filter expected 3 timeline events, got {count_without}");
}

// sync_incremental_no_duplicates:start
//   purpose: incremental /sync with since returns only the new events, never duplicating ones already seen.
//   input:  none (loopback matrix-hs on a free port; one-time registration token written in-test)
//   output: timeline_event_count(incremental sync response) == 2 (the two messages sent after the since token)
//   sideEffects: spawns matrix-hs on loopback; the child is killed and reaped before the temp dir is removed
// sync_incremental_no_duplicates:end
/// TEST 3: incremental sync (with since) does not duplicate events already seen.
#[test]
fn sync_incremental_no_duplicates() {
    let server = TestServer::spawn("incr", "sync-incr-test-token");
    let port = server.port;

    // One-time-token registration.
    let token = register_user_token(port, "incru", "sync-incr-test-token");

    // Create room.
    let create = post_ok(
        port,
        "/_matrix/client/v3/createRoom",
        r#"{"name":"incr-no-dup-room"}"#,
        Some(&token),
    );
    let room_id = json_str(&create, "room_id");

    // Initial sync to get since token.
    let s0 = get(port, "/_matrix/client/v3/sync?timeout=0", Some(&token)).unwrap();
    let since = next_batch(&s0).unwrap();
    let _count_initial = timeline_event_count(&s0);

    // Send 2 new messages.
    for i in 1..=2 {
        send_message(port, &token, &room_id, &format!("incr-msg-{i}"));
    }

    // Incremental sync with since — should NOT duplicate earlier events.
    let s1 = get(
        port,
        &format!("/_matrix/client/v3/sync?timeout=0&since={since}"),
        Some(&token),
    ).unwrap();
    let count_incremental = timeline_event_count(&s1);
    // Incremental should only have the 2 NEW events, not the initial ones.
    assert_eq!(count_incremental, 2, "incremental expected 2 new timeline events, got {count_incremental}");
}

// ignored_user_hidden_then_restored:start
//   purpose: m.ignored_user_list hides that sender's timeline events from /sync,
//            and lifting the ignore restores them.
//   input:  none (loopback matrix-hs on a free port, two registered users)
//   output: the ignored sender's message absent while ignored, present afterwards
//   sideEffects: spawns matrix-hs on loopback; child killed and reaped on drop
// ignored_user_hidden_then_restored:end
#[test]
fn ignored_user_hidden_then_restored() {
    let server = TestServer::spawn("ignore", "sync-ignore-test-token");
    let port = server.port;

    let viewer = register_user_token(port, "ignoreview", "sync-ignore-test-token");
    std::fs::write(&server.tokfile, "sync-ignore-test-token-2").unwrap();
    let other = register_user_token(port, "ignoreother", "sync-ignore-test-token-2");

    let who = get_ok(port, "/_matrix/client/v3/account/whoami", Some(&viewer));
    let viewer_id = json_str(&who, "user_id");
    let who = get_ok(port, "/_matrix/client/v3/account/whoami", Some(&other));
    let other_id = json_str(&who, "user_id");

    let create = post_ok(
        port,
        "/_matrix/client/v3/createRoom",
        r#"{"name":"ignore-room"}"#,
        Some(&viewer),
    );
    let room_id = json_str(&create, "room_id");

    post_ok(
        port,
        &format!("/_matrix/client/v3/rooms/{room_id}/invite"),
        &format!(r#"{{"user_id":"{other_id}"}}"#),
        Some(&viewer),
    );
    post_ok(
        port,
        &format!("/_matrix/client/v3/rooms/{room_id}/join"),
        "{}",
        Some(&other),
    );

    send_message(port, &other, &room_id, "from-ignored");

    let ignore_path = format!(
        "/_matrix/client/v3/user/{viewer_id}/account_data/m.ignored_user_list"
    );
    put_ok(
        port,
        &ignore_path,
        &format!(r#"{{"ignored_users":{{"{other_id}":{{}}}}}}"#),
        Some(&viewer),
    );

    let hidden = get(port, "/_matrix/client/v3/sync?timeout=0", Some(&viewer)).unwrap();
    assert!(
        !hidden.contains("from-ignored"),
        "ignored sender's event must be withheld; response: {hidden}"
    );
    let hidden_json = body_json(&hidden);
    let state_events = hidden_json["rooms"]["join"][&room_id]["state"]["events"]
        .as_array()
        .unwrap_or_else(|| panic!("no state.events; response: {hidden}"));
    assert!(
        state_events.iter().any(|ev| ev["sender"].as_str() == Some(other_id.as_str())),
        "state events from an ignored sender must still be delivered; response: {hidden}"
    );

    put_ok(
        port,
        &ignore_path,
        r#"{"ignored_users":{}}"#,
        Some(&viewer),
    );

    let restored = get(port, "/_matrix/client/v3/sync?timeout=0", Some(&viewer)).unwrap();
    assert!(
        restored.contains("from-ignored"),
        "event must return after the ignore is lifted; response: {restored}"
    );

    // Lenient: an older client may still write the array form. It must hide too.
    put_ok(
        port,
        &ignore_path,
        &format!(r#"{{"ignored_users":["{other_id}"]}}"#),
        Some(&viewer),
    );
    let lenient = get(port, "/_matrix/client/v3/sync?timeout=0", Some(&viewer)).unwrap();
    assert!(
        !lenient.contains("from-ignored"),
        "a lenient array form must also hide the sender; response: {lenient}"
    );
}

// INITIAL_SYNC_WIRE_LIMIT:start
//   purpose: The initial /sync wire budget of the hub's superset account, in
//            bytes of the HTTP response body as it travels (gzip): a
//            lazy_load_members initial sync of an account joined to the hub's
//            room set must fit in this, with the whole room state delivered.
//            Provenance: measurement of 18.12 on the 198-room superset account
//            (the "741 gate"). The fixture below is that account's shape at
//            >=190 rooms. Not to be raised for green.
//   input:  none
//   output: usize
//   sideEffects: none
// INITIAL_SYNC_WIRE_LIMIT:end
const INITIAL_SYNC_WIRE_LIMIT: usize = 102142;

// fixture_event_id:start
//   purpose: A deterministic event id with the entropy of a real one (a hash),
//            so compression is not flattered by counter-shaped ids.
//   input:  seq — fixture counter
//   output: "$" + 43 base64url characters
//   sideEffects: none
// fixture_event_id:end
fn fixture_event_id(seq: u64) -> String {
    use base64::Engine;
    use sha2::Digest;
    let hash = sha2::Sha256::digest(seq.to_le_bytes());
    format!("${}", base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(hash))
}

// seed_state_event:start
//   purpose: One state event of the wire fixture, applied through the same
//            remote-state path the hub replication uses; ids are deterministic
//            (fixture counter), so the fixture is byte-stable run to run.
//   input:  state — the node state; room/user/type/state_key/content; seq — fixture counter
//   output: none
//   sideEffects: one state event in the room's state (and its timeline entry)
// seed_state_event:end
fn seed_state_event(
    state: &mrgd::AppState,
    room: &str,
    user: &str,
    event_type: &str,
    state_key: &str,
    content: serde_json::Value,
    seq: &mut u64,
) {
    *seq += 1;
    state
        .apply_remote_state_event(mrgd::state::StateEvent {
            event_type: event_type.to_string(),
            state_key: state_key.to_string(),
            sender: user.to_string(),
            content,
            event_id: fixture_event_id(*seq),
            room_id: room.to_string(),
            origin_server_ts: *seq,
        })
        .expect("seed state event");
}

// seed_superset_account:start
//   purpose: The hub's superset account: one user joined to the hub room set of
//            the shape the live account holds — project hub rooms
//            (!hub-<slug>:hubd), queue rooms (!hubd-queue-<role>:hubd) and
//            fixture junk rooms. Every room carries the state a created room has
//            (create, power_levels, join_rules, history_visibility, encryption)
//            besides membership, name and topic; a history message per room is appended so the
//            timeline is not empty, as on the live account.
//   input:  state; user; state_body_repeat — multiplies every name/topic body
//           (1 = the fixture; the negative control runs it at 2)
//   output: the number of rooms seeded
//   sideEffects: rooms, state and timeline entries in `state`
// seed_superset_account:end
fn seed_superset_account(state: &mrgd::AppState, user: &str, state_body_repeat: usize) -> usize {
    let mut seq = 0u64;
    let mut rooms = 0usize;
    let mut seed = |room: &str, name: Option<&str>, topic: Option<&str>| {
        state.ensure_room_state(room);
        seed_state_event(
            state,
            room,
            user,
            "m.room.member",
            user,
            serde_json::json!({ "membership": "join" }),
            &mut seq,
        );
        for (event_type, content) in [
            ("m.room.create", serde_json::json!({ "creator": user, "room_version": "10" })),
            (
                "m.room.power_levels",
                serde_json::json!({
                    "users": { user: 100 }, "users_default": 0, "events_default": 0,
                    "state_default": 50, "ban": 50, "kick": 50, "redact": 50, "invite": 0
                }),
            ),
            ("m.room.join_rules", serde_json::json!({ "join_rule": "invite" })),
            ("m.room.history_visibility", serde_json::json!({ "history_visibility": "shared" })),
            ("m.room.encryption", serde_json::json!({ "algorithm": "m.megolm.v1.aes-sha2" })),
        ] {
            seed_state_event(state, room, user, event_type, "", content, &mut seq);
        }
        if let Some(name) = name {
            seed_state_event(
                state,
                room,
                user,
                "m.room.name",
                "",
                serde_json::json!({ "name": name.repeat(state_body_repeat) }),
                &mut seq,
            );
        }
        if let Some(topic) = topic {
            seed_state_event(
                state,
                room,
                user,
                "m.room.topic",
                "",
                serde_json::json!({ "topic": topic.repeat(state_body_repeat) }),
                &mut seq,
            );
        }
        seq += 1;
        state.append_room_timeline(
            room,
            serde_json::json!({
                "event_id": fixture_event_id(seq),
                "type": "m.room.message",
                "sender": user,
                "room_id": room,
                "origin_server_ts": seq,
                "content": { "msgtype": "m.text", "body": "history line" }
            }),
        );
        rooms += 1;
    };
    for i in 0..55 {
        // A hub topic is a card digest; 180 bytes models one without being the
        // giant that lives on a couple of live rooms.
        let topic = "d".repeat(180);
        seed(
            &runtime::hub::project_room_id(&format!("proj-{i}")),
            Some(&format!("project hub room {i}")),
            Some(&topic),
        );
    }
    for i in 0..85 {
        seed(&mrgd::hubd_bridge::queue_room_id(&format!("role-{i}")), None, None);
    }
    for i in 0..50 {
        seed(&format!("!fixture-junk-{i}:hubd"), None, None);
    }
    rooms
}

// client_first_sync_filter:start
//   purpose: The filter the real client sends on its first sync: timeline limit
//            1 and lazy_load_members on both room.timeline and room.state.
//   input:  none
//   output: the filter JSON, URL-encoded
//   sideEffects: none
// client_first_sync_filter:end
fn client_first_sync_filter() -> String {
    let lazy = serde_json::json!({ "lazy_load_members": true });
    let mut timeline = lazy.clone();
    timeline["limit"] = serde_json::json!(1);
    let filter = serde_json::json!({ "room": { "timeline": timeline, "state": lazy } });
    urlencoding_encode(&filter.to_string())
}

/// What one initial /sync of the superset account put on the wire.
struct SupersetSync {
    wire: usize,
    content_encoding: Option<String>,
    body: serde_json::Value,
    seeded: usize,
}

// superset_initial_sync:start
//   purpose: The initial /sync an authenticated superset account receives for
//            the client's filter, measured as it travels: the response bytes
//            before any decoding.
//   input:  gzip — whether the request offers Accept-Encoding: gzip
//   output: SupersetSync — wire bytes, content-encoding, decoded body, seeded rooms
//   sideEffects: in-process server state only; no process, no network, no data reuse
// superset_initial_sync:end
async fn superset_initial_sync(gzip: bool) -> SupersetSync {
    let state = mrgd::AppState::with_server_name("hubtest".to_string());
    let user = "@superset:hubtest";
    state
        .register_user("superset", &mrgd::auth::hash_password("pw").expect("hash"), "DEV1", false)
        .expect("register the superset account");
    let token = mrgd::auth::sign_token(&state.token_secret, user, "DEV1", 0);
    let seeded = seed_superset_account(&state, user, 1);

    let server = axum_test::TestServer::new(mrgd::router(state));
    let mut request = server
        .get(&format!("/_matrix/client/v3/sync?filter={}", client_first_sync_filter()))
        .add_header(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_str(&format!("Bearer {token}")).expect("bearer"),
        );
    if gzip {
        request = request.add_header(
            axum::http::header::ACCEPT_ENCODING,
            axum::http::HeaderValue::from_static("gzip"),
        );
    }
    let resp = request.await;
    resp.assert_status_ok();
    let content_encoding = resp
        .maybe_header(axum::http::header::CONTENT_ENCODING)
        .map(|v| v.to_str().expect("content-encoding").to_string());
    let raw = resp.as_bytes();
    let plain = if content_encoding.as_deref() == Some("gzip") {
        let mut out = Vec::new();
        flate2::read::GzDecoder::new(&raw[..])
            .read_to_end(&mut out)
            .expect("gunzip the sync body");
        out
    } else {
        raw.to_vec()
    };
    let body = serde_json::from_slice(&plain).expect("sync body is JSON");
    SupersetSync { wire: raw.len(), content_encoding, body, seeded }
}

// assert_every_room_has_mandatory_state:start
//   purpose: Every seeded room is joined and carries the state the client needs
//            to treat it correctly, encryption first of all.
//   input:  sync — a decoded superset sync
//   output: assertion
//   sideEffects: none
// assert_every_room_has_mandatory_state:end
fn assert_every_room_has_mandatory_state(sync: &SupersetSync) {
    let rooms = sync.body["rooms"]["join"].as_object().expect("rooms.join");
    assert_eq!(rooms.len(), sync.seeded, "every seeded room must be joined in the response");
    assert!(sync.seeded >= 190, "the fixture must model the superset account: {}", sync.seeded);
    for (room_id, room) in rooms {
        let events = room["state"]["events"].as_array().expect("state.events");
        for kind in [
            "m.room.create",
            "m.room.encryption",
            "m.room.power_levels",
            "m.room.join_rules",
            "m.room.history_visibility",
        ] {
            assert!(events.iter().any(|ev| ev["type"] == kind), "{room_id} lacks {kind}");
        }
    }
}

// test:initial_sync_of_the_superset_account_stays_under_the_wire_limit:start
//   purpose: The /sync wire gate as a test: the superset account's lazy initial
//            sync (>=190 rooms, whole state) offered gzip stays at or below
//            INITIAL_SYNC_WIRE_LIMIT bytes on the wire.
//   input:  none (in-process server, deterministic fixture)
//   output: assertion: wire bytes <= 102142 for >=190 joined rooms
//   sideEffects: in-process server state only
// test:initial_sync_of_the_superset_account_stays_under_the_wire_limit:end
#[tokio::test]
async fn initial_sync_of_the_superset_account_stays_under_the_wire_limit() {
    let sync = superset_initial_sync(true).await;
    assert_eq!(sync.content_encoding.as_deref(), Some("gzip"));
    assert_every_room_has_mandatory_state(&sync);
    let (wire, rooms) = (sync.wire, sync.seeded);
    let plain = serde_json::to_vec(&sync.body).expect("serialize").len();
    eprintln!("initial /sync wire: {wire} B gzip, {plain} B plain, {rooms} rooms (limit {INITIAL_SYNC_WIRE_LIMIT})");
    assert!(
        wire <= INITIAL_SYNC_WIRE_LIMIT,
        "initial /sync of {rooms} rooms took {wire} B on the wire, over the {INITIAL_SYNC_WIRE_LIMIT} B limit"
    );
}

// test:initial_sync_without_accept_encoding_is_plain_json:start
//   purpose: A client that offers no encoding gets the same body, uncompressed.
//   input:  none (in-process server, deterministic fixture)
//   output: assertion: no content-encoding; the raw bytes parse as the sync
//   sideEffects: in-process server state only
// test:initial_sync_without_accept_encoding_is_plain_json:end
#[tokio::test]
async fn initial_sync_without_accept_encoding_is_plain_json() {
    let sync = superset_initial_sync(false).await;
    assert_eq!(sync.content_encoding, None);
    assert_every_room_has_mandatory_state(&sync);
}

// test:compression_skips_media_and_small_answers:start
//   purpose: Only sizeable JSON is compressed: media keeps its bytes and a
//            short JSON answer is sent as is, both with gzip offered.
//   input:  none (in-process server)
//   output: assertion: no content-encoding; media bytes identical
//   sideEffects: in-process server state only
// test:compression_skips_media_and_small_answers:end
#[tokio::test]
async fn compression_skips_media_and_small_answers() {
    let state = mrgd::AppState::with_server_name("hubtest".to_string());
    state
        .register_user("media", &mrgd::auth::hash_password("pw").expect("hash"), "DEV1", false)
        .expect("register");
    let token = mrgd::auth::sign_token(&state.token_secret, "@media:hubtest", "DEV1", 0);
    let auth = axum::http::HeaderValue::from_str(&format!("Bearer {token}")).expect("bearer");
    let gzip = axum::http::HeaderValue::from_static("gzip");
    let server = axum_test::TestServer::new(mrgd::router(state));
    let picture = vec![7u8; 64 * 1024];

    let upload = server
        .post("/_matrix/media/v3/upload")
        .add_header(axum::http::header::AUTHORIZATION, auth.clone())
        .content_type("image/png")
        .bytes(picture.clone().into())
        .await;
    upload.assert_status_ok();
    let uri = upload.json::<serde_json::Value>()["content_uri"].as_str().expect("content_uri").to_string();
    let media_id = uri.strip_prefix("mxc://").expect("mxc uri");

    let download = server
        .get(&format!("/_matrix/client/v1/media/download/{media_id}"))
        .add_header(axum::http::header::AUTHORIZATION, auth)
        .add_header(axum::http::header::ACCEPT_ENCODING, gzip.clone())
        .await;
    download.assert_status_ok();
    assert!(download.maybe_header(axum::http::header::CONTENT_ENCODING).is_none());
    assert_eq!(download.as_bytes().to_vec(), picture);

    let versions = server
        .get("/_matrix/client/versions")
        .add_header(axum::http::header::ACCEPT_ENCODING, gzip)
        .await;
    versions.assert_status_ok();
    assert!(versions.as_bytes().len() < 1024, "pick a shorter answer for this check");
    assert!(versions.maybe_header(axum::http::header::CONTENT_ENCODING).is_none());
}

// lazy_initial_sync_carries_full_state_without_extra_members:start
//   purpose: A lazy initial /sync of an encrypted room carries m.room.encryption
//            and the rest of the room state; of the members only the caller and
//            the timeline sender; the timeline is empty and limited=true.
//   input:  none (loopback matrix-hs; a room with all state types, two joined
//           users and one invited)
//   output: every state type present, the silent members absent, empty limited timeline
//   sideEffects: spawns matrix-hs on loopback; child killed and reaped on drop
// lazy_initial_sync_carries_full_state_without_extra_members:end
#[test]
fn lazy_initial_sync_carries_full_state_without_extra_members() {
    let server = TestServer::spawn("state-min", "sync-state-min-token");
    let port = server.port;
    let token = register_user_token(port, "statemin", "sync-state-min-token");

    let create = post_ok(
        port,
        "/_matrix/client/v3/createRoom",
        r#"{"name":"card-room"}"#,
        Some(&token),
    );
    let room_id = json_str(&create, "room_id");

    for (kind, body) in [
        ("m.room.name", r#"{"name":"card-room"}"#),
        ("m.room.topic", r#"{"topic":"card topic"}"#),
        ("m.room.avatar", r#"{"url":"mxc://hubd/avatar"}"#),
        ("m.room.canonical_alias", r##"{"alias":"#card:localhost"}"##),
        ("m.room.encryption", r#"{"algorithm":"m.megolm.v1.aes-sha2"}"#),
    ] {
        put_ok(
            port,
            &format!("/_matrix/client/v3/rooms/{room_id}/state/{kind}/"),
            body,
            Some(&token),
        );
    }
    put_ok(
        port,
        &format!("/_matrix/client/v3/rooms/{room_id}/state/m.space.child/!child:localhost"),
        r#"{"via":[]}"#,
        Some(&token),
    );
    let caller = json_str(
        &get_ok(port, "/_matrix/client/v3/account/whoami", Some(&token)),
        "user_id",
    );
    put_ok(
        port,
        &format!("/_matrix/client/v3/rooms/{room_id}/state/m.room.member/@silent:localhost"),
        r#"{"membership":"invite"}"#,
        Some(&token),
    );
    send_message(port, &token, &room_id, "card-msg");

    let sync = get(
        port,
        &format!("/_matrix/client/v3/sync?filter={}", client_first_sync_filter()),
        Some(&token),
    ).unwrap();
    let resp = body_json(&sync);
    let room = &resp["rooms"]["join"][&room_id];
    let state = &room["state"]["events"];
    let types: Vec<&str> = state
        .as_array()
        .unwrap_or_else(|| panic!("no state.events; response: {sync}"))
        .iter()
        .filter_map(|ev| ev.get("type").and_then(|v| v.as_str()))
        .collect();

    for keep in [
        "m.room.create",
        "m.room.encryption",
        "m.room.power_levels",
        "m.room.join_rules",
        "m.room.history_visibility",
        "m.room.name",
        "m.room.topic",
        "m.room.avatar",
        "m.room.canonical_alias",
        "m.space.child",
    ] {
        assert!(types.contains(&keep), "lazy sync must keep {keep}; got {types:?}");
    }
    let members: Vec<&str> = state
        .as_array()
        .expect("state.events")
        .iter()
        .filter(|ev| ev["type"] == "m.room.member")
        .filter_map(|ev| ev["state_key"].as_str())
        .collect();
    assert_eq!(members, [caller.as_str()], "only the needed members");

    let timeline = &room["timeline"];
    assert_eq!(
        timeline["events"].as_array().map(|a| a.len()),
        Some(0),
        "the filtered snapshot must carry no timeline events; got {timeline}"
    );
    assert_eq!(
        timeline["limited"],
        serde_json::json!(true),
        "an empty snapshot must tell the client the history is not complete; got {timeline}"
    );
}

// invite_and_incremental_join_carry_room_state:start
//   purpose: An invite shows that the room is encrypted; the incremental sync in
//            which the room is first joined carries the state set before the
//            since-token, and a lazy one the members of the timeline senders.
//   input:  none (loopback matrix-hs, two registered users)
//   output: m.room.encryption in invite_state and in the joined room's state
//   sideEffects: spawns matrix-hs on loopback; child killed and reaped on drop
// invite_and_incremental_join_carry_room_state:end
#[test]
fn invite_and_incremental_join_carry_room_state() {
    let server = TestServer::spawn("join-state", "sync-join-state-token");
    let port = server.port;
    let owner = register_user_token(port, "owner", "sync-join-state-token");
    std::fs::write(&server.tokfile, "sync-join-state-token-2").unwrap();
    let guest = register_user_token(port, "guest", "sync-join-state-token-2");
    let whoami = |t: &str| {
        json_str(&get_ok(port, "/_matrix/client/v3/account/whoami", Some(t)), "user_id")
    };
    let (owner_id, guest_id) = (whoami(&owner), whoami(&guest));

    let create = post_ok(port, "/_matrix/client/v3/createRoom", r#"{"name":"secret"}"#, Some(&owner));
    let room_id = json_str(&create, "room_id");
    put_ok(
        port,
        &format!("/_matrix/client/v3/rooms/{room_id}/state/m.room.encryption/"),
        r#"{"algorithm":"m.megolm.v1.aes-sha2"}"#,
        Some(&owner),
    );
    let sync = |since: Option<&str>| {
        let since = since.map(|s| format!("&since={s}")).unwrap_or_default();
        get_ok(
            port,
            &format!("/_matrix/client/v3/sync?timeout=0&filter={}{since}", client_first_sync_filter()),
            Some(&guest),
        )
    };
    let start = next_batch(&sync(None)).expect("next_batch");

    post_ok(
        port,
        &format!("/_matrix/client/v3/rooms/{room_id}/invite"),
        &format!(r#"{{"user_id":"{guest_id}"}}"#),
        Some(&owner),
    );
    let invited = sync(None);
    let invite_state = body_json(&invited)["rooms"]["invite"][&room_id]["invite_state"]["events"].clone();
    assert!(
        invite_state.as_array().is_some_and(|a| a.iter().any(|e| e["type"] == "m.room.encryption")),
        "an invite must say the room is encrypted: {invited}"
    );

    post_ok(port, &format!("/_matrix/client/v3/rooms/{room_id}/join"), "{}", Some(&guest));
    let joined = sync(Some(&start));
    let joined_state = body_json(&joined)["rooms"]["join"][&room_id]["state"]["events"].clone();
    let joined_state = joined_state.as_array().unwrap_or_else(|| panic!("no state: {joined}"));
    for kind in ["m.room.create", "m.room.encryption", "m.room.name"] {
        assert!(
            joined_state.iter().any(|e| e["type"] == kind),
            "a newly joined room must carry {kind}: {joined}"
        );
    }

    let after_join = next_batch(&joined).expect("next_batch");
    send_message(port, &owner, &room_id, "later");
    let later = sync(Some(&after_join));
    let later_state = body_json(&later)["rooms"]["join"][&room_id]["state"]["events"].clone();
    assert!(
        later_state.as_array().is_some_and(|a| a.iter().any(|e| {
            e["type"] == "m.room.member" && e["state_key"] == owner_id.as_str()
        })),
        "a lazy sync must carry the member of a new timeline sender: {later}"
    );
}
