//! Sync filter respect — loopback only; no cluster, no data reuse.

mod common;

// START_AI_HEADER
// MODULE: tests/sync_timeline_limit.rs
// PURPOSE: Verify that initial /sync respects room.timeline.limit from the
//          sync filter JSON, returns full snapshots when no filter is given,
//          and incremental sync does not duplicate events.
// DEPENDENCIES: matrix-hs binary (common::matrix_hs_bin()), serde_json, std
// PUBLIC_API: sync_initial_respects_filter_limit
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
//            bytes of the serialized HTTP response: a filtered
//            (lazy_load_members) initial sync of an account joined to the hub's
//            room set must fit in this. Provenance: measurement of 18.12 on the
//            198-room superset account (the "741 gate"); the live stand read
//            344818 B on 20.12 04:24Z, 3.4x over. The fixture below is that
//            account's shape at >=190 rooms. Not to be raised for green: the
//            live overshoot is tracked on its own.
//   input:  none
//   output: usize
//   sideEffects: none
// INITIAL_SYNC_WIRE_LIMIT:end
const INITIAL_SYNC_WIRE_LIMIT: usize = 102142;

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
            event_id: format!("$fixture-{seq}"),
            room_id: room.to_string(),
            origin_server_ts: *seq,
        })
        .expect("seed state event");
}

// seed_superset_account:start
//   purpose: The hub's superset account: one user joined to the hub room set of
//            the shape the live account holds — project hub rooms
//            (!hub-<slug>:hubd), queue rooms (!hubd-queue-<role>:hubd) and
//            fixture junk rooms. Room names and topics are the only bulky state
//            besides membership; a history message per room is appended so the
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
                "event_id": format!("$fixture-msg-{seq}"),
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

// superset_initial_sync_wire:start
//   purpose: Serialize the initial /sync response an authenticated superset
//            account receives with a lazy_load_members filter, exactly as the
//            client gets it (the router's JSON body, re-serialized with
//            serde_json::to_vec), and return (wire bytes, joined rooms).
//   input:  state_body_repeat — see seed_superset_account (1 = the fixture)
//   output: (usize wire bytes, usize joined rooms)
//   sideEffects: in-process server state only; no process, no network, no data reuse
// superset_initial_sync_wire:end
async fn superset_initial_sync_wire(state_body_repeat: usize) -> (usize, usize) {
    let state = mrgd::AppState::with_server_name("hubtest".to_string());
    let user = "@superset:hubtest";
    state
        .register_user("superset", &mrgd::auth::hash_password("pw").expect("hash"), "DEV1", false)
        .expect("register the superset account");
    let token = mrgd::auth::sign_token(&state.token_secret, user, "DEV1", 0);
    let seeded = seed_superset_account(&state, user, state_body_repeat);

    let server = axum_test::TestServer::new(mrgd::router(state));
    let filter = serde_json::json!({
        "room": {
            "timeline": { "limit": 10 },
            "state": { "lazy_load_members": true }
        }
    });
    let resp = server
        .get(&format!(
            "/_matrix/client/v3/sync?filter={}",
            urlencoding_encode(&filter.to_string())
        ))
        .add_header(
            axum::http::HeaderName::from_static("authorization"),
            axum::http::HeaderValue::from_str(&format!("Bearer {token}")).expect("bearer"),
        )
        .await;
    resp.assert_status_ok();
    let body: serde_json::Value = resp.json();
    let joined = body["rooms"]["join"].as_object().map(|m| m.len()).unwrap_or(0);
    assert_eq!(joined, seeded, "every seeded room must be joined in the response");
    (serde_json::to_vec(&body).expect("serialize the sync body").len(), joined)
}

// test:initial_sync_of_the_superset_account_stays_under_the_wire_limit:start
//   purpose: The /sync wire gate as a test: the superset account's filtered
//            initial sync (>=190 rooms, lazy_load_members) serialized as the
//            client receives it stays at or below INITIAL_SYNC_WIRE_LIMIT.
//   input:  none (in-process server, deterministic fixture)
//   output: assertion: wire bytes <= 102142 for >=190 joined rooms
//   sideEffects: in-process server state only
// test:initial_sync_of_the_superset_account_stays_under_the_wire_limit:end
#[tokio::test]
async fn initial_sync_of_the_superset_account_stays_under_the_wire_limit() {
    let (wire, rooms) = superset_initial_sync_wire(1).await;
    eprintln!("initial /sync wire: {wire} B for {rooms} rooms (limit {INITIAL_SYNC_WIRE_LIMIT})");
    assert!(
        rooms >= 190,
        "the fixture must model the superset account: {rooms} rooms < 190"
    );
    assert!(
        wire <= INITIAL_SYNC_WIRE_LIMIT,
        "initial /sync of {rooms} rooms serialized to {wire} B, over the {INITIAL_SYNC_WIRE_LIMIT} B wire limit"
    );
}

// filtered_initial_sync_is_skeleton_without_timeline:start
//   purpose: A filtered initial /sync returns the room identity only:
//            name (topic withheld for the wire budget) plus the caller's membership;
//            create/power_levels/join_rules/history_visibility, avatar,
//            canonical_alias and space state are withheld, the timeline is
//            empty and limited=true.
//   input:  none (loopback matrix-hs on a free port with a room carrying all types)
//   output: the name type present, topic and the bulky types absent, empty limited timeline
//   sideEffects: spawns matrix-hs on loopback; child killed and reaped on drop
// filtered_initial_sync_is_skeleton_without_timeline:end
#[test]
fn filtered_initial_sync_is_skeleton_without_timeline() {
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
    send_message(port, &token, &room_id, "card-msg");

    let filter = serde_json::json!({
        "room": {
            "timeline": { "limit": 1 },
            "state": { "lazy_load_members": true }
        }
    });
    let filter_str = filter.to_string();
    let sync = get(
        port,
        &format!("/_matrix/client/v3/sync?filter={}", urlencoding_encode(&filter_str)),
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

    for keep in ["m.room.name", "m.room.member"] {
        assert!(types.contains(&keep), "state minimum must keep {keep}; got {types:?}");
    }
    for drop in [
        "m.room.topic",
        "m.room.create",
        "m.room.power_levels",
        "m.room.join_rules",
        "m.room.history_visibility",
        "m.room.avatar",
        "m.room.canonical_alias",
        "m.space.child",
    ] {
        assert!(!types.contains(&drop), "state minimum must drop {drop}; got {types:?}");
    }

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
