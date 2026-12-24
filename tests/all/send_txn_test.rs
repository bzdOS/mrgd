// START_AI_HEADER
// MODULE: tests/all/send_txn_test.rs
// PURPOSE: A send or redaction repeated with its transaction id makes one
//          event, also after a restart; only the sending device sees the id.
// INTENT: Every case goes over HTTP; a restart is a second state over the same
//         data directory.
// DEPENDENCIES: mrgd (router, AppState, persist), axum_test
// PUBLIC_API: (test binary)
// END_AI_HEADER

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum_test::TestServer;
use mrgd::{router, AppState};
use serde_json::{json, Value};

fn data_dir(name: &str) -> test_dir::TestDir {
    let dir = test_dir::TestDir::new(format!("mrgd-txn-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("data dir");
    dir
}

fn start(dir: &Path) -> TestServer {
    let state = AppState::with_data_dir(dir.to_path_buf());
    mrgd::persist::replay_from_dir(&state, dir).expect("replay");
    TestServer::new(router(state))
}

async fn register(server: &TestServer, user: &str) {
    let challenge: Value = server
        .post("/_matrix/client/v3/register")
        .json(&json!({ "username": user, "password": "pw" }))
        .await
        .json();
    server
        .post("/_matrix/client/v3/register")
        .json(&json!({ "username": user, "password": "pw",
                       "auth": { "type": "m.login.dummy", "session": challenge["session"] } }))
        .await
        .assert_status_ok();
}

async fn login(server: &TestServer, user: &str, device: &str) -> String {
    let body: Value = server
        .post("/_matrix/client/v3/login")
        .json(&json!({ "type": "m.login.password", "password": "pw", "device_id": device,
                       "identifier": { "type": "m.id.user", "user": user } }))
        .await
        .json();
    body["access_token"].as_str().expect("token").to_string()
}

// A public room of `token`'s user.
async fn room(server: &TestServer, token: &str) -> String {
    let body: Value = server
        .post("/_matrix/client/v3/createRoom")
        .authorization_bearer(token)
        .json(&json!({ "preset": "public_chat" }))
        .await
        .json();
    body["room_id"].as_str().expect("room").to_string()
}

async fn send(server: &TestServer, token: &str, room: &str, txn: &str) -> String {
    let body: Value = server
        .put(&format!("/_matrix/client/v3/rooms/{room}/send/m.room.message/{txn}"))
        .authorization_bearer(token)
        .json(&json!({ "msgtype": "m.text", "body": "hi" }))
        .await
        .json();
    body["event_id"].as_str().expect("event_id").to_string()
}

// The messages a device gets, as (event_id, transaction_id) pairs.
async fn seen(server: &TestServer, token: &str, room: &str, path: &str) -> Vec<(String, Value)> {
    let body: Value = server.get(path).authorization_bearer(token).await.json();
    let events = if path.contains("/sync") {
        &body["rooms"]["join"][room]["timeline"]["events"]
    } else {
        &body["chunk"]
    };
    events
        .as_array()
        .expect("events")
        .iter()
        .filter(|e| e["type"] == "m.room.message")
        .map(|e| {
            (e["event_id"].as_str().expect("id").to_string(), e["unsigned"]["transaction_id"].clone())
        })
        .collect()
}

#[tokio::test]
async fn a_repeated_send_is_one_event_also_after_a_restart() {
    let dir = data_dir("restart");
    let server = start(&dir);
    register(&server, "u").await;
    let token = login(&server, "u", "PHONE").await;
    let room = room(&server, &token).await;
    let first = send(&server, &token, &room, "t1").await;
    assert_eq!(send(&server, &token, &room, "t1").await, first);
    let second = send(&server, &token, &room, "t2").await;
    assert_ne!(second, first);

    mrgd::persist::compact_all(&dir);
    let server = start(&dir);
    assert_eq!(send(&server, &token, &room, "t1").await, first);
    let sync = "/_matrix/client/v3/sync";
    let messages = format!("/_matrix/client/v3/rooms/{room}/messages?dir=f&limit=50");
    for path in [sync, messages.as_str()] {
        assert_eq!(
            seen(&server, &token, &room, path).await,
            [(first.clone(), json!("t1")), (second.clone(), json!("t2"))],
            "{path}"
        );
    }
}

#[tokio::test]
async fn another_device_or_user_is_another_request_and_sees_no_id() {
    let dir = data_dir("others");
    let server = start(&dir);
    register(&server, "u").await;
    register(&server, "v").await;
    let phone = login(&server, "u", "PHONE").await;
    let desk = login(&server, "u", "DESK").await;
    let other = login(&server, "v", "PHONE").await;
    let room = room(&server, &phone).await;
    server
        .post(&format!("/_matrix/client/v3/join/{room}"))
        .authorization_bearer(&other)
        .await
        .assert_status_ok();
    let a = send(&server, &phone, &room, "t").await;
    let b = send(&server, &desk, &room, "t").await;
    let c = send(&server, &other, &room, "t").await;
    assert!(a != b && b != c && a != c);
    let sync = "/_matrix/client/v3/sync";
    let ids = |v: Vec<(String, Value)>| v.into_iter().map(|p| p.1).collect::<Vec<_>>();
    assert_eq!(ids(seen(&server, &desk, &room, sync).await), [Value::Null, json!("t"), Value::Null]);
    assert_eq!(ids(seen(&server, &other, &room, sync).await), [Value::Null, Value::Null, json!("t")]);
    // Not in the raw answer either.
    let body: Value = server.get(sync).authorization_bearer(&other).await.json();
    assert!(!body.to_string().contains("mrgd_txn"), "{body}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn equal_requests_at_once_make_one_event() {
    let dir = data_dir("at-once");
    let server = Arc::new(start(&dir));
    register(&server, "u").await;
    let token = login(&server, "u", "PHONE").await;
    let room = room(&server, &token).await;
    let tasks: Vec<_> = (0..16)
        .map(|_| {
            let (server, token, room) = (server.clone(), token.clone(), room.clone());
            tokio::spawn(async move { send(&server, &token, &room, "same").await })
        })
        .collect();
    let mut ids = std::collections::BTreeSet::new();
    for task in tasks {
        ids.insert(task.await.expect("send"));
    }
    assert_eq!(ids.len(), 1);
    let sync = "/_matrix/client/v3/sync";
    assert_eq!(seen(&server, &token, &room, sync).await.len(), 1);
}

#[tokio::test]
async fn a_repeated_redaction_is_one_event() {
    let dir = data_dir("redact");
    let server = start(&dir);
    register(&server, "u").await;
    let token = login(&server, "u", "PHONE").await;
    let room = room(&server, &token).await;
    let target = send(&server, &token, &room, "t1").await;
    let path = format!("/_matrix/client/v3/rooms/{room}/redact/{target}/r1");
    let redact = || async {
        let body: Value = server.put(&path).authorization_bearer(&token).json(&json!({})).await.json();
        body["event_id"].as_str().expect("event_id").to_string()
    };
    let first = redact().await;
    assert_eq!(redact().await, first);
    let server = start(&dir);
    let body: Value = server.put(&path).authorization_bearer(&token).json(&json!({})).await.json();
    assert_eq!(body["event_id"], first.as_str());
}
