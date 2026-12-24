// START_AI_HEADER
// MODULE: tests/account_sessions_test.rs
// PURPOSE: A password change ends the other sessions, for good, and a journal
//          left with an unfinished line does not swallow the next record.
// INTENT: Every case goes over HTTP; restarts are a second state over the same
//         data directory.
// DEPENDENCIES: mrgd (router, AppState, persist), axum_test
// PUBLIC_API: (test binary)
// END_AI_HEADER

use std::path::{Path, PathBuf};

use axum_test::TestServer;
use mrgd::{router, AppState};
use serde_json::{json, Value};

const PASSWORD: &str = "/_matrix/client/v3/account/password";
const WHOAMI: &str = "/_matrix/client/v3/account/whoami";

fn data_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mrgd-sess-{name}-{}", std::process::id()));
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

async fn login(server: &TestServer, user: &str, password: &str, device: &str) -> String {
    let body: Value = server
        .post("/_matrix/client/v3/login")
        .json(&json!({ "type": "m.login.password", "password": password, "device_id": device,
                       "identifier": { "type": "m.id.user", "user": user } }))
        .await
        .json();
    body["access_token"].as_str().expect("token").to_string()
}

async fn alive(server: &TestServer, token: &str) -> bool {
    server.get(WHOAMI).authorization_bearer(token).await.status_code() == 200
}

async fn change(server: &TestServer, token: &str, extra: Value) -> u16 {
    let challenge: Value = server
        .post(PASSWORD)
        .authorization_bearer(token)
        .json(&json!({ "new_password": "new" }))
        .await
        .json();
    let mut body = json!({ "new_password": "new", "auth": { "type": "m.login.password",
                           "password": "pw", "session": challenge["session"] } });
    for (key, value) in extra.as_object().expect("object") {
        body[key] = value.clone();
    }
    server
        .post(PASSWORD)
        .authorization_bearer(token)
        .json(&body)
        .await
        .status_code()
        .as_u16()
}

#[tokio::test]
async fn a_password_change_ends_every_other_session() {
    let dir = data_dir("others");
    let server = start(&dir);
    register(&server, "owner").await;
    let mine = login(&server, "owner", "pw", "PHONE").await;
    let theirs = login(&server, "owner", "pw", "THIEF").await;
    // The same device id does not make another login the current session.
    let twin = login(&server, "owner", "pw", "PHONE").await;
    assert_eq!(change(&server, &mine, json!({})).await, 200);
    for server in [&server, &start(&dir)] {
        assert!(alive(server, &mine).await, "the current session ended");
        assert!(!alive(server, &theirs).await, "another session stayed");
        assert!(!alive(server, &twin).await, "a session on the same device id stayed");
        let fresh = login(server, "owner", "new", "NEW").await;
        assert!(alive(server, &fresh).await);
    }
}

#[tokio::test]
async fn logout_devices_false_keeps_the_sessions() {
    let dir = data_dir("keep");
    let server = start(&dir);
    register(&server, "owner").await;
    let mine = login(&server, "owner", "pw", "PHONE").await;
    let other = login(&server, "owner", "pw", "DESK").await;
    assert_eq!(change(&server, &mine, json!({ "logout_devices": false })).await, 200);
    assert!(alive(&server, &mine).await && alive(&server, &other).await);
}

#[tokio::test]
async fn logout_all_ends_the_session_a_password_change_kept() {
    let dir = data_dir("then-all");
    let server = start(&dir);
    register(&server, "owner").await;
    let mine = login(&server, "owner", "pw", "PHONE").await;
    assert_eq!(change(&server, &mine, json!({})).await, 200);
    server
        .post("/_matrix/client/v3/logout/all")
        .authorization_bearer(&mine)
        .await
        .assert_status_ok();
    assert!(!alive(&server, &mine).await);
    assert!(!alive(&start(&dir), &mine).await);
}

#[tokio::test]
async fn a_record_after_an_unfinished_line_is_not_lost() {
    let dir = data_dir("torn");
    // No replay before the writes: a write can fail half way while running too.
    let server = TestServer::new(router(AppState::with_data_dir(dir.clone())));
    std::fs::write(dir.join("account_state.jsonl"), "{\"localpart\":\"x").expect("torn");
    std::fs::write(
        dir.join("accounts.jsonl"),
        "{\"localpart\":\"whole\",\"password_hash\":\"-\",\"device_id\":\"D\"}",
    )
    .expect("unterminated");
    register(&server, "owner").await;
    let token = login(&server, "owner", "pw", "PHONE").await;
    server
        .post("/_matrix/client/v3/logout/all")
        .authorization_bearer(&token)
        .await
        .assert_status_ok();
    let server = start(&dir);
    assert!(!alive(&server, &token).await, "the revocation was lost");
    let accounts = std::fs::read_to_string(dir.join("accounts.jsonl")).expect("accounts");
    for line in accounts.lines() {
        serde_json::from_str::<Value>(line).expect("one record per line");
    }
    assert_eq!(accounts.lines().count(), 2);
}
