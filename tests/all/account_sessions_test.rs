// START_AI_HEADER
// MODULE: tests/all/account_sessions_test.rs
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

fn data_dir(name: &str) -> test_dir::TestDir {
    let dir = test_dir::TestDir::new(format!("mrgd-sess-{name}-{}", std::process::id()));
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

const PUSHERS: &str = "/_matrix/client/v3/pushers";

async fn set_pusher(server: &TestServer, token: &str, key: &str) {
    server
        .post("/_matrix/client/v3/pushers/set")
        .authorization_bearer(token)
        .json(&json!({ "app_id": "a", "pushkey": key, "kind": "http", "app_display_name": "A",
                       "device_display_name": "D", "lang": "en",
                       "data": { "url": "http://127.0.0.1:9/_matrix/push/v1/notify" } }))
        .await
        .assert_status_ok();
}

async fn pushkeys(server: &TestServer, token: &str) -> Vec<String> {
    let body: Value = server.get(PUSHERS).authorization_bearer(token).await.json();
    let mut keys: Vec<String> = body["pushers"]
        .as_array()
        .expect("pushers")
        .iter()
        .map(|p| p["pushkey"].as_str().expect("pushkey").to_string())
        .collect();
    keys.sort();
    keys
}

#[tokio::test]
async fn pushers_survive_a_restart() {
    let dir = data_dir("push-restart");
    let server = start(&dir);
    register(&server, "u").await;
    let phone = login(&server, "u", "pw", "PHONE").await;
    set_pusher(&server, &phone, "phone").await;
    let server = start(&dir);
    assert_eq!(pushkeys(&server, &phone).await, ["phone"]);
}

#[tokio::test]
async fn a_password_change_keeps_only_the_current_sessions_pusher() {
    let dir = data_dir("push-password");
    let server = start(&dir);
    register(&server, "u").await;
    let phone = login(&server, "u", "pw", "PHONE").await;
    let other = login(&server, "u", "pw", "OTHER").await;
    set_pusher(&server, &phone, "phone").await;
    set_pusher(&server, &other, "other").await;
    assert_eq!(change(&server, &phone, json!({})).await, 200);
    assert_eq!(pushkeys(&server, &phone).await, ["phone"]);
    let server = start(&dir);
    assert_eq!(pushkeys(&server, &phone).await, ["phone"]);
}

#[tokio::test]
async fn a_pusher_ends_with_its_device_and_with_a_logout() {
    let dir = data_dir("push-logout");
    let server = start(&dir);
    register(&server, "u").await;
    let keeper = login(&server, "u", "pw", "KEEPER").await;
    let gone = login(&server, "u", "pw", "GONE").await;
    let left = login(&server, "u", "pw", "LEFT").await;
    set_pusher(&server, &keeper, "keeper").await;
    set_pusher(&server, &gone, "gone").await;
    set_pusher(&server, &left, "left").await;
    server
        .post("/_matrix/client/v3/logout")
        .authorization_bearer(&left)
        .await
        .assert_status_ok();
    let challenge: Value = server
        .delete("/_matrix/client/v3/devices/GONE")
        .authorization_bearer(&keeper)
        .await
        .json();
    server
        .delete("/_matrix/client/v3/devices/GONE")
        .authorization_bearer(&keeper)
        .json(&json!({ "auth": { "type": "m.login.password", "password": "pw",
                                 "session": challenge["session"] } }))
        .await
        .assert_status_ok();
    assert_eq!(pushkeys(&server, &keeper).await, ["keeper"]);
    server
        .post("/_matrix/client/v3/logout/all")
        .authorization_bearer(&keeper)
        .await
        .assert_status_ok();
    let server = start(&dir);
    let again = login(&server, "u", "pw", "KEEPER").await;
    assert!(pushkeys(&server, &again).await.is_empty());
}

#[tokio::test]
async fn a_device_id_with_a_separator_or_control_character_is_refused() {
    let dir = data_dir("device-id");
    let server = start(&dir);
    register(&server, "u").await;
    for device in ["D|7".to_string(), "D\n".to_string(), "d".repeat(256)] {
        server
            .post("/_matrix/client/v3/login")
            .json(&json!({ "type": "m.login.password", "password": "pw", "device_id": device,
                           "identifier": { "type": "m.id.user", "user": "u" } }))
            .await
            .assert_status_bad_request();
        let challenge: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "v", "password": "pw" }))
            .await
            .json();
        server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "v", "password": "pw", "device_id": device,
                           "auth": { "type": "m.login.dummy", "session": challenge["session"] } }))
            .await
            .assert_status_bad_request();
    }
    register(&server, "v").await;
}
