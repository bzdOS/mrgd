// START_AI_HEADER
// MODULE: tests/all/account_deactivate_test.rs
// PURPOSE: A deactivated account stays deactivated, and account actions that
//          revoke something survive a restart.
// INTENT: Every case goes over HTTP; restarts are a second state over the same
//         data directory.
// DEPENDENCIES: mrgd (router, AppState, persist), axum_test
// PUBLIC_API: (test binary)
// END_AI_HEADER

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum_test::TestServer;
use mrgd::{router, AppState};
use serde_json::{json, Value};

const DEACTIVATE: &str = "/_matrix/client/v3/account/deactivate";
const WHOAMI: &str = "/_matrix/client/v3/account/whoami";

fn data_dir(name: &str) -> test_dir::TestDir {
    let dir = test_dir::TestDir::new(format!("mrgd-deact-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("data dir");
    dir
}

fn start(dir: &Path) -> (Arc<AppState>, TestServer) {
    let state = AppState::with_data_dir(dir.to_path_buf());
    mrgd::persist::replay_from_dir(&state, dir).expect("replay");
    let server = TestServer::new(router(state.clone()));
    (state, server)
}

async fn register(server: &TestServer, user: &str) -> u16 {
    let first = server
        .post("/_matrix/client/v3/register")
        .json(&json!({ "username": user, "password": "pw" }))
        .await;
    let challenge: Value = first.json();
    let Some(session) = challenge["session"].as_str() else {
        return first.status_code().as_u16();
    };
    server
        .post("/_matrix/client/v3/register")
        .json(&json!({ "username": user, "password": "pw",
                       "auth": { "type": "m.login.dummy", "session": session } }))
        .await
        .status_code()
        .as_u16()
}

async fn login(server: &TestServer, user: &str) -> Option<String> {
    let body: Value = server
        .post("/_matrix/client/v3/login")
        .json(&json!({ "type": "m.login.password", "password": "pw",
                       "identifier": { "type": "m.id.user", "user": user } }))
        .await
        .json();
    body["access_token"].as_str().map(str::to_string)
}

async fn status(server: &TestServer, path: &str, token: &str) -> u16 {
    let request = if path == WHOAMI {
        server.get(path)
    } else {
        server.post(path)
    };
    request.authorization_bearer(token).await.status_code().as_u16()
}

async fn deactivate(server: &TestServer, token: &str, password: &str) -> u16 {
    let challenge: Value = server.post(DEACTIVATE).authorization_bearer(token).await.json();
    server
        .post(DEACTIVATE)
        .authorization_bearer(token)
        .json(&json!({ "auth": { "type": "m.login.password", "password": password,
                                 "session": challenge["session"] } }))
        .await
        .status_code()
        .as_u16()
}

// The account is gone in every way a client can tell.
async fn assert_gone(state: &AppState, server: &TestServer, user: &str, tokens: &[String]) {
    for token in tokens {
        assert_eq!(status(server, WHOAMI, token).await, 401, "a token still works");
    }
    assert!(login(server, user).await.is_none(), "password login passed");
    assert_ne!(register(server, user).await, 200, "the name was given out again");
    let available = server
        .get(&format!("/_matrix/client/v3/register/available?username={user}"))
        .await;
    assert_ne!(available.status_code().as_u16(), 200);
    // The path a hub line takes when it names the user.
    assert!(state.register_user(user, "x", "", false).is_err());
    assert!(!state.users.lock().unwrap().contains_key(user));
}

#[tokio::test]
async fn no_token_login_or_name_is_left_after_deactivation_or_restart() {
    let dir = data_dir("gone");
    let (state, server) = start(&dir);
    assert_eq!(register(&server, "gone").await, 200);
    let tokens = [
        login(&server, "gone").await.expect("first session"),
        login(&server, "gone").await.expect("second session"),
    ];
    let old_line = std::fs::read_to_string(dir.join("accounts.jsonl")).expect("accounts");
    assert_eq!(deactivate(&server, &tokens[0], "pw").await, 200);
    assert_gone(&state, &server, "gone", &tokens).await;

    let (state, server) = start(&dir);
    assert_gone(&state, &server, "gone", &tokens).await;

    // The same account line arriving again, after the deactivation.
    let journal = dir.join("accounts.jsonl");
    let mut text = std::fs::read_to_string(&journal).expect("accounts");
    text.push_str(&old_line);
    std::fs::write(&journal, text).expect("late line");
    let (state, server) = start(&dir);
    assert_gone(&state, &server, "gone", &tokens).await;
    mrgd::persist::replay_from_dir(&state, &dir).expect("second replay");
    assert_gone(&state, &server, "gone", &tokens).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn deactivation_asks_for_the_password() {
    let dir = data_dir("auth");
    let (_state, server) = start(&dir);
    assert_eq!(register(&server, "asked").await, 200);
    let token = login(&server, "asked").await.expect("session");
    assert_eq!(status(&server, DEACTIVATE, &token).await, 401);
    assert_eq!(deactivate(&server, &token, "wrong").await, 403);
    assert_eq!(status(&server, WHOAMI, &token).await, 200);
    assert!(login(&server, "asked").await.is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_deactivation_that_cannot_be_written_is_an_error() {
    let made = data_dir("disk-made");
    let (_state, server) = start(&made);
    assert_eq!(register(&server, "kept").await, 200);
    let token = login(&server, "kept").await.expect("session");
    // The same data under another path: no journal there is open yet, and a
    // journal that is already open would go on taking lines.
    let dir = data_dir("disk");
    std::fs::create_dir_all(&dir).expect("dir");
    for entry in std::fs::read_dir(&made).expect("list").flatten() {
        if entry.path().is_file() {
            std::fs::copy(entry.path(), dir.join(entry.file_name())).expect("copy");
        }
    }
    let (_state, server) = start(&dir);
    let journal = dir.join("account_state.jsonl");
    let aside = dir.join("account_state.aside");
    std::fs::rename(&journal, &aside).expect("aside");
    std::fs::create_dir(&journal).expect("block the journal");
    assert_eq!(deactivate(&server, &token, "pw").await, 500);
    assert_eq!(status(&server, WHOAMI, &token).await, 200);
    std::fs::remove_dir(&journal).expect("unblock");
    std::fs::rename(&aside, &journal).expect("back");
    assert!(login(&server, "kept").await.is_some());
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&made);
}

#[tokio::test]
async fn a_panic_elsewhere_under_the_lock_does_not_fail_the_step() {
    let dir = data_dir("lock");
    let (state, server) = start(&dir);
    assert_eq!(register(&server, "locked").await, 200);
    let token = login(&server, "locked").await.expect("session");
    let poisoned = state.clone();
    let _ = std::thread::spawn(move || {
        let _guard = poisoned.push.pushers.lock().unwrap();
        panic!("poison the pusher table");
    })
    .join();
    assert_eq!(deactivate(&server, &token, "pw").await, 200);
    assert!(login(&server, "locked").await.is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn tokens_revoked_by_logout_all_stay_revoked_after_a_restart() {
    let dir = data_dir("epoch");
    let (_state, server) = start(&dir);
    assert_eq!(register(&server, "out").await, 200);
    let token = login(&server, "out").await.expect("session");
    assert_eq!(status(&server, "/_matrix/client/v3/logout/all", &token).await, 200);
    assert_eq!(status(&server, WHOAMI, &token).await, 401);

    let (_state, server) = start(&dir);
    assert_eq!(status(&server, WHOAMI, &token).await, 401);
    let fresh = login(&server, "out").await.expect("the password still works");
    assert_eq!(status(&server, WHOAMI, &fresh).await, 200);
    let _ = std::fs::remove_dir_all(&dir);
}
