// START_AI_HEADER
// MODULE: tests/all/locked_json_test.rs
// PURPOSE: The JSON library every build is locked to has the fix of
//          RUSTSEC-2026-0650, and the server answers such a body with an error.
// DEPENDENCIES: the lock files of the workspace, serde_json
// PUBLIC_API: (test binary)
// END_AI_HEADER

use std::path::Path;

#[test]
fn every_lock_file_holds_a_fixed_json_library() {
    for lock in ["Cargo.lock", "crates/couplingd/Cargo.lock", "crates/hubd-queue-repl/Cargo.lock"] {
        let text = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join(lock)).expect(lock);
        let version = text
            .split("name = \"serde_json\"\nversion = \"")
            .nth(1)
            .and_then(|rest| rest.split('"').next())
            .expect("serde_json in the lock");
        let parts: Vec<u32> = version.split('.').map(|p| p.parse().expect("number")).collect();
        assert!(parts >= vec![1, 0, 157], "{lock}: serde_json {version}");
    }
}

// RUSTSEC-2026-0650
#[tokio::test]
async fn a_body_the_advisory_describes_is_an_error() {
    const KEY: &str = "$serde_json::private::RawValue";
    let inner = serde_json::json!({ KEY: "1" }).to_string();
    let body = serde_json::json!({ KEY: inner }).to_string();
    assert!(serde_json::from_str::<serde_json::Value>(&body).is_err());

    let server = axum_test::TestServer::new(mrgd::router(mrgd::state::AppState::new()));
    let answer = server
        .post("/_matrix/client/v3/register")
        .content_type("application/json")
        .bytes(body.into())
        .expect_failure()
        .await;
    assert!(answer.status_code().is_client_error(), "{}", answer.status_code());
    server.get("/_matrix/client/versions").await.assert_status_ok();
}
