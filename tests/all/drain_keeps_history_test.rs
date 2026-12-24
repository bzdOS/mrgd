// START_AI_HEADER
// MODULE: tests/all/drain_keeps_history_test.rs
// PURPOSE: The /sync drain trims the receiver's timeline to its cap; every drained
//          event must still be in the receiver's journal.
// INTENT: Own binary: the cap is read from the environment when the cluster state
//         is built.
// DEPENDENCIES: mrgd (router, ClusterConfig), axum_test, mrgd::test_util
// PUBLIC_API: none (tests)
// END_AI_HEADER

#![cfg(feature = "cluster")]

use axum_test::TestServer;
use mrgd::substrate::matrix_events::{delta_to_bytes, Pdu, RoomLogDelta};
use mrgd::{router, state::ClusterConfig, AppState};
use serde_json::{json, Value};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drain_under_timeline_cap_keeps_journal() {
    // It changes what the process shares, so it runs in one of its own.
    if !test_dir::alone(module_path!(), "drain_under_timeline_cap_keeps_journal") {
        return;
    }
    std::env::set_var("MATRIX_HS_TIMELINE_MAX_EVENTS", "5");
    let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;
    let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/drain-cap");
    let dir = test_dir::TestDir::new(format!("drain-cap-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("rooms")).unwrap();

    let state_a = AppState::with_cluster(ClusterConfig::new(
        sess_a,
        prefix.to_string(),
        "cap-node-a".to_string(),
    ).with_registration_gate(mrgd::state::RegistrationGate::Open));
    let state_b = AppState::with_cluster(
        ClusterConfig::new(sess_b, prefix.to_string(), "cap-node-b".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
            .with_data_dir(Some(dir.clone())),
    );
    assert_eq!(
        state_b.timeline_max_events, 5,
        "precondition: the cap is on"
    );
    state_b
        .key_store
        .insert("cap-node-a", state_a.signer.verifying_key_bytes());

    let room_id = "!drain-cap:cap-node-a".to_string();
    state_b.ensure_room_state(&room_id);
    let server = TestServer::new(router(state_b.clone()));

    let account = json!({ "username": "bob", "password": "pw" });
    let challenge: Value = server
        .post("/_matrix/client/v3/register")
        .json(&account)
        .await
        .json();
    let mut reg = account.clone();
    reg["auth"] = json!({ "type": "m.login.dummy", "session": challenge["session"] });
    let reg: Value = server
        .post("/_matrix/client/v3/register")
        .json(&reg)
        .await
        .json();
    let auth = axum::http::HeaderValue::from_str(&format!(
        "Bearer {}",
        reg["access_token"].as_str().expect("access token")
    ))
    .expect("header value");
    let sync = || async {
        server
            .get("/_matrix/client/v3/sync")
            .add_header(axum::http::header::AUTHORIZATION, auth.clone())
            .await
            .assert_status_ok();
    };
    // Opens the subscriber before anything is published.
    sync().await;
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    let pdus: Vec<Pdu> = (1..=30u64)
        .map(|i| {
            Pdu::signed(
                room_id.clone(),
                "@alice:cap-node-a".into(),
                "m.room.message".into(),
                format!("{{\"body\":\"m{i}\"}}").into_bytes(),
                vec![],
                i,
                i,
                &state_a.signer,
            )
        })
        .collect();
    let want: Vec<String> = pdus.iter().map(|p| p.event_id.clone()).collect();
    state_a
        .cluster
        .as_ref()
        .expect("cluster")
        .dual_publish(
            &room_id,
            mrgd::state::ClusterState::crdt_key(),
            delta_to_bytes(&RoomLogDelta {
                pdus,
                collected_depth: 0,
            }),
        )
        .await
        .expect("publish");

    let journal = dir.join("rooms").join(format!(
        "{}.jsonl",
        mrgd::persist::sanitize_filename(&room_id)
    ));
    let read = || std::fs::read_to_string(&journal).unwrap_or_default();
    for _ in 0..50 {
        if want.iter().all(|id| read().contains(id.as_str())) {
            break;
        }
        tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        sync().await;
    }
    mrgd::persist::compact_all(&dir);
    let have = read();
    for id in &want {
        assert!(
            have.contains(id.as_str()),
            "drained event {id} missing from journal"
        );
    }
    assert!(state_b.room_timeline.lock().unwrap()[&room_id].len() <= 5);
    let _ = std::fs::remove_dir_all(&dir);
}
