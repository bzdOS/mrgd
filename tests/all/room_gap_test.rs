// START_AI_HEADER
// MODULE: tests/all/room_gap_test.rs
// PURPOSE: A node that lost events asks its peers for them until it has them,
//          and says what it waits for meanwhile.
// INTENT: The loss is made on purpose: node B is handed only some of the events
//         node A holds, through its own inbox, so no case depends on timing.
// DEPENDENCIES: mrgd (AppState, routes::sync, substrate), test_util mesh
// PUBLIC_API: (test binary)
// END_AI_HEADER
#![cfg(feature = "cluster")]

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use mrgd::state::ClusterConfig;
use mrgd::substrate::matrix_events::{delta_to_bytes, Pdu, RoomLogDelta};
use mrgd::AppState;

const ROOM: &str = "!gap:node-a";

fn node(name: &str, session: zenoh::Session, prefix: &str, dir: Option<PathBuf>) -> Arc<AppState> {
    let mut cfg = ClusterConfig::new(session, prefix.to_string(), name.to_string());
    cfg.data_dir = dir;
    AppState::with_cluster(cfg)
}

// Each node learns the other's signing key.
fn trust(a: &AppState, b: &AppState) {
    a.key_store.insert("node-b", b.signer.verifying_key_bytes());
    b.key_store.insert("node-a", a.signer.verifying_key_bytes());
}

// A room of `n` events signed by A, each after the one before; A holds them all.
fn room_on(a: &AppState, n: usize) -> Vec<Pdu> {
    let mut events: Vec<Pdu> = Vec::with_capacity(n);
    for i in 0..n {
        let prev = events.last().map(|p| vec![p.event_id.clone()]).unwrap_or_default();
        events.push(Pdu::signed(
            ROOM.to_string(),
            "@u:node-a".to_string(),
            "m.room.message".to_string(),
            format!(r#"{{"msgtype":"m.text","body":"{i}"}}"#).into_bytes(),
            prev,
            i as u64 + 1,
            1_000 + i as u64,
            &a.signer,
        ));
    }
    let mut rooms = a.rooms.lock().unwrap();
    let log = rooms.entry(ROOM.to_string()).or_default();
    for event in &events {
        log.add(event.clone());
    }
    events
}

// What reaches B: every event of A's room but the lost ones.
async fn deliver(b: &AppState, events: &[Pdu], lost: &[usize]) {
    let pdus = events
        .iter()
        .enumerate()
        .filter(|(i, _)| !lost.contains(i))
        .map(|(_, p)| p.clone())
        .collect();
    let cluster = b.cluster.as_ref().expect("cluster");
    let sink = cluster.sink_for(ROOM).await.expect("sink");
    sink.inject("events", delta_to_bytes(&RoomLogDelta { pdus, collected_depth: 0 }));
}

fn shown(state: &AppState) -> usize {
    state.rooms.lock().unwrap().get(ROOM).map_or(0, |l| l.ordered().len())
}

fn in_timeline(state: &AppState) -> usize {
    state.room_timeline.lock().unwrap().get(ROOM).map_or(0, |v| v.len())
}

fn waiting(state: &AppState) -> Option<(usize, usize)> {
    let cluster = state.cluster.as_ref().expect("cluster");
    let gaps = cluster.gaps.lock().unwrap();
    gaps.get(ROOM).map(|g| (g.waiting, g.missing.len()))
}

// Drain B as its replicator does until `done`.
async fn drain_until(b: &Arc<AppState>, done: impl Fn() -> bool) -> bool {
    // A debug build verifies ten thousand signatures for longer than a heal takes.
    let end = Instant::now() + Duration::from_secs(120);
    while Instant::now() < end {
        mrgd::routes::sync::drain_all_cluster(b).await.expect("drain");
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

async fn heals(n: usize, lost: &[usize]) -> u64 {
    let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
    let [sa, sb] = mrgd::test_util::open_mesh().await;
    let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/gap");
    let a = node("node-a", sa, &prefix, None);
    let b = node("node-b", sb, &prefix, None);
    trust(&a, &b);
    let events = room_on(&a, n);
    deliver(&b, &events, lost).await;
    assert!(
        drain_until(&b, || shown(&b) == n && in_timeline(&b) == n && waiting(&b).is_none()).await,
        "B shows {} and has {} of {n} in the timeline; waiting {:?}",
        shown(&b),
        in_timeline(&b),
        waiting(&b)
    );
    b.cluster.as_ref().unwrap().gap_queries.load(Ordering::Relaxed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_first_event_is_fetched() {
    assert_eq!(heals(6, &[0]).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_event_in_the_middle_is_fetched() {
    assert_eq!(heals(6, &[3]).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_run_of_lost_events_takes_a_question_per_64() {
    let lost: Vec<usize> = (1..200).collect();
    assert_eq!(heals(201, &lost).await, 4);
}

// The room is known and complete when the loss happens.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_event_lost_in_a_room_already_watched_is_fetched() {
    let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
    let [sa, sb] = mrgd::test_util::open_mesh().await;
    let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/gap-watched");
    let a = node("node-a", sa, &prefix, None);
    let b = node("node-b", sb, &prefix, None);
    trust(&a, &b);
    let events = room_on(&a, 6);
    deliver(&b, &events[..3], &[]).await;
    assert!(drain_until(&b, || shown(&b) == 3).await);
    tokio::time::sleep(Duration::from_secs(2)).await;
    deliver(&b, &events, &[0, 1, 2, 3]).await;
    assert!(
        drain_until(&b, || shown(&b) == 6 && in_timeline(&b) == 6).await,
        "shows {} waiting {:?}",
        shown(&b),
        waiting(&b)
    );
    let cluster = b.cluster.as_ref().unwrap();
    assert_eq!(cluster.gap_queries.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_lost_events_in_a_row_come_in_one_answer() {
    assert_eq!(heals(6, &[2, 3]).await, 1);
}

// B is filled directly here: verifying ten thousand signatures in a debug build
// takes minutes and measures nothing about the questions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_question_heals_a_gap_in_a_room_of_ten_thousand() {
    let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
    let [sa, sb] = mrgd::test_util::open_mesh().await;
    let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/gap-large");
    let a = node("node-a", sa, &prefix, None);
    let b = node("node-b", sb, &prefix, None);
    trust(&a, &b);
    let events = room_on(&a, 10_000);
    b.cluster.as_ref().unwrap().sink_for(ROOM).await.expect("sink");
    {
        let mut rooms = b.rooms.lock().unwrap();
        let log = rooms.entry(ROOM.to_string()).or_default();
        for (i, event) in events.iter().enumerate() {
            if i != 5_000 {
                log.add(event.clone());
            }
        }
    }
    let held = || b.rooms.lock().unwrap().get(ROOM).map_or(0, |l| l.len());
    assert!(drain_until(&b, || held() == 10_000 && waiting(&b).is_none()).await);
    assert_eq!(shown(&b), 10_000);
    assert_eq!(b.cluster.as_ref().unwrap().gap_queries.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_comes_back_later_is_asked_again() {
    let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
    let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/gap-late");
    let b_addr = mrgd::test_util::free_loopback_addr();
    let b = node("node-b", mrgd::test_util::open_at(&b_addr, &[]).await, &prefix, None);
    // The events exist, their holder is not there yet.
    let elsewhere = mrgd::test_util::free_loopback_addr();
    let author = node("node-a", mrgd::test_util::open_at(&elsewhere, &[]).await, &prefix, None);
    let events = room_on(&author, 5);
    b.key_store.insert("node-a", author.signer.verifying_key_bytes());
    deliver(&b, &events, &[1]).await;
    assert!(drain_until(&b, || waiting(&b) == Some((3, 1))).await, "{:?}", waiting(&b));
    // Held back, not shown; questions stay few while nobody answers.
    tokio::time::sleep(Duration::from_secs(8)).await;
    mrgd::routes::sync::drain_all_cluster(&b).await.expect("drain");
    assert_eq!((shown(&b), in_timeline(&b)), (1, 1));
    let asked = b.cluster.as_ref().unwrap().gap_queries.load(Ordering::Relaxed);
    assert!((2..=6).contains(&asked), "{asked} questions in 8 s");
    // The node says what it waits for.
    let hash = mrgd::auth::hash_password("pw").expect("hash");
    b.register_user("u", &hash, "D", false).expect("user");
    let server = axum_test::TestServer::new(mrgd::router(b.clone()));
    let session: serde_json::Value = server
        .post("/_matrix/client/v3/login")
        .json(&serde_json::json!({ "type": "m.login.password", "user": "u", "password": "pw" }))
        .await
        .json();
    b.set_hub_operators(vec![session["user_id"].as_str().expect("user id").to_string()]);
    let status: serde_json::Value = server
        .get("/_mrgd/hub_sync")
        .authorization_bearer(session["access_token"].as_str().expect("token"))
        .await
        .json();
    assert_eq!(status["gaps"][0]["room_id"], ROOM, "{status}");
    assert_eq!(status["gaps"][0]["waiting"], 3, "{status}");
    assert_eq!(status["gaps"][0]["missing"][0], events[1].event_id.as_str(), "{status}");

    let a_addr = mrgd::test_util::free_loopback_addr();
    let a = node("node-a", mrgd::test_util::open_at(&a_addr, &[b_addr]).await, &prefix, None);
    a.rooms
        .lock()
        .unwrap()
        .entry(ROOM.to_string())
        .or_default()
        .add(events[1].clone());
    assert!(
        drain_until(&b, || shown(&b) == 5 && waiting(&b).is_none()).await,
        "not healed after the peer came: {:?}",
        waiting(&b)
    );
}

// A journal as a 0.1.0 node left it: the events after a lost one are stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_room_with_a_hole_is_completed_after_a_restart() {
    let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
    let dir = test_dir::TestDir::new(format!("mrgd-gap-store-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("data dir");
    let [sa, sb] = mrgd::test_util::open_mesh().await;
    let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/gap-store");
    let a = node("node-a", sa, &prefix, None);
    let events = room_on(&a, 5);
    {
        let old = AppState::with_data_dir(dir.clone());
        for pdu in events.iter().filter(|p| p.event_id != events[1].event_id) {
            old.persist_room_pdu_meta(
                ROOM,
                &pdu.event_id,
                &pdu.sig,
                &pdu.signer_node,
                &pdu.prev_events,
                pdu.depth,
                &pdu.content,
            );
            old.persist_room_event(
                ROOM,
                &serde_json::json!({
                    "event_id": pdu.event_id, "type": pdu.kind, "sender": pdu.sender,
                    "room_id": ROOM, "origin_server_ts": pdu.ts,
                    "content": serde_json::from_slice::<serde_json::Value>(&pdu.content).unwrap(),
                }),
            );
        }
    }
    let b = node("node-b", sb, &prefix, Some(dir.clone()));
    trust(&a, &b);
    mrgd::persist::replay_from_dir(&b, &dir).expect("replay");
    assert_eq!(shown(&b), 1, "the stored hole must hide what follows it");
    assert!(
        drain_until(&b, || shown(&b) == 5 && in_timeline(&b) == 5).await,
        "shows {} waiting {:?}",
        shown(&b),
        waiting(&b)
    );
}

// Nothing stored shows that events are missing: the node asks after a start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_room_without_its_newest_events_is_completed() {
    let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
    let [sa, sb] = mrgd::test_util::open_mesh().await;
    let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/gap-tail");
    let a = node("node-a", sa, &prefix, None);
    let events = room_on(&a, 100);
    let b = node("node-b", sb, &prefix, None);
    trust(&a, &b);
    // The room is there before its first event, long enough to be looked at.
    b.rooms.lock().unwrap().entry(ROOM.to_string()).or_default();
    tokio::time::sleep(Duration::from_secs(2)).await;
    {
        let mut rooms = b.rooms.lock().unwrap();
        let log = rooms.entry(ROOM.to_string()).or_default();
        for event in &events[..10] {
            log.add(event.clone());
        }
    }
    assert!(
        drain_until(&b, || shown(&b) == 100 && waiting(&b).is_none()).await,
        "shows {} waiting {:?}",
        shown(&b),
        waiting(&b)
    );
    // One for the newest events, one for the 26 events the first 64 left out.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let cluster = b.cluster.as_ref().unwrap();
    assert_eq!(cluster.newest_queries.load(Ordering::Relaxed), 1);
    assert_eq!(cluster.gap_queries.load(Ordering::Relaxed), 1);
    assert_eq!(in_timeline(&b), 90);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn events_of_one_room_do_not_join_another() {
    const OTHER: &str = "!other:node-a";
    let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
    let [sa, sb] = mrgd::test_util::open_mesh().await;
    let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/gap-other");
    let a = node("node-a", sa, &prefix, None);
    let b = node("node-b", sb, &prefix, None);
    trust(&a, &b);
    let events = room_on(&a, 3);
    let delta = RoomLogDelta { pdus: events.clone(), collected_depth: 0 };
    let held = |state: &AppState| {
        let log = state.rooms.lock().unwrap().get(OTHER).map_or(0, |l| l.len());
        let line = state.room_timeline.lock().unwrap().get(OTHER).map_or(0, |v| v.len());
        (log, line)
    };

    // Catch-up and the gap fetch.
    mrgd::catchup::merge_catchup_delta(&b, OTHER, &delta, None, &mut Default::default());
    assert_eq!(held(&b), (0, 0), "catch-up");

    // Live, through the other room's inbox.
    b.rooms.lock().unwrap().entry(OTHER.to_string()).or_default();
    let sink = b.cluster.as_ref().expect("cluster").sink_for(OTHER).await.expect("sink");
    sink.inject("events", delta_to_bytes(&delta));
    mrgd::routes::sync::drain_all_cluster(&b).await.expect("drain");
    assert_eq!(held(&b), (0, 0), "live");

    // In their own room they are taken.
    mrgd::catchup::merge_catchup_delta(&b, ROOM, &delta, None, &mut Default::default());
    assert_eq!((shown(&b), in_timeline(&b)), (3, 3));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn state_of_one_room_does_not_arrive_by_the_channel_of_another() {
    use mrgd::state::{ClusterState, StateCatchupMsg, StateDeltaMsg, StateEvent};
    const OTHER: &str = "!other:node-a";
    let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
    let [sa, _sb] = mrgd::test_util::open_mesh().await;
    let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/gap-state");
    let b = node("node-b", sa, &prefix, None);
    let ev = StateEvent {
        event_type: "m.room.name".into(),
        state_key: String::new(),
        sender: "@u:node-a".into(),
        content: serde_json::json!({ "name": "theirs" }),
        event_id: "$name".into(),
        room_id: ROOM.into(),
        origin_server_ts: 1_000,
    };
    let named = |state: &AppState| {
        state.room_state.lock().unwrap().get(ROOM).is_some_and(|v| v.iter().any(|e| e.event_id == "$name"))
    };

    // Both rooms are the node's own.
    for room in [ROOM, OTHER] {
        b.rooms.lock().unwrap().entry(room.to_string()).or_default();
        b.room_state.lock().unwrap().entry(room.to_string()).or_default();
    }
    mrgd::catchup::merge_state_catchup(&b, OTHER, StateCatchupMsg::from_events(vec![ev.clone()]));
    assert!(!named(&b), "catch-up");

    let cluster = b.cluster.as_ref().expect("cluster");
    let key = ClusterState::state_crdt_key();
    let bytes = serde_json::to_vec(&StateDeltaMsg::from(&ev)).unwrap();
    cluster.sink_for(OTHER).await.expect("sink").inject(key, bytes.clone());
    mrgd::catchup::drain_cluster_state(&b).await.expect("drain");
    assert!(!named(&b), "live");

    cluster.sink_for(ROOM).await.expect("sink").inject(key, bytes);
    mrgd::catchup::drain_cluster_state(&b).await.expect("drain");
    assert!(named(&b), "by its own channel");
}
