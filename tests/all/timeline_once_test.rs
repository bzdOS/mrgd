// START_AI_HEADER
// MODULE: tests/all/timeline_once_test.rs
// PURPOSE: An event that two passes of replication bring at once is one event:
//          once in the timeline, the journal and the answer to /sync.
// INTENT: The passes are made to cross at AppState::merge_hook: both have found
//         the event new before either writes it. No case depends on timing.
// DEPENDENCIES: mrgd (AppState, routes::sync, catchup), test_util mesh
// PUBLIC_API: (test binary)
// END_AI_HEADER
#![cfg(feature = "cluster")]

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use mrgd::state::{ClusterConfig, StateEvent};
use mrgd::substrate::matrix_events::{delta_to_bytes, Pdu, RoomLogDelta};
use mrgd::AppState;
use serde_json::{json, Value};

const ROOM: &str = "!once:node-a";
const LOCAL: &str = "@v:node-b";

// How many passes have reached each point.
#[derive(Default)]
struct Meet {
    reached: Mutex<std::collections::HashMap<String, usize>>,
    moved: Condvar,
}

impl Meet {
    fn arrive(&self, point: &str) {
        *self
            .reached
            .lock()
            .unwrap()
            .entry(point.to_string())
            .or_default() += 1;
        self.moved.notify_all();
    }

    fn wait(&self, point: &str, count: usize) {
        let reached = self.reached.lock().unwrap();
        let (_reached, late) = self
            .moved
            .wait_timeout_while(reached, Duration::from_secs(30), |r| {
                r.get(point).copied().unwrap_or(0) < count
            })
            .unwrap();
        assert!(!late.timed_out(), "no {count} passes at {point}");
    }
}

struct Node {
    state: Arc<AppState>,
    event: Pdu,
    delta: RoomLogDelta,
    dir: test_dir::TestDir,
}

// Node B with a local member in a room of A, and one event of A to bring.
async fn node(tag: &str, session: zenoh::Session) -> Node {
    let dir = test_dir::TestDir::new(tag);
    let mut cfg = ClusterConfig::new(
        session,
        mrgd::test_util::unique_prefix("mrgd/matrix/room/once"),
        "node-b".to_string(),
    );
    cfg.data_dir = Some(dir.to_path_buf());
    let state = AppState::with_cluster(cfg);
    let signer = mrgd::state::AppState::with_server_name("node-a".to_string());
    state
        .key_store
        .insert("node-a", signer.signer.verifying_key_bytes());
    for (n, kind, content) in [
        (1, "m.room.create", json!({"creator": LOCAL})),
        (2, "m.room.member", json!({"membership": "join"})),
    ] {
        let key = if kind == "m.room.member" { LOCAL } else { "" };
        let ev = StateEvent {
            event_type: kind.to_string(),
            state_key: key.to_string(),
            sender: LOCAL.to_string(),
            content,
            event_id: format!("$s{n}"),
            room_id: ROOM.to_string(),
            origin_server_ts: n,
        };
        assert!(state.apply_remote_state_event(ev).expect("applied"));
    }
    let body = br#"{"msgtype":"m.text","body":"once"}"#.to_vec();
    let event = Pdu::signed(
        ROOM.to_string(),
        "@u:node-a".to_string(),
        "m.room.message".to_string(),
        body,
        vec![],
        1,
        1_000,
        &signer.signer,
    );
    let delta = RoomLogDelta {
        pdus: vec![event.clone()],
        collected_depth: 0,
    };
    Node {
        state,
        event,
        delta,
        dir,
    }
}

impl Node {
    // The delta arrives at B's own inbox, as from the live stream.
    async fn arrives(&self) {
        let cluster = self.state.cluster.as_ref().expect("cluster");
        let sink = cluster.sink_for(ROOM).await.expect("sink");
        sink.inject("events", delta_to_bytes(&self.delta));
    }

    fn drain(&self) -> tokio::task::JoinHandle<()> {
        let state = self.state.clone();
        tokio::spawn(async move {
            mrgd::routes::sync::drain_all_cluster(&state)
                .await
                .expect("drain");
        })
    }

    async fn holds_it_once(&self) {
        let id = self.event.event_id.as_str();
        let in_timeline = self.state.room_timeline.lock().unwrap()[ROOM]
            .iter()
            .filter(|e| e.event_id.as_ref() == id)
            .count();
        assert_eq!(in_timeline, 1, "timeline");

        self.state
            .register_user("v", "unused", "DEV", false)
            .expect("local user");
        let token = mrgd::auth::sign_token(&self.state.token_secret, LOCAL, "DEV", 0);
        let server = axum_test::TestServer::new(mrgd::router(self.state.clone()));
        let answer: Value = server
            .get("/_matrix/client/v3/sync")
            .add_header(
                axum::http::header::AUTHORIZATION,
                axum::http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
            )
            .await
            .json();
        let events = answer["rooms"]["join"][ROOM]["timeline"]["events"]
            .as_array()
            .unwrap_or_else(|| panic!("no timeline in {answer}"));
        let in_sync = events.iter().filter(|e| e["event_id"] == id).count();
        assert_eq!(in_sync, 1, "/sync");

        let journals = std::fs::read_dir(self.dir.join("rooms")).expect("rooms");
        for file in journals.flatten().map(|f| f.path()) {
            let name = file.to_string_lossy().into_owned();
            if name.ends_with(".jsonl") {
                let text = std::fs::read_to_string(&file).expect("journal");
                let lines = text.lines().filter(|l| l.contains(id)).count();
                assert_eq!(lines, 1, "{name}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_live_stream_and_a_catch_up_at_once() {
    let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
    let [session, _other] = mrgd::test_util::open_mesh().await;
    let b = node("once-catchup", session).await;
    let meet = Arc::new(Meet::default());
    let inside = meet.clone();
    // The live pass notes the room, then holds until the catch-up stands before
    // its write; both write after that.
    let hook = move |point: &str| {
        inside.arrive(point);
        inside.wait("append", if point == "snapshot" { 1 } else { 2 });
    };
    assert!(b.state.merge_hook.set(Box::new(hook)).is_ok());
    b.arrives().await;
    let live = b.drain();
    meet.wait("snapshot", 1);
    let (state, delta) = (b.state.clone(), b.delta.clone());
    let catch_up = tokio::task::spawn_blocking(move || {
        mrgd::catchup::merge_catchup_delta(&state, ROOM, &delta, None, &mut Default::default());
    });
    live.await.expect("live pass");
    catch_up.await.expect("catch-up pass");
    b.holds_it_once().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_passes_of_the_live_stream_at_once() {
    let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
    let [session, _other] = mrgd::test_util::open_mesh().await;
    let b = node("once-live", session).await;
    let meet = Arc::new(Meet::default());
    let inside = meet.clone();
    let hook = move |point: &str| {
        inside.arrive(point);
        inside.wait(point, 2);
    };
    assert!(b.state.merge_hook.set(Box::new(hook)).is_ok());
    b.arrives().await;
    let first = b.drain();
    meet.wait("snapshot", 1);
    // The same delta by a second road, taken by another pass.
    b.arrives().await;
    let second = b.drain();
    first.await.expect("first pass");
    second.await.expect("second pass");
    b.holds_it_once().await;
}
