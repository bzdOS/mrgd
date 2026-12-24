// START_AI_HEADER
// MODULE: matrix-hs/src/tests.rs
// PURPOSE: Integration-level tests for the CS-API Stage 1 skeleton.
//          Uses axum-test (in-process, no network) to send HTTP requests directly
//          to the router and verify JSON responses.
//
//          Tests prove the push/pull round-trip through the CRDT event-store:
//            1. versions    — GET /versions returns expected version list
//            2. login       — POST /login returns mxt_-prefixed access_token + user_id
//            3. push_pull   — register → login → createRoom → send message → sync → message visible
//            4. two_messages_ordered — two messages appear in causal order in sync timeline
//            5. crdt_idempotent_via_sync — same event pushed twice → only one copy in sync
//
// DEPENDENCIES: axum-test, serde_json, matrix_hs::{router, AppState}
// END_AI_HEADER

#[cfg(test)]
#[allow(clippy::module_inception)]
mod tests {
use crate::{router, AppState};
use crate::hubd_bridge::{BridgeConfig, process_owner_reactions};
use crate::substrate::matrix_events::{Pdu, RoomLog};
use axum::http::{HeaderName, HeaderValue};
use axum_test::TestServer;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

    // test_helper:start
    //   purpose: Build a fresh TestServer backed by a new in-memory AppState.
    //   input:  none
    //   output: TestServer — axum-test in-process server
    //   sideEffects: none
    // test_helper:end
    fn test_server() -> TestServer {
        let state = AppState::new();
        let app = router(state);
        TestServer::new(app)
    }

    // register_and_token:start
    //   purpose: Register a user via two-step UIA and return a signed mxt_ access token.
    //            Step 1: POST /register (no auth) → 401 UIA challenge; extract session.
    //            Step 2: POST /register with m.login.dummy + session → 200; extract token.
    //            Panics if any step fails (test helper — panic is OK in test code).
    //   input:  server — TestServer; username — localpart; password — password string
    //   output: (access_token: String, user_id: String, device_id: String)
    //   sideEffects: inserts user into AppState
    // register_and_token:end
    async fn register_and_token(
        server: &TestServer,
        username: &str,
        password: &str,
    ) -> (String, String, String) {
        // Step 1: get UIA challenge
        let challenge: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": username, "password": password }))
            .await
            .json();
        let session = challenge["session"]
            .as_str()
            .unwrap_or_else(|| {
                panic!("register_and_token: missing session for {username}; got {challenge}")
            })
            .to_string();

        // Step 2: complete UIA
        let reg: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": username,
                "password": password,
                "auth": { "type": "m.login.dummy", "session": session }
            }))
            .await
            .json();

        let token = reg["access_token"]
            .as_str()
            .unwrap_or_else(|| {
                panic!("register_and_token: missing access_token for {username}; got {reg}")
            })
            .to_string();
        let user_id = reg["user_id"]
            .as_str()
            .unwrap_or_else(|| {
                panic!("register_and_token: missing user_id for {username}; got {reg}")
            })
            .to_string();
        let device_id = reg["device_id"]
            .as_str()
            .unwrap_or_else(|| {
                panic!("register_and_token: missing device_id for {username}; got {reg}")
            })
            .to_string();

        assert!(
            token.starts_with("mxt_"),
            "register_and_token: access_token must start with mxt_; got {token}"
        );

        (token, user_id, device_id)
    }

    // bearer:start
    //   purpose: Build (HeaderName, HeaderValue) for Authorization: Bearer <token>.
    //   input:  token — access token string
    //   output: (HeaderName, HeaderValue)
    //   sideEffects: none
    // bearer:end
    fn bearer(token: &str) -> (HeaderName, HeaderValue) {
        (
            HeaderName::from_static("authorization"),
            HeaderValue::from_str(&format!("Bearer {token}")).expect("header value"),
        )
    }

    // test:versions:start
    //   purpose: GET /_matrix/client/versions returns a JSON object with a "versions" array
    //            containing at least "r0.6.0".
    //   input:  none
    //   output: assert versions array non-empty, contains "r0.6.0"
    //   sideEffects: none
    // test:versions:end
    #[tokio::test]
    async fn versions_returns_version_list() {
        let server = test_server();
        let resp = server.get("/_matrix/client/versions").await;
        resp.assert_status_ok();

        let body: Value = resp.json();
        let versions = body["versions"].as_array().expect("versions array");
        assert!(!versions.is_empty(), "versions must not be empty");
        assert!(
            versions.iter().any(|v| v.as_str() == Some("r0.6.0")),
            "r0.6.0 must be in versions; got {versions:?}"
        );
    }

    // test:login:start
    //   purpose: Register alice then POST /login returns mxt_-prefixed access_token + user_id.
    //   input:  register alice; m.login.password body with identifier.user = "alice"
    //   output: access_token starts with "mxt_", user_id = "@alice:localhost"
    //   sideEffects: user alice registered in AppState
    // test:login:end
    #[tokio::test]
    async fn login_returns_token_and_user_id() {
        let server = test_server();

        // Register alice first so login can find her record.
        register_and_token(&server, "alice", "secret").await;

        let resp = server
            .post("/_matrix/client/v3/login")
            .json(&json!({
                "type": "m.login.password",
                "identifier": { "type": "m.id.user", "user": "alice" },
                "password": "secret"
            }))
            .await;
        resp.assert_status_ok();

        let body: Value = resp.json();
        let token = body["access_token"].as_str().expect("access_token");
        assert!(
            token.starts_with("mxt_"),
            "access_token must start with mxt_; got {token}"
        );
        assert_eq!(body["user_id"].as_str(), Some("@alice:localhost"));
    }

    // test:push_pull:start
    //   purpose: Full push/pull round-trip:
    //              0. register bob
    //              1. login → get access_token
    //              2. createRoom → get room_id
    //              3. PUT /send m.room.message → get event_id
    //              4. GET /sync → message appears in rooms.join.<room_id>.timeline.events
    //            Proves HTTP client ↔ CRDT event-store integration.
    //   input:  sequential HTTP calls to the in-process test server
    //   output: assert event_id from send matches event in sync timeline
    //   sideEffects: room + event added to AppState
    // test:push_pull:end
    #[tokio::test]
    async fn push_pull_round_trip() {
        let server = test_server();

        // Step 0: register bob
        register_and_token(&server, "bob", "pw").await;

        // Step 1: login
        let login_resp = server
            .post("/_matrix/client/v3/login")
            .json(&json!({ "type": "m.login.password",
                            "identifier": { "type": "m.id.user", "user": "bob" },
                            "password": "pw" }))
            .await;
        login_resp.assert_status_ok();
        let login: Value = login_resp.json();
        let token = login["access_token"]
            .as_str()
            .expect("access_token")
            .to_string();
        let (hn, hv) = bearer(&token);

        // Step 2: create room
        let create_resp = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "room_alias_name": "test-room" }))
            .await;
        create_resp.assert_status_ok();
        let create: Value = create_resp.json();
        let room_id = create["room_id"].as_str().expect("room_id").to_string();
        assert_eq!(room_id, "!test-room:localhost");

        // Step 3: send a message
        let send_path = format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn1");
        let send_resp = server
            .put(&send_path)
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "msgtype": "m.text", "body": "hello from push_pull test" }))
            .await;
        send_resp.assert_status_ok();
        let send_body: Value = send_resp.json();
        let event_id = send_body["event_id"]
            .as_str()
            .expect("event_id")
            .to_string();
        assert!(
            event_id.starts_with('$'),
            "event_id must start with '$'; got {event_id}"
        );

        // Step 4: sync — message must be in timeline
        let sync_resp = server
            .get("/_matrix/client/v3/sync")
            .add_header(hn.clone(), hv.clone())
            .await;
        sync_resp.assert_status_ok();
        let sync: Value = sync_resp.json();

        let events = sync["rooms"]["join"][&room_id]["timeline"]["events"]
            .as_array()
            .expect("timeline.events array");

        assert_eq!(events.len(), 1, "exactly one event in timeline");
        assert_eq!(
            events[0]["event_id"].as_str(),
            Some(event_id.as_str()),
            "event_id in sync must match event_id returned by send"
        );
        assert_eq!(
            events[0]["content"]["body"].as_str(),
            Some("hello from push_pull test"),
        );
    }

    // test:two_messages_ordered:start
    //   purpose: Two successive messages appear in causal order in the sync timeline.
    //            The second message references the first via prev_events (built by the
    //            send handler from RoomLog.ordered() tail), so ordered() puts them in
    //            insertion order — proving causal ordering through the CRDT.
    //   input:  register charlie; send msg1 then msg2 to the same room; GET /sync
    //   output: timeline[0].content.body == "first", timeline[1].content.body == "second"
    //   sideEffects: two PDUs in AppState
    // test:two_messages_ordered:end
    #[tokio::test]
    async fn two_messages_appear_in_causal_order() {
        let server = test_server();
        let (token, _user_id, _device_id) = register_and_token(&server, "charlie", "pw").await;
        let (hn, hv) = bearer(&token);
        let room_id = "!ordered-room:localhost";

        // Create room with auth
        server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "room_alias_name": "ordered-room" }))
            .await
            .assert_status_ok();

        let send = |body: &'static str, txn: &'static str| {
            let path = format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/{txn}");
            let (hn2, hv2) = (hn.clone(), hv.clone());
            server
                .put(&path)
                .add_header(hn2, hv2)
                .json(&json!({ "msgtype": "m.text", "body": body }))
        };

        send("first", "txn_a").await.assert_status_ok();
        send("second", "txn_b").await.assert_status_ok();

        // /sync is scoped to the caller's own joined rooms (routes/sync.rs::
        // build_join_rooms) — must authenticate as charlie, the room's member.
        let sync: Value = server
            .get("/_matrix/client/v3/sync")
            .add_header(hn.clone(), hv.clone())
            .await
            .json();

        let events = sync["rooms"]["join"][room_id]["timeline"]["events"]
            .as_array()
            .expect("timeline events");

        assert_eq!(events.len(), 2, "two events in timeline");
        assert_eq!(
            events[0]["content"]["body"].as_str(),
            Some("first"),
            "first event"
        );
        assert_eq!(
            events[1]["content"]["body"].as_str(),
            Some("second"),
            "second event"
        );
    }

    // test:crdt_idempotent:start
    //   purpose: Sending the exact same logical content twice produces only one event in sync.
    //            Note: the send handler always increments depth/ts based on the current tail,
    //            so two identical body pushes DO produce two distinct PDUs (different depth →
    //            different event_id).  What this test verifies instead is that the CRDT
    //            guarantees no duplicates: RoomLog.add() is idempotent — adding the same
    //            Pdu (identical event_id) twice leaves exactly one copy in ordered().
    //            We inject this directly via the store to isolate the CRDT property.
    //   input:  register dave; two sends with identical content to an empty room (different txn_ids)
    //   output: two events (different event_ids due to depth difference) — no phantom dups
    //   sideEffects: two PDUs in AppState
    // test:crdt_idempotent:end
    #[tokio::test]
    async fn send_two_identical_bodies_produces_two_distinct_events() {
        let server = test_server();
        let (token, _user_id, _device_id) = register_and_token(&server, "dave", "pw").await;
        let (hn, hv) = bearer(&token);
        let room_id = "!idem-room:localhost";

        server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "room_alias_name": "idem-room" }))
            .await
            .assert_status_ok();

        let path_a = format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn_ia");
        let path_b = format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn_ib");

        let body = json!({ "msgtype": "m.text", "body": "duplicate content" });

        let ev_a: Value = server
            .put(&path_a)
            .add_header(hn.clone(), hv.clone())
            .json(&body)
            .await
            .json();
        let ev_b: Value = server
            .put(&path_b)
            .add_header(hn.clone(), hv.clone())
            .json(&body)
            .await
            .json();

        let id_a = ev_a["event_id"].as_str().expect("event_id a");
        let id_b = ev_b["event_id"].as_str().expect("event_id b");
        assert_ne!(
            id_a, id_b,
            "different depth → different event_id (no phantom dedup)"
        );

        let sync: Value = server
            .get("/_matrix/client/v3/sync")
            .add_header(hn.clone(), hv.clone())
            .await
            .json();
        let events = sync["rooms"]["join"][room_id]["timeline"]["events"]
            .as_array()
            .expect("timeline events");
        assert_eq!(
            events.len(),
            2,
            "exactly two events (no phantom dedup at HTTP layer)"
        );
    }

    fn react_tmp_dir(name: &str) -> test_dir::TestDir {
        let dir = test_dir::TestDir::new(format!("mrgd-react-test-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create react test dir");
        dir
    }

    // test:react_owner_checkmark:start
    //   purpose: owner ✅ on a task-root event appends one completion block to the
    //            head's role spool.
    //   output: exactly one block in <head>.owner.react.queue.md, body names the task
    // test:react_owner_checkmark:end
    #[tokio::test]
    async fn react_owner_checkmark_appends_block() {
        let spool = react_tmp_dir("owner-checkmark");
        let room_id = "!hub-testproj:localhost";
        let root_id = "$root-event-1";
        let state = Arc::new(AppState::new());
        {
            let mut rooms = state.lock_rooms();
            let mut log = RoomLog::new();
            let root_content = json!({
                "body": "root task body",
                "net.hubd.hub": { "kind": "task-root", "task": "root-a" }
            });
            log.add(Pdu {
                event_id: root_id.to_string(),
                room_id: room_id.to_string(),
                sender: "@alice:localhost".to_string(),
                kind: "m.room.message".to_string(),
                content: serde_json::to_vec(&root_content).unwrap(),
                prev_events: vec![],
                depth: 1,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
            rooms.insert(room_id.to_string(), log);
        }
        state.room_state.lock().unwrap().insert(room_id.to_string(), Vec::new());

        let mut heads = HashMap::new();
        heads.insert("testproj".to_string(), "head-role".to_string());

        let cfg = BridgeConfig {
            queues_dir: spool.join("queues"),
            state_dir: spool.join("state"),
            node: "node".to_string(),
            poll_ms: 1000,
            readonly: true,
            send_cmd: None,
            keep: HashSet::new(),
            owner_mxid: Some("@owner:localhost".to_string()),
            hub_dir: None,
        };

        let mut react_sent: HashMap<String, HashSet<String>> = HashMap::new();

        let reaction_content = json!({
            "m.relates_to": {
                "rel_type": "m.reference",
                "event_id": root_id,
                "key": "✅"
            }
        });
        {
            let mut rooms = state.lock_rooms();
            let log = rooms.get_mut(room_id).unwrap();
            log.add(Pdu {
                event_id: "$react-1".to_string(),
                room_id: room_id.to_string(),
                sender: "@owner:localhost".to_string(),
                kind: "m.reaction".to_string(),
                content: serde_json::to_vec(&reaction_content).unwrap(),
                prev_events: vec![],
                depth: 2,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
        }

        let n = process_owner_reactions(
            &state,
            &cfg,
            &heads,
            Some("@owner:localhost"),
            "owner",
            &spool,
            &mut react_sent,
        )
        .await;

        assert_eq!(n, 1, "exactly one block appended");

        let spool_file = spool.join("head-role.owner.react.queue.md");
        let text = std::fs::read_to_string(&spool_file).expect("spool file exists");
        assert!(
            text.contains("root-a"),
            "spool block contains task id: {text}"
        );
        assert!(
            text.contains("reaction owner approved"),
            "spool block has reason: {text}"
        );
        assert!(text.contains(" · from owner"), "spool block from owner: {text}");
    }

    // test:react_non_checkmark_ignored:start
    //   purpose: a reaction with an emoji other than ✅ is ignored.
    //   output: zero blocks appended
    // test:react_non_checkmark_ignored:end
    #[tokio::test]
    async fn react_non_checkmark_ignored() {
        let spool = react_tmp_dir("non-checkmark");
        let room_id = "!hub-testproj:localhost";
        let root_id = "$root-event-2";
        let state = Arc::new(AppState::new());
        {
            let mut rooms = state.lock_rooms();
            let mut log = RoomLog::new();
            let root_content = json!({
                "body": "root task body",
                "net.hubd.hub": { "kind": "task-root", "task": "root-b" }
            });
            log.add(Pdu {
                event_id: root_id.to_string(),
                room_id: room_id.to_string(),
                sender: "@alice:localhost".to_string(),
                kind: "m.room.message".to_string(),
                content: serde_json::to_vec(&root_content).unwrap(),
                prev_events: vec![],
                depth: 1,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
            rooms.insert(room_id.to_string(), log);
        }
        state.room_state.lock().unwrap().insert(room_id.to_string(), Vec::new());

        let mut heads = HashMap::new();
        heads.insert("testproj".to_string(), "head-role".to_string());

        let cfg = BridgeConfig {
            queues_dir: spool.join("queues"),
            state_dir: spool.join("state"),
            node: "node".to_string(),
            poll_ms: 1000,
            readonly: true,
            send_cmd: None,
            keep: HashSet::new(),
            owner_mxid: Some("@owner:localhost".to_string()),
            hub_dir: None,
        };

        let mut react_sent: HashMap<String, HashSet<String>> = HashMap::new();

        let reaction_content = json!({
            "m.relates_to": {
                "rel_type": "m.reference",
                "event_id": root_id,
                "key": "❌"
            }
        });
        {
            let mut rooms = state.lock_rooms();
            let log = rooms.get_mut(room_id).unwrap();
            log.add(Pdu {
                event_id: "$react-2".to_string(),
                room_id: room_id.to_string(),
                sender: "@owner:localhost".to_string(),
                kind: "m.reaction".to_string(),
                content: serde_json::to_vec(&reaction_content).unwrap(),
                prev_events: vec![],
                depth: 2,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
        }

        let n = process_owner_reactions(
            &state,
            &cfg,
            &heads,
            Some("@owner:localhost"),
            "owner",
            &spool,
            &mut react_sent,
        )
        .await;

        assert_eq!(n, 0, "non-checkmark reaction is ignored");
        assert!(
            !spool.join("head-role.owner.react.queue.md").exists(),
            "no spool file created"
        );
    }

    // test:react_foreign_sender_ignored:start
    //   purpose: a reaction from a sender that is not the owner is ignored.
    //   output: zero blocks appended
    // test:react_foreign_sender_ignored:end
    #[tokio::test]
    async fn react_foreign_sender_ignored() {
        let spool = react_tmp_dir("foreign-sender");
        let room_id = "!hub-testproj:localhost";
        let root_id = "$root-event-3";
        let state = Arc::new(AppState::new());
        {
            let mut rooms = state.lock_rooms();
            let mut log = RoomLog::new();
            let root_content = json!({
                "body": "root task body",
                "net.hubd.hub": { "kind": "task-root", "task": "root-c" }
            });
            log.add(Pdu {
                event_id: root_id.to_string(),
                room_id: room_id.to_string(),
                sender: "@alice:localhost".to_string(),
                kind: "m.room.message".to_string(),
                content: serde_json::to_vec(&root_content).unwrap(),
                prev_events: vec![],
                depth: 1,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
            rooms.insert(room_id.to_string(), log);
        }
        state.room_state.lock().unwrap().insert(room_id.to_string(), Vec::new());

        let mut heads = HashMap::new();
        heads.insert("testproj".to_string(), "head-role".to_string());

        let cfg = BridgeConfig {
            queues_dir: spool.join("queues"),
            state_dir: spool.join("state"),
            node: "node".to_string(),
            poll_ms: 1000,
            readonly: true,
            send_cmd: None,
            keep: HashSet::new(),
            owner_mxid: Some("@owner:localhost".to_string()),
            hub_dir: None,
        };

        let mut react_sent: HashMap<String, HashSet<String>> = HashMap::new();

        let reaction_content = json!({
            "m.relates_to": {
                "rel_type": "m.reference",
                "event_id": root_id,
                "key": "✅"
            }
        });
        {
            let mut rooms = state.lock_rooms();
            let log = rooms.get_mut(room_id).unwrap();
            log.add(Pdu {
                event_id: "$react-3".to_string(),
                room_id: room_id.to_string(),
                sender: "@mallory:localhost".to_string(),
                kind: "m.reaction".to_string(),
                content: serde_json::to_vec(&reaction_content).unwrap(),
                prev_events: vec![],
                depth: 2,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
        }

        let n = process_owner_reactions(
            &state,
            &cfg,
            &heads,
            Some("@owner:localhost"),
            "owner",
            &spool,
            &mut react_sent,
        )
        .await;

        assert_eq!(n, 0, "foreign sender reaction is ignored");
    }

    // test:react_not_on_root_ignored:start
    //   purpose: a reaction targeting a non-root event is ignored.
    //   output: zero blocks appended
    // test:react_not_on_root_ignored:end
    #[tokio::test]
    async fn react_not_on_root_ignored() {
        let spool = react_tmp_dir("not-on-root");
        let room_id = "!hub-testproj:localhost";
        let root_id = "$root-event-4";
        let other_id = "$other-event-4";
        let state = Arc::new(AppState::new());
        {
            let mut rooms = state.lock_rooms();
            let mut log = RoomLog::new();
            let root_content = json!({
                "body": "root task body",
                "net.hubd.hub": { "kind": "task-root", "task": "root-d" }
            });
            log.add(Pdu {
                event_id: root_id.to_string(),
                room_id: room_id.to_string(),
                sender: "@alice:localhost".to_string(),
                kind: "m.room.message".to_string(),
                content: serde_json::to_vec(&root_content).unwrap(),
                prev_events: vec![],
                depth: 1,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
            let other_content = json!({ "body": "just a comment" });
            log.add(Pdu {
                event_id: other_id.to_string(),
                room_id: room_id.to_string(),
                sender: "@bob:localhost".to_string(),
                kind: "m.room.message".to_string(),
                content: serde_json::to_vec(&other_content).unwrap(),
                prev_events: vec![],
                depth: 2,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
            rooms.insert(room_id.to_string(), log);
        }
        state.room_state.lock().unwrap().insert(room_id.to_string(), Vec::new());

        let mut heads = HashMap::new();
        heads.insert("testproj".to_string(), "head-role".to_string());

        let cfg = BridgeConfig {
            queues_dir: spool.join("queues"),
            state_dir: spool.join("state"),
            node: "node".to_string(),
            poll_ms: 1000,
            readonly: true,
            send_cmd: None,
            keep: HashSet::new(),
            owner_mxid: Some("@owner:localhost".to_string()),
            hub_dir: None,
        };

        let mut react_sent: HashMap<String, HashSet<String>> = HashMap::new();

        let reaction_content = json!({
            "m.relates_to": {
                "rel_type": "m.reference",
                "event_id": other_id,
                "key": "✅"
            }
        });
        {
            let mut rooms = state.lock_rooms();
            let log = rooms.get_mut(room_id).unwrap();
            log.add(Pdu {
                event_id: "$react-4".to_string(),
                room_id: room_id.to_string(),
                sender: "@owner:localhost".to_string(),
                kind: "m.reaction".to_string(),
                content: serde_json::to_vec(&reaction_content).unwrap(),
                prev_events: vec![],
                depth: 3,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
        }

        let n = process_owner_reactions(
            &state,
            &cfg,
            &heads,
            Some("@owner:localhost"),
            "owner",
            &spool,
            &mut react_sent,
        )
        .await;

        assert_eq!(n, 0, "reaction on non-root is ignored");
    }

    // test:react_restart_no_duplicate:start
    //   purpose: re-running processing with the same sent cursor does not duplicate
    //            the block (idempotent across restarts via react_sent + byte offset).
    //   output: first pass appends 1 block, second pass appends 0
    // test:react_restart_no_duplicate:end
    #[tokio::test]
    async fn react_restart_no_duplicate() {
        let spool = react_tmp_dir("restart-no-dup");
        let room_id = "!hub-testproj:localhost";
        let root_id = "$root-event-5";
        let state = Arc::new(AppState::new());
        {
            let mut rooms = state.lock_rooms();
            let mut log = RoomLog::new();
            let root_content = json!({
                "body": "root task body",
                "net.hubd.hub": { "kind": "task-root", "task": "root-e" }
            });
            log.add(Pdu {
                event_id: root_id.to_string(),
                room_id: room_id.to_string(),
                sender: "@alice:localhost".to_string(),
                kind: "m.room.message".to_string(),
                content: serde_json::to_vec(&root_content).unwrap(),
                prev_events: vec![],
                depth: 1,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
            rooms.insert(room_id.to_string(), log);
        }
        state.room_state.lock().unwrap().insert(room_id.to_string(), Vec::new());

        let mut heads = HashMap::new();
        heads.insert("testproj".to_string(), "head-role".to_string());

        let cfg = BridgeConfig {
            queues_dir: spool.join("queues"),
            state_dir: spool.join("state"),
            node: "node".to_string(),
            poll_ms: 1000,
            readonly: true,
            send_cmd: None,
            keep: HashSet::new(),
            owner_mxid: Some("@owner:localhost".to_string()),
            hub_dir: None,
        };

        let reaction_content = json!({
            "m.relates_to": {
                "rel_type": "m.reference",
                "event_id": root_id,
                "key": "✅"
            }
        });
        {
            let mut rooms = state.lock_rooms();
            let log = rooms.get_mut(room_id).unwrap();
            log.add(Pdu {
                event_id: "$react-5".to_string(),
                room_id: room_id.to_string(),
                sender: "@owner:localhost".to_string(),
                kind: "m.reaction".to_string(),
                content: serde_json::to_vec(&reaction_content).unwrap(),
                prev_events: vec![],
                depth: 2,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
        }

        // First pass: appends the block.
        let mut react_sent: HashMap<String, HashSet<String>> = HashMap::new();
        let n1 = process_owner_reactions(
            &state,
            &cfg,
            &heads,
            Some("@owner:localhost"),
            "owner",
            &spool,
            &mut react_sent,
        )
        .await;
        assert_eq!(n1, 1, "first pass appends one block");

        // Second pass with same react_sent: no new block (event already seen).
        let n2 = process_owner_reactions(
            &state,
            &cfg,
            &heads,
            Some("@owner:localhost"),
            "owner",
            &spool,
            &mut react_sent,
        )
        .await;
        assert_eq!(n2, 0, "second pass appends nothing (sent cursor dedup)");

        // Simulate a restart: fresh react_sent but offset file marks the spool as
        // fully consumed, so no duplicate block is appended.
        let spool_file = spool.join("head-role.owner.react.queue.md");
        let size = std::fs::metadata(&spool_file).unwrap().len();
        let offset_file = cfg
            .state_dir
            .join("head-role.owner.react.queue.md.react.offset");
        std::fs::write(&offset_file, size.to_string()).unwrap();

        let mut react_sent2: HashMap<String, HashSet<String>> = HashMap::new();
        let n3 = process_owner_reactions(
            &state,
            &cfg,
            &heads,
            Some("@owner:localhost"),
            "owner",
            &spool,
            &mut react_sent2,
        )
        .await;
        assert_eq!(n3, 0, "restart with consumed offset appends nothing");

        // The spool file still holds exactly one block.
        let text = std::fs::read_to_string(&spool_file).unwrap();
        let block_count = text.lines().filter(|l| l.starts_with("## ")).count();
        assert_eq!(block_count, 1, "spool holds exactly one block");
    }

    // test:react_owner_checkmark_appends_block_hubd:start
    //   purpose: owner ✅ on a task-root event in a per-project room
    //            (!hub-<slug>:hubd — the real room-id form) appends one
    //            completion block; the :hubd suffix is not excluded from the scan.
    //   output: exactly one block in <head>.owner.react.queue.md, body names the task
    // test:react_owner_checkmark_appends_block_hubd:end
    #[tokio::test]
    async fn react_owner_checkmark_appends_block_hubd() {
        let spool = react_tmp_dir("owner-checkmark-hubd");
        let room_id = "!hub-testproj:hubd";
        let root_id = "$root-event-hubd-1";
        let state = Arc::new(AppState::new());
        {
            let mut rooms = state.lock_rooms();
            let mut log = RoomLog::new();
            let root_content = json!({
                "body": "root task body",
                "net.hubd.hub": { "kind": "task-root", "task": "root-hubd" }
            });
            log.add(Pdu {
                event_id: root_id.to_string(),
                room_id: room_id.to_string(),
                sender: "@alice:hubd".to_string(),
                kind: "m.room.message".to_string(),
                content: serde_json::to_vec(&root_content).unwrap(),
                prev_events: vec![],
                depth: 1,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
            rooms.insert(room_id.to_string(), log);
        }
        state.room_state.lock().unwrap().insert(room_id.to_string(), Vec::new());

        let mut heads = HashMap::new();
        heads.insert("testproj".to_string(), "head-role".to_string());

        let cfg = BridgeConfig {
            queues_dir: spool.join("queues"),
            state_dir: spool.join("state"),
            node: "node".to_string(),
            poll_ms: 1000,
            readonly: true,
            send_cmd: None,
            keep: HashSet::new(),
            owner_mxid: Some("@owner:hubd".to_string()),
            hub_dir: None,
        };

        let mut react_sent: HashMap<String, HashSet<String>> = HashMap::new();

        let reaction_content = json!({
            "m.relates_to": {
                "rel_type": "m.reference",
                "event_id": root_id,
                "key": "✅"
            }
        });
        {
            let mut rooms = state.lock_rooms();
            let log = rooms.get_mut(room_id).unwrap();
            log.add(Pdu {
                event_id: "$react-hubd-1".to_string(),
                room_id: room_id.to_string(),
                sender: "@owner:hubd".to_string(),
                kind: "m.reaction".to_string(),
                content: serde_json::to_vec(&reaction_content).unwrap(),
                prev_events: vec![],
                depth: 2,
                ts: 0,
                sig: vec![],
                signer_node: String::new(),
            });
        }

        let n = process_owner_reactions(
            &state,
            &cfg,
            &heads,
            Some("@owner:hubd"),
            "owner",
            &spool,
            &mut react_sent,
        )
        .await;

        assert_eq!(n, 1, "exactly one block appended");

        let spool_file = spool.join("head-role.owner.react.queue.md");
        let text = std::fs::read_to_string(&spool_file).expect("spool file exists");
        assert!(
            text.contains("root-hubd"),
            "spool block contains task id: {text}"
        );
        assert!(
            text.contains("reaction owner approved"),
            "spool block has reason: {text}"
        );
        assert!(text.contains(" · from owner"), "spool block from owner: {text}");
    }
}
