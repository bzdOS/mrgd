// START_AI_HEADER
// MODULE: matrix-hs/src/rooms_test.rs
// PURPOSE: Integration tests for the createRoom alias barrier wiring.
//
//          Tests prove:
//            1. createRoom with alias "foo" succeeds + directory resolves (barrier_store=Some).
//            2. createRoom with the SAME alias "foo" again (same store, already claimed)
//               returns 400 M_ROOM_IN_USE.
//            3. With barrier_store=None → local uniqueness unchanged (no regression).
//            4. Existing 19 default tests still pass (no teardown needed here).
//
// DEPENDENCIES: axum-test, serde_json, matrix_hs::{router, AppState}, mrgd::substrate::barrier
// END_AI_HEADER

mod tests {
    use mrgd::{router, AppState};
    use axum_test::TestServer;
    use mrgd::substrate::barrier::MemClaimStore;
    use serde_json::{json, Value};
    use std::sync::Arc;

    // barrier_alias_test_server:start
    //   purpose: Build a TestServer backed by AppState with a MemClaimStore injected.
    //            Proves createRoom→barrier alias path without needing zenoh or a real KvStore.
    //   input:  none
    //   output: (TestServer, Arc<MemClaimStore>)
    //   sideEffects: none
    // barrier_alias_test_server:end
    fn barrier_alias_test_server() -> (TestServer, Arc<MemClaimStore>) {
        let mem_store = Arc::new(MemClaimStore::new());
        let state = AppState::new();
        let state = AppState::with_barrier_store(
            state,
            mem_store.clone() as Arc<dyn mrgd::substrate::barrier::ClaimStore + Send + Sync>,
        );
        let app = router(state);
        (TestServer::new(app), mem_store)
    }

    // no_barrier_test_server:start
    //   purpose: Build a TestServer with barrier_store=None (single-node mode).
    //   input:  none
    //   output: TestServer
    //   sideEffects: none
    // no_barrier_test_server:end
    fn no_barrier_test_server() -> TestServer {
        let state = AppState::new();
        let app = router(state);
        TestServer::new(app)
    }

    // register_and_bearer:start
    //   purpose: Register a user via two-step UIA and return an Authorization bearer header.
    //   input:  server — &TestServer; username — localpart
    //   output: (HeaderName, HeaderValue) for Authorization: Bearer <mxt_ token>
    //   sideEffects: inserts user into AppState via register
    // register_and_bearer:end
    async fn register_and_bearer(
        server: &TestServer,
        username: &str,
    ) -> (axum::http::HeaderName, axum::http::HeaderValue) {
        let ch: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": username, "password": "pw" }))
            .await
            .json();
        let sess = ch["session"]
            .as_str()
            .unwrap_or_else(|| panic!("register_and_bearer: no session for {username}; got {ch}"))
            .to_string();
        let reg: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": username,
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await
            .json();
        let token = reg["access_token"]
            .as_str()
            .unwrap_or_else(|| panic!("register_and_bearer: no token for {username}; got {reg}"))
            .to_string();
        (
            axum::http::HeaderName::from_static("authorization"),
            axum::http::HeaderValue::from_str(&format!("Bearer {token}")).expect("header value"),
        )
    }

    // test:alias_barrier_first_create_succeeds:start
    //   purpose: createRoom with alias "foo" and a MemClaimStore injected succeeds (200)
    //            and GET /directory/room/#foo:localhost resolves to the new room_id.
    //            Proves the Claimed path: barrier::claim returns Claimed → alias registered.
    //   input:  AppState with MemClaimStore, createRoom{room_alias_name:"foo"}
    //   output: 200 {"room_id":"!foo:localhost"};
    //           GET /directory/room/%23foo%3Alocalhost → 200 {"room_id":"!foo:localhost"}
    //   sideEffects: alias "#foo:localhost" → "!foo:localhost" in AppState.aliases;
    //                key "mx:alias:#foo:localhost" set in MemClaimStore
    // test:alias_barrier_first_create_succeeds:end
    #[tokio::test]
    async fn alias_barrier_first_create_succeeds() {
        let (server, _store) = barrier_alias_test_server();
        let (hn, hv) = register_and_bearer(&server, "foo_user").await;

        let resp = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "room_alias_name": "foo" }))
            .await;
        resp.assert_status_ok();
        let body: Value = resp.json();
        assert_eq!(
            body["room_id"].as_str(),
            Some("!foo:localhost"),
            "createRoom with barrier must return correct room_id; got {body}"
        );

        // Directory lookup must resolve.
        // URL-encode '#' as %23 and ':' as %3A for the path segment.
        let dir = server
            .get("/_matrix/client/v3/directory/room/%23foo%3Alocalhost")
            .await;
        dir.assert_status_ok();
        let dir_body: Value = dir.json();
        assert_eq!(
            dir_body["room_id"].as_str(),
            Some("!foo:localhost"),
            "directory must resolve alias; got {dir_body}"
        );
    }

    // test:alias_barrier_duplicate_returns_room_in_use:start
    //   purpose: createRoom with alias "bar" succeeds first; a second createRoom with the
    //            SAME alias "bar" (same MemClaimStore, so it's now claimed) returns
    //            400 M_ROOM_IN_USE.  The second call must NOT create the room.
    //   input:  two createRoom calls with room_alias_name="bar" against shared MemClaimStore
    //   output: first call 200; second call 400 {"errcode":"M_ROOM_IN_USE"}
    //   sideEffects: alias "#bar:localhost" claimed after first call; second rejected by barrier
    // test:alias_barrier_duplicate_returns_room_in_use:end
    #[tokio::test]
    async fn alias_barrier_duplicate_returns_room_in_use() {
        let (server, _store) = barrier_alias_test_server();
        let (hn, hv) = register_and_bearer(&server, "bar_user").await;

        // First creation must succeed.
        server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "room_alias_name": "bar" }))
            .await
            .assert_status_ok();

        // Second creation with the same alias must be rejected.
        let resp = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "room_alias_name": "bar" }))
            .await;
        resp.assert_status(axum::http::StatusCode::BAD_REQUEST);
        let body: Value = resp.json();
        assert_eq!(
            body["errcode"].as_str(),
            Some("M_ROOM_IN_USE"),
            "duplicate alias must return M_ROOM_IN_USE; got {body}"
        );
    }

    // test:alias_no_barrier_local_uniqueness_unchanged:start
    //   purpose: With barrier_store=None (single-node mode), createRoom with an alias
    //            behaves as before: first call succeeds, second call with the same alias
    //            is idempotent (add-wins, existing Stage-1 simplification — no conflict).
    //            This test documents the existing no-barrier local behaviour is unchanged.
    //   input:  AppState with no barrier_store; two createRoom calls with room_alias_name="baz"
    //   output: both calls 200 (idempotent / add-wins local alias map)
    //   sideEffects: alias "#baz:localhost" → "!baz:localhost" in AppState.aliases
    // test:alias_no_barrier_local_uniqueness_unchanged:end
    #[tokio::test]
    async fn alias_no_barrier_local_uniqueness_unchanged() {
        let server = no_barrier_test_server();
        let (hn, hv) = register_and_bearer(&server, "baz_user").await;

        let r1 = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "room_alias_name": "baz" }))
            .await;
        r1.assert_status_ok();
        let b1: Value = r1.json();
        assert_eq!(
            b1["room_id"].as_str(),
            Some("!baz:localhost"),
            "first no-barrier create"
        );

        // Second call with same alias: no barrier, so it proceeds to local insert (idempotent).
        let r2 = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "room_alias_name": "baz" }))
            .await;
        r2.assert_status_ok();
        let b2: Value = r2.json();
        assert_eq!(
            b2["room_id"].as_str(),
            Some("!baz:localhost"),
            "second no-barrier create must still succeed (idempotent local alias insert); got {b2}"
        );
    }

    // test:alias_barrier_pre_claimed_returns_room_in_use:start
    //   purpose: With a MemClaimStore pre-seeded so "#qux:localhost" is already claimed,
    //            createRoom with room_alias_name="qux" returns 400 M_ROOM_IN_USE.
    //            Mirrors the register.rs pattern: barrier_rejected_returns_user_in_use.
    //   input:  AppState with MemClaimStore; "mx:alias:#qux:localhost" pre-claimed in store;
    //           createRoom{room_alias_name:"qux"}
    //   output: 400 {"errcode":"M_ROOM_IN_USE"}
    //   sideEffects: none (alias is NOT registered because barrier rejects first)
    // test:alias_barrier_pre_claimed_returns_room_in_use:end
    #[tokio::test]
    async fn alias_barrier_pre_claimed_returns_room_in_use() {
        let (server, store) = barrier_alias_test_server();
        let (hn, hv) = register_and_bearer(&server, "qux_user").await;

        // Pre-seed the MemClaimStore so "#qux:localhost" is already claimed.
        use mrgd::substrate::barrier::ClaimStore as _;
        store
            .cas_claim("mx:alias:#qux:localhost", "!some-other-room:localhost")
            .expect("pre-seed qux alias in MemClaimStore");

        let resp = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "room_alias_name": "qux" }))
            .await;
        resp.assert_status(axum::http::StatusCode::BAD_REQUEST);
        let body: Value = resp.json();
        assert_eq!(
            body["errcode"].as_str(),
            Some("M_ROOM_IN_USE"),
            "pre-claimed alias must return M_ROOM_IN_USE; got {body}"
        );
    }

    // CONTRACT: Percent-encode a room_id for one URL path segment ('!' stays,
    // ':' becomes %3A) — see encryption_test::urlencoding_path.
    fn urlencoding_path(s: &str) -> String {
        s.chars()
            .map(|c| if c == ':' { "%3A".to_string() } else { c.to_string() })
            .collect()
    }

    // test:create_room_passes_creation_content:start
    //   purpose: The spec's creation_content merges its extra keys into the
    //            room's m.room.create event — a client creating a space gets
    //            "type": "m.space" there; a request without creation_content
    //            keeps the plain create content.
    //   input:  no-barrier TestServer; two createRoom calls, one with
    //           creation_content {"type":"m.space"}
    //   output: m.room.create content assertions per room
    //   sideEffects: two rooms + aliases registered
    // test:create_room_passes_creation_content:end
    #[tokio::test]
    async fn create_room_passes_creation_content() {
        let server = no_barrier_test_server();
        let (hn, hv) = register_and_bearer(&server, "space_maker").await;

        let resp = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({
                "room_alias_name": "flota",
                "creation_content": { "type": "m.space" }
            }))
            .await;
        resp.assert_status_ok();
        let created: Value = resp.json();
        let space_room = created["room_id"].as_str().expect("room_id").to_string();

        let state_ev: Value = server
            .get(&format!(
                "/_matrix/client/v3/rooms/{}/state/m.room.create",
                urlencoding_path(&space_room)
            ))
            .add_header(hn.clone(), hv.clone())
            .await
            .json();
        assert_eq!(
            state_ev.get("type").and_then(|v| v.as_str()),
            Some("m.space"),
            "creation_content must land on m.room.create; got {state_ev}"
        );
        assert_eq!(state_ev["room_version"], "10");

        // Plain create is unchanged.
        let resp = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "room_alias_name": "plainroom" }))
            .await;
        resp.assert_status_ok();
        let created: Value = resp.json();
        let plain_room = created["room_id"].as_str().expect("room_id").to_string();
        let state_ev: Value = server
            .get(&format!(
                "/_matrix/client/v3/rooms/{}/state/m.room.create",
                urlencoding_path(&plain_room)
            ))
            .add_header(hn, hv)
            .await
            .json();
        assert!(
            state_ev.get("type").is_none(),
            "plain create must carry no type; got {state_ev}"
        );
    }

    #[tokio::test]
    async fn create_room_leaves_an_existing_room_alone() {
        let dir = test_dir::TestDir::new(format!("mrgd-rooms-taken-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("rooms")).expect("data dir");
        let state = AppState::with_data_dir(dir.to_path_buf());
        let server = TestServer::new(router(state.clone()));
        let owner = register_and_bearer(&server, "owner").await;
        let other = register_and_bearer(&server, "other").await;
        let create = |auth: &(axum::http::HeaderName, axum::http::HeaderValue)| {
            server
                .post("/_matrix/client/v3/createRoom")
                .add_header(auth.0.clone(), auth.1.clone())
                .json(&json!({ "room_alias_name": "taken", "name": "mine" }))
        };
        let made: Value = create(&owner).await.json();
        let room = made["room_id"].as_str().expect("room_id").to_string();
        let secrets = || -> Vec<Vec<u8>> {
            let mut all: Vec<_> = std::fs::read_dir(dir.join("rooms"))
                .expect("rooms")
                .flatten()
                .filter(|e| e.path().extension().is_some_and(|x| x == "secret"))
                .map(|e| std::fs::read(e.path()).expect("secret"))
                .collect();
            all.sort();
            all
        };
        let before = secrets();
        assert_eq!(before.len(), 1);

        let refused = create(&other).await;
        refused.assert_status_bad_request();
        assert_eq!(refused.json::<Value>()["errcode"], "M_ROOM_IN_USE");
        // Also once the alias is gone: the room itself is still there.
        state.aliases.lock().expect("aliases").clear();
        create(&other).await.assert_status_bad_request();
        assert!(state.aliases.lock().expect("aliases").is_empty(), "{room}");
        // The creator may ask again and gets the alias back; nothing else changes.
        create(&owner).await.assert_status_ok();
        assert_eq!(state.aliases.lock().expect("aliases").len(), 1);
        assert_eq!(secrets(), before, "the room secret was rewritten");
    }
}
