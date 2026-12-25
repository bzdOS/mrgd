// START_AI_HEADER
// MODULE: matrix-hs/src/sliding_sync_test.rs
// PURPOSE: Autonomous in-process test for MSC4186 Simplified Sliding Sync — the
//          console self-test loop (no real client/phone needed). Mirrors
//          element_handshake_test: register -> login -> createRoom -> send ->
//          POST sliding sync -> assert MSC4186 response shape/content.
// DEPENDENCIES: axum-test, tower, serde_json, matrix_hs::{router, AppState}
// END_AI_HEADER
mod tests {
    use mrgd::{router, AppState};
    use axum::http::{HeaderName, HeaderValue};
    use axum_test::TestServer;
    use serde_json::{json, Value};

    fn test_server() -> TestServer {
        let state = AppState::new();
        TestServer::new(router(state))
    }

    async fn auth(server: &TestServer) -> (HeaderName, HeaderValue) {
        let ch: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "alice", "password": "secret" }))
            .await
            .json();
        let sess = ch["session"].as_str().expect("uia session").to_string();
        server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "alice", "password": "secret",
                "auth": { "type": "m.login.dummy", "session": sess } }))
            .await;
        let login: Value = server
            .post("/_matrix/client/v3/login")
            .json(&json!({ "type": "m.login.password",
                "identifier": { "type": "m.id.user", "user": "alice" },
                "password": "secret" }))
            .await
            .json();
        let token = login["access_token"].as_str().expect("token").to_string();
        let hn = HeaderName::from_static("authorization");
        let hv = HeaderValue::from_str(&format!("Bearer {token}")).unwrap();
        (hn, hv)
    }

    #[tokio::test]
    async fn sliding_sync_advertised_and_serves() {
        let server = test_server();

        // 1) versions advertises sliding sync (else Element X won't try it)
        let v: Value = server.get("/_matrix/client/versions").await.json();
        assert_eq!(
            v["unstable_features"]["org.matrix.simplified_msc3575"],
            json!(true),
            "must advertise org.matrix.simplified_msc3575"
        );

        let (hn, hv) = auth(&server).await;

        // 2) create a room + send a message
        let cr: Value = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "name": "SS Room", "room_alias_name": "ss-room" }))
            .await
            .json();
        let room_id = cr["room_id"].as_str().expect("room_id").to_string();
        server
            .put(&format!(
                "/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn1"
            ))
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "msgtype": "m.text", "body": "hello sliding" }))
            .await
            .assert_status_ok();

        // 3) initial sliding sync
        let resp = server
            .post("/_matrix/client/unstable/org.matrix.simplified_msc3575/sync")
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "lists": { "all": {
                "ranges": [[0, 10]], "required_state": [["*", "*"]], "timeline_limit": 10 } } }))
            .await;
        resp.assert_status_ok();
        let b: Value = resp.json();
        assert!(
            b["pos"]
                .as_str()
                .map(|s| s.starts_with('s'))
                .unwrap_or(false),
            "pos must be s<N>, got {:?}",
            b["pos"]
        );
        assert!(
            b["lists"]["all"]["count"].as_u64().unwrap_or(0) >= 1,
            "list count >= 1"
        );
        let room = b["rooms"]
            .get(room_id.as_str())
            .expect("room present in rooms map");
        assert_eq!(room["initial"], json!(true), "initial true on first sync");
        let tl = room["timeline"].as_array().expect("timeline array");
        assert!(
            tl.iter().any(|e| e["content"]["body"] == "hello sliding"),
            "timeline must contain the sent message"
        );
        let rs = room["required_state"]
            .as_array()
            .expect("required_state array");
        assert!(
            rs.iter().any(|e| e["type"] == "m.room.create"),
            "required_state must include m.room.create"
        );
        assert!(
            b["extensions"]["to_device"].is_object(),
            "extensions.to_device present"
        );

        // 4) incremental
        let pos = b["pos"].as_str().unwrap().to_string();
        let resp2 = server
            .post(&format!(
                "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync?pos={pos}"
            ))
            .add_header(hn.clone(), hv.clone())
            .json(&json!({ "lists": { "all": {
                "ranges": [[0, 10]], "required_state": [["*", "*"]], "timeline_limit": 10 } } }))
            .await;
        resp2.assert_status_ok();
        let b2: Value = resp2.json();
        assert_eq!(
            b2["rooms"].get(room_id.as_str()).expect("room")["initial"],
            json!(false),
            "initial false on incremental"
        );

        // 5) /v1/sync alias also serves
        server
            .post("/_matrix/client/v1/sync")
            .add_header(hn, hv)
            .json(&json!({ "lists": { "all": { "ranges": [[0, 10]], "timeline_limit": 5 } } }))
            .await
            .assert_status_ok();
    }

    // route-map guard: every sliding-sync path advertised in /versions must be
    // mounted. Without a token a mounted route answers 401; an unmounted one
    // answers 404 M_UNRECOGNIZED -- the exact mismatch a client saw as
    // "Unrecognized request" while /versions claimed org.matrix.msc3575.
    #[tokio::test]
    async fn advertised_sliding_sync_paths_are_mounted() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt;

        let app = router(AppState::new());
        for path in [
            "/_matrix/client/unstable/org.matrix.msc3575/sync",
            "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync",
            "/_matrix/client/v1/sync",
        ] {
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(path)
                        .header("content-type", "application/json")
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                response.status(),
                StatusCode::UNAUTHORIZED,
                "{path}: mounted routes answer 401 without a token, 404 means not mounted"
            );
        }
    }

    async fn account(server: &TestServer, name: &str) -> (HeaderName, HeaderValue) {
        let ch: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": name, "password": "secret" }))
            .await
            .json();
        let reg: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": name, "password": "secret",
                "auth": { "type": "m.login.dummy", "session": ch["session"] } }))
            .await
            .json();
        let token = reg["access_token"].as_str().expect("token");
        let hv = HeaderValue::from_str(&format!("Bearer {token}")).unwrap();
        (HeaderName::from_static("authorization"), hv)
    }

    #[tokio::test]
    async fn typing_and_receipts_stay_inside_the_room() {
        let server = test_server();
        let alice = account(&server, "alice").await;
        let bob = account(&server, "bob").await;
        let cr: Value = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(alice.0.clone(), alice.1.clone())
            .json(&json!({ "room_alias_name": "quiet" }))
            .await
            .json();
        let room = cr["room_id"].as_str().expect("room_id").to_string();
        let sent: Value = server
            .put(&format!("/_matrix/client/v3/rooms/{room}/send/m.room.message/t1"))
            .add_header(alice.0.clone(), alice.1.clone())
            .json(&json!({ "msgtype": "m.text", "body": "hi" }))
            .await
            .json();
        let event = sent["event_id"].as_str().expect("event_id");
        for kind in ["m.read", "m.read.private"] {
            server
                .post(&format!("/_matrix/client/v3/rooms/{room}/receipt/{kind}/{event}"))
                .add_header(alice.0.clone(), alice.1.clone())
                .json(&json!({}))
                .await
                .assert_status_ok();
        }
        server
            .put(&format!("/_matrix/client/v3/rooms/{room}/typing/@alice:localhost"))
            .add_header(alice.0.clone(), alice.1.clone())
            .json(&json!({ "typing": true, "timeout": 30000 }))
            .await
            .assert_status_ok();

        let slide = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync";
        let outside: Value = server
            .post(slide)
            .add_header(bob.0.clone(), bob.1.clone())
            .json(&json!({}))
            .await
            .json();
        assert!(!outside.to_string().contains(&room), "{outside}");
        let outside: Value = server
            .get("/_matrix/client/v3/sync")
            .add_header(bob.0.clone(), bob.1.clone())
            .await
            .json();
        assert!(!outside.to_string().contains(&room), "{outside}");

        server
            .post(&format!("/_matrix/client/v3/rooms/{room}/invite"))
            .add_header(alice.0.clone(), alice.1.clone())
            .json(&json!({ "user_id": "@bob:localhost" }))
            .await
            .assert_status_ok();
        server
            .post(&format!("/_matrix/client/v3/join/{room}"))
            .add_header(bob.0.clone(), bob.1.clone())
            .json(&json!({}))
            .await
            .assert_status_ok();
        for (who, private_seen) in [(&bob, false), (&alice, true)] {
            let sliding: Value = server
                .post(slide)
                .add_header(who.0.clone(), who.1.clone())
                .json(&json!({}))
                .await
                .json();
            let classic: Value = server
                .get("/_matrix/client/v3/sync")
                .add_header(who.0.clone(), who.1.clone())
                .await
                .json();
            for body in [sliding.to_string(), classic.to_string()] {
                assert!(body.contains("\"m.read\""), "{body}");
                assert_eq!(body.contains("m.read.private"), private_seen, "{body}");
            }
        }
    }
}
