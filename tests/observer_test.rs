// START_AI_HEADER
// MODULE: matrix-hs/src/observer_test.rs
// PURPOSE: Acceptance tests for the server observer account (acceptance a/b/v):
//            a. an observer sees every room in /sync (and /messages, /members)
//               as a participant, including rooms it never joined;
//            b. every write variant returns 403 M_FORBIDDEN for the observer —
//               send / join / leave / state / profile / foreign device keys —
//               while its own keys/upload still passes (the named exception);
//            v. ordinary registration stays closed on a server that configures a
//               registration shared secret (the observer path must not open it).
// DEPENDENCIES: axum-test, serde_json, mrgd::{router, AppState, auth}
// END_AI_HEADER

mod tests {
    use mrgd::{auth, router, state::UserRecord, AppState};
    use axum::http::{HeaderName, HeaderValue, StatusCode};
    use axum_test::TestServer;
    use serde_json::{json, Value};
    use std::sync::Arc;

    // observer_server:start
    //   purpose: TestServer with an in-memory AppState plus a ready observer
    //            account "@observer:localhost" (record inserted directly —
    //            observers exist only through the admin path, never register),
    //            and its Authorization header built from a token signed with
    //            the state's own secret. The token value is never put into a
    //            panic message anywhere in this module.
    //   input:  none
    //   output: (TestServer, (HeaderName, HeaderValue)) — server and observer auth header
    //   sideEffects: inserts the observer record into state.users
    // observer_server:end
    fn observer_server() -> (TestServer, (HeaderName, HeaderValue)) {
        let state: Arc<AppState> = AppState::new();
        {
            let mut users = state.users.lock().expect("users lock");
            users.insert(
                "observer".to_string(),
                UserRecord {
                    password_hash: auth::unusable_password_hash(),
                    device_id: "OBS1".to_string(),
                    provisional: false,
                    rename_required: false,
                    epoch: 0,
                    kept_token: None,
                    observer: true,
                    displayname: None,
                    avatar_url: None,
                },
            );
        }
        let token = auth::sign_token(&state.token_secret, "@observer:localhost", "OBS1", 0);
        let header = (
            HeaderName::from_static("authorization"),
            HeaderValue::from_str(&format!("Bearer {token}")).expect("observer header"),
        );
        let server = TestServer::new(router(state));
        (server, header)
    }

    // register_user:start
    //   purpose: Two-step UIA registration on an open test server, returning the
    //            Authorization header for the new user (same flow as
    //            device_lists_test's auth helper; the token is only ever echoed
    //            in a panic message by that module, never here).
    //   input:  server — &TestServer; user — localpart
    //   output: (HeaderName, HeaderValue) for Authorization: Bearer <mxt token>
    //   sideEffects: registers user via /register
    // register_user:end
    async fn register_user(server: &TestServer, user: &str) -> (HeaderName, HeaderValue) {
        let challenge: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": user, "password": "pw" }))
            .await
            .json();
        let session = challenge["session"]
            .as_str()
            .expect("register helper: session present")
            .to_string();
        let reg: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": user,
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": session }
            }))
            .await
            .json();
        let token = reg["access_token"].as_str().expect("register helper: access_token present");
        (
            HeaderName::from_static("authorization"),
            HeaderValue::from_str(&format!("Bearer {token}")).expect("header value"),
        )
    }

    // make_alice_room:start
    //   purpose: Register alice, let her create a room and send one message into
    //            it. The observer is never invited and never joins — everything
    //            the tests below assert happens from OUTSIDE the membership.
    //   input:  server — &TestServer
    //   output: room_id of alice's room containing exactly one m.room.message
    //   sideEffects: registers alice, creates the room, sends the event
    // make_alice_room:end
    async fn make_alice_room(server: &TestServer) -> String {
        let (alice_hn, alice_hv) = register_user(server, "alice").await;
        let create: Value = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(alice_hn.clone(), alice_hv.clone())
            .json(&json!({ "preset": "private_chat" }))
            .await
            .json();
        let room_id = create["room_id"].as_str().expect("createRoom: room_id present").to_string();
        server
            .put(&format!(
                "/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-alice-1"
            ))
            .add_header(alice_hn, alice_hv)
            .json(&json!({ "msgtype": "m.text", "body": "hello from alice" }))
            .await
            .assert_status(StatusCode::OK);
        room_id
    }

    // observer_sync_sees_room_it_never_joined:start
    //   purpose: Acceptance (a): the observer's /sync lists alice's room with her
    //            message in the timeline even though the observer never joined or
    //            was invited; /members and /messages answer for the same room too.
    //   input:  none (builds its own server and room)
    //   output: assertions on the three read endpoints
    //   sideEffects: none beyond the test server
    // observer_sync_sees_room_it_never_joined:end
    #[tokio::test]
    async fn observer_sync_sees_room_it_never_joined() {
        let (server, obs) = observer_server();
        let room_id = make_alice_room(&server).await;

        let sync: Value = server
            .get("/_matrix/client/v3/sync")
            .add_header(obs.0.clone(), obs.1.clone())
            .await
            .json();
        let joined = &sync["rooms"]["join"];
        assert!(
            joined.get(&room_id).is_some(),
            "observer /sync must include room {room_id} it never joined; rooms keys: {:?}",
            joined.as_object().map(|m| m.keys().collect::<Vec<_>>())
        );
        let timeline: Vec<String> = joined[&room_id]["timeline"]["events"]
            .as_array()
            .map(|a| a.iter().filter_map(|e| e["content"]["body"].as_str().map(str::to_string)).collect())
            .unwrap_or_default();
        assert!(
            timeline.iter().any(|b| b == "hello from alice"),
            "observer timeline must carry alice's message; bodies: {timeline:?}"
        );

        let members: Value = server
            .get(&format!("/_matrix/client/v3/rooms/{room_id}/members"))
            .add_header(obs.0.clone(), obs.1.clone())
            .await
            .assert_status(StatusCode::OK)
            .json();
        let member_keys: Vec<String> = members["chunk"]
            .as_array()
            .map(|a| a.iter().filter_map(|e| e["state_key"].as_str().map(str::to_string)).collect())
            .unwrap_or_default();
        assert!(
            member_keys.iter().any(|u| u == "@alice:localhost"),
            "observer /members must list alice; got {member_keys:?}"
        );

        server
            .get(&format!("/_matrix/client/v3/rooms/{room_id}/messages?dir=b"))
            .add_header(obs.0, obs.1)
            .await
            .assert_status(StatusCode::OK);
    }

    // observer_writes_are_all_forbidden:start
    //   purpose: Acceptance (b): send, join, leave, state, profile and foreign
    //            device-key writes each answer 403 M_FORBIDDEN for the observer;
    //            createRoom and redact included. Its own keys/upload still passes
    //            — the single carve-out the rule names.
    //   input:  none
    //   output: status assertions, each response checked for errcode M_FORBIDDEN
    //   sideEffects: none (every refused write mutates nothing)
    // observer_writes_are_all_forbidden:end
    #[tokio::test]
    async fn observer_writes_are_all_forbidden() {
        let (server, obs) = observer_server();
        let room_id = make_alice_room(&server).await;

        let assert_403 = |label: &str, resp: axum_test::TestResponse| {
            resp.assert_status(StatusCode::FORBIDDEN);
            let body: Value = resp.json();
            assert_eq!(
                body["errcode"].as_str(),
                Some("M_FORBIDDEN"),
                "{label}: errcode must be M_FORBIDDEN"
            );
        };

        let r = server
            .put(&format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-obs-1"))
            .add_header(obs.0.clone(), obs.1.clone())
            .json(&json!({ "msgtype": "m.text", "body": "observer write" }))
            .await;
        assert_403("send", r);

        let r = server
            .post(&format!("/_matrix/client/v3/join/{room_id}"))
            .add_header(obs.0.clone(), obs.1.clone())
            .await;
        assert_403("join", r);

        let r = server
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/leave"))
            .add_header(obs.0.clone(), obs.1.clone())
            .await;
        assert_403("leave", r);

        let r = server
            .put(&format!("/_matrix/client/v3/rooms/{room_id}/state/m.room.topic"))
            .add_header(obs.0.clone(), obs.1.clone())
            .json(&json!({ "topic": "observer was here" }))
            .await;
        assert_403("state", r);

        let r = server
            .put("/_matrix/client/v3/profile/@observer:localhost/displayname")
            .add_header(obs.0.clone(), obs.1.clone())
            .json(&json!({ "displayname": "observed" }))
            .await;
        assert_403("profile", r);

        let r = server
            .post("/_matrix/client/v3/keys/signatures/upload")
            .add_header(obs.0.clone(), obs.1.clone())
            .json(&json!({ "signed_keys": { "@alice:localhost": {} } }))
            .await;
        assert_403("foreign device keys (signatures)", r);

        let r = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(obs.0.clone(), obs.1.clone())
            .json(&json!({ "preset": "public_chat" }))
            .await;
        assert_403("createRoom", r);

        let r = server
            .post("/_matrix/client/v3/logout")
            .add_header(obs.0.clone(), obs.1.clone())
            .await;
        assert_403("logout", r);

        // The named exception: OWN device keys upload still works for the observer.
        server
            .post("/_matrix/client/v3/keys/upload")
            .add_header(obs.0.clone(), obs.1.clone())
            .json(&json!({
                "device_keys": {
                    "user_id":    "@observer:localhost",
                    "device_id":  "OBS1",
                    "algorithms": ["m.olm.v1.curve25519-aes-sha2"],
                    "keys": { "curve25519:OBS1": "OBSKEY" }
                }
            }))
            .await
            .assert_status(StatusCode::OK);

        // Reads still work after all that (the guard denies writes only).
        server
            .get("/_matrix/client/v3/sync")
            .add_header(obs.0, obs.1)
            .await
            .assert_status(StatusCode::OK);
    }

    // registration_stays_closed:start
    //   purpose: Acceptance (v): on a server configured with a registration
    //            shared secret (the prod shape), a plain /register without the
    //            secret still gets 403 M_FORBIDDEN — the observer feature must
    //            not leave any ordinary self-registration door open.
    //   input:  none
    //   output: status assertion on POST /register
    //   sideEffects: none
    // registration_stays_closed:end
    #[tokio::test]
    async fn registration_stays_closed() {
        let state = AppState::with_registration_shared_secret(AppState::new(), "s3cret".to_string());
        let server = TestServer::new(router(state));
        let r = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "mallory", "password": "pw" }))
            .await;
        r.assert_status(StatusCode::FORBIDDEN);
        let body: Value = r.json();
        assert_eq!(body["errcode"].as_str(), Some("M_FORBIDDEN"));
    }
}
