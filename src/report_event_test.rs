// START_AI_HEADER
// MODULE: matrix-hs/src/report_event_test.rs
// PURPOSE: Server tests for POST /rooms/{roomId}/report/{eventId} (Matrix event report,
//          App Review report flow). A joined member's report is stored in the moderation
//          queue and read back, and the moderator reads it through the stock account_data
//          GET; a non-member gets 403 with no record; an unknown event gets 404; an
//          unauthenticated request is 401 M_MISSING_TOKEN (the route now exists, so it is
//          no longer the router's 404 M_UNRECOGNIZED for a missing route).
// DEPENDENCIES: axum-test, serde_json, matrix_hs::{router, AppState}
// END_AI_HEADER

#[cfg(test)]
mod tests {
    use crate::{router, AppState};
    use axum::http::{HeaderName, HeaderValue};
    use axum_test::TestServer;
    use serde_json::{json, Value};

    async fn register_and_bearer(server: &TestServer, username: &str) -> (HeaderName, HeaderValue) {
        let ch: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": username, "password": "pw" }))
            .await
            .json();
        let sess = ch["session"]
            .as_str()
            .unwrap_or_else(|| panic!("no session for {username}; got {ch}"))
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
            .unwrap_or_else(|| panic!("no token for {username}; got {reg}"))
            .to_string();
        (
            HeaderName::from_static("authorization"),
            HeaderValue::from_str(&format!("Bearer {token}")).expect("header value"),
        )
    }

    async fn create_room(server: &TestServer, auth: &(HeaderName, HeaderValue)) -> String {
        let created: Value = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(auth.0.clone(), auth.1.clone())
            .json(&json!({}))
            .await
            .json();
        created["room_id"]
            .as_str()
            .unwrap_or_else(|| panic!("no room_id in {created}"))
            .to_string()
    }

    async fn send_message(
        server: &TestServer,
        auth: &(HeaderName, HeaderValue),
        room: &str,
    ) -> String {
        let resp = server
            .put(&format!(
                "/_matrix/client/v3/rooms/{room}/send/m.room.message/txn-{room}"
            ))
            .add_header(auth.0.clone(), auth.1.clone())
            .bytes(axum::body::Bytes::from_static(b"mine"))
            .await
            .json::<Value>();
        resp["event_id"]
            .as_str()
            .unwrap_or_else(|| panic!("send failed: {resp}"))
            .to_string()
    }

    // report_by_member_is_stored_and_read_back:start
    //   purpose: A joined member reporting an existing event gets 200 {}, the report is
    //            stored in the room-keyed queue with reporter/reason/score/ts, and the
    //            moderator reads the same item through the account_data_global inbox GET.
    //   input:  fresh server, one owner room with one message, owner token, moderator token
    //   output: ()
    //   sideEffects: in-memory AppState only
    // report_by_member_is_stored_and_read_back:end
    #[tokio::test]
    async fn report_by_member_is_stored_and_read_back() {
        let state = AppState::new();
        let app = router(state.clone());
        let server = TestServer::new(app);

        let owner = register_and_bearer(&server, "rep_owner").await;
        let room = create_room(&server, &owner).await;
        let event = send_message(&server, &owner, &room).await;

        let resp = server
            .post(&format!("/_matrix/client/v3/rooms/{room}/report/{event}"))
            .add_header(owner.0.clone(), owner.1.clone())
            .json(&json!({ "reason": "spam", "score": -50 }))
            .await;
        assert_eq!(
            resp.status_code(),
            200,
            "a member report must be accepted: {}",
            resp.text()
        );
        let ok: Value = resp.json();
        assert_eq!(ok, json!({}));

        let queue = state
            .account_data
            .room_reports
            .lock()
            .expect("room_reports lock");
        let reports = queue.get(&room).expect("a report list for the room");
        assert_eq!(reports.len(), 1);
        let rep = &reports[0];
        assert_eq!(rep["event_id"].as_str(), Some(event.as_str()));
        assert_eq!(rep["room_id"].as_str(), Some(room.as_str()));
        assert!(rep["reporter"]
            .as_str()
            .unwrap_or("")
            .starts_with("@rep_owner"));
        assert_eq!(rep["reason"].as_str(), Some("spam"));
        assert_eq!(rep["score"].as_i64(), Some(-50));
        assert!(rep["ts"].as_u64().is_some());
        drop(queue);

        // The operator/moderator reads the queue with the stock account_data GET, using
        // the moderator account's own token (own-data authorization).
        let moderator = register_and_bearer(&server, "moderator").await;
        let read = server
            .get("/_matrix/client/v3/user/@moderator:localhost/account_data/m.room_reports")
            .add_header(moderator.0.clone(), moderator.1.clone())
            .await;
        assert_eq!(
            read.status_code(),
            200,
            "moderator inbox read must succeed: {}",
            read.text()
        );
        let inbox: Value = read.json();
        let arr = inbox
            .as_array()
            .expect("moderator inbox content is the reports array");
        assert!(
            arr.iter().any(|r| r["event_id"] == event),
            "moderator inbox must contain the reported event: {inbox}"
        );
    }

    // report_by_non_member_is_403_and_not_stored:start
    //   purpose: A stranger (not a joined member) reporting an event is refused 403
    //            M_FORBIDDEN and the moderation queue stays empty for that room.
    //   input:  fresh server, owner room with one message, one stranger token
    //   output: ()
    //   sideEffects: in-memory AppState only; no report written
    // report_by_non_member_is_403_and_not_stored:end
    #[tokio::test]
    async fn report_by_non_member_is_403_and_not_stored() {
        let state = AppState::new();
        let app = router(state.clone());
        let server = TestServer::new(app);

        let owner = register_and_bearer(&server, "nm_owner").await;
        let room = create_room(&server, &owner).await;
        let event = send_message(&server, &owner, &room).await;
        let stranger = register_and_bearer(&server, "nm_stranger").await;

        let resp = server
            .post(&format!("/_matrix/client/v3/rooms/{room}/report/{event}"))
            .add_header(stranger.0.clone(), stranger.1.clone())
            .json(&json!({ "reason": "probe" }))
            .await;
        assert_eq!(
            resp.status_code(),
            403,
            "a non-member report must be refused: {}",
            resp.text()
        );
        assert_eq!(resp.json::<Value>()["errcode"], "M_FORBIDDEN");

        let queue = state
            .account_data
            .room_reports
            .lock()
            .expect("room_reports lock");
        assert!(
            queue.get(&room).is_none(),
            "a refused report must not reach the moderation queue"
        );
    }

    // report_missing_event_is_404:start
    //   purpose: A joined member reporting an event id that is not in the room timeline
    //            gets 404 M_NOT_FOUND and nothing is stored.
    //   input:  fresh server, owner room with no such event id, owner token
    //   output: ()
    //   sideEffects: in-memory AppState only; no report written
    // report_missing_event_is_404:end
    #[tokio::test]
    async fn report_missing_event_is_404() {
        let state = AppState::new();
        let app = router(state.clone());
        let server = TestServer::new(app);

        let owner = register_and_bearer(&server, "nf_owner").await;
        let room = create_room(&server, &owner).await;

        let resp = server
            .post(&format!(
                "/_matrix/client/v3/rooms/{room}/report/no-such-event"
            ))
            .add_header(owner.0.clone(), owner.1.clone())
            .json(&json!({}))
            .await;
        assert_eq!(
            resp.status_code(),
            404,
            "an unknown event must be 404: {}",
            resp.text()
        );
        assert_eq!(resp.json::<Value>()["errcode"], "M_NOT_FOUND");

        let queue = state
            .account_data
            .room_reports
            .lock()
            .expect("room_reports lock");
        assert!(
            queue.get(&room).is_none(),
            "a 404 report must not be stored"
        );
    }

    // report_without_token_is_401_missing_token:start
    //   purpose: With the route registered, an unauthenticated report reaches authenticate
    //            and returns 401 M_MISSING_TOKEN instead of the router's 404 M_UNRECOGNIZED
    //            for a missing route.
    //   input:  fresh server, no Authorization header
    //   output: ()
    //   sideEffects: none
    // report_without_token_is_401_missing_token:end
    #[tokio::test]
    async fn report_without_token_is_401_missing_token() {
        let state = AppState::new();
        let app = router(state.clone());
        let server = TestServer::new(app);

        let resp = server
            .post("/_matrix/client/v3/rooms/!unauth:localhost/report/ev")
            .json(&json!({}))
            .await;
        assert_eq!(
            resp.status_code(),
            401,
            "a missing token on an existing route must be 401: {}",
            resp.text()
        );
        assert_eq!(resp.json::<Value>()["errcode"], "M_MISSING_TOKEN");
    }
}
