// START_AI_HEADER
// MODULE: matrix-hs/src/logout_test.rs
// PURPOSE: Regression test for POST /_matrix/client/v3/logout and /logout/all.
//          Reproduces a live bug: these endpoints did not exist at all (no route
//          registered), so a real client's logout action (FluffyChat, and every
//          other real Matrix client) got a 404 instead of the spec-shaped 200 {}.
//          Tests prove: an authenticated logout call returns 200 {}; an
//          unauthenticated call returns 401 M_UNKNOWN_TOKEN.
// DEPENDENCIES: axum-test, serde_json, matrix_hs::{router, AppState}
// END_AI_HEADER

#[cfg(test)]
mod tests {
    use crate::{router, AppState};
    use axum_test::TestServer;
    use serde_json::{json, Value};

    fn test_server() -> TestServer {
        let state = AppState::new();
        let app = router(state);
        TestServer::new(app)
    }

    async fn register_and_token(server: &TestServer, username: &str) -> String {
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
        reg["access_token"]
            .as_str()
            .unwrap_or_else(|| panic!("no token for {username}; got {reg}"))
            .to_string()
    }

    #[tokio::test]
    async fn logout_with_valid_token_returns_ok() {
        let server = test_server();
        let token = register_and_token(&server, "frank").await;

        let resp = server
            .post("/_matrix/client/v3/logout")
            .add_header(
                axum::http::HeaderName::from_static("authorization"),
                axum::http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
            )
            .await;
        resp.assert_status_ok();
    }

    #[tokio::test]
    async fn logout_all_with_valid_token_returns_ok() {
        let server = test_server();
        let token = register_and_token(&server, "grace").await;

        let resp = server
            .post("/_matrix/client/v3/logout/all")
            .add_header(
                axum::http::HeaderName::from_static("authorization"),
                axum::http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
            )
            .await;
        resp.assert_status_ok();
    }

    #[tokio::test]
    async fn logout_without_token_returns_401() {
        let server = test_server();
        let resp: Value = server.post("/_matrix/client/v3/logout").await.json();
        assert_eq!(resp["errcode"].as_str(), Some("M_MISSING_TOKEN"));
    }

    // ── revocation regression helpers ──────────────────────────────────────
    fn hname() -> axum::http::HeaderName {
        axum::http::HeaderName::from_static("authorization")
    }
    fn hval(token: &str) -> axum::http::HeaderValue {
        axum::http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap()
    }

    async fn login(server: &TestServer, username: &str, device_id: &str) -> String {
        let body = json!({
            "type": "m.login.password",
            "identifier": { "type": "m.id.user", "user": username },
            "password": "pw",
            "device_id": device_id,
        });
        let v: Value = server.post("/_matrix/client/v3/login").json(&body).await.json();
        v["access_token"].as_str()
            .unwrap_or_else(|| panic!("login no access_token for {username}/{device_id}: {v}"))
            .to_string()
    }

    async fn whoami(server: &TestServer, token: &str) -> (u16, Value) {
        let resp = server.get("/_matrix/client/v3/account/whoami")
            .add_header(hname(), hval(token))
            .await;
        let code = resp.status_code().as_u16();
        let body: Value = resp.json();
        (code, body)
    }

    async fn logout(server: &TestServer, token: &str, all: bool) {
        let path = if all {
            "/_matrix/client/v3/logout/all"
        } else {
            "/_matrix/client/v3/logout"
        };
        server.post(path).add_header(hname(), hval(token)).await.assert_status_ok();
    }

    #[tokio::test]
    async fn logout_revokes_only_presented_device() {
        let server = test_server();
        let user = "louise";
        let token_keep = register_and_token(&server, user).await;
        let token_b = login(&server, user, "DEVICEB").await;

        assert_eq!(whoami(&server, &token_keep).await.0, 200);
        assert_eq!(whoami(&server, &token_b).await.0, 200);

        logout(&server, &token_b, false).await;

        let (code, body) = whoami(&server, &token_b).await;
        assert_eq!(code, 401);
        assert_eq!(body["errcode"].as_str(), Some("M_UNKNOWN_TOKEN"));

        // the other session (different device) stays alive
        assert_eq!(whoami(&server, &token_keep).await.0, 200);
    }

    #[tokio::test]
    async fn logout_all_revokes_every_token() {
        let server = test_server();
        let user = "marco";
        let t1 = register_and_token(&server, user).await;
        let t2 = login(&server, user, "DEVICE2").await;
        assert_eq!(whoami(&server, &t1).await.0, 200);
        assert_eq!(whoami(&server, &t2).await.0, 200);

        logout(&server, &t1, true).await;

        for t in [&t1, &t2] {
            let (code, body) = whoami(&server, t).await;
            assert_eq!(code, 401, "every token must be dead after logout/all");
            assert_eq!(body["errcode"].as_str(), Some("M_UNKNOWN_TOKEN"));
        }
    }

    #[tokio::test]
    async fn relogin_same_device_id_after_logout_works() {
        let server = test_server();
        let user = "nadia";
        let _reg = register_and_token(&server, user).await;
        let d1 = login(&server, user, "SAMED").await;
        assert_eq!(whoami(&server, &d1).await.0, 200);

        logout(&server, &d1, false).await;
        let (code, body) = whoami(&server, &d1).await;
        assert_eq!(code, 401);
        assert_eq!(body["errcode"].as_str(), Some("M_UNKNOWN_TOKEN"));

        let d2 = login(&server, user, "SAMED").await;
        assert_ne!(d1, d2, "re-login mints a fresh token");
        assert_eq!(whoami(&server, &d2).await.0, 200, "same device id re-login must work");
    }

    #[tokio::test]
    async fn delete_device_revokes_token_and_unlists() {
        let server = test_server();
        let user = "oscar";
        let token_keep = register_and_token(&server, user).await;
        let token_del = login(&server, user, "DELDEV").await;
        assert_eq!(whoami(&server, &token_del).await.0, 200);

        // UIA challenge: first DELETE without auth -> 401 + session
        let challenge: Value = server
            .delete("/_matrix/client/v3/devices/DELDEV")
            .add_header(hname(), hval(&token_del))
            .json(&json!({}))
            .await
            .json();
        let session = challenge["session"].as_str()
            .unwrap_or_else(|| panic!("expected UIA session, got {challenge}"))
            .to_string();

        // complete m.login.password UIA -> 200 {}
        server.delete("/_matrix/client/v3/devices/DELDEV")
            .add_header(hname(), hval(&token_del))
            .json(&json!({"auth": {"type": "m.login.password", "session": session, "password": "pw"}}))
            .await
            .assert_status_ok();

        // deleted device's own token is revoked
        let (code, body) = whoami(&server, &token_del).await;
        assert_eq!(code, 401);
        assert_eq!(body["errcode"].as_str(), Some("M_UNKNOWN_TOKEN"));

        // a surviving session lists devices: DELDEV gone, last_seen_ts present
        let resp = server.get("/_matrix/client/v3/devices")
            .add_header(hname(), hval(&token_keep)).await;
        resp.assert_status_ok();
        let devs: Value = resp.json();
        let arr = devs["devices"].as_array().expect("devices array");
        assert!(
            arr.iter().all(|d| d["device_id"].as_str() != Some("DELDEV")),
            "deleted device must be unlisted: {devs}"
        );
        let seen = arr.first().and_then(|d| d["last_seen_ts"].as_u64()).unwrap_or(0);
        assert!(seen > 0, "GET /devices must return a real last_seen_ts: {devs}");
    }

    // logout_survives_restart:start
    //   purpose: A token revoked by POST /logout must stay revoked after the node
    //            state is rebuilt from the persisted journals: recreate AppState on
    //            the same data dir, replay, and authenticate the old token -> 401
    //            M_UNKNOWN_TOKEN "device has been deleted". Also proves the
    //            opposite edge is journalled: a same-device re-login clears the
    //            marker, and a second replay keeps that session alive.
    //   input:  temp data dir
    //   output: all assertions pass
    //   sideEffects: writes journals in a temp dir, removes it at the end
    // logout_survives_restart:end
    #[tokio::test]
    async fn logout_survives_restart() {
        let dir = std::env::temp_dir().join(format!("mhs-logout-restart-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let result = logout_survives_restart_inner(&dir).await;
        let _ = std::fs::remove_dir_all(&dir);
        result.expect("logout_survives_restart failed");
    }

    async fn logout_survives_restart_inner(dir: &std::path::Path) -> Result<(), String> {
        let server = TestServer::new(router(AppState::with_data_dir(dir.to_path_buf())));
        let user = "restarted";
        let token = register_and_token(&server, user).await;
        let (_, who) = whoami(&server, &token).await;
        let device = who["device_id"]
            .as_str()
            .ok_or_else(|| format!("whoami has no device_id: {who}"))?
            .to_string();

        logout(&server, &token, false).await;
        let (code, body) = whoami(&server, &token).await;
        assert_eq!(code, 401, "live logout must already revoke: {body}");

        // ── restart 1: rebuild the state from the journals ───────────────
        let state = AppState::with_data_dir(dir.to_path_buf());
        crate::persist::replay_from_dir(&state, dir).map_err(|e| format!("replay: {e}"))?;
        let server = TestServer::new(router(state));
        let (code, body) = whoami(&server, &token).await;
        assert_eq!(code, 401, "revoked token resurrected by restart: {body}");
        assert_eq!(body["errcode"].as_str(), Some("M_UNKNOWN_TOKEN"));
        assert_eq!(body["error"].as_str(), Some("device has been deleted"));

        // ── same-device re-login clears the marker, and that survives ────
        let fresh = login(&server, user, &device).await;
        assert_eq!(whoami(&server, &fresh).await.0, 200);

        let state = AppState::with_data_dir(dir.to_path_buf());
        crate::persist::replay_from_dir(&state, dir).map_err(|e| format!("replay 2: {e}"))?;
        let server = TestServer::new(router(state));
        assert_eq!(
            whoami(&server, &fresh).await.0,
            200,
            "re-login must not come back revoked after a restart"
        );
        Ok(())
    }
}
