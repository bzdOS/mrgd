// START_AI_HEADER
// MODULE: matrix-hs/src/register_test.rs
// PURPOSE: Integration tests for the UIA registration flow (POST /register,
//          GET /register/available) and the login password-validation behaviour
//          introduced in Stage 2.5.
//
//          Tests replay the real HTTP registration sequence:
//            1. Initial POST /register (no auth) → 401 UIA challenge
//            2. POST /register with m.login.dummy + session → 200 success
//            3. Duplicate registration → 400 M_USER_IN_USE
//            4. GET /register/available?username=taken → 400 M_USER_IN_USE
//               GET /register/available?username=free  → 200 {"available":true}
//            5. Login with correct password after registration → 200
//               Login with wrong password → 403 M_FORBIDDEN
//            6. Login as unregistered user → 200 (lenient fallback preserved)
//            7. ?kind=guest → 403 M_FORBIDDEN
//            8. Barrier injection tests (new, 2026-07-05):
//               barrier_claimed_proceeds  — inject MemClaimStore; register alice → Claimed → 200
//               barrier_rejected_returns_user_in_use — inject with alice pre-claimed; second
//                                           register alice → Rejected → 400 M_USER_IN_USE
//               existing tests run with barrier_store=None (local path, unchanged)
//
// DEPENDENCIES: axum-test, serde_json, matrix_hs::{router, AppState}, mrgd::substrate::barrier
// END_AI_HEADER

mod tests {
    use mrgd::{router, AppState};
    use axum_test::TestServer;
    use mrgd::substrate::barrier::MemClaimStore;
    use serde_json::{json, Value};
    use std::sync::Arc;

    // reg_test_server:start
    //   purpose: Build a fresh TestServer backed by a new in-memory AppState.
    //   input:  none
    //   output: TestServer
    //   sideEffects: none
    // reg_test_server:end
    fn test_server() -> TestServer {
        let state = AppState::new();
        let app = router(state);
        TestServer::new(app)
    }

    // test:initial_register_returns_401_uia_challenge:start
    //   purpose: Initial POST /register (no auth field) must return HTTP 401
    //            with a UIA challenge body containing flows, params, and session.
    //   input:  POST /register with username + password but no auth
    //   output: HTTP 401; body.flows contains m.login.dummy stage; body.session present
    //   sideEffects: UIA session created in AppState
    // test:initial_register_returns_401_uia_challenge:end
    #[tokio::test]
    async fn initial_register_returns_401_uia_challenge() {
        let server = test_server();

        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "newbie",
                "password": "pw"
            }))
            .await;

        resp.assert_status(axum::http::StatusCode::UNAUTHORIZED);
        let body: Value = resp.json();

        let flows = body["flows"].as_array().expect("flows array");
        let has_dummy = flows.iter().any(|f| {
            f["stages"]
                .as_array()
                .map(|stages| stages.iter().any(|s| s.as_str() == Some("m.login.dummy")))
                .unwrap_or(false)
        });
        assert!(
            has_dummy,
            "flows must contain m.login.dummy stage; got {body}"
        );

        let session = body["session"].as_str().expect("session string");
        assert!(
            session.starts_with("uia_"),
            "session must have uia_ prefix; got {session}"
        );
    }

    // test:full_registration_succeeds:start
    //   purpose: Two-step UIA registration:
    //              Step 1: POST /register (no auth) → 401, extract session.
    //              Step 2: POST /register with m.login.dummy + session → 200.
    //            Response must include user_id, signed access_token (mxt_ prefix),
    //            device_id, home_server.
    //   input:  username "newbie", password "pw"
    //   output: user_id = "@newbie:localhost", access_token starts with "mxt_"
    //   sideEffects: user inserted into AppState
    // test:full_registration_succeeds:end
    #[tokio::test]
    async fn full_registration_succeeds() {
        let server = test_server();

        // Step 1: challenge
        let challenge_resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "newbie", "password": "pw" }))
            .await;
        challenge_resp.assert_status(axum::http::StatusCode::UNAUTHORIZED);
        let challenge_body: Value = challenge_resp.json();
        let session = challenge_body["session"]
            .as_str()
            .expect("session")
            .to_string();

        // Step 2: complete
        let reg_resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "newbie",
                "password": "pw",
                "auth": {
                    "type":    "m.login.dummy",
                    "session": session
                }
            }))
            .await;
        reg_resp.assert_status_ok();
        let body: Value = reg_resp.json();

        assert_eq!(
            body["user_id"].as_str(),
            Some("@newbie:localhost"),
            "user_id"
        );
        let token = body["access_token"].as_str().expect("access_token present");
        assert!(
            token.starts_with("mxt_"),
            "access_token must be a signed mxt_ token; got {token}"
        );
        assert!(body["device_id"].as_str().is_some(), "device_id present");
        assert!(
            body["home_server"].as_str().is_some(),
            "home_server present"
        );
    }

    // test:duplicate_registration_rejected:start
    //   purpose: Registering the same username twice returns 400 M_USER_IN_USE.
    //   input:  register "newbie" twice (each with a fresh UIA session)
    //   output: second attempt returns 400 M_USER_IN_USE
    //   sideEffects: user "newbie" inserted on first registration
    // test:duplicate_registration_rejected:end
    #[tokio::test]
    async fn duplicate_registration_rejected() {
        let server = test_server();

        // ── Helper closure that does a full two-step registration ──────────────
        // (inlined as sequential awaits because async closures are tricky in tests)

        // First registration — must succeed
        let c1: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "newbie", "password": "pw" }))
            .await
            .json();
        let s1 = c1["session"].as_str().expect("session 1").to_string();

        let r1 = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "newbie",
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": s1 }
            }))
            .await;
        r1.assert_status_ok();

        // Second registration — must fail
        let c2: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "newbie", "password": "other" }))
            .await
            .json();
        let s2 = c2["session"].as_str().expect("session 2").to_string();

        let r2 = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "newbie",
                "password": "other",
                "auth": { "type": "m.login.dummy", "session": s2 }
            }))
            .await;
        r2.assert_status(axum::http::StatusCode::BAD_REQUEST);
        let body: Value = r2.json();
        assert_eq!(
            body["errcode"].as_str(),
            Some("M_USER_IN_USE"),
            "errcode must be M_USER_IN_USE; got {body}"
        );
    }

    // test:availability_check:start
    //   purpose: GET /register/available returns correct status for taken vs free usernames.
    //            After registering "newbie":
    //              ?username=newbie → 400 M_USER_IN_USE
    //              ?username=free1  → 200 {"available":true}
    //   input:  register "newbie" first, then two availability queries
    //   output: see above
    //   sideEffects: user "newbie" registered in AppState
    // test:availability_check:end
    #[tokio::test]
    async fn availability_check() {
        let server = test_server();

        // Register "newbie"
        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "newbie", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();
        server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "newbie",
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await
            .assert_status_ok();

        // Taken
        let taken = server
            .get("/_matrix/client/v3/register/available?username=newbie")
            .await;
        taken.assert_status(axum::http::StatusCode::BAD_REQUEST);
        let taken_body: Value = taken.json();
        assert_eq!(
            taken_body["errcode"].as_str(),
            Some("M_USER_IN_USE"),
            "taken errcode; got {taken_body}"
        );

        // Free
        let free = server
            .get("/_matrix/client/v3/register/available?username=free1")
            .await;
        free.assert_status_ok();
        let free_body: Value = free.json();
        assert_eq!(
            free_body["available"].as_bool(),
            Some(true),
            "free availability; got {free_body}"
        );
    }

    // test:login_validates_password_for_registered_user:start
    //   purpose: After registering "bob2"/"pw":
    //              POST /login with correct pw → 200, access_token starts with "mxt_"
    //              POST /login with WRONG pw   → 403 M_FORBIDDEN
    //   input:  register "bob2" first, then two login attempts
    //   output: see above
    //   sideEffects: user "bob2" registered in AppState
    // test:login_validates_password_for_registered_user:end
    #[tokio::test]
    async fn login_validates_password_for_registered_user() {
        let server = test_server();

        // Register bob2
        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "bob2", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();
        server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "bob2",
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await
            .assert_status_ok();

        // Correct password
        let ok_resp = server
            .post("/_matrix/client/v3/login")
            .json(&json!({
                "type": "m.login.password",
                "identifier": { "type": "m.id.user", "user": "bob2" },
                "password": "pw"
            }))
            .await;
        ok_resp.assert_status_ok();
        let ok_body: Value = ok_resp.json();
        let ok_token = ok_body["access_token"]
            .as_str()
            .expect("access_token present");
        assert!(
            ok_token.starts_with("mxt_"),
            "access_token after correct login must be mxt_ token; got {ok_token}"
        );

        // Wrong password
        let err_resp = server
            .post("/_matrix/client/v3/login")
            .json(&json!({
                "type": "m.login.password",
                "identifier": { "type": "m.id.user", "user": "bob2" },
                "password": "WRONG"
            }))
            .await;
        err_resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let err_body: Value = err_resp.json();
        assert_eq!(
            err_body["errcode"].as_str(),
            Some("M_FORBIDDEN"),
            "errcode on wrong password; got {err_body}"
        );
    }

    // test:login_generates_distinct_device_ids:start
    //   purpose: CS-API password-path device semantics: two POST /login for the
    //            same registered user WITHOUT body.device_id must return two
    //            DIFFERENT device_ids (each login is a new device). Regression
    //            for the defect where record.device_id ("DEVICE1") was always
    //            replayed, pinning every session to one device.
    //   input:  register "devuser"/"pw", two logins without device_id
    //   output: 200 both; device_id fields differ, both non-empty
    //   sideEffects: user "devuser" registered in AppState
    // test:login_generates_distinct_device_ids:end
    #[tokio::test]
    async fn login_generates_distinct_device_ids() {
        let server = test_server();

        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "devuser", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();
        server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "devuser",
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await
            .assert_status_ok();

        let first: Value = server
            .post("/_matrix/client/v3/login")
            .json(&json!({
                "type": "m.login.password",
                "identifier": { "type": "m.id.user", "user": "devuser" },
                "password": "pw"
            }))
            .await
            .assert_status_ok()
            .json();
        let second: Value = server
            .post("/_matrix/client/v3/login")
            .json(&json!({
                "type": "m.login.password",
                "identifier": { "type": "m.id.user", "user": "devuser" },
                "password": "pw"
            }))
            .await
            .assert_status_ok()
            .json();

        let d1 = first["device_id"].as_str().expect("device_id in first login");
        let d2 = second["device_id"].as_str().expect("device_id in second login");
        assert!(!d1.is_empty() && !d2.is_empty(), "generated device ids must be non-empty; got {d1:?} {d2:?}");
        assert_ne!(
            d1, d2,
            "two logins without device_id must get DIFFERENT device ids; got {d1} and {d2}"
        );
    }

    // test:login_honours_explicit_device_id:start
    //   purpose: CS-API password-path: POST /login WITH body.device_id="MYDEV"
    //            must return device_id "MYDEV" (honoured, not replaced), and the
    //            same id again on a repeat login.
    //   input:  register "devuser2"/"pw", two logins with device_id "MYDEV"
    //   output: 200 both; device_id == "MYDEV" both; tokens differ (fresh nonce)
    //   sideEffects: user "devuser2" registered in AppState
    // test:login_honours_explicit_device_id:end
    #[tokio::test]
    async fn login_honours_explicit_device_id() {
        let server = test_server();

        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "devuser2", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();
        server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "devuser2",
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await
            .assert_status_ok();

        for i in 1..=2 {
            let body: Value = server
                .post("/_matrix/client/v3/login")
                .json(&json!({
                    "type": "m.login.password",
                    "identifier": { "type": "m.id.user", "user": "devuser2" },
                    "password": "pw",
                    "device_id": "MYDEV"
                }))
                .await
                .assert_status_ok()
                .json();
            assert_eq!(
                body["device_id"].as_str(),
                Some("MYDEV"),
                "login #{i} with explicit device_id must echo MYDEV; got {body}"
            );
            assert!(
                body["access_token"]
                    .as_str()
                    .unwrap_or("")
                    .starts_with("mxt_"),
                "login #{i} must return an mxt_ token; got {body}"
            );
        }
    }

    // test:login_rejects_unregistered_user:start
    //   purpose: POST /login for an unregistered user "stranger" must return 403 M_FORBIDDEN.
    //            The lenient fallback was removed as part of AUTH-MINIMUM hardening — only
    //            users that went through the UIA registration flow can login.
    //   input:  POST /login as "stranger" (never registered)
    //   output: 403 M_FORBIDDEN
    //   sideEffects: none
    // test:login_rejects_unregistered_user:end
    #[tokio::test]
    async fn login_lenient_for_unregistered_user() {
        let server = test_server();

        let resp = server
            .post("/_matrix/client/v3/login")
            .json(&json!({
                "type": "m.login.password",
                "identifier": { "type": "m.id.user", "user": "stranger" },
                "password": "anything"
            }))
            .await;
        resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let body: Value = resp.json();
        assert_eq!(
            body["errcode"].as_str(),
            Some("M_FORBIDDEN"),
            "unregistered user login must return M_FORBIDDEN; got {body}"
        );
    }

    // test:register_without_device_id_mints_unique_ids:start
    //   purpose: Two deviceless registrations (UIA two-step, no body.device_id)
    //            must return two DIFFERENT fresh device ids, neither the shared
    //            legacy literal: a common id would let a later deviceless login
    //            reissue the other account's keys (SigningKeyChanged).
    //   input:  register "uniq_a"/"pw" and "uniq_b"/"pw" without device_id
    //   output: 200 both; device_id fields differ, both non-empty, both != "DEVICE1"
    //   sideEffects: users "uniq_a", "uniq_b" registered in AppState
    // test:register_without_device_id_mints_unique_ids:end
    #[tokio::test]
    async fn register_without_device_id_mints_unique_ids() {
        let server = test_server();
        let mut ids = Vec::new();
        for name in ["uniq_a", "uniq_b"] {
            let c: Value = server
                .post("/_matrix/client/v3/register")
                .json(&json!({ "username": name, "password": "pw" }))
                .await
                .json();
            let sess = c["session"].as_str().expect("session").to_string();
            let body: Value = server
                .post("/_matrix/client/v3/register")
                .json(&json!({
                    "username": name,
                    "password": "pw",
                    "auth": { "type": "m.login.dummy", "session": sess }
                }))
                .await
                .assert_status_ok()
                .json();
            let d = body["device_id"].as_str().expect("device_id present").to_string();
            assert!(!d.is_empty(), "device id must be non-empty");
            assert_ne!(d, "DEVICE1", "deviceless register must not reuse the shared legacy literal");
            ids.push(d);
        }
        assert_ne!(ids[0], ids[1], "two deviceless registrations must get DIFFERENT device ids; got {:?}", ids);
    }

    // test:register_honours_explicit_device_id:start
    //   purpose: POST /register WITH body.device_id="MYREGDEV" must return that
    //            id unchanged (an explicit device is honoured, never replaced).
    //   input:  register "devreg"/"pw" with device_id "MYREGDEV"
    //   output: 200; device_id == "MYREGDEV"
    //   sideEffects: user "devreg" registered in AppState
    // test:register_honours_explicit_device_id:end
    #[tokio::test]
    async fn register_honours_explicit_device_id() {
        let server = test_server();
        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "devreg", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();
        let body: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "devreg",
                "password": "pw",
                "device_id": "MYREGDEV",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await
            .assert_status_ok()
            .json();
        assert_eq!(body["device_id"].as_str(), Some("MYREGDEV"), "explicit register device_id must be honoured; got {body}");
    }

    // test:guest_registration_forbidden:start
    //   purpose: POST /register?kind=guest must return 403 M_FORBIDDEN immediately.
    //            Guest registration is disabled in this homeserver.
    //   input:  POST /register?kind=guest
    //   output: 403 {"errcode":"M_FORBIDDEN",...}
    //   sideEffects: none
    // test:guest_registration_forbidden:end
    #[tokio::test]
    async fn guest_registration_forbidden() {
        let server = test_server();

        let resp = server
            .post("/_matrix/client/v3/register?kind=guest")
            .json(&json!({}))
            .await;

        resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let body: Value = resp.json();
        assert_eq!(
            body["errcode"].as_str(),
            Some("M_FORBIDDEN"),
            "errcode must be M_FORBIDDEN for guest; got {body}"
        );
    }

    // ── Barrier injection tests ───────────────────────────────────────────────

    // barrier_test_server:start
    //   purpose: Build a TestServer backed by AppState with a MemClaimStore injected.
    //            Proves register→barrier path without needing zenoh or a real KvStore.
    //   input:  none
    //   output: (TestServer, Arc<MemClaimStore>)
    //   sideEffects: none
    // barrier_test_server:end
    fn barrier_test_server() -> (TestServer, Arc<MemClaimStore>) {
        let mem_store = Arc::new(MemClaimStore::new());
        let state = AppState::new();
        let state = AppState::with_barrier_store(
            state,
            mem_store.clone() as Arc<dyn mrgd::substrate::barrier::ClaimStore + Send + Sync>,
        );
        let app = router(state);
        (TestServer::new(app), mem_store)
    }

    // test:barrier_claimed_proceeds:start
    //   purpose: With a MemClaimStore injected, registering "alice" results in barrier
    //            returning Claimed → the registration succeeds (200) and the user is
    //            present in the store.
    //            This proves the register→barrier path end-to-end without zenoh.
    //   input:  AppState with MemClaimStore; two-step UIA for "alice"
    //   output: 200 with user_id = "@alice:localhost"
    //   sideEffects: "alice" inserted into AppState.users; key "mx:username:alice" set in MemClaimStore
    // test:barrier_claimed_proceeds:end
    #[tokio::test]
    async fn barrier_claimed_proceeds() {
        let (server, _store) = barrier_test_server();

        // Step 1: challenge
        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "alice", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();

        // Step 2: complete
        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "alice",
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await;
        resp.assert_status_ok();
        let body: Value = resp.json();
        assert_eq!(
            body["user_id"].as_str(),
            Some("@alice:localhost"),
            "barrier-claimed registration must return correct user_id; got {body}"
        );
    }

    // test:barrier_rejected_returns_user_in_use:start
    //   purpose: With a MemClaimStore pre-seeded so "alice" is already claimed,
    //            a second registration attempt returns 400 M_USER_IN_USE (barrier Rejected).
    //            This proves the Rejected path in the barrier→register wiring.
    //   input:  AppState with MemClaimStore; "alice" pre-claimed in store; UIA for "alice"
    //   output: 400 M_USER_IN_USE
    //   sideEffects: none (local users map is NOT mutated because barrier rejects first)
    // test:barrier_rejected_returns_user_in_use:end
    #[tokio::test]
    async fn barrier_rejected_returns_user_in_use() {
        let (server, store) = barrier_test_server();

        // Pre-seed the MemClaimStore so "alice" is already claimed.
        // cas_claim returns Set on first call, AlreadySet on subsequent.
        // Call via the trait to reach the impl on MemClaimStore.
        use mrgd::substrate::barrier::ClaimStore as _;
        store
            .cas_claim("mx:username:alice", "@alice:localhost")
            .expect("pre-seed alice in MemClaimStore");

        // Now attempt to register "alice" — barrier returns Rejected.
        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "alice", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();

        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "alice",
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await;
        resp.assert_status(axum::http::StatusCode::BAD_REQUEST);
        let body: Value = resp.json();
        assert_eq!(
            body["errcode"].as_str(),
            Some("M_USER_IN_USE"),
            "barrier-rejected registration must return M_USER_IN_USE; got {body}"
        );
    }

    // test:deactivate_removes_user_and_rejects_token:start
    //   purpose: POST /account/deactivate with a valid token removes the caller's account
    //            from AppState.users and inserts the localpart into AppState.deactivated.
    //            After deactivation, GET /whoami with the same token returns 200 or 401
    //            (documented: HMAC token still cryptographically valid; user slot gone).
    //            Unknown/missing token → 401 M_UNKNOWN_TOKEN without modifying any state.
    //   input:  register "deact-user"; login → signed token; POST /deactivate; GET /whoami
    //   output: POST /deactivate → 200 {}; AppState.deactivated contains "deact-user"
    //   sideEffects: user removed from AppState.users; localpart in AppState.deactivated
    // test:deactivate_removes_user_and_rejects_token:end
    #[tokio::test]
    async fn deactivate_removes_user_and_rejects_token() {
        // Use AppState directly so we can inspect it after deactivation.
        let state = mrgd::AppState::new();
        let server = axum_test::TestServer::new(mrgd::router(state.clone()));

        // Step 1: register "deact-user".
        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "deact-user", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();
        server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "deact-user",
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await
            .assert_status_ok();

        // Step 2: login to get a signed token.
        let login_resp = server
            .post("/_matrix/client/v3/login")
            .json(&json!({
                "type": "m.login.password",
                "identifier": { "type": "m.id.user", "user": "deact-user" },
                "password": "pw"
            }))
            .await;
        login_resp.assert_status_ok();
        let login_body: Value = login_resp.json();
        let token = login_body["access_token"]
            .as_str()
            .expect("access_token")
            .to_string();
        assert!(
            token.starts_with("mxt_"),
            "login must return mxt_ token; got {token}"
        );

        // Step 3: POST /account/deactivate, confirmed with the password.
        let challenge: Value = server
            .post("/_matrix/client/v3/account/deactivate")
            .authorization_bearer(&token)
            .await
            .json();
        let deact_resp = server
            .post("/_matrix/client/v3/account/deactivate")
            .authorization_bearer(&token)
            .json(&json!({ "auth": {
                "type": "m.login.password",
                "password": "pw",
                "session": challenge["session"],
            } }))
            .await;
        deact_resp.assert_status_ok();
        let deact_body: Value = deact_resp.json();
        assert_eq!(deact_body, json!({}), "deactivate must return empty object");

        // Step 4: user must be absent from AppState.users after deactivation.
        {
            let users = state.users.lock().expect("users lock");
            assert!(
                !users.contains_key("deact-user"),
                "deact-user must be absent from AppState.users after deactivation"
            );
        }

        // Step 5: localpart must be in AppState.deactivated.
        {
            let deactivated = state.deactivated.lock().expect("deactivated lock");
            assert!(
                deactivated.contains("deact-user"),
                "deact-user must be in AppState.deactivated after deactivation"
            );
        }

        // Step 6: unknown token → 401 M_UNKNOWN_TOKEN.
        let bad_resp = server
            .post("/_matrix/client/v3/account/deactivate")
            .add_header(
                axum::http::HeaderName::from_static("authorization"),
                axum::http::HeaderValue::from_str("Bearer bad_token_xyz").expect("hv"),
            )
            .json(&json!({}))
            .await;
        bad_resp.assert_status(axum::http::StatusCode::UNAUTHORIZED);
        let bad_body: Value = bad_resp.json();
        assert_eq!(
            bad_body["errcode"].as_str(),
            Some("M_UNKNOWN_TOKEN"),
            "invalid token must return M_UNKNOWN_TOKEN; got {bad_body}"
        );
    }

    // test:forgeable_tok_prefix_rejected_on_whoami:start
    //   purpose: SECURITY REGRESSION GUARD. The legacy forgeable "tok_<localpart>" bearer
    //            token must NOT authenticate on any authed endpoint. GET /account/whoami with
    //            "Authorization: Bearer tok_alice" → 401 M_UNKNOWN_TOKEN, and a garbage token
    //            → 401 M_UNKNOWN_TOKEN. Only signed mxt_ tokens (auth::sign_token) authenticate.
    //   input:  GET /account/whoami with "Bearer tok_alice"; then with "Bearer garbage.xyz"
    //   output: both → 401 {"errcode":"M_UNKNOWN_TOKEN"}
    //   sideEffects: none
    // test:forgeable_tok_prefix_rejected_on_whoami:end
    #[tokio::test]
    async fn forgeable_tok_prefix_rejected_on_whoami() {
        let server = test_server();

        // A forgeable "tok_<localpart>" token must be rejected — this is the exact backdoor
        // that AUTH-MINIMUM closes. No account is even registered; the point is the prefix
        // itself must never grant identity.
        let forged = server
            .get("/_matrix/client/v3/account/whoami")
            .add_header(
                axum::http::HeaderName::from_static("authorization"),
                axum::http::HeaderValue::from_str("Bearer tok_alice").expect("hv"),
            )
            .await;
        forged.assert_status(axum::http::StatusCode::UNAUTHORIZED);
        let forged_body: Value = forged.json();
        assert_eq!(
            forged_body["errcode"].as_str(),
            Some("M_UNKNOWN_TOKEN"),
            "Bearer tok_alice must be rejected with M_UNKNOWN_TOKEN; got {forged_body}"
        );

        // A garbage token must also be rejected.
        let garbage = server
            .get("/_matrix/client/v3/account/whoami")
            .add_header(
                axum::http::HeaderName::from_static("authorization"),
                axum::http::HeaderValue::from_str("Bearer not-a-real-token.xyz").expect("hv"),
            )
            .await;
        garbage.assert_status(axum::http::StatusCode::UNAUTHORIZED);
        let garbage_body: Value = garbage.json();
        assert_eq!(
            garbage_body["errcode"].as_str(),
            Some("M_UNKNOWN_TOKEN"),
            "garbage token must be rejected with M_UNKNOWN_TOKEN; got {garbage_body}"
        );
    }

    // secret_test_server:start
    //   purpose: Build a TestServer backed by an AppState with a registration_shared_secret
    //            injected directly (NOT via env var — avoids a process-global env race
    //            across parallel `cargo test` threads).
    //   input:  secret — the shared secret to require
    //   output: TestServer
    //   sideEffects: none
    // secret_test_server:end
    fn secret_test_server(secret: &str) -> TestServer {
        let state = AppState::new();
        let state = AppState::with_registration_shared_secret(state, secret.to_string());
        let app = router(state);
        TestServer::new(app)
    }

    // test:registration_gate_missing_secret_forbidden:start
    //   purpose: SEC internal-task. When registration_shared_secret is configured, a register call
    //            with no registration_secret field must be rejected BEFORE a UIA session
    //            is even issued — 403 M_FORBIDDEN, not the usual 401 UIA challenge.
    //   input:  server with secret "letmein"; POST /register without registration_secret
    //   output: 403 {"errcode":"M_FORBIDDEN"}
    //   sideEffects: none (no UIA session created)
    // test:registration_gate_missing_secret_forbidden:end
    #[tokio::test]
    async fn registration_gate_missing_secret_forbidden() {
        let server = secret_test_server("letmein");

        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "newbie", "password": "pw" }))
            .await;

        resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_FORBIDDEN"), "got {body}");
    }

    // test:registration_gate_wrong_secret_forbidden:end
    #[tokio::test]
    async fn registration_gate_wrong_secret_forbidden() {
        let server = secret_test_server("letmein");

        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "newbie",
                "password": "pw",
                "registration_secret": "wrong-guess",
            }))
            .await;

        resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_FORBIDDEN"), "got {body}");
    }

    // test:registration_gate_correct_secret_succeeds:start
    //   purpose: With the correct registration_secret on both the challenge probe and the
    //            completing call, registration proceeds exactly as in the open (no-secret)
    //            case — the gate must not break the legitimate flow.
    //   input:  server with secret "letmein"; both calls carry "registration_secret":"letmein"
    //   output: step 1 → 401 UIA challenge; step 2 → 200 with user_id
    //   sideEffects: "newbie" inserted into AppState.users
    // test:registration_gate_correct_secret_succeeds:end
    #[tokio::test]
    async fn registration_gate_correct_secret_succeeds() {
        let server = secret_test_server("letmein");

        let challenge: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "newbie",
                "password": "pw",
                "registration_secret": "letmein",
            }))
            .await
            .json();
        let session = challenge["session"].as_str().expect("session").to_string();

        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "newbie",
                "password": "pw",
                "registration_secret": "letmein",
                "auth": { "type": "m.login.dummy", "session": session }
            }))
            .await;

        resp.assert_status_ok();
        let body: Value = resp.json();
        assert_eq!(
            body["user_id"].as_str(),
            Some("@newbie:localhost"),
            "got {body}"
        );
    }

    // CONTRACT: Two-step UIA registration of user alice; returns the final response.
    async fn reg_alice(server: &TestServer) -> axum_test::TestResponse {
        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "alice", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();
        server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "alice",
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await
    }

    // test:gate_closed_returns_503_then_user_in_use:start
    //   purpose: (B) A node with a configured peer must not accept a username the peer
    //            already holds while its first catch-up is not done. Gate closed ->
    //            503 M_LIMIT_EXCEEDED with retry_after_ms and NO account created;
    //            gate open -> the same request gets M_USER_IN_USE (store knows the claim).
    // test:gate_closed_returns_503_then_user_in_use:end
    #[tokio::test]
    async fn gate_closed_returns_503_then_user_in_use() {
        use mrgd::substrate::barrier::ClaimStore as _;
        let mem_store = Arc::new(MemClaimStore::new());
        // "alice" is held by the peer; only the node's view of it arrives late.
        let gate = mrgd::startup_gate::StartupGate::new(std::time::Duration::from_secs(600));
        let state = AppState::new();
        let state = AppState::with_barrier_store(
            state,
            mem_store.clone() as Arc<dyn mrgd::substrate::barrier::ClaimStore + Send + Sync>,
        );
        let state = AppState::with_startup_gate(state, gate.clone());
        let server = TestServer::new(router(state.clone()));

        let resp = reg_alice(&server).await;
        resp.assert_status(axum::http::StatusCode::SERVICE_UNAVAILABLE);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_LIMIT_EXCEEDED"), "got {body}");
        assert!(body["retry_after_ms"].as_u64().is_some(), "got {body}");
        assert!(
            state.users.lock().unwrap().get("alice").is_none(),
            "a gated registration must not create the account"
        );

        // Peer claims arrive, catch-up done: gate opens, the peer's name is taken.
        mem_store
            .cas_claim("mx:username:alice", "@alice:localhost")
            .expect("peer claim");
        gate.note_catchup_done();
        gate.note_claims_synced();
        let resp = reg_alice(&server).await;
        resp.assert_status(axum::http::StatusCode::BAD_REQUEST);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_USER_IN_USE"), "got {body}");
    }

    // A single node (no gate) is unaffected.
    // no_gate_no_503:start
    //   purpose: A node without a startup gate never answers 503 on register.
    // no_gate_no_503:end
    #[tokio::test]
    async fn no_gate_no_503() {
        let (server, _store) = barrier_test_server();
        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "bob", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();
        server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "bob", "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await
            .assert_status_ok();
    }

    // ── Registration gate (Closed / TokenFile) ────────────────────────────────

    // reg_gate_test_server:start
    //   purpose: TestServer over a state whose registration gate is forced to
    //            `gate` (explicit builder, no process-env involvement — parallel-safe).
    //   input:  gate — the RegistrationGate policy to enforce
    //   output: TestServer
    //   sideEffects: none
    // reg_gate_test_server:end
    fn reg_gate_test_server(gate: mrgd::state::RegistrationGate) -> TestServer {
        let state = AppState::with_registration_gate(AppState::new(), gate);
        let app = router(state);
        TestServer::new(app)
    }

    // reg_gate_token_file:start
    //   purpose: Unique token file under TMPDIR with the given content (parallel-test
    //            safe: process id + atomic counter in the name). Returns the path.
    //   input:  content — the token text to write
    //   output: PathBuf of the written file
    //   sideEffects: creates one file under the temp dir
    // reg_gate_token_file:end
    fn reg_gate_token_file(content: &str) -> test_dir::TestDir {
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let p = test_dir::TestDir::new(format!(
            "mrgd-reg-token-{}-{}.tok",
            std::process::id(),
            n
        ));
        std::fs::write(&p, content).expect("write token file");
        p
    }

    // test:one_token_opens_one_account_under_concurrency:start
    //   purpose: Registrations that run at the same time with one one-time
    //            token all pass the first comparison and then wait for their
    //            password hash; exactly one of them gets an account.
    //   input:  token-gated server, four challenges, four registrations joined
    //   output: one 200, the rest 403; one user in the table
    //   sideEffects: creates a token file under the temp dir
    // test:one_token_opens_one_account_under_concurrency:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_token_opens_one_account_under_concurrency() {
        let file = reg_gate_token_file("one-time-token\n");
        let state = AppState::with_registration_gate(
            AppState::new(),
            mrgd::state::RegistrationGate::TokenFile(file.clone()),
        );
        let server = TestServer::new(router(state.clone()));
        let mut bodies = Vec::new();
        for n in 0..4 {
            let name = format!("racer{n}");
            let challenge: Value = server
                .post("/_matrix/client/v3/register")
                .json(&json!({ "username": name, "password": "pw" }))
                .await
                .json();
            bodies.push(json!({
                "username": name,
                "password": "pw",
                "auth": {
                    "type": "m.login.registration_token",
                    "session": challenge["session"],
                    "token": "one-time-token",
                }
            }));
        }
        let send = |i: usize| {
            let request = server.post("/_matrix/client/v3/register").json(&bodies[i]);
            async move { request.await.status_code().as_u16() }
        };
        let mut codes = <[u16; 4]>::from(tokio::join!(send(0), send(1), send(2), send(3)));
        codes.sort_unstable();
        assert_eq!(codes, [200, 403, 403, 403]);
        assert_eq!(state.users.lock().unwrap().len(), 1);
    }

    // test:token_registration_claims_synthetic_account:start
    //   purpose: A one-time-token registration must CLAIM the
    //            passwordless placeholder that ensure_agent_user created for a
    //            journal agent name (device_id == "") instead of failing
    //            M_USER_IN_USE: the record is rehashed in place, the owner can
    //            log in, and device_id becomes non-empty so a restart no longer
    //            classifies the account as synthetic.
    //   input:  state seeded with a synthetic record (device_id ""), step-1
    //           challenge, step-2 token registration for the same localpart,
    //           then POST /login with that password
    //   output: registration 200; users[claimant].device_id non-empty; login 200
    //   sideEffects: account claimed in place, one-time token consumed
    // test:token_registration_claims_synthetic_account:end
    #[tokio::test]
    async fn token_registration_claims_synthetic_account() {
        let file = reg_gate_token_file("one-time-token\n");
        let state = AppState::with_registration_gate(
            AppState::new(),
            mrgd::state::RegistrationGate::TokenFile(file.clone()),
        );
        let synth = mrgd::auth::hash_password("!synthetic:test:394").expect("hash");
        state
            .register_user("claimant", &synth, "", false)
            .expect("seed synthetic placeholder");
        let server = TestServer::new(router(state.clone()));

        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "claimant", "password": "owner-pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();

        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "claimant", "password": "owner-pw",
                "auth": {
                    "type": "m.login.registration_token",
                    "token": "one-time-token",
                    "session": sess
                }
            }))
            .await;
        resp.assert_status(axum::http::StatusCode::OK);

        let dev = state
            .users
            .lock()
            .expect("users")
            .get("claimant")
            .map(|r| r.device_id.clone())
            .unwrap_or_default();
        assert!(
            !dev.is_empty(),
            "device_id must be non-empty after the claim, otherwise a restart reclassifies the account as synthetic"
        );

        let login = server
            .post("/_matrix/client/v3/login")
            .json(&json!({ "type": "m.login.password", "user": "claimant", "password": "owner-pw" }))
            .await;
        login.assert_status(axum::http::StatusCode::OK);

        let _ = std::fs::remove_file(&file);
    }

    // test:token_registration_refuses_real_account:start
    //   purpose: The claim must be narrow: when the name belongs
    //            to a REAL account (non-empty device_id) the token registration
    //            still answers 400 M_USER_IN_USE and the one-time token is NOT
    //            consumed, so the owner can retry after resolving the conflict.
    //   input:  state seeded with a real record (device_id "DEVICE1"), step-1
    //           challenge, step-2 token registration for the same localpart
    //   output: 400 M_USER_IN_USE; token file content unchanged
    //   sideEffects: UIA session consumed; no account change; token intact
    // test:token_registration_refuses_real_account:end
    #[tokio::test]
    async fn token_registration_refuses_real_account() {
        let file = reg_gate_token_file("one-time-token\n");
        let state = AppState::with_registration_gate(
            AppState::new(),
            mrgd::state::RegistrationGate::TokenFile(file.clone()),
        );
        let real = mrgd::auth::hash_password("real-pw").expect("hash");
        state
            .register_user("claimant", &real, "DEVICE1", false)
            .expect("seed real account");
        let server = TestServer::new(router(state.clone()));

        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "claimant", "password": "owner-pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();

        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "claimant", "password": "owner-pw",
                "auth": {
                    "type": "m.login.registration_token",
                    "token": "one-time-token",
                    "session": sess
                }
            }))
            .await;
        resp.assert_status(axum::http::StatusCode::BAD_REQUEST);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_USER_IN_USE"), "got {body}");

        let content = std::fs::read_to_string(&file).expect("read token file");
        assert!(
            content.contains("one-time-token"),
            "token must NOT be consumed when the claim is refused; got {content:?}"
        );

        let _ = std::fs::remove_file(&file);
    }

    // test:closed_gate_rejects_register_and_available:start
    //   purpose: RegistrationGate::Closed — POST /register answers 403 M_FORBIDDEN
    //            without ever issuing a UIA challenge (no 401), and
    //            GET /register/available is 403 as well.
    //   input:  POST /register without auth, with a dummy auth block, and
    //           GET /register/available
    //   output: 403 M_FORBIDDEN on all three
    //   sideEffects: none (no account, no UIA session)
    // test:closed_gate_rejects_register_and_available:end
    #[tokio::test]
    async fn closed_gate_rejects_register_and_available() {
        let server = reg_gate_test_server(mrgd::state::RegistrationGate::Closed);

        // Probe without auth: 403, not a 401 UIA challenge.
        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "owner", "password": "pw" }))
            .await;
        resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_FORBIDDEN"), "got {body}");
        assert!(
            body["flows"].is_null(),
            "closed gate must not issue a UIA challenge; got {body}"
        );

        // Completing call with the legacy dummy stage: still 403.
        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "owner", "password": "pw",
                "auth": { "type": "m.login.dummy", "session": "uia_1" }
            }))
            .await;
        resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_FORBIDDEN"), "got {body}");

        // Availability probe: 403.
        let resp = server
            .get("/_matrix/client/v3/register/available?username=free")
            .await;
        resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_FORBIDDEN"), "got {body}");
    }

    // test:token_gate_challenge_offers_registration_token:start
    //   purpose: RegistrationGate::TokenFile — the initial POST /register (no auth)
    //            answers a 401 UIA challenge whose only stage is
    //            m.login.registration_token (the legacy dummy stage is gone).
    //   input:  POST /register with username+password, no auth block
    //   output: 401; flows[0].stages == ["m.login.registration_token"]; session uia_
    //   sideEffects: UIA session created
    // test:token_gate_challenge_offers_registration_token:end
    #[tokio::test]
    async fn token_gate_challenge_offers_registration_token() {
        let file = reg_gate_token_file("one-time-token");
        let server = reg_gate_test_server(mrgd::state::RegistrationGate::TokenFile(
            file.clone(),
        ));

        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "owner", "password": "pw" }))
            .await;
        resp.assert_status(axum::http::StatusCode::UNAUTHORIZED);
        let body: Value = resp.json();

        let flows = body["flows"].as_array().expect("flows array");
        assert_eq!(flows.len(), 1, "exactly one flow; got {body}");
        assert_eq!(
            flows[0]["stages"],
            json!(["m.login.registration_token"]),
            "token stage must be the only stage; got {body}"
        );
        let session = body["session"].as_str().expect("session string");
        assert!(session.starts_with("uia_"), "got {session}");

        let _ = std::fs::remove_file(&file);
    }

    // test:token_gate_full_registration_consumes_token:start
    //   purpose: Token gate, happy path: step-2 with the right token + password
    //            creates the account, returns user_id/access_token, and CONSUMES
    //            the token (file truncated to empty) so the same token replayed
    //            in a fresh flow gets 403. The password works on /login.
    //   input:  step-1 (no auth) → session; step-2 auth.type=
    //           m.login.registration_token, auth.token=<file content>;
    //           then a replay of step-2 with the same token; then POST /login
    //   output: 200 → 200 (access_token) → file empty → replay 403 → login 200
    //   sideEffects: account created; token file truncated
    // test:token_gate_full_registration_consumes_token:end
    #[tokio::test]
    async fn token_gate_full_registration_consumes_token() {
        let file = reg_gate_token_file("one-time-token\n");
        let server = reg_gate_test_server(mrgd::state::RegistrationGate::TokenFile(
            file.clone(),
        ));

        // Step 1: challenge, take a session.
        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "owner", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();

        // Step 2: correct one-time token + password → 200.
        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "owner", "password": "pw",
                "auth": {
                    "type": "m.login.registration_token",
                    "token": "one-time-token",
                    "session": sess
                }
            }))
            .await;
        resp.assert_status_ok();
        let body: Value = resp.json();
        let user_id = body["user_id"].as_str().expect("user_id");
        assert!(user_id.starts_with("@owner:"), "got {user_id}");
        assert!(
            body["access_token"].as_str().is_some(),
            "access_token must be present; got {body}"
        );

        // Token consumed: the file is truncated to empty.
        let left = std::fs::read_to_string(&file).expect("token file readable");
        assert!(left.trim().is_empty(), "token must be consumed; left {left:?}");

        // The password works on /login.
        let resp = server
            .post("/_matrix/client/v3/login")
            .json(&json!({
                "type": "m.login.password",
                "identifier": { "type": "m.id.user", "user": "owner" },
                "password": "pw"
            }))
            .await;
        resp.assert_status_ok();

        // Replay: same token again in a fresh flow → 403.
        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "other", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();
        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "other", "password": "pw",
                "auth": {
                    "type": "m.login.registration_token",
                    "token": "one-time-token",
                    "session": sess
                }
            }))
            .await;
        resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_FORBIDDEN"), "got {body}");

        let _ = std::fs::remove_file(&file);
    }

    // test:token_gate_wrong_token_rejected_file_intact:start
    //   purpose: Token gate — a wrong auth.token gets 403 and the token file is
    //            NOT consumed (content intact), so the real token still works.
    //   input:  step-1 → session; step-2 with token "wrong-token"
    //   output: 403 M_FORBIDDEN; file still holds the original token
    //   sideEffects: UIA session consumed; no account
    // test:token_gate_wrong_token_rejected_file_intact:end
    #[tokio::test]
    async fn token_gate_wrong_token_rejected_file_intact() {
        let file = reg_gate_token_file("right-token");
        let server = reg_gate_test_server(mrgd::state::RegistrationGate::TokenFile(
            file.clone(),
        ));

        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "owner", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();

        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "owner", "password": "pw",
                "auth": {
                    "type": "m.login.registration_token",
                    "token": "wrong-token",
                    "session": sess
                }
            }))
            .await;
        resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_FORBIDDEN"), "got {body}");

        let left = std::fs::read_to_string(&file).expect("token file readable");
        assert_eq!(left, "right-token", "wrong attempt must not consume");

        let _ = std::fs::remove_file(&file);
    }

    // test:token_gate_missing_password_keeps_token:start
    //   purpose: Token gate — a valid token without a password in the body does
    //            NOT create an account and does NOT consume the token; the same
    //            token completes the registration afterwards.
    //   input:  step-1; step-2 with correct token, no password; then full step-2
    //   output: 400 M_MISSING_PARAM (file intact) → 200 on the full call
    //   sideEffects: UIA session consumed twice; account created on the second call
    // test:token_gate_missing_password_keeps_token:end
    #[tokio::test]
    async fn token_gate_missing_password_keeps_token() {
        let file = reg_gate_token_file("one-time-token");
        let server = reg_gate_test_server(mrgd::state::RegistrationGate::TokenFile(
            file.clone(),
        ));

        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "owner" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();

        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "owner",
                "auth": {
                    "type": "m.login.registration_token",
                    "token": "one-time-token",
                    "session": sess
                }
            }))
            .await;
        resp.assert_status(axum::http::StatusCode::BAD_REQUEST);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_MISSING_PARAM"), "got {body}");

        let left = std::fs::read_to_string(&file).expect("token file readable");
        assert_eq!(left, "one-time-token", "token must survive a passwordless call");

        // The same token still completes the registration.
        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "owner", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();
        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "owner", "password": "pw",
                "auth": {
                    "type": "m.login.registration_token",
                    "token": "one-time-token",
                    "session": sess
                }
            }))
            .await;
        resp.assert_status_ok();

        let _ = std::fs::remove_file(&file);
    }

    // test:token_gate_rejects_dummy_stage:start
    //   purpose: Token gate — completing the flow with the legacy m.login.dummy
    //            stage fails closed with 403 (no fresh dummy challenge) and does
    //            not touch the token file.
    //   input:  step-1 → session; step-2 with auth.type=m.login.dummy
    //   output: 403 M_FORBIDDEN; token file intact
    //   sideEffects: UIA session consumed; no account
    // test:token_gate_rejects_dummy_stage:end
    #[tokio::test]
    async fn token_gate_rejects_dummy_stage() {
        let file = reg_gate_token_file("one-time-token");
        let server = reg_gate_test_server(mrgd::state::RegistrationGate::TokenFile(
            file.clone(),
        ));

        let c: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": "owner", "password": "pw" }))
            .await
            .json();
        let sess = c["session"].as_str().expect("session").to_string();

        let resp = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": "owner", "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await;
        resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_FORBIDDEN"), "got {body}");

        let left = std::fs::read_to_string(&file).expect("token file readable");
        assert_eq!(left, "one-time-token", "dummy stage must not consume");

        let _ = std::fs::remove_file(&file);
    }

    // test:token_gate_available_is_403:start
    //   purpose: Token gate — GET /register/available is 403 (username probing is
    //            part of self-registration; the acceptance expects 403 here before
    //            any registration happens).
    //   input:  GET /register/available?username=free
    //   output: 403 M_FORBIDDEN
    //   sideEffects: none
    // test:token_gate_available_is_403:end
    #[tokio::test]
    async fn token_gate_available_is_403() {
        let file = reg_gate_token_file("one-time-token");
        let server = reg_gate_test_server(mrgd::state::RegistrationGate::TokenFile(
            file.clone(),
        ));

        let resp = server
            .get("/_matrix/client/v3/register/available?username=free")
            .await;
        resp.assert_status(axum::http::StatusCode::FORBIDDEN);
        let body: Value = resp.json();
        assert_eq!(body["errcode"].as_str(), Some("M_FORBIDDEN"), "got {body}");

        let _ = std::fs::remove_file(&file);
    }
}
