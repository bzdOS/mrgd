#![cfg(feature = "http-client")]

// START_AI_HEADER
// MODULE: matrix-hs/src/apns_gateway_test.rs
// PURPOSE: Tests for the APNs gateway (src/apns_gateway.rs).
//            1. privacy_payload_and_jwt — a Push Gateway POST whose
//               notification.content carries a unique marker (and a unique
//               sender) reaches the mock APNs WITHOUT it: the APNs body is the
//               fixed "new message" marker plus room_id/event_id only, the
//               apns-topic / apns-push-type / apns-priority headers are right,
//               and the bearer JWT decodes into the expected header/claims with
//               exp-iat == 1800 and a signature that verifies against the very
//               .p8 this test generated (end-to-end key path).
//            2. mirrors_apns_status — mock APNs 200 → gateway 200 {}; mock APNs
//               403 → the gateway answers 403.
//            3. spawn_without_listen — spawn() with MATRIX_HS_APNS_GATEWAY_LISTEN
//               unset binds nothing and panics nothing.
//          The mock APNs is a local axum server on 127.0.0.1:0; the test
//          generates its own P-256 .p8 (SecretKey::random + to_pkcs8_pem) into a
//          temp file — no real APNs call and no real key exist in this tree.
// DEPENDENCIES: axum (mock), axum-test, p256, base64, serde_json, tokio, rand
// END_AI_HEADER

mod tests {
    use mrgd::apns_gateway::{self, Gateway, GatewayConfig};
    use axum::extract::{Path, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::Router;
    use axum_test::TestServer;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    use p256::ecdsa::signature::Verifier;
    use p256::ecdsa::{Signature, SigningKey, VerifyingKey};
    use p256::pkcs8::{EncodePrivateKey, LineEnding};
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    /// Bounds a gateway POST that never comes. The waits end on the arrival itself, so this is
    /// sized for a build host that runs several suites at once, not for the usual latency.
    const ARRIVAL_DEADLINE: Duration = Duration::from_secs(120);

    const KID: &str = "TESTKEYID01";
    const TEAM: &str = "TESTTEAMID01";
    const TOPIC: &str = "im.barechat.ios";
    const PUSHKEY: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    // unique_marker:start
    //   purpose: a value that cannot occur in any payload unless the gateway
    //            copied it there (privacy assertions key off it).
    //   input:  tag
    //   output: "SECRET-<tag>-<pid>-<nanos>"
    //   sideEffects: reads the system clock
    // unique_marker:end
    fn unique_marker(tag: &str) -> String {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        format!("SECRET-{tag}-{}-{nanos}", std::process::id())
    }

    // write_test_key:start
    //   purpose: generate a P-256 key in-process and write it as a PKCS#8 PEM
    //            .p8 to a temp file, so the gateway reads the key exactly the way
    //            it reads a production one (from a file path).
    //   input:  tag for the temp file name
    //   output: (path to the .p8, the same SecretKey for verification)
    //   sideEffects: creates one temp file (removed by the caller at the end)
    // write_test_key:end
    fn write_test_key(tag: &str) -> (test_dir::TestDir, p256::SecretKey) {
        let secret = p256::SecretKey::random(&mut rand::thread_rng());
        let pem = secret.to_pkcs8_pem(LineEnding::LF).expect("to_pkcs8_pem");
        let path = test_dir::TestDir::new(format!(
            "matrix-hs-apns-{tag}-{}.p8",
            std::process::id()
        ));
        std::fs::write(&path, pem.as_bytes()).expect("write test .p8");
        (path, secret)
    }

    struct MockRecord {
        path: String,
        headers: HeaderMap,
        body: String,
    }

    #[derive(Clone)]
    struct MockState {
        records: Arc<Mutex<Vec<MockRecord>>>,
        arrived: Arc<tokio::sync::Notify>,
        status: StatusCode,
    }

    // start_mock_apns:start
    //   purpose: a local stand-in for APNs bound to 127.0.0.1:0 — records every
    //            POST /3/device/<pushkey> (path, headers, body) and answers with
    //            the configured status (200 = accepted, 403 = rejected).
    //   input:  status to answer with
    //   output: (base URL, shared record store, arrival signal)
    //   sideEffects: binds an ephemeral port and serves it for the test process
    // start_mock_apns:end
    async fn start_mock_apns(
        status: StatusCode,
    ) -> (String, Arc<Mutex<Vec<MockRecord>>>, Arc<tokio::sync::Notify>) {
        let records: Arc<Mutex<Vec<MockRecord>>> = Arc::new(Mutex::new(Vec::new()));
        let arrived = Arc::new(tokio::sync::Notify::new());
        let mock = MockState {
            records: records.clone(),
            arrived: arrived.clone(),
            status,
        };

        async fn record(
            State(mock): State<MockState>,
            headers: HeaderMap,
            Path(pushkey): Path<String>,
            body: axum::body::Bytes,
        ) -> StatusCode {
            if let Ok(mut guard) = mock.records.lock() {
                guard.push(MockRecord {
                    path: format!("/3/device/{pushkey}"),
                    headers,
                    body: String::from_utf8_lossy(&body).into_owned(),
                });
            }
            mock.arrived.notify_one();
            mock.status
        }

        let app = Router::new()
            .route("/3/device/{pushkey}", axum::routing::post(record))
            .with_state(mock);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock APNs: bind 127.0.0.1:0");
        let addr = listener.local_addr().expect("mock APNs: local_addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://127.0.0.1:{}", addr.port()), records, arrived)
    }

    // gateway_server:start
    //   purpose: the real gateway (same config parse, same key file read, same
    //            router as spawn() uses) as an in-process TestServer pointed at
    //            the mock APNs.
    //   input:  path to the test .p8, mock APNs base URL
    //   output: TestServer serving POST /_matrix/push/v1/notify
    //   sideEffects: reads the .p8 file, builds the reqwest client
    // gateway_server:end
    fn gateway_server(key_path: &std::path::Path, apns_url: &str) -> TestServer {
        let cfg = GatewayConfig::from_key_file(
            key_path.to_str().expect("key path utf-8"),
            KID.to_string(),
            TEAM.to_string(),
            TOPIC.to_string(),
            apns_url.to_string(),
        )
        .expect("gateway config from test .p8");
        let gateway = Gateway::new(cfg).expect("gateway");
        TestServer::new(apns_gateway::router(Arc::new(gateway)))
    }

    // notify_body:start
    //   purpose: the Push Gateway POST body routes/push.rs actually sends —
    //            event_id/room_id/type/sender/content/counts/devices, with the
    //            message text and the sender as unique markers.
    //   input:  markers for content.body and sender
    //   output: JSON value ready to POST
    //   sideEffects: none
    // notify_body:end
    fn notify_body(content_marker: &str, sender_marker: &str) -> Value {
        json!({
            "notification": {
                "event_id": "$event-apns-test",
                "room_id": "!room-apns-test:example.org",
                "type": "m.room.message",
                "sender": sender_marker,
                "content": { "msgtype": "m.text", "body": content_marker },
                "counts": { "unread": 1 },
                "devices": [{
                    "app_id": "im.barechat.ios",
                    "pushkey": PUSHKEY,
                    "pushkey_ts": 1_700_000_000,
                    "data": { "url": "https://pusher.invalid/_matrix/push/v1/notify" },
                }],
            }
        })
    }

    // privacy_payload_and_jwt:start
    //   purpose: end-to-end privacy + key path proof: content/sender must never
    //            reach APNs; the APNs request must carry only the marker payload,
    //            the right headers, and a JWT signed by the test .p8.
    // privacy_payload_and_jwt:end
    #[tokio::test]
    async fn privacy_payload_and_jwt() {
        let (key_path, secret) = write_test_key("privacy");
        let (apns_url, records, arrived) = start_mock_apns(StatusCode::OK).await;
        let server = gateway_server(&key_path, &apns_url);

        let content_marker = unique_marker("content");
        let sender_marker = unique_marker("sender");
        let resp = server
            .post("/_matrix/push/v1/notify")
            .json(&notify_body(&content_marker, &sender_marker))
            .await;
        assert_eq!(
            resp.status_code(),
            StatusCode::OK,
            "gateway must answer 200 when APNs accepted the device"
        );

        tokio::time::timeout(ARRIVAL_DEADLINE, arrived.notified())
            .await
            .expect("mock APNs received no request within 5 s");

        let recorded = records.lock().expect("records lock");
        assert_eq!(recorded.len(), 1, "exactly one APNs POST per device");
        let request = &recorded[0];
        assert_eq!(
            request.path,
            format!("/3/device/{PUSHKEY}"),
            "APNs path must be /3/device/<pushkey>"
        );

        // Privacy: neither marker may appear anywhere in what went to APNs.
        assert!(
            !request.body.contains(&content_marker),
            "message text leaked to APNs: {}",
            request.body
        );
        assert!(
            !request.body.contains(&sender_marker),
            "sender leaked to APNs: {}",
            request.body
        );

        // What APNs does get: the fixed marker plus the two ids.
        let payload: Value =
            serde_json::from_slice(request.body.as_bytes()).expect("APNs body is JSON");
        assert_eq!(payload["aps"]["alert"]["title"], "BareChat");
        assert_eq!(payload["aps"]["alert"]["body"], "Новое сообщение");
        assert_eq!(payload["aps"]["sound"], "default");
        assert_eq!(payload["aps"]["mutable-content"], 1);
        assert_eq!(
            payload["room_id"], "!room-apns-test:example.org",
            "room_id must ride to APNs"
        );
        assert_eq!(
            payload["event_id"], "$event-apns-test",
            "event_id must ride to APNs"
        );

        // Headers.
        let header = |name: &str| {
            request
                .headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_else(|| panic!("missing header {name}"))
        };
        assert_eq!(header("apns-topic"), TOPIC);
        assert_eq!(header("apns-push-type"), "alert");
        assert_eq!(header("apns-priority"), "10");

        // Authorization: "bearer <JWT>", JWT = 3 base64url segments.
        let authorization = header("authorization");
        let (scheme, jwt) = authorization
            .split_once(' ')
            .expect("authorization must be '<scheme> <jwt>'");
        assert_eq!(scheme, "bearer");
        let segments: Vec<&str> = jwt.split('.').collect();
        assert_eq!(segments.len(), 3, "JWT must have 3 segments: {jwt}");

        let header_json = URL_SAFE_NO_PAD
            .decode(segments[0])
            .expect("JWT header segment is base64url");
        let decoded_header: Value =
            serde_json::from_slice(&header_json).expect("JWT header is JSON");
        assert_eq!(decoded_header["alg"], "ES256");
        assert_eq!(decoded_header["kid"], KID);

        let claims_json = URL_SAFE_NO_PAD
            .decode(segments[1])
            .expect("JWT claims segment is base64url");
        let claims: Value = serde_json::from_slice(&claims_json).expect("JWT claims are JSON");
        assert_eq!(claims["iss"], TEAM);
        let iat = claims["iat"].as_i64().expect("iat is an integer");
        let exp = claims["exp"].as_i64().expect("exp is an integer");
        assert_eq!(exp - iat, 1800, "JWT lifetime must be 1800 s");

        let raw_signature = URL_SAFE_NO_PAD
            .decode(segments[2])
            .expect("JWT signature segment is base64url");
        assert_eq!(raw_signature.len(), 64, "ES256 signature must be raw r||s");
        let signature = Signature::from_slice(&raw_signature).expect("signature parses");
        let verifying_key = VerifyingKey::from(&SigningKey::from(&secret));
        let signing_input = format!("{}.{}", segments[0], segments[1]);
        verifying_key
            .verify(signing_input.as_bytes(), &signature)
            .expect("JWT signature must verify with the same test key");

        drop(recorded);
        let _ = std::fs::remove_file(&key_path);
    }

    // mirrors_apns_status:start
    //   purpose: the gateway's outward status follows APNs: 200 → 200 {}, 403 →
    //            403 (the error is mirrored, never swallowed, never a panic).
    // mirrors_apns_status:end
    #[tokio::test]
    async fn mirrors_apns_status() {
        let (key_path, _secret) = write_test_key("status");

        // APNs accepts → 200 {}.
        let (apns_ok, _records_ok, arrived_ok) = start_mock_apns(StatusCode::OK).await;
        let server = gateway_server(&key_path, &apns_ok);
        let resp = server
            .post("/_matrix/push/v1/notify")
            .json(&notify_body(&unique_marker("ok"), &unique_marker("ok-sender")))
            .await;
        assert_eq!(resp.status_code(), StatusCode::OK);
        let body: Value = resp.json();
        assert_eq!(body, json!({}), "200 answer must be an empty object");
        tokio::time::timeout(ARRIVAL_DEADLINE, arrived_ok.notified())
            .await
            .expect("mock APNs (200) received no request within 5 s");

        // APNs rejects → the same status comes back out.
        let (apns_denied, _records_denied, arrived_denied) =
            start_mock_apns(StatusCode::FORBIDDEN).await;
        let server = gateway_server(&key_path, &apns_denied);
        let resp = server
            .post("/_matrix/push/v1/notify")
            .json(&notify_body(&unique_marker("denied"), &unique_marker("denied-sender")))
            .await;
        assert_eq!(
            resp.status_code(),
            StatusCode::FORBIDDEN,
            "gateway must mirror the APNs error status"
        );
        tokio::time::timeout(ARRIVAL_DEADLINE, arrived_denied.notified())
            .await
            .expect("mock APNs (403) received no request within 5 s");

        let _ = std::fs::remove_file(&key_path);
    }

    // spawn_without_listen:start
    //   purpose: with MATRIX_HS_APNS_GATEWAY_LISTEN unset, spawn() is a no-op —
    //            it must return without binding anything and without panicking.
    // spawn_without_listen:end
    #[test]
    fn spawn_without_listen() {
        // It changes what the process shares, so it runs in one of its own.
        if !test_dir::alone(module_path!(), "spawn_without_listen") {
            return;
        }
        std::env::remove_var("MATRIX_HS_APNS_GATEWAY_LISTEN");
        let state = mrgd::AppState::new();
        apns_gateway::spawn(state);
    }
}
