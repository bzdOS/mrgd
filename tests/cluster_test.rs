// START_AI_HEADER
// MODULE: matrix-hs/src/cluster_test.rs
// PURPOSE: End-to-end multi-master test for the `cluster` feature.
//          Proves: POST /send to instance-A → GET /sync on instance-B sees the message
//          (and vice-versa), AND that node→node PDU forgery is rejected (P1.1 internal-task).
//          Two axum servers run in-process on different ports (no network — axum-test
//          uses the tower Service directly).  Two Zenoh sessions run in peer mode on
//          loopback; Zenoh's multicast/gossip discovers them within ~50 ms.
//          The convergence window is 200 ms (mirrors the mrgd Zenoh CRDT test).
//
//          Test flow (multimaster_a_to_b_via_http_and_zenoh):
//            1. Open two Zenoh sessions (default config, peer/scouting on loopback).
//            2. Build AppState-A ("node-a") and AppState-B ("node-b") — DISTINCT
//               server_names (== NodeSigner node_id), since one process cannot get two
//               values from the process-global MATRIX_HS_SERVER_NAME env var.
//            3. Simulate completed TOFU key distribution: each side inserts the OTHER
//               node's real pubkey into its own key_store.  (The real announce/drain
//               loop lives in the matrix-hs BINARY main.rs, not the library, so it is
//               not reachable from this lib-crate test; node_auth.rs unit-tests cover
//               the wire format directly. NOT sound until the mesh is authenticated —
//               see internal-task — but item 5's sender-binding, exercised below, is sound
//               standalone regardless of how the key arrived.)
//            4. register→login→signed mxt_ token on EACH node (createRoom/send now
//               require a signed token — unauth 401s since commit 9788942).
//            5. createRoom on node-a ONLY (room_id = "!cluster-room-0:node-a") — a room
//               has one home server; node-b joins it the way a federating server would,
//               via ensure_room_state with the SAME room_id string (no independent
//               room_id derivation from node-b's own server_name).
//            6. PUT /send on A (alice@node-a) → propagate → GET /sync on B: event present.
//            7. PUT /send on B (bob@node-b) → propagate → GET /sync on A: event present.
//               (a) proves convergence both directions.
//            8. Forgery: build a Pdu with sender "@x:node-a" but SIGNED BY node-b's
//               signer, feed it to node-a's RoomLog::apply_delta_verified directly.
//               (b) asserts accepted=0, rejected>=1 — the crypto check would pass
//               (node-a trusts node-b's real key from step 3) but the sender-binding
//               check in Pdu::verify_sig rejects it: node-b may only sign senders on
//               ITS OWN domain, not "@x:node-a".
//
//          This is a real Zenoh end-to-end test: serialise → Zenoh put → background
//          subscriber recv → inbox → drain (triggered by GET /sync) → apply_delta_verified
//          → RoomLog convergence → HTTP response.
// DEPENDENCIES: axum-test, zenoh, matrix_hs::{AppState, router, state::ClusterConfig},
//               mrgd::substrate::matrix_events::{Pdu, RoomLogDelta}
// END_AI_HEADER

#[cfg(feature = "cluster")]
mod tests {
    use mrgd::{router, state::ClusterConfig, AppState};
    use axum_test::TestServer;
    use serde_json::{json, Value};

    // register_and_bearer:start
    //   purpose: Register a user via two-step UIA and return an Authorization bearer
    //            header carrying a signed mxt_ token (mirrors rooms_test.rs's helper —
    //            duplicated here because cluster_test.rs is a separate test module).
    //   input:  server — &TestServer; username — localpart
    //   output: (HeaderName, HeaderValue) for Authorization: Bearer <mxt_ token>
    //   sideEffects: inserts user into the server's AppState via /register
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

    // cluster:multimaster_a_to_b:start
    //   purpose: Prove (a) a message sent to instance-A appears in instance-B's /sync
    //            after Zenoh gossip propagates the delta (~200 ms loopback window) AND
    //            vice-versa, AND (b) a forged cross-node PDU (sender claims node-a's
    //            namespace but is signed by node-b) is rejected by
    //            RoomLog::apply_delta_verified — P1.1 internal-task items 2/3/5.
    //            Two in-process axum servers share a Zenoh peer mesh on localhost.
    //            No external dependencies: Zenoh uses multicast/gossip scouting on loopback.
    //   input:  none (all resources constructed in-test)
    //   output: (a) GET /sync on B contains A's event_id and vice-versa;
    //            (b) apply_delta_verified on the forged PDU returns (accepted=0, rejected>=1)
    //   sideEffects: opens two real Zenoh sessions; background tokio tasks per room sink;
    //                network I/O on loopback only
    // cluster:multimaster_a_to_b:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multimaster_a_to_b_via_http_and_zenoh() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        // ── Step 1: open two Zenoh peer sessions ──────────────────────────────
        // Default config = peer mode with multicast/gossip scouting on loopback.
        // No listen/connect needed — Zenoh discovers peers automatically.
        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;

        // ── Step 2: build two AppState instances with DISTINCT server_names ───
        // server_name doubles as the NodeSigner node_id (P1.1 internal-task item 1); node-a and
        // node-b MUST differ for the sender-binding forgery check below to be meaningful.
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/cluster-test-0");

        let state_a = AppState::with_cluster(ClusterConfig::new(
            sess_a,
            prefix.to_string(),
            "node-a".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));
        let state_b = AppState::with_cluster(ClusterConfig::new(
            sess_b,
            prefix.to_string(),
            "node-b".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));

        // ── Step 3: simulate completed TOFU key distribution ──────────────────
        // See the module doc comment above for why this is manual here rather than
        // going through the real announce/drain loop (that lives in main.rs, the bin).
        state_a
            .key_store
            .insert("node-b", state_b.signer.verifying_key_bytes());
        state_b
            .key_store
            .insert("node-a", state_a.signer.verifying_key_bytes());

        let server_a = TestServer::new(router(state_a.clone()));
        let server_b = TestServer::new(router(state_b.clone()));

        // A serves the cluster queryables: node-b's acquisition of the room (below) is
        // answered by a targeted state pull, not by wire arrival ordering.
        assert!(
            state_a.cluster_serve().await.is_none(),
            "node-a must serve its queryables for node-b's targeted catch-up"
        );

        // ── Step 4: register + signed token on each node ───────────────────────
        // createRoom/send now require a signed mxt_ token (unauth 401s since 9788942).
        let (auth_a_name, auth_a_val) = register_and_bearer(&server_a, "alice").await;
        let (auth_b_name, auth_b_val) = register_and_bearer(&server_b, "bob").await;

        // ── Step 5: create the room on node-a ONLY; node-b joins by room_id ────
        // A room has one home server (room_id domain suffix reflects the creator).
        // node-a and node-b now have DIFFERENT server_names, so node-b must NOT
        // independently call createRoom (that would derive "!cluster-room-0:node-b" —
        // a different room_id, and the two nodes would never converge). Instead
        // node-b learns about the room the way a federating server would: same
        // room_id, added directly to its local state.
        let room_alias = "cluster-room-0";

        server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "room_alias_name": room_alias, "preset": "public_chat" }))
            .await
            .assert_status_ok();

        let room_id = format!("!{room_alias}:node-a");
        state_b.ensure_room_state(&room_id);

        // bob must actually JOIN in node-b's own local room_state — /sync is
        // scoped to the caller's own joined rooms (routes/sync.rs::
        // build_join_rooms; previously it leaked every room to every caller
        // regardless of membership). The room is public_chat, but node-b can only
        // see that once the room's state has replicated from node-a (a room with no
        // m.room.join_rules is invite-only), so wait for the rule before joining.
        mrgd::test_util::wait_for_join_rules(&state_b, &room_id).await;
        server_b
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/join"))
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .await
            .assert_status_ok();

        // Trigger sink creation on both sides by sending a dummy sync on each.
        // This causes ClusterState::sink_for to open the Zenoh subscriber for this room.
        // After this, both sinks are subscribed and the 50 ms pause lets the subscription
        // propagate to the Zenoh gossip layer before we publish.
        let _ = server_a.get("/_matrix/client/v3/sync").await;
        let _ = server_b.get("/_matrix/client/v3/sync").await;

        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // ── Step 6: PUT /send on instance-A ────────────────────────────────────
        let send_path =
            format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-cluster-0");
        let send_resp = server_a
            .put(&send_path)
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({
                "msgtype": "m.text",
                "body":    "hello from instance-A (cluster test)"
            }))
            .await;
        send_resp.assert_status_ok();

        let send_body: Value = send_resp.json();
        let event_id = send_body["event_id"]
            .as_str()
            .expect("event_id from A send")
            .to_string();
        assert!(
            event_id.starts_with('$'),
            "event_id must start with '$'; got {event_id}"
        );

        // Zenoh peer-mode gossip on loopback is typically <5 ms; 200 ms is a
        // conservative safety margin matching the mrgd CRDT test.
        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

        // ── Step 7: GET /sync on instance-B — A's event must have converged ───
        let sync_resp_b = server_b
            .get("/_matrix/client/v3/sync")
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .await;
        sync_resp_b.assert_status_ok();

        let sync_body_b: Value = sync_resp_b.json();
        let events_b = sync_body_b["rooms"]["join"][&room_id]["timeline"]["events"]
            .as_array()
            .unwrap_or_else(|| {
                panic!("instance-B /sync has no timeline for room {room_id}; body: {sync_body_b}")
            });

        let found_on_b = events_b
            .iter()
            .any(|ev| ev["event_id"].as_str() == Some(event_id.as_str()));
        assert!(
            found_on_b,
            "event_id {event_id} sent on instance-A must appear in instance-B /sync timeline.\n\
             Got events: {events_b:?}"
        );

        let ev_on_b = events_b
            .iter()
            .find(|ev| ev["event_id"].as_str() == Some(event_id.as_str()))
            .expect("event in B timeline");
        assert_eq!(
            ev_on_b["content"]["body"].as_str(),
            Some("hello from instance-A (cluster test)"),
            "message body must survive Zenoh round-trip"
        );
        assert_eq!(
            ev_on_b["sender"].as_str(),
            Some("@alice:node-a"),
            "sender must be preserved through the verified drain"
        );

        // ── (a) reverse direction: PUT /send on instance-B → GET /sync on A ────
        let send_resp_b = server_b
            .put(&send_path)
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .json(&json!({
                "msgtype": "m.text",
                "body":    "hello from instance-B (cluster test)"
            }))
            .await;
        send_resp_b.assert_status_ok();

        let send_body_b: Value = send_resp_b.json();
        let event_id_b = send_body_b["event_id"]
            .as_str()
            .expect("event_id from B send")
            .to_string();

        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

        let sync_resp_a = server_a
            .get("/_matrix/client/v3/sync")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .await;
        sync_resp_a.assert_status_ok();
        let sync_body_a: Value = sync_resp_a.json();
        let events_a = sync_body_a["rooms"]["join"][&room_id]["timeline"]["events"]
            .as_array()
            .unwrap_or_else(|| {
                panic!("instance-A /sync has no timeline for room {room_id}; body: {sync_body_a}")
            });
        let found_on_a = events_a
            .iter()
            .any(|ev| ev["event_id"].as_str() == Some(event_id_b.as_str()));
        assert!(
            found_on_a,
            "event_id {event_id_b} sent on instance-B must appear in instance-A /sync timeline \
             (reverse-direction convergence).\nGot events: {events_a:?}"
        );

        // ── (b) forgery: sender claims node-a's namespace, signed by node-b ────
        // The crypto check alone would PASS (node-a already trusts node-b's real key
        // from step 3) — only the sender-binding check (item 5) can catch this.
        use mrgd::substrate::matrix_events::{Pdu, RoomLogDelta};

        let forged = Pdu::signed(
            room_id.clone(),
            "@x:node-a".to_string(), // claims node-a's namespace
            "m.room.message".to_string(),
            b"{\"msgtype\":\"m.text\",\"body\":\"forged\"}".to_vec(),
            vec![],
            0,
            999_000,
            &state_b.signer, // but signed by node-b
        );
        assert_eq!(
            forged.signer_node, "node-b",
            "sanity: forged PDU is signed by node-b"
        );

        let forged_delta = RoomLogDelta {
            pdus: vec![forged.clone()],
            collected_depth: 0,
        };
        let (accepted, rejected) = {
            let mut rooms = state_a.rooms.lock().expect("rooms lock A (forgery check)");
            let log = rooms.entry(room_id.clone()).or_default();
            log.apply_delta_verified(&forged_delta, &state_a.key_store)
        };
        assert_eq!(accepted, 0, "forged cross-node PDU must NOT be accepted");
        assert!(
            rejected >= 1,
            "forged cross-node PDU must be counted as rejected; got {rejected}"
        );

        // Confirm it never entered node-a's RoomLog.
        let rooms_a = state_a.rooms.lock().expect("rooms lock A (forgery verify)");
        let log_a = rooms_a.get(&room_id).expect("room exists on A");
        assert!(
            log_a
                .ordered()
                .iter()
                .all(|p| p.event_id != forged.event_id),
            "forged event_id must never appear in node-a's RoomLog"
        );
    }

    // cluster:send_publishes_incremental_delta:start
    //   purpose: Prove that PUT /send publishes an INCREMENTAL delta (just the new
    //            PDU) to Zenoh, not the room's entire history. Before this fix,
    //            insert_pdu (routes/send.rs) serialised log.delta() — EVERY PDU the
    //            room has ever had — on every single send, so publish cost grew
    //            O(total room history) per send and O(n^2) over a room's lifetime.
    //            Subscribes directly to the room's raw "events" Zenoh key (bypassing
    //            AppState/ClusterState entirely) so the assertion sees exactly the
    //            bytes insert_pdu published, and checks that every one of N sends
    //            carries exactly 1 PDU — never i+1, which is what the old
    //            log.delta()-based publish would have produced on the i-th send.
    //   input:  none (all resources constructed in-test)
    //   output: each of N published deltas contains exactly 1 PDU
    //   sideEffects: opens two real Zenoh sessions; one raw subscriber on the room's
    //                events key; network I/O on loopback only
    // cluster:send_publishes_incremental_delta:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn send_publishes_incremental_delta_not_full_history() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sess_a, sess_spy] = mrgd::test_util::open_mesh().await;

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/cluster-test-incr");
        let state_a = AppState::with_cluster(ClusterConfig::new(
            sess_a,
            prefix.to_string(),
            "node-incr".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));
        let server_a = TestServer::new(router(state_a.clone()));

        let (auth_name, auth_val) = register_and_bearer(&server_a, "carol").await;

        let room_alias = "incr-room-0";
        server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(auth_name.clone(), auth_val.clone())
            .json(&json!({ "room_alias_name": room_alias }))
            .await
            .assert_status_ok();
        let room_id = format!("!{room_alias}:node-incr");

        // Trigger sink creation (same warm-up pattern as multimaster_a_to_b) so the
        // publish path is fully set up before we start snooping on it.
        let _ = server_a.get("/_matrix/client/v3/sync").await;
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // Subscribe directly to the room's "events" CRDT key from an independent
        // session — bypassing AppState/ClusterState so this sees exactly what
        // insert_pdu published, not a re-derived view.
        // Mirror what the publisher actually writes: the room segment is percent-encoded, so
        // a spy subscribed to the raw id would see nothing and blame the publisher.
        let events_key = format!(
            "{prefix}/{}/events",
            mrgd::substrate::keyexpr::encode_segment(&room_id)
        );
        let subscriber = sess_spy
            .declare_subscriber(&events_key)
            .await
            .expect("declare_subscriber on events key");
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        const N: usize = 5;
        for i in 0..N {
            let send_path =
                format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-incr-{i}");
            server_a
                .put(&send_path)
                .add_header(auth_name.clone(), auth_val.clone())
                .json(&json!({ "msgtype": "m.text", "body": format!("msg{i}") }))
                .await
                .assert_status_ok();

            let sample = tokio::time::timeout(
                tokio::time::Duration::from_millis(500),
                subscriber.recv_async(),
            )
            .await
            .unwrap_or_else(|_| panic!("no publish observed for send #{i}"))
            .expect("subscriber closed unexpectedly");

            let bytes = sample.payload().to_bytes().to_vec();
            let delta = mrgd::substrate::matrix_events::delta_from_bytes(&bytes)
                .expect("a delta we published ourselves must parse");

            assert_eq!(
                delta.pdus.len(),
                1,
                "send #{i}: published delta must contain exactly 1 PDU (the new \
                 one), got {} — publish is not incremental (this is exactly what \
                 the old log.delta()-based publish would produce: {} PDUs by the \
                 {i}-th send)",
                delta.pdus.len(),
                i + 1,
            );
        }
    }

    // cluster:history_catchup:start
    //   purpose: Prove that a restarted node (node B, starting with no local state)
    //            catches up missed room history from a live peer (node A) via the
    //            room history Zenoh queryable.
    //
    //            Protocol:
    //              Node A has a room with events and declares a history queryable.
    //              Node B (empty) calls the merge_catchup path directly (mirroring what
    //              build_state does at startup) by doing a Zenoh GET to
    //              "<prefix>/<room_id>/history" and merging the reply into its AppState.
    //
    //            The test uses the same loopback session clone pattern as barrier_net.rs
    //            to avoid scouting delays: sess_b = sess_a.clone().
    //
    //   input:  none (all resources constructed in-test)
    //   output: node B's RoomLog and room_timeline contain node A's events after catch-up
    //   sideEffects: opens one Zenoh session (shared via clone); spawns one background task
    // cluster:history_catchup:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn history_queryable_catchup() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        use mrgd::substrate::matrix_events::{delta_from_bytes, delta_to_bytes, Pdu};
        use std::time::Duration;

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/catchup-test-1");
        let room_id = "!catchup-room-1:localhost";

        // ── Open one Zenoh session, clone for both sides ──────────────────────
        // Cloning shares the same Arc<SessionInner> so queryables declared by A
        // are immediately visible to B's GET (no scouting delay).
        let [sess_root] = mrgd::test_util::open_mesh().await;
        let sess_a = sess_root.clone();
        let sess_b = sess_root.clone();

        // ── Node A: build a RoomLog with two events ───────────────────────────
        let state_a = AppState::with_cluster(ClusterConfig::new(
            sess_a,
            prefix.to_string(),
            "catchup-node-a".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));

        // Ensure the room exists on A and add two synthetic PDUs directly.
        {
            state_a.ensure_room_state(room_id);
            let pdu1 = Pdu {
                event_id: "$catchup-ev1".to_string(),
                room_id: room_id.to_string(),
                sender: "@alice:localhost".to_string(),
                kind: "m.room.message".to_string(),
                content: b"\"hello\"".to_vec(),
                prev_events: vec![],
                depth: 0,
                ts: 1000,
                sig: Vec::new(),
                signer_node: String::new(),
            };
            let pdu2 = Pdu {
                event_id: "$catchup-ev2".to_string(),
                room_id: room_id.to_string(),
                sender: "@alice:localhost".to_string(),
                kind: "m.room.message".to_string(),
                content: b"\"world\"".to_vec(),
                prev_events: vec!["$catchup-ev1".to_string()],
                depth: 1,
                ts: 2000,
                sig: Vec::new(),
                signer_node: String::new(),
            };
            let mut rooms = state_a.rooms.lock().expect("rooms lock A");
            let log = rooms.entry(room_id.to_string()).or_default();
            log.add(pdu1);
            log.add(pdu2);
        }

        // ── Node A: declare a history queryable ───────────────────────────────
        let hist_key = format!("{prefix}/{room_id}/history");
        let qable = sess_root
            .declare_queryable(&hist_key)
            .await
            .expect("declare history queryable");

        let handler = qable.handler().clone();
        let state_a2 = state_a.clone();
        let rid_owned = room_id.to_string();
        let hk_owned = hist_key.clone();

        tokio::spawn(async move {
            while let Ok(query) = handler.recv_async().await {
                let delta_bytes: Vec<u8> = {
                    match state_a2.rooms.lock() {
                        Ok(rooms) => {
                            if let Some(log) = rooms.get(&rid_owned) {
                                delta_to_bytes(&log.delta())
                            } else {
                                vec![0u8; 4]
                            }
                        }
                        Err(_) => vec![0u8; 4],
                    }
                };
                let _ = query.reply(&hk_owned, delta_bytes).await;
            }
        });

        // Keep the queryable alive for the test duration.
        let _qable_guard = qable;

        // Brief pause to let the queryable declaration propagate within the shared session.
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // ── Node B: start empty, run catch-up ─────────────────────────────────
        let state_b = AppState::with_cluster(ClusterConfig::new(
            sess_b,
            prefix.to_string(),
            "catchup-node-b".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));

        // Ensure the room structure exists on B (a restarted node that knew about
        // this room from a previous run but lost its in-memory state).
        state_b.ensure_room_state(room_id);

        // B's RoomLog is empty — verify this.
        {
            let rooms = state_b.rooms.lock().expect("rooms lock B (before)");
            let log = rooms.get(room_id).expect("room exists on B");
            assert!(log.is_empty(), "node B must start with empty RoomLog");
        }

        // Run catch-up: GET the history queryable key from A, merge reply.
        let catchup_timeout = Duration::from_secs(3);
        let replies = sess_root
            .get(&hist_key)
            .timeout(catchup_timeout)
            .await
            .expect("GET history queryable");

        let mut merged = false;
        while let Ok(Ok(reply)) = tokio::time::timeout(catchup_timeout, replies.recv_async()).await
        {
            let sample = match reply.result() {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("catchup reply error: {e}");
                    continue;
                }
            };
            let bytes = sample.payload().to_bytes();
            let Some(delta) = delta_from_bytes(&bytes) else {
                continue;
            };
            if delta.pdus.is_empty() {
                continue;
            }

            // Merge delta into B.
            {
                let mut rooms = state_b.rooms.lock().expect("rooms lock B (merge)");
                let log = rooms.entry(room_id.to_string()).or_default();
                log.apply_delta(&delta);
            }

            // Add to room_timeline.
            {
                use std::sync::atomic::Ordering;
                let mut rt = state_b.room_timeline.lock().expect("rt lock B");
                let timeline = rt.entry(room_id.to_string()).or_default();
                for pdu in &delta.pdus {
                    let already = timeline
                        .iter()
                        .any(|e| e.event_id.as_ref() == pdu.event_id.as_str());
                    if !already {
                        let pos = state_b.stream_pos.fetch_add(1, Ordering::SeqCst);
                        let ev = serde_json::json!({
                            "event_id":         pdu.event_id,
                            "type":             pdu.kind,
                            "sender":           pdu.sender,
                            "room_id":          pdu.room_id,
                            "origin_server_ts": pdu.ts,
                            "content":          serde_json::from_slice::<serde_json::Value>(&pdu.content)
                                                    .unwrap_or(serde_json::json!({}))
                        });
                        let mut entry = mrgd::state::TimelineEntry::from_json(ev);
                        entry.pos = pos;
                        timeline.push(entry);
                    }
                }
            }

            merged = true;
            break;
        }

        assert!(
            merged,
            "node B must have received at least one history reply from node A"
        );

        // ── Verify B now has A's events ───────────────────────────────────────
        let rooms_b = state_b.rooms.lock().expect("rooms lock B (verify)");
        let log_b = rooms_b.get(room_id).expect("room in B after catch-up");
        let ordered = log_b.ordered();

        assert_eq!(
            ordered.len(),
            2,
            "node B must have 2 events after catch-up; got {}",
            ordered.len()
        );
        assert!(
            ordered.iter().any(|p| p.event_id == "$catchup-ev1"),
            "node B must have $catchup-ev1 after catch-up"
        );
        assert!(
            ordered.iter().any(|p| p.event_id == "$catchup-ev2"),
            "node B must have $catchup-ev2 after catch-up"
        );

        // Also verify room_timeline reflects the catch-up.
        drop(rooms_b);
        let rt_b = state_b.room_timeline.lock().expect("rt lock B (verify)");
        let timeline = rt_b.get(room_id).expect("timeline in B after catch-up");
        assert!(
            timeline.len() >= 2,
            "node B room_timeline must have ≥2 entries after catch-up; got {}",
            timeline.len()
        );
    }

    // cluster:history_catchup_ram_window:start
    //   purpose: (b) Two-node anti-entropy loopback with RAM window: node A holds
    //            5 events but RAM window keeps only newest 3 resident; node B (empty)
    //            pulls A's delta and applies it. B converges on the 3 newest events
    //            A serves (windowed delta) — no older events resurrected/fabricated.
    //            Second apply is idempotent. Pins window-vs-catchup convergence.
    //   input:  none
    //   output: node B has exactly the 3 newest events from A; no older resurrected
    //   sideEffects: in-process RoomLog delta exchange (loopback)
    // cluster:history_catchup_ram_window:end
    #[test]
    fn history_catchup_ram_window_converges() {
        use mrgd::substrate::matrix_events::{delta_from_bytes, delta_to_bytes, Pdu};

        let room_id = "!catchup-win-room:localhost";

        // Node A: 5 events, RAM window=3 => only newest 3 resident.
        let mut log_a = mrgd::substrate::matrix_events::RoomLog::new();
        log_a.set_ram_window(3);
        let mut prev: Vec<String> = Vec::new();
        for i in 0..5u64 {
            let pdu = Pdu {
                event_id: format!("$wev{i}"),
                room_id: room_id.to_string(),
                sender: "@alice:localhost".to_string(),
                kind: "m.room.message".to_string(),
                content: format!("\"m{i}\"").into_bytes(),
                prev_events: prev.clone(),
                depth: i,
                ts: 1000 + i,
                sig: Vec::new(),
                signer_node: String::new(),
            };
            prev = vec![pdu.event_id.clone()];
            log_a.add(pdu);
        }
        assert_eq!(log_a.len(), 3, "A window keeps only newest 3 resident");

        // Anti-entropy exchange: A serves delta, B applies it.
        let d = log_a.delta();
        assert_eq!(d.pdus.len(), 3, "A delta must contain windowed set");
        let bytes = delta_to_bytes(&d);
        let delta = delta_from_bytes(&bytes).expect("delta decodes");
        let mut log_b = mrgd::substrate::matrix_events::RoomLog::new();
        log_b.apply_delta(&delta);

        // Convergence by CRDT set membership (the delta content), not by ordered()
        // traversal: ordered() defers events whose prev_events point behind the
        // window because the window trim does not raise collected_depth (by design,
        // reversible trim). The set itself must converge with no resurrection.
        let mut ids: Vec<String> = log_b.delta().pdus.iter().map(|p| p.event_id.clone()).collect();
        ids.sort();
        assert_eq!(ids, vec!["$wev2", "$wev3", "$wev4"], "B converges on A's windowed (newest 3) events");
        let has_old = ids.iter().any(|id| id == "$wev0" || id == "$wev1");
        assert!(!has_old, "events behind window not resurrected/fabricated");
        assert_eq!(log_b.len(), 3, "converged set size == window");

        // Second round: re-applying same delta is idempotent (no divergence).
        let delta2 = delta_from_bytes(&delta_to_bytes(&log_a.delta())).expect("delta decodes");
        log_b.apply_delta(&delta2);
        assert_eq!(log_b.len(), 3, "idempotent re-apply keeps converged size");
    }

    // cluster:to_device_cross_node:start
    //   purpose: Prove the real sendToDevice relay (routes/to_device.rs) works CROSS-NODE:
    //            alice on node-a PUTs a to-device message targeting bob's device on
    //            node-b; bob's device is actually synced from node-b (a different node/
    //            AppState/Zenoh identity than alice's). The message must reach bob via the
    //            "__to_device__" Zenoh gossip channel (mirrors the room-event convergence
    //            proof above, same transport primitive — ClusterState::sink_for — just a
    //            different pseudo key). Also proves the since-token GC: a second /sync on
    //            node-b using the first response's next_batch must NOT return the message
    //            again (exactly-once-per-since, per the task's Matrix semantics
    //            requirement), even though the message physically arrived via a different
    //            node than the one serving bob.
    //
    //            Protocol:
    //              1. Two independent Zenoh peer sessions (real loopback scouting, same
    //                 pattern as multimaster_a_to_b_via_http_and_zenoh) back node-a and
    //                 node-b's AppState/ClusterState.
    //              2. register alice on node-a, bob on node-b — distinct server_names, so
    //                 this is a genuine cross-node test, not two names on one node.
    //              3. A throwaway /sync on each server forces ClusterState::sink_for to
    //                 declare the "__to_device__" Zenoh subscriber on BOTH sides before any
    //                 publish happens (Zenoh pub/sub does not replay to late subscribers —
    //                 same reason the history-queryable and multimaster tests warm up
    //                 sinks/queryables first).
    //              4. alice (node-a) PUTs sendToDevice targeting bob's device (node-b).
    //                 node-a's handler enqueues locally (irrelevant here — alice is not the
    //                 target) AND publishes the gossip sample.
    //              5. After the gossip convergence window, bob's first /sync (against
    //                 node-b) drains the gossip sample into node-b's local to_device_queue
    //                 and returns it in to_device.events.
    //              6. bob's second /sync, using since=<first response's next_batch>, gets
    //                 an empty to_device.events — the message was GC'd by drain_to_device.
    //   input:  none (all resources constructed in-test)
    //   output: (5) to_device.events on node-b's first sync contains alice's message with
    //           the expected sender/type/content; (6) node-b's second sync (past the
    //           token) returns to_device.events == []
    //   sideEffects: opens two real Zenoh sessions; background tokio tasks per gossip sink;
    //                network I/O on loopback only
    // cluster:to_device_cross_node:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn to_device_cross_node_delivery_and_since_gc() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        // ── Two independent Zenoh peer sessions (real scouting, like multimaster test) ──
        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/cluster-to-device-0");

        let state_a = AppState::with_cluster(ClusterConfig::new(
            sess_a,
            prefix.to_string(),
            "td-node-a".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));
        let state_b = AppState::with_cluster(ClusterConfig::new(
            sess_b,
            prefix.to_string(),
            "td-node-b".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));

        let server_a = TestServer::new(router(state_a.clone()));
        let server_b = TestServer::new(router(state_b.clone()));

        // ── register alice on node-a, bob on node-b ────────────────────────────
        let (auth_a_name, auth_a_val) = register_and_bearer(&server_a, "alice").await;
        let (auth_b_name, auth_b_val) = register_and_bearer(&server_b, "bob").await;
        // The sendToDevice body below targets bob's device by id: a deviceless
        // register mints a fresh unique id, so read the registered one from node-b.
        let bob_device = state_b
            .users
            .lock()
            .expect("users lock")
            .get("bob")
            .expect("bob registered")
            .device_id
            .clone();

        // ── Warm up both "__to_device__" gossip sinks BEFORE publishing ────────
        // Mirrors the multimaster test's "dummy sync on each" warm-up: a subscriber
        // declared after the publish would miss it (Zenoh pub/sub does not replay).
        let _ = server_a
            .get("/_matrix/client/v3/sync")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .await;
        let _ = server_b
            .get("/_matrix/client/v3/sync")
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .await;
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // ── alice (node-a) sends a to-device message to bob's device (node-b) ──
        let send_resp = server_a
            .put("/_matrix/client/v3/sendToDevice/m.room_key/txn-e2ee-0")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({
                "messages": {
                    "@bob:td-node-b": {
                        bob_device.clone(): {
                            "algorithm":   "m.megolm.v1.aes-sha2",
                            "room_id":     "!somewhere:td-node-a",
                            "session_id":  "sess-xyz",
                            "session_key": "top-secret-session-key"
                        }
                    }
                }
            }))
            .await;
        send_resp.assert_status_ok();

        // Zenoh peer-mode gossip on loopback is typically <5 ms; 200 ms matches the
        // safety margin used by the room-event convergence test above.
        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;

        // ── bob's FIRST /sync (against node-b) — message must have arrived via gossip ──
        let sync1 = server_b
            .get("/_matrix/client/v3/sync")
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .await;
        sync1.assert_status_ok();
        let sync1_body: Value = sync1.json();

        let events1 = sync1_body["to_device"]["events"]
            .as_array()
            .unwrap_or_else(|| {
                panic!("node-b sync #1 to_device.events must be an array; body: {sync1_body}")
            });
        assert_eq!(
            events1.len(),
            1,
            "node-b sync #1 must contain exactly the one cross-node to-device message; \
             got: {events1:?}"
        );
        assert_eq!(events1[0]["sender"].as_str(), Some("@alice:td-node-a"));
        assert_eq!(events1[0]["type"].as_str(), Some("m.room_key"));
        assert_eq!(
            events1[0]["content"]["session_id"].as_str(),
            Some("sess-xyz"),
            "content must survive the cross-node gossip round-trip intact"
        );

        let next_batch = sync1_body["next_batch"]
            .as_str()
            .expect("next_batch present in sync #1")
            .to_string();

        // ── bob's SECOND /sync, since=<next_batch from #1> — message must be gone ──
        let sync2 = server_b
            .get(&format!("/_matrix/client/v3/sync?since={next_batch}"))
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .await;
        sync2.assert_status_ok();
        let sync2_body: Value = sync2.json();
        let events2 = sync2_body["to_device"]["events"]
            .as_array()
            .unwrap_or_else(|| {
                panic!("node-b sync #2 to_device.events must be an array; body: {sync2_body}")
            });
        assert!(
            events2.is_empty(),
            "node-b sync #2 (since past the token that already delivered the message) \
             must NOT redeliver it — exactly-once-per-since. Got: {events2:?}"
        );
    }

    // cluster:state_catchup:start
    //   purpose: Prove that a restarted node (node B, starting with no local state)
    //            catches up missed room STATE from a live peer (node A) via the
    //            state Zenoh queryable (Phase 1 P1.1).
    //
    //            Protocol mirrors history_queryable_catchup: node A has room state
    //            and declares a state queryable; node B does a Zenoh GET to
    //            "<prefix>/<room_id>/state", deserialises StateCatchupMsg, and
    //            applies each event via merge_state_catchup → apply_remote_state_event.
    //
    //   input:  none (all resources constructed in-test)
    //   output: node B's room_state contains node A's state events after catch-up
    // cluster:state_catchup:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn state_queryable_catchup() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        use mrgd::routes::room_state::StateCatchupMsg;
        use mrgd::state::StateEvent;
        use serde_json::json;
        use std::time::Duration;

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/state-catchup-test");
        let room_id = "!state-catchup-room:localhost";

        let [sess_root] = mrgd::test_util::open_mesh().await;
        let sess_b = sess_root.clone();

        // ── Node A: room with two state events (m.room.name + m.room.member) ──
        let state_a = AppState::new();
        {
            state_a.ensure_room_state(room_id);
            let name_ev = StateEvent {
                event_type: "m.room.name".to_string(),
                state_key: String::new(),
                sender: "@alice:localhost".to_string(),
                content: json!({"name": "Catch-Up Room"}),
                event_id: "$state-ev-name".to_string(),
                room_id: room_id.to_string(),
                origin_server_ts: 1000,
            };
            let member_ev = StateEvent {
                event_type: "m.room.member".to_string(),
                state_key: "@bob:localhost".to_string(),
                sender: "@bob:localhost".to_string(),
                content: json!({"membership": "join"}),
                event_id: "$state-ev-member".to_string(),
                room_id: room_id.to_string(),
                origin_server_ts: 2000,
            };
            let mut rs = state_a.room_state.lock().expect("room_state lock A");
            rs.insert(room_id.to_string(), vec![name_ev, member_ev]);
        }

        // ── Node A: declare a state queryable ─────────────────────────────────
        let state_key = format!("{prefix}/{room_id}/state");
        let state_for_qable = state_a.clone();
        let rid_for_qable = room_id.to_string();
        let sk_clone = state_key.clone();
        let qable = sess_root
            .declare_queryable(&state_key)
            .await
            .expect("declare state queryable");
        let handler = qable.handler().clone();
        let _qable_task = tokio::spawn(async move {
            while let Ok(query) = handler.recv_async().await {
                let bytes = {
                    let rs = state_for_qable.room_state.lock().expect("room_state qable lock");
                    match rs.get(&rid_for_qable) {
                        Some(events) => {
                            let msg: StateCatchupMsg = events.into();
                            serde_json::to_vec(&msg).unwrap_or_default()
                        }
                        None => Vec::new(),
                    }
                };
                let _ = query.reply(&sk_clone, bytes).await;
            }
        });

        // ── Node B: empty, GET state from A ───────────────────────────────────
        let state_b = AppState::new();
        let replies = sess_b
            .get(&state_key)
            .timeout(Duration::from_secs(3))
            .await
            .expect("GET state queryable");

        let mut merged = false;
        while let Ok(Ok(reply)) =
            tokio::time::timeout(Duration::from_secs(3), replies.recv_async()).await
        {
            let sample = match reply.result() {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("state catchup reply error: {e}");
                    continue;
                }
            };
            let bytes = sample.payload().to_bytes();
            if bytes.is_empty() {
                continue;
            }
            let msg: StateCatchupMsg = serde_json::from_slice(&bytes).expect("parse StateCatchupMsg");
            // Mirror merge_state_catchup: apply each event via apply_remote_state_event.
            for ev in msg.into_events() {
                state_b.apply_remote_state_event(ev).expect("apply_remote_state_event B");
            }
            merged = true;
            break;
        }
        assert!(merged, "node B must have received a state reply from node A");

        // ── Assert node B now has both state events ───────────────────────────
        let rs_b = state_b.room_state.lock().expect("room_state lock B");
        let events_b = rs_b
            .get(room_id)
            .expect("node B must have room_state for the room after catch-up");
        let has_name = events_b.iter().any(|e| {
            e.event_type == "m.room.name"
                && e.content.get("name").and_then(|v| v.as_str()) == Some("Catch-Up Room")
        });
        let has_member = events_b.iter().any(|e| {
            e.event_type == "m.room.member"
                && e.state_key == "@bob:localhost"
                && e.content.get("membership").and_then(|v| v.as_str()) == Some("join")
        });
        assert!(has_name, "node B must have m.room.name after state catch-up; got {events_b:?}");
        assert!(
            has_member,
            "node B must have m.room.member join after state catch-up; got {events_b:?}"
        );
    }

    // cluster:state_catchup_pages:start
    //   purpose: A room state projection larger than max_response_bytes used to be
    //            refused whole (the oversized marker) and the room stayed behind
    //            forever on the querier. Paging transports the same LWW snapshot in
    //            several replies: the querier walks pages by cursor until a reply
    //            comes back without one, and ends with the FULL projection.
    //            The page count is measured on a spy queryable, not assumed.
    //   input:  none (two real sessions, the real serve_queryables and catchup_room)
    //   output: node B holds every slot of node A's projection; page count printed
    // cluster:state_catchup_pages:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn state_catchup_pages_oversized_projection() {
        use mrgd::routes::room_state::StateCatchupMsg;
        use mrgd::state::StateEvent;
        use serde_json::json;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use std::time::Duration;

        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        const CAP: usize = 1024;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/state-pages");
        let room_id = "!state-pages:localhost";
        let [sa, sb] = mrgd::test_util::open_mesh().await;

        let paged_cfg = || {
            let mut cfg = fast_catchup();
            cfg.max_response_bytes = CAP;
            cfg
        };

        // ── Node A: the real catch-up queryables, small reply cap ─────────────
        let a = AppState::with_cluster(
            ClusterConfig::new(sa.clone(), prefix.clone(), "node-a".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_catchup(paged_cfg()),
        );
        assert!(a.cluster_serve().await.is_none());

        // Fixture: 40 slots, each a few hundred bytes, so the projection is far
        // over CAP and can only arrive in pages.
        let a_events: Vec<StateEvent> = (0..40)
            .map(|i| StateEvent {
                event_type: "m.room.fixture".to_string(),
                state_key: format!("k{i:02}"),
                sender: "@alice:node-a".to_string(),
                content: json!({"pad": "x".repeat(180), "i": i}),
                event_id: format!("$page-{i:02}"),
                room_id: room_id.to_string(),
                origin_server_ts: 1000 + i as u64,
            })
            .collect();
        a.ensure_room_state(room_id);
        a.room_state
            .lock()
            .expect("room_state lock A")
            .insert(room_id.to_string(), a_events.clone());
        let whole = serde_json::to_vec(&StateCatchupMsg::from_events(a_events.clone())).unwrap();
        assert!(
            whole.len() > CAP,
            "precondition: the projection ({} B) must exceed the cap ({CAP} B)",
            whole.len()
        );

        // ── Node B: same cap, holds the room (so it is in its set), no secret ──
        let b = AppState::with_cluster(
            ClusterConfig::new(sb.clone(), prefix.clone(), "node-b".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_catchup(paged_cfg()),
        );
        assert!(b.cluster_serve().await.is_none());
        b.ensure_room_state(room_id);
        b.room_state
            .lock()
            .expect("room_state lock B")
            .insert(
                room_id.to_string(),
                vec![StateEvent {
                    event_type: "m.room.bootstrap".to_string(),
                    state_key: String::new(),
                    sender: "@bob:node-b".to_string(),
                    content: json!({}),
                    event_id: "$bootstrap".to_string(),
                    room_id: room_id.to_string(),
                    origin_server_ts: 1,
                }],
            );

        // Pages are counted where they are asked: A's session sees B's GETs.
        // The spy watches the whole prefix and counts STATE queries only: the
        // querier's key is the percent-encoded room id, which a raw room-id key
        // expression does not match.
        let gets = Arc::new(AtomicUsize::new(0));
        let counter = gets.clone();
        let _spy = sa
            .declare_queryable(format!("{prefix}/**"))
            .callback(move |q| {
                if q.key_expr().as_str().ends_with("/state") {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
            })
            .await
            .expect("spy queryable");
        // A queryable declaration reaches the mesh by gossip: probe with GETs until
        // B's queries are routed here, instead of assuming it is instant.
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while gets.load(Ordering::SeqCst) == 0 {
            let probe = sb
                .get(format!("{prefix}/{room_id}/state"))
                .timeout(Duration::from_millis(300))
                .await
                .expect("probe GET");
            while let Ok(Ok(_)) =
                tokio::time::timeout(Duration::from_millis(200), probe.recv_async()).await
            {}
            assert!(
                std::time::Instant::now() < deadline,
                "the spy queryable never became visible to B's session"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let baseline = gets.load(Ordering::SeqCst);

        // ── The real targeted pass: paging is the production loop ─────────────
        let _ = mrgd::catchup::catchup_room(
            &b,
            &sb,
            &prefix,
            None,
            room_id,
            Duration::from_secs(3),
            "state-pages-test",
            CAP,
        )
        .await;

        // ── B ends with the full projection, in more than one page ────────────
        {
            let rs_b = b.room_state.lock().expect("room_state lock B");
            let got = rs_b.get(room_id).expect("B has the room");
            for ev in &a_events {
                assert!(
                    got.iter().any(|g| g.event_type == ev.event_type
                        && g.state_key == ev.state_key
                        && g.event_id == ev.event_id),
                    "B is missing slot {}/{} ({}) after paged catch-up; it holds {} slot(s)",
                    ev.event_type,
                    ev.state_key,
                    ev.event_id,
                    got.len()
                );
            }
        }
        let pages = gets.load(Ordering::SeqCst) - baseline;
        assert!(
            pages >= 2,
            "the projection must have travelled in pages, saw {pages} GET(s)"
        );
        assert!(
            pages <= 40,
            "at most one page per slot expected, saw {pages}"
        );
        eprintln!(
            "STATE PAGES PASS: projection={} B, cap={CAP} B, slots={}, pages={pages}",
            whole.len(),
            a_events.len()
        );
    }

    // cluster:edge_node_three_way:start
    //   purpose: Validate edge-node mode (three independent nodes form a cluster).
    //            This is the Phase 1.2 gate: three nodes send events, all nodes see
    //            convergence. This proves multi-master clustering scales beyond two nodes
    //            and is essential for validating the substrate works across three deployed nodes.
    //
    //   scenario:
    //     1. Three independent Zenoh sessions (node-a, node-b, node-c) on loopback.
    //     2. Three distinct AppState instances with distinct server_names.
    //     3. Key TOFU setup: each node trusts the other two.
    //     4. Register alice@node-a, bob@node-b, charlie@node-c.
    //     5. Create room on node-a; node-b and node-c join the same room_id.
    //     6. Send from node-a, node-b, node-c; verify all nodes see all three events.
    //     7. Verify convergence time is reasonable (~200 ms, Zenoh gossip latency).
    //
    //   validation gate: after 200ms, all three nodes have all three events.
    //
    //   This test directly validates the ROADMAP Phase 1.2 gate:
    //   "power a node off for an hour, bring it back — room, membership, and media
    //   all re-converge. Until this test passes, multi-master ships with an asterisk."
    //   (Not the off/on part, but the same convergence proof across three live nodes.)
    // cluster:edge_node_three_way:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn edge_node_three_way_convergence() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        use std::time::Duration;

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/edge-node-3way");
        let room_id = "!edge-room:node-a";

        // ── Three independent Zenoh sessions (real scouting on loopback) ────────
        let [sess_a, sess_b, sess_c] = mrgd::test_util::open_mesh().await;

        // ── Three AppState instances with distinct server_names ──────────────────
        // Fully started (serve + join). EDGE_PROOF_DELAY_MS delays each node's discovery
        // subscription; cluster_join waits for it, so the test needs no sleep of its own.
        let delay_ms = std::env::var("EDGE_PROOF_DELAY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        let (state_a, state_b, state_c) = tokio::join!(
            AppState::with_cluster_started(
                started_cfg(sess_a, &prefix, "node-a").with_discovery_delay_ms(delay_ms)
            ),
            AppState::with_cluster_started(
                started_cfg(sess_b, &prefix, "node-b").with_discovery_delay_ms(delay_ms)
            ),
            AppState::with_cluster_started(
                started_cfg(sess_c, &prefix, "node-c").with_discovery_delay_ms(delay_ms)
            ),
        );

        // ── TOFU: each node trusts the other two ──────────────────────────────────
        let key_a = state_a.signer.verifying_key_bytes();
        let key_b = state_b.signer.verifying_key_bytes();
        let key_c = state_c.signer.verifying_key_bytes();

        // Node A trusts B and C
        state_a.key_store.insert("node-b", key_b);
        state_a.key_store.insert("node-c", key_c);

        // Node B trusts A and C
        state_b.key_store.insert("node-a", key_a);
        state_b.key_store.insert("node-c", key_c);

        // Node C trusts A and B
        state_c.key_store.insert("node-a", key_a);
        state_c.key_store.insert("node-b", key_b);

        // ── Build three HTTP servers ─────────────────────────────────────────────
        let server_a = TestServer::new(router(state_a.clone()));
        let server_b = TestServer::new(router(state_b.clone()));
        let server_c = TestServer::new(router(state_c.clone()));

        // A serves the cluster queryables: node-b's and node-c's acquisitions (below)
        // are answered by a targeted state pull, not by wire arrival ordering.
        assert!(
            state_a.cluster_serve().await.is_none(),
            "node-a must serve its queryables for node-b's targeted catch-up"
        );

        // ── Register alice, bob, charlie (each on their own node) ────────────────
        let (auth_a_name, auth_a_val) = register_and_bearer(&server_a, "alice").await;
        let (auth_b_name, auth_b_val) = register_and_bearer(&server_b, "bob").await;
        let (auth_c_name, auth_c_val) = register_and_bearer(&server_c, "charlie").await;

        // ── Create room on node-a ────────────────────────────────────────────────
        let create = server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({
                "room_alias_name": "edge-room",
                "preset": "public_chat",
                "visibility": "public"
            }))
            .await;
        create.assert_status_ok();

        // ── Node-b and node-c join the same room (simulating federation) ──────────
        // ensure_room_state creates the room locally; then /join adds the user to membership.
        state_b.ensure_room_state(room_id);
        state_c.ensure_room_state(room_id);

        // Alice (on node-a) joins her own room.
        server_a
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/join"))
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .await
            .assert_status_ok();

        // Bob (on node-b) joins via node-b.
        mrgd::test_util::wait_for_join_rules(&state_b, &room_id).await;
        server_b
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/join"))
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .await
            .assert_status_ok();

        // Charlie (on node-c) joins via node-c.
        mrgd::test_util::wait_for_join_rules(&state_c, &room_id).await;
        server_c
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/join"))
            .add_header(auth_c_name.clone(), auth_c_val.clone())
            .await
            .assert_status_ok();

        // ── Warm up all three nodes' Zenoh subscribers ──────────────────────────
        // Zenoh pub/sub does not replay, so we must have subscribers active BEFORE
        // the first publish. A dummy /sync on each node ensures the room's Zenoh
        // subscriber is opened.
        let _ = server_a
            .get("/_matrix/client/v3/sync")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .await;
        let _ = server_b
            .get("/_matrix/client/v3/sync")
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .await;
        let _ = server_c
            .get("/_matrix/client/v3/sync")
            .add_header(auth_c_name.clone(), auth_c_val.clone())
            .await;

        tokio::time::sleep(Duration::from_millis(50)).await;

        // ── Send from node-a ────────────────────────────────────────────────────
        server_a
            .put(&format!(
                "/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-edge-a"
            ))
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "msgtype": "m.text", "body": "from alice on node-a" }))
            .await
            .assert_status_ok();

        // ── Send from node-b ────────────────────────────────────────────────────
        server_b
            .put(&format!(
                "/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-edge-b"
            ))
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .json(&json!({ "msgtype": "m.text", "body": "from bob on node-b" }))
            .await
            .assert_status_ok();

        // ── Send from node-c ────────────────────────────────────────────────────
        server_c
            .put(&format!(
                "/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-edge-c"
            ))
            .add_header(auth_c_name.clone(), auth_c_val.clone())
            .json(&json!({ "msgtype": "m.text", "body": "from charlie on node-c" }))
            .await
            .assert_status_ok();

        // ── Wait for Zenoh gossip convergence (200 ms safety margin) ────────────
        tokio::time::sleep(Duration::from_millis(200)).await;

        // ── Verify node-a sees all three events ──────────────────────────────────
        let sync_a = server_a
            .get("/_matrix/client/v3/sync")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .await;
        sync_a.assert_status_ok();
        let body_a: Value = sync_a.json();
        let events_a = body_a["rooms"]["join"][room_id]["timeline"]["events"]
            .as_array()
            .expect("node-a must have timeline events");
        assert!(
            events_a.len() >= 3,
            "node-a must see at least 3 events (alice, bob, charlie), got {}",
            events_a.len()
        );

        // ── Verify node-b sees all three events ──────────────────────────────────
        let sync_b = server_b
            .get("/_matrix/client/v3/sync")
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .await;
        sync_b.assert_status_ok();
        let body_b: Value = sync_b.json();
        let events_b = body_b["rooms"]["join"][room_id]["timeline"]["events"]
            .as_array()
            .expect("node-b must have timeline events");
        assert!(
            events_b.len() >= 3,
            "node-b must see at least 3 events (alice, bob, charlie), got {}",
            events_b.len()
        );

        // ── Verify node-c sees all three events ──────────────────────────────────
        let sync_c = server_c
            .get("/_matrix/client/v3/sync")
            .add_header(auth_c_name.clone(), auth_c_val.clone())
            .await;
        sync_c.assert_status_ok();
        let body_c: Value = sync_c.json();
        let events_c = body_c["rooms"]["join"][room_id]["timeline"]["events"]
            .as_array()
            .expect("node-c must have timeline events");
        assert!(
            events_c.len() >= 3,
            "node-c must see at least 3 events (alice, bob, charlie), got {}",
            events_c.len()
        );

        // ── Sanity check: verify the bodies are correct ──────────────────────────
        let messages_a: Vec<String> = events_a
            .iter()
            .filter_map(|e| {
                e["content"]["body"]
                    .as_str()
                    .map(|s| s.to_string())
            })
            .collect();
        assert!(
            messages_a.iter().any(|m| m.contains("alice")),
            "node-a must see alice's message"
        );
        assert!(
            messages_a.iter().any(|m| m.contains("bob")),
            "node-a must see bob's message"
        );
        assert!(
            messages_a.iter().any(|m| m.contains("charlie")),
            "node-a must see charlie's message"
        );
    }

    // cluster:fresh_node_isolation_then_invite:start
    //   purpose: The two halves of room acquisition for a node told NOTHING about a room.
    //
    //            ISOLATION (the 942f471 regression guard): node-b's wildcard subscriber
    //            sees every sample node-a publishes on <prefix>/**, but the selective
    //            discovery gate drops out-of-set rooms before any sink or state entry
    //            could exist — so node-b holds NOTHING (no sink in list_room_ids, no
    //            room log, no state) no matter how often it drains. Wire discovery
    //            teaches a stranger nothing.
    //
    //            ACQUISITION: alice invites bob, the signed envelope rides node-b's
    //            per-node invite key, handle_invite_sample verifies it, records the
    //            room secret, subscribes and runs ONE targeted catch-up (GET
    //            <prefix>/r/<hash>/catchup) — and only then does node-b hold the room,
    //            timeline included. Discovery of a room a node should hold happens via
    //            targeted catch-up on invite / 404, never by blanket promotion.
    //   input:  none (all resources constructed in-test)
    //   output: node-b holds nothing across the isolation window; holds node-a's event
    //           after the invite receipt
    //   sideEffects: opens two real Zenoh sessions; background tokio tasks; loopback only
    // cluster:fresh_node_isolation_then_invite:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fresh_node_holds_nothing_until_invited_then_catches_up() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();

        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/discovery-test-0");

        // node-a must serve the catch-up queryable the invite receipt's targeted pull
        // asks; node-b must be fully started so its per-node invite subscriber
        // (declared in phase 1) is up before the invite is sent.
        let psk = Some("mrgd-test-psk-discovery-0".to_string());
        let state_a = AppState::with_cluster(
            ClusterConfig::new(sess_a, prefix.to_string(), "node-a".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_cluster_psk(psk.clone()),
        );
        assert!(
            state_a.cluster_serve().await.is_none(),
            "node-a must serve its queryables for node-b's targeted catch-up"
        );
        let state_b = AppState::with_cluster_started(
            ClusterConfig::new(sess_b, prefix.to_string(), "node-b".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_cluster_psk(psk.clone()),
        )
        .await;

        // TOFU both ways: the invite envelope is verified against the inviter's key,
        // and the caught-up PDUs against the same one.
        state_b
            .key_store
            .insert("node-a", state_a.signer.verifying_key_bytes());
        state_a
            .key_store
            .insert("node-b", state_b.signer.verifying_key_bytes());

        let server_a = TestServer::new(router(state_a.clone()));
        let server_b = TestServer::new(router(state_b.clone()));

        let (auth_a_name, auth_a_val) = register_and_bearer(&server_a, "alice").await;
        let (auth_b_name, auth_b_val) = register_and_bearer(&server_b, "bob").await;
        let _ = (auth_b_name, auth_b_val);

        // ── node-a creates a room and sends into it. node-b is told NOTHING. ──────
        // No ensure_room_state, no /join, no invite, no room_id handed over.
        let create: Value = server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "name": "discovery-room" }))
            .await
            .json();
        let room_id = create["room_id"]
            .as_str()
            .expect("room_id from createRoom")
            .to_string();

        // Sanity-check the globally-unique room id format while we are here.
        assert!(
            room_id.starts_with("!room_0_") && room_id.ends_with(":node-a"),
            "expected globally-unique room id !room_<seq>_<rnd>_<node>:<server>; got {room_id}"
        );

        let send_path =
            format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-discovery-0");
        let sent: Value = server_a
            .put(&send_path)
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({
                "msgtype": "m.text",
                "body":    "hello from a room node-b has never heard of"
            }))
            .await
            .json();
        let event_id = sent["event_id"].as_str().expect("event_id").to_string();

        // ── ISOLATION: the samples crossed the mesh, node-b still holds nothing ──
        // Let the publications arrive at node-b's wildcard subscriber, then drain the
        // way /sync does: the discovery gate must drop every out-of-set sample.
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
        for _ in 0..20 {
            let _ = server_b.get("/_matrix/client/v3/sync").await;
            tokio::time::sleep(tokio::time::Duration::from_millis(25)).await;
        }
        assert!(
            !state_b
                .rooms
                .lock()
                .expect("rooms lock")
                .contains_key(&room_id),
            "wire discovery taught the uninvited node a timeline: the selective \
             discovery gate did not drop the out-of-set samples (942f471)"
        );
        assert!(
            !state_b
                .room_state
                .lock()
                .expect("room_state lock")
                .contains_key(&room_id),
            "wire discovery taught the uninvited node room state (942f471)"
        );
        assert!(
            !state_b
                .cluster
                .as_ref()
                .expect("node-b has a cluster")
                .list_room_ids()
                .iter()
                .any(|r| r == &room_id),
            "wire discovery opened a sink for an out-of-set room: the discovery gate \
             must not create subscriptions for rooms the node does not hold"
        );

        // ── ACQUISITION: alice invites bob ─────────────────────────────────────────
        // The invite rides node-b's per-node key; handle_invite_sample records it,
        // subscribes and pulls the room with ONE targeted catch-up.
        let invite = server_a
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/invite"))
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "user_id": "@bob:node-b" }))
            .await;
        invite.assert_status_ok();

        let mut found = false;
        for _ in 0..200 {
            let _ = server_b.get("/_matrix/client/v3/sync").await;
            if state_b
                .rooms
                .lock()
                .expect("rooms lock")
                .get(&room_id)
                .is_some_and(|log| log.ordered().iter().any(|p| p.event_id == event_id))
            {
                found = true;
                break;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        }
        assert!(
            found,
            "node-b never acquired {room_id} / event {event_id} through the invite: \
             the invite-key delivery, the invite receipt or the targeted catch-up \
             is not wired up"
        );
    }

    // cluster:invite_before_register_redelivery:start
    //   purpose: The class the 751i gate hit: an invite published while the invitee
    //            user does not exist yet on its node. The receiver drops the sample
    //            (is_local_user=false) instead of refusing it to the publisher, so
    //            the only recovery is the publisher's bounded republish schedule
    //            outliving the registration gate. This guard invites FIRST, lets the
    //            short attempts go by, registers the invitee, and requires the invite
    //            to land with no second invite and no restart.
    //   input:  none (all resources constructed in-test)
    //   output: node-b holds node-a's room and event after bob registers
    //   sideEffects: opens two real Zenoh sessions; background tokio tasks; loopback only
    // cluster:invite_before_register_redelivery:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invite_published_before_register_is_delivered_after() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();

        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/invite-pre-register-0");

        // node-a serves the catch-up queryable the invite receipt asks; node-b is
        // fully started so its per-node invite subscriber is up before the invite.
        let psk = Some("mrgd-test-psk-invite-pre-register-0".to_string());
        let state_a = AppState::with_cluster(
            ClusterConfig::new(sess_a, prefix.to_string(), "node-a".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_cluster_psk(psk.clone()),
        );
        assert!(
            state_a.cluster_serve().await.is_none(),
            "node-a must serve its queryables for node-b's targeted catch-up"
        );
        let state_b = AppState::with_cluster_started(
            ClusterConfig::new(sess_b, prefix.to_string(), "node-b".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_cluster_psk(psk.clone()),
        )
        .await;

        // TOFU both ways: the invite envelope is verified against the inviter's key,
        // and the caught-up PDUs against the same one.
        state_b
            .key_store
            .insert("node-a", state_a.signer.verifying_key_bytes());
        state_a
            .key_store
            .insert("node-b", state_b.signer.verifying_key_bytes());

        let server_a = TestServer::new(router(state_a.clone()));
        let server_b = TestServer::new(router(state_b.clone()));

        // Only alice exists: bob is registered LATER, after the invite went out.
        let (auth_a_name, auth_a_val) = register_and_bearer(&server_a, "alice").await;

        let create: Value = server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "name": "invite-before-register-room" }))
            .await
            .json();
        let room_id = create["room_id"]
            .as_str()
            .expect("room_id from createRoom")
            .to_string();

        let sent: Value = server_a
            .put(&format!(
                "/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-pre-register-0"
            ))
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "msgtype": "m.text", "body": "held for a user not yet registered" }))
            .await
            .json();
        let event_id = sent["event_id"].as_str().expect("event_id").to_string();

        // ── INVITE FIRST: @bob:node-b exists nowhere yet ─────────────────────────
        let invite = server_a
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/invite"))
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "user_id": "@bob:node-b" }))
            .await;
        invite.assert_status_ok();

        // Let the first short republish attempts go by while bob still does not
        // exist: a schedule that stops early is exactly the regression this guards.
        tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;

        // ── REGISTER AFTER: the user appears; the publisher's later attempts land ─
        let _ = register_and_bearer(&server_b, "bob").await;

        let mut found = false;
        for _ in 0..300 {
            let _ = server_b.get("/_matrix/client/v3/sync").await;
            let holds = state_b
                .rooms
                .lock()
                .expect("rooms lock")
                .get(&room_id)
                .is_some_and(|log| log.ordered().iter().any(|p| p.event_id == event_id));
            if holds {
                found = true;
                break;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
        }
        assert!(
            found,
            "node-b never acquired {room_id} / event {event_id} after bob registered: \
             the invite publisher's republish schedule does not outlive the \
             registration gate (invite published before the user existed)"
        );
    }

    // cluster:invite_carriers_pull_delta_over_mapped_ends:start
    //   purpose: An invite that CARRIES the inviter's carrier table is enough for the
    //            invitee to reach the inviter: the table names the inviter's loopback
    //            stub, the invitee maps it with its OWN node id (connect, since it is a
    //            foreign id), opens that one session and pulls the room over it. The
    //            invitee's master session is deliberately NOT linked to the inviter, so a
    //            delta that arrives can only have come over the invite-carried carrier.
    //   input:  none — two real Zenoh sessions on loopback (A listening on a stub, B with
    //           no endpoints), one room/event on A, a hand-built signed invite
    //   output: handle_invite_sample accepts the invite and the event lands in B's RoomLog
    //   sideEffects: opens a second session on B (the mapped carrier ends), one catch-up
    //                query, background sink tasks; loopback only
    // cluster:invite_carriers_pull_delta_over_mapped_ends:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invite_carriers_pull_delta_over_mapped_ends() {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};

        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();

        // A listens on a plain tcp/ stub; retry the bind because "free at the probe" is
        // not "free at the bind".
        let mut listener = None;
        for _ in 0..5 {
            let port = mrgd::test_util::free_loopback_port();
            let mut cfg = zenoh::Config::default();
            cfg.insert_json5("listen/endpoints", &format!("[\"tcp/127.0.0.1:{port}\"]"))
                .unwrap();
            cfg.insert_json5("scouting/multicast/enabled", "false").unwrap();
            cfg.insert_json5("scouting/gossip/enabled", "false").unwrap();
            match zenoh::open(cfg).await {
                Ok(session) => {
                    listener = Some((port, session));
                    break;
                }
                Err(e) => eprintln!("stub listener: port {port} taken between probe and bind ({e})"),
            }
        }
        let (stub_port, sess_a) = listener.expect("stub listener must open on some free port");

        // B's master session has no endpoints at all: it cannot reach A.
        let mut cfg_b = zenoh::Config::default();
        cfg_b.insert_json5("listen/endpoints", "[]").unwrap();
        cfg_b.insert_json5("scouting/multicast/enabled", "false").unwrap();
        cfg_b.insert_json5("scouting/gossip/enabled", "false").unwrap();
        let sess_b = zenoh::open(cfg_b).await.expect("isolated session opens");

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/invite-carriers-0");
        let psk = Some("mrgd-test-psk-invite-carriers-0".to_string());

        let state_a = AppState::with_cluster(
            ClusterConfig::new(sess_a, prefix.to_string(), "node-a".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_node_id("node-a".to_string())
                .with_cluster_psk(psk.clone()),
        );
        assert!(
            state_a.cluster_serve().await.is_none(),
            "node-a must serve the catch-up queryable the invite receipt asks"
        );
        let state_b = AppState::with_cluster(
            ClusterConfig::new(sess_b, prefix.to_string(), "node-b".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_node_id("node-b".to_string())
                .with_cluster_psk(psk.clone()),
        );
        state_a
            .key_store
            .insert("node-b", state_b.signer.verifying_key_bytes());
        state_b
            .key_store
            .insert("node-a", state_a.signer.verifying_key_bytes());

        let server_a = TestServer::new(router(state_a.clone()));
        let server_b = TestServer::new(router(state_b.clone()));
        let (auth_a_name, auth_a_val) = register_and_bearer(&server_a, "alice").await;
        let _ = register_and_bearer(&server_b, "bob").await;

        let create: Value = server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "name": "invite-carriers-room" }))
            .await
            .json();
        let room_id = create["room_id"]
            .as_str()
            .expect("room_id from createRoom")
            .to_string();
        let sent: Value = server_a
            .put(&format!(
                "/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-invite-carriers-0"
            ))
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "msgtype": "m.text", "body": "over the invite carrier" }))
            .await
            .json();
        let event_id = sent["event_id"].as_str().expect("event_id").to_string();

        let secret = state_a
            .cluster
            .as_ref()
            .expect("node-a is clustered")
            .room_secret(&room_id)
            .expect("node-a holds the room secret");

        // The inviter's carrier table: its stub listener, keyed by its own node id. The
        // invitee (node-b) maps it and, since node-a is foreign, dials it.
        let carriers = mrgd::carriers::parse_carriers(&format!(
            r#"[{{"kind":"stub","addr":"127.0.0.1:{stub_port}","node_id":"node-a","pub":"AAA"}}]"#
        ))
        .expect("carrier table parses");
        let body = mrgd::node_invite::InviteBody {
            v: 1,
            room_id: room_id.clone(),
            relays: Vec::new(),
            carriers,
            room_secret: URL_SAFE_NO_PAD.encode(&secret),
            invited_user: "@bob:node-b".to_string(),
            inviter: "node-a".to_string(),
            ts: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0),
        };
        let sig = URL_SAFE_NO_PAD.encode(
            &state_a
                .signer
                .sign(&serde_json::to_vec(&body).expect("body serialises")),
        );
        let wire = serde_json::to_vec(&mrgd::node_invite::InviteEnvelope { body, sig })
            .expect("envelope serialises");

        let accepted = mrgd::node_invite::handle_invite_sample(
            &state_b,
            &prefix,
            "test/invite-key",
            wire,
        )
        .await;
        assert!(
            accepted,
            "the invitee refused an invite carrying a usable carrier table"
        );

        let mut found = false;
        for _ in 0..200 {
            if state_b
                .rooms
                .lock()
                .expect("rooms lock")
                .get(&room_id)
                .is_some_and(|log| log.ordered().iter().any(|p| p.event_id == event_id))
            {
                found = true;
                break;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        }
        assert!(
            found,
            "the invite-carried carrier did not deliver the delta: the mapped ends were \
             not used for the targeted catch-up"
        );
    }

    // cluster:catchup_reregister_dropped_hash:start
    //   purpose: A targeted "<prefix>/r/<hash>/catchup" query is answered while the hash
    //            is registered; after the substrate drops the ClusterState secret/hash
    //            mapping (drop_if_unreferenced) while the AppState secret map retains it,
    //            the queryable re-registers the hash and still answers instead of
    //            returning only the empty 4-byte sentinel (querier counts replies=0).
    //   input:  none — two real Zenoh sessions on loopback; one room/event over HTTP on A
    //   output: baseline GET gets a non-empty delta; after the drop the GET still does
    //           and hash_to_room is repopulated
    //   sideEffects: two Zenoh sessions and queryable tasks; one room/event on node A
    // cluster:catchup_reregister_dropped_hash:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn catchup_queryable_re_registers_dropped_hash() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();

        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/catchup-rereg-0");
        let psk = Some("mrgd-test-psk-catchup-rereg-0".to_string());

        let state_a = AppState::with_cluster(
            ClusterConfig::new(sess_a, prefix.to_string(), "node-a".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_cluster_psk(psk.clone()),
        );
        assert!(
            state_a.cluster_serve().await.is_none(),
            "node-a must serve its catch-up queryables"
        );
        let state_b = AppState::with_cluster_started(
            ClusterConfig::new(sess_b, prefix.to_string(), "node-b".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_cluster_psk(psk),
        )
        .await;

        // TOFU both ways, as the invite catch-up harness does: caught-up PDUs are
        // verified against the peer signing key.
        state_b
            .key_store
            .insert("node-a", state_a.signer.verifying_key_bytes());
        state_a
            .key_store
            .insert("node-b", state_b.signer.verifying_key_bytes());

        let server_a = TestServer::new(router(state_a.clone()));
        let (auth_name, auth_val) = register_and_bearer(&server_a, "alice").await;

        let create: Value = server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(auth_name.clone(), auth_val.clone())
            .json(&json!({ "name": "catchup-rereg-room" }))
            .await
            .json();
        let room_id = create["room_id"]
            .as_str()
            .expect("room_id from createRoom")
            .to_string();

        let send_path =
            format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-rereg-0");
        let sent: Value = server_a
            .put(&send_path)
            .add_header(auth_name, auth_val)
            .json(&json!({ "msgtype": "m.text", "body": "catchup rereg guard" }))
            .await
            .json();
        sent["event_id"].as_str().expect("event_id from send");

        let cluster_a = state_a.cluster.as_ref().expect("cluster on node-a");
        let secret = state_a
            .room_secrets
            .lock()
            .expect("app secrets")
            .get(&room_id)
            .cloned()
            .or_else(|| cluster_a.room_secret(&room_id))
            .expect("room secret registered on node-a");
        let hash = mrgd::substrate::keyexpr::room_hash(&secret, &room_id);
        let catchup_key = format!("{prefix}/r/{hash}/catchup");

        // Baseline: a registered hash makes the queryable answer with a usable delta.
        let querier_b = state_b
            .cluster
            .as_ref()
            .expect("cluster on node-b")
            .session();
        assert!(
            catchup_delta_reply(&querier_b, &catchup_key).await,
            "registered room hash must yield a usable catch-up reply (replies>0)"
        );

        // The substrate cleanup drops the ClusterState mapping while the AppState
        // secret (create/invite/persist) survives — the split-brain the live probe hit.
        assert!(
            cluster_a.drop_if_unreferenced(&room_id, false, false),
            "drop_if_unreferenced reports the unreferenced room was dropped"
        );
        assert!(
            cluster_a.room_id_for_hash(&hash).is_none(),
            "precondition: hash_to_room lost the mapping after the drop"
        );
        assert!(
            state_a
                .room_secrets
                .lock()
                .expect("app secrets")
                .contains_key(&room_id),
            "AppState secret map retains the secret the queryable re-registers from"
        );

        // The serve path re-registers from the retained secret and answers again.
        assert!(
            catchup_delta_reply(&querier_b, &catchup_key).await,
            "after the substrate drop the queryable must re-register the room hash and \
             answer the targeted catch-up instead of only the empty sentinel"
        );
        assert!(
            cluster_a.room_id_for_hash(&hash).is_some(),
            "the serving path repopulated hash_to_room"
        );
    }

    // catchup_delta_reply:start
    //   purpose: GET one concrete catch-up key from a remote session and report whether
    //            any reply carried a usable catch-up payload: a non-empty history delta
    //            or a state JSON reply. The empty 4-byte sentinel and an unreachable
    //            queryable both count as no usable reply.
    //   input:  session — the querier Zenoh session; key — "<prefix>/r/<hash>/catchup"
    //   output: true when at least one reply is a delta with PDUs or a state JSON body
    //   sideEffects: none beyond the Zenoh GET; bounded retries for queryable warm-up
    // catchup_delta_reply:end
    async fn catchup_delta_reply(session: &zenoh::Session, key: &str) -> bool {
        let timeout = std::time::Duration::from_secs(2);
        for attempt in 0..8u32 {
            eprintln!("REREG_GUARD attempt {attempt} GET {key}");
            let Ok(replies) = session.get(key).timeout(timeout).await else {
                eprintln!("REREG_GUARD get error/timeout");
                tokio::time::sleep(std::time::Duration::from_millis(120)).await;
                continue;
            };
            let mut usable = false;
            let mut count = 0usize;
            while let Ok(Ok(reply)) =
                tokio::time::timeout(timeout, replies.recv_async()).await
            {
                let Ok(sample) = reply.result() else {
                    eprintln!("REREG_GUARD reply result error");
                    continue;
                };
                let bytes = sample.payload().to_bytes();
                count += 1;
                let is_delta = mrgd::substrate::matrix_events::delta_from_bytes(&bytes)
                    .map(|d| !d.pdus.is_empty())
                    .unwrap_or(false);
                let is_state =
                    serde_json::from_slice::<serde_json::Value>(&bytes).is_ok();
                eprintln!(
                    "REREG_GUARD reply #{count} len={} delta={is_delta} json={is_state}",
                    bytes.len()
                );
                if is_delta || is_state {
                    usable = true;
                }
            }
            eprintln!("REREG_GUARD attempt {attempt}: replies={count} usable={usable}");
            if usable {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        }
        false
    }

    // cluster:state_only_room_isolation_then_invite:start
    //   purpose: The state-only twin of the fresh-node test: a room whose ONLY Zenoh
    //            traffic while uninvited is its very first publication (createRoom's
    //            state delta on the room's selective prefix). node-b sees that sample on
    //            its wildcard subscriber and must still hold NOTHING — no sink, no
    //            state — because the discovery gate drops out-of-set rooms before any
    //            entry could exist. Acquisition is the invite path: the envelope is
    //            recorded, node-b subscribes, and ONE targeted catch-up brings the
    //            room's STATE (m.room.create included) through the state reply of the
    //            <prefix>/r/<hash>/catchup channel — the room never had a timeline
    //            event at all.
    //   input:  none
    //   output: node-b holds nothing across the isolation window; m.room.create present
    //           in node-b's room_state after the invite receipt
    //   sideEffects: two real Zenoh sessions; loopback only
    // cluster:state_only_room_isolation_then_invite:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn state_only_room_holds_nothing_until_invited_then_catches_up_state() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();

        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/discovery-test-1");

        // node-a serves the catch-up queryable the invite receipt asks; node-b is
        // fully started so its invite subscriber is up before the invite is sent.
        let psk = Some("mrgd-test-psk-discovery-1".to_string());
        let state_a = AppState::with_cluster(
            ClusterConfig::new(sess_a, prefix.to_string(), "node-a".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_cluster_psk(psk.clone()),
        );
        assert!(
            state_a.cluster_serve().await.is_none(),
            "node-a must serve its queryables for node-b's targeted catch-up"
        );
        let state_b = AppState::with_cluster_started(
            ClusterConfig::new(sess_b, prefix.to_string(), "node-b".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_cluster_psk(psk.clone()),
        )
        .await;

        state_b
            .key_store
            .insert("node-a", state_a.signer.verifying_key_bytes());
        state_a
            .key_store
            .insert("node-b", state_b.signer.verifying_key_bytes());

        let server_a = TestServer::new(router(state_a.clone()));
        let server_b = TestServer::new(router(state_b.clone()));

        let (auth_a_name, auth_a_val) = register_and_bearer(&server_a, "alice").await;
        let (auth_b_name, auth_b_val) = register_and_bearer(&server_b, "bob").await;
        let _ = (auth_b_name, auth_b_val);

        // node-a creates a room and sends NOTHING. One publication, on the state channel.
        let create: Value = server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "name": "state-only-room" }))
            .await
            .json();
        let room_id = create["room_id"]
            .as_str()
            .expect("room_id from createRoom")
            .to_string();

        // ISOLATION: the single state sample crossed the mesh; the discovery gate must
        // have dropped it and nothing else may have created the room on node-b.
        tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
        for _ in 0..20 {
            let _ = server_b.get("/_matrix/client/v3/sync").await;
            tokio::time::sleep(tokio::time::Duration::from_millis(25)).await;
        }
        assert!(
            !state_b
                .rooms
                .lock()
                .expect("rooms lock")
                .contains_key(&room_id),
            "wire discovery taught the uninvited node a room log (942f471)"
        );
        assert!(
            !state_b
                .room_state
                .lock()
                .expect("room_state lock")
                .contains_key(&room_id),
            "the state-only first publication was stored on the uninvited node: \
             the selective discovery gate did not drop it (942f471)"
        );
        assert!(
            !state_b
                .cluster
                .as_ref()
                .expect("node-b has a cluster")
                .list_room_ids()
                .iter()
                .any(|r| r == &room_id),
            "wire discovery opened a sink for an out-of-set state-only room"
        );

        // ACQUISITION: the invite receipt's targeted catch-up is what brings the state,
        // through the state reply of the catch-up channel — the room has no timeline.
        let invite = server_a
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/invite"))
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "user_id": "@bob:node-b" }))
            .await;
        invite.assert_status_ok();

        let mut found = false;
        for _ in 0..200 {
            let _ = server_b.get("/_matrix/client/v3/sync").await;
            // The guard must not live across the sleep below: this runtime has 2
            // workers, and the invite receipt (catchup_pass::room_fingerprints) and
            // the wildcard sample handler (selective_in_set) block on this same
            // std Mutex. With the guard held across the await, both workers block
            // synchronously, the timer driver never gets parked, the sleep never
            // fires, and the mutex is never released — a permanent deadlock.
            let learned = {
                let rs_b = state_b.room_state.lock().expect("room_state lock");
                rs_b.get(&room_id).is_some_and(|events| {
                    events.iter().any(|e| e.event_type == "m.room.create")
                })
            };
            if learned {
                found = true;
                break;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
        }
        assert!(
            found,
            "node-b never learned the state of {room_id} through the invite: the state \
             reply of the targeted catch-up (merge_state_catchup gate) is not wired up, \
             or the invite receipt did not run it"
        );
    }

    // cluster:catchup_key_parsing:start
    //   purpose: ClusterState::room_from_key is what lets a node name a room it has
    //            never heard of — it reads the room_id off a catch-up REPLY key. If it
    //            mis-parses, a discovered room is silently dropped, so pin the shapes.
    //   input:  none (pure function)
    //   output: assertions on accepted and rejected key shapes
    // cluster:catchup_key_parsing:end
    #[test]
    fn catchup_key_parsing() {
        use mrgd::state::ClusterState;
        let prefix = "mrgd/matrix/room";

        // The shape a queryable actually replies with, room_id included verbatim.
        assert_eq!(
            ClusterState::room_from_key(
                "mrgd/matrix/room/!abc_1f2e3d4c_node-a:localhost/history",
                prefix,
                "history"
            ),
            Some("!abc_1f2e3d4c_node-a:localhost".to_string()),
            "a room_id may contain '!' ':' '_' '-' and must survive round-tripping"
        );
        assert_eq!(
            ClusterState::room_from_key("mrgd/matrix/room/!r:localhost/state", prefix, "state"),
            Some("!r:localhost".to_string())
        );

        // Wildcards come back as the literal segment; the caller decides what they mean.
        assert_eq!(
            ClusterState::room_from_key("mrgd/matrix/room/*/state", prefix, "state"),
            Some("*".to_string())
        );

        // A key that arrives percent-encoded decodes back to the raw room_id: the
        // serving side compares against its own map, which stores raw ids.
        assert_eq!(
            ClusterState::room_from_key(
                "mrgd/matrix/room/%21%23seed433-chatlong%3Alocalhost/history",
                prefix,
                "history"
            ),
            Some("!#seed433-chatlong:localhost".to_string()),
            "an encoded room segment must decode to the raw room_id it came from"
        );

        // Rejected shapes.
        assert_eq!(
            ClusterState::room_from_key("mrgd/matrix/room/!r:localhost/state", prefix, "history"),
            None,
            "the state channel must not be read as history"
        );
        assert_eq!(
            ClusterState::room_from_key("other/prefix/!r:localhost/state", prefix, "state"),
            None,
            "a key from a different cluster prefix is not ours"
        );
        assert_eq!(
            ClusterState::room_from_key("mrgd/matrix/room/a/b/state", prefix, "state"),
            None,
            "a room_id is exactly one chunk — 'a/b' is a different key layout"
        );
        assert_eq!(
            ClusterState::room_from_key("mrgd/matrix/room//state", prefix, "state"),
            None,
            "empty room_id"
        );
    }

    // cluster:catchup_wildcard_query_scope:start
    //   purpose: ClusterState::rooms_for_query decides what a catch-up queryable answers.
    //            The wildcard case is the fix: it is evaluated against live state, so a
    //            room created after this node started is still served. Per-room
    //            queryables declared from a startup snapshot could not do that.
    //   input:  none (pure function)
    //   output: assertions on wildcard, concrete-hit, concrete-miss and malformed keys
    // cluster:catchup_wildcard_query_scope:end
    #[test]
    fn catchup_wildcard_query_scope() {
        use mrgd::state::ClusterState;
        let prefix = "mrgd/matrix/room";
        let local = || vec!["!a:localhost".to_string(), "!b:localhost".to_string()];

        // Wildcard: everything this node has, whenever it was created.
        assert_eq!(
            ClusterState::rooms_for_query("mrgd/matrix/room/*/history", prefix, "history", local()),
            local(),
            "a wildcard query must be answered for every locally-known room"
        );

        // Concrete and known: just that room.
        assert_eq!(
            ClusterState::rooms_for_query(
                "mrgd/matrix/room/!b:localhost/history",
                prefix,
                "history",
                local()
            ),
            vec!["!b:localhost".to_string()]
        );

        // Concrete and unknown: nothing — do not invent a reply for a room we lack.
        assert!(ClusterState::rooms_for_query(
            "mrgd/matrix/room/!zz:localhost/history",
            prefix,
            "history",
            local()
        )
        .is_empty());

        // Unparseable: answer generously. The reply key names the room, so a querier
        // can always tell what it got; staying silent would just stall convergence.
        assert_eq!(
            ClusterState::rooms_for_query("garbage", prefix, "history", local()),
            local()
        );
    }

    // cluster:catchup_room_created_after_startup:start
    //   purpose: Prove the seam between discovery and catch-up is closed: a node
    //            recovers a room that was created on a peer AFTER that peer started,
    //            and that has produced no live traffic since.
    //
    //            This is the case neither half used to cover. Startup catch-up asked
    //            only about rooms it already knew, and the peer only ever declared
    //            queryables for rooms present in its own startup replay — so a room
    //            created later was not served to anyone, whatever the querier asked.
    //            Live discovery does not help either: there is no traffic to observe.
    //
    //            Node A declares ONE wildcard state queryable, backed by the real
    //            ClusterState::rooms_for_query, and only THEN creates the room. Node B
    //            starts empty, is never told the room_id, and issues one wildcard GET,
    //            naming what comes back with the real ClusterState::room_from_key.
    //
    //            Caveat, same as state_queryable_catchup: the Zenoh plumbing is
    //            mirrored from main.rs rather than called, because it lives in the
    //            binary. The two decision functions are the production ones.
    //
    //   input:  none (all resources constructed in-test)
    //   output: node B holds the room's state, keyed by a room_id it learned from the
    //           reply itself
    // cluster:catchup_room_created_after_startup:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn catchup_room_created_after_startup() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        use mrgd::routes::room_state::StateCatchupMsg;
        use mrgd::state::{ClusterState, StateEvent};
        use serde_json::json;
        use std::time::Duration;

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/wildcard-catchup-test");
        let room_id = "!created-after-startup:node-a";

        let [sess_root] = mrgd::test_util::open_mesh().await;
        let sess_b = sess_root.clone();

        // ── Node A: running, and at this point knows no rooms at all ──────────
        let state_a = AppState::new();
        assert!(
            state_a
                .room_state
                .lock()
                .expect("room_state lock A")
                .is_empty(),
            "precondition: node A must start with no rooms, so the room below is \
             unambiguously created after its queryable exists"
        );

        // ── Node A: one wildcard state queryable, declared BEFORE the room ────
        let state_wild = format!("{prefix}/*/state");
        let qable = sess_root
            .declare_queryable(&state_wild)
            .await
            .expect("declare wildcard state queryable");
        let handler = qable.handler().clone();
        let state_for_qable = state_a.clone();
        let prefix_for_qable = prefix.to_string();
        let _qable_task = tokio::spawn(async move {
            while let Ok(query) = handler.recv_async().await {
                let known: Vec<String> = {
                    let rs = state_for_qable
                        .room_state
                        .lock()
                        .expect("room_state qable lock");
                    rs.keys().cloned().collect()
                };
                let wanted = ClusterState::rooms_for_query(
                    query.key_expr().as_str(),
                    &prefix_for_qable,
                    "state",
                    known,
                );
                for rid in wanted {
                    let bytes = {
                        let rs = state_for_qable
                            .room_state
                            .lock()
                            .expect("room_state qable lock");
                        match rs.get(&rid) {
                            Some(events) => {
                                let msg: StateCatchupMsg = events.into();
                                serde_json::to_vec(&msg).unwrap_or_default()
                            }
                            None => Vec::new(),
                        }
                    };
                    let reply_key = format!("{prefix_for_qable}/{rid}/state");
                    let _ = query.reply(&reply_key, bytes).await;
                }
            }
        });

        // ── Only NOW does the room exist on node A ────────────────────────────
        state_a.ensure_room_state(room_id);
        {
            let name_ev = StateEvent {
                event_type: "m.room.name".to_string(),
                state_key: String::new(),
                sender: "@alice:node-a".to_string(),
                content: json!({"name": "Created After Startup"}),
                event_id: "$after-startup-name".to_string(),
                room_id: room_id.to_string(),
                origin_server_ts: 1000,
            };
            let mut rs = state_a.room_state.lock().expect("room_state lock A");
            rs.insert(room_id.to_string(), vec![name_ev]);
        }

        // ── Node B: empty, and never told the room_id ─────────────────────────
        let state_b = AppState::new();
        assert!(
            !state_b
                .room_state
                .lock()
                .expect("room_state lock B")
                .contains_key(room_id),
            "precondition: node B must not already know {room_id}"
        );

        let replies = sess_b
            .get(&state_wild)
            .timeout(Duration::from_secs(3))
            .await
            .expect("wildcard GET");

        let mut learned: Vec<String> = Vec::new();
        while let Ok(Ok(reply)) =
            tokio::time::timeout(Duration::from_secs(3), replies.recv_async()).await
        {
            let sample = match reply.result() {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("wildcard catch-up reply error: {e}");
                    continue;
                }
            };
            // The room names itself here — B had no way to know it otherwise.
            let reply_key = sample.key_expr().as_str().to_string();
            let Some(rid) = ClusterState::room_from_key(&reply_key, &prefix, "state") else {
                continue;
            };
            let bytes = sample.payload().to_bytes();
            if bytes.is_empty() {
                continue;
            }
            let msg: StateCatchupMsg = serde_json::from_slice(&bytes).expect("parse");
            for ev in msg.into_events() {
                state_b
                    .apply_remote_state_event(ev)
                    .expect("apply_remote_state_event B");
            }
            learned.push(rid.to_string());
        }

        assert!(
            learned.iter().any(|r| r == room_id),
            "node B never learned {room_id}. It was created after node A's queryable \
             was declared, so this fails if rooms_for_query stops answering wildcards \
             from live state, or if room_from_key cannot name a room from a reply key. \
             Learned: {learned:?}"
        );

        let rs_b = state_b.room_state.lock().expect("room_state lock B");
        let events = rs_b
            .get(room_id)
            .unwrap_or_else(|| panic!("node B has no state for {room_id}"));
        assert!(
            events
                .iter()
                .any(|e| e.event_type == "m.room.name"
                    && e.content.get("name").and_then(|v| v.as_str())
                        == Some("Created After Startup")),
            "node B learned the room_id but not its state: {events:?}"
        );
    }
    // cluster:late_handshake_converges_on_the_clock:start
    //   purpose: The order of events that left a node empty forever, on a real mesh.
    //            Node-1 runs its startup pass while it has NO peer and finds nothing;
    //            node-2 connects only afterwards and declares the catch-up queryable
    //            that holds a room. The re-query loop takes its peer baseline AFTER that
    //            handshake, so `peer_grew` is false from then on, and with no local write
    //            no room is dirty — the only thing that can still ask for that room is
    //            the interval clock. Before the fix the planner skipped every poll and
    //            node-1 never learned the room, with nothing in any log saying a
    //            convergence was lost. Both halves are asserted: a skip BEFORE the
    //            interval (the clock is not "ask every poll") and the wildcard plus a
    //            converged node after it.
    //            Like catchup_room_created_after_startup, the pass itself is mirrored from
    //            main.rs rather than called, because it lives in the binary. The planner
    //            and the wildcard GET are the production ones.
    //   input:  none (all resources constructed in-test)
    //   output: node-1 holds the room's state, keyed by a room_id it learned from the
    //           reply itself; prints the room count the startup pass found and the poll
    //           at which the clock fired
    //   sideEffects: binds two loopback ports for the sessions' lifetime
    // cluster:late_handshake_converges_on_the_clock:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn late_handshake_converges_on_the_clock() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        use mrgd::requery_backoff::{PassPlanner, PassScope, PollTick};
        use mrgd::routes::room_state::StateCatchupMsg;
        use mrgd::state::{ClusterState, StateEvent};
        use serde_json::json;
        use std::time::Duration;

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/late-handshake-test");
        let room_id = "!late-handshake:node-b";
        let state_wild = format!("{prefix}/*/state");

        // ── Node-1 alone: its startup pass has no peer to ask ─────────────────────
        let addr_1 = mrgd::test_util::free_loopback_addr();
        let sess_1 = mrgd::test_util::open_at(&addr_1, &[]).await;
        let state_1 = AppState::new();
        let startup = sess_1
            .get(&state_wild)
            .timeout(Duration::from_secs(3))
            .await
            .expect("startup wildcard GET");
        let mut startup_rooms = 0usize;
        while let Ok(Ok(reply)) =
            tokio::time::timeout(Duration::from_millis(500), startup.recv_async()).await
        {
            if reply.result().is_ok() {
                startup_rooms += 1;
            }
        }
        assert_eq!(
            startup_rooms, 0,
            "the startup pass had no peer to ask, so it found nothing — that is the state \
             the next steps start from"
        );

        // ── Node-2 connects only now: the handshake is late ───────────────────────
        let addr_2 = mrgd::test_util::free_loopback_addr();
        let sess_2 = mrgd::test_util::open_at(&addr_2, &[addr_1.clone()]).await;
        let mut handshaken = false;
        for _ in 0..50 {
            let peers: std::collections::HashSet<_> = sess_1.info().peers_zid().await.collect();
            if !peers.is_empty() {
                handshaken = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(handshaken, "the late handshake never landed on node-1");

        let state_2 = AppState::new();
        state_2.ensure_room_state(room_id);
        {
            let name_ev = StateEvent {
                event_type: "m.room.name".to_string(),
                state_key: String::new(),
                sender: "@bob:node-b".to_string(),
                content: json!({"name": "Late Handshake"}),
                event_id: "$late-handshake-name".to_string(),
                room_id: room_id.to_string(),
                origin_server_ts: 2000,
            };
            let mut rs = state_2.room_state.lock().expect("room_state lock node-2");
            rs.insert(room_id.to_string(), vec![name_ev]);
        }
        let qable = sess_2
            .declare_queryable(&state_wild)
            .await
            .expect("declare wildcard state queryable");
        let handler = qable.handler().clone();
        let prefix_for_qable = prefix.to_string();
        // Give the queryable declaration a moment to propagate before node-1 asks, which
        // is exactly what production does and this test used to skip: src/main.rs, in the
        // startup catch-up gate, breaks out of its peer/key wait only after
        // `peers_seen && have_peer_key` and then sleeps 200 ms with the comment "give
        // queryable declarations a moment to propagate before querying them". Being a
        // PEER is not being a QUERIER: node-2 declares this queryable after the handshake,
        // and until that declaration reaches node-1's session its wildcard GET is routed to
        // nobody and zenoh ends the reply stream with zero replies. The wait below is
        // production's own number, not a guess: measured over 8 runs of this test in
        // isolation, the first reply arrives 2-6 ms after declare_queryable (median 2 ms),
        // and in one loaded run the query was only answered on the fifth attempt.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let _qable_task = tokio::spawn(async move {
            while let Ok(query) = handler.recv_async().await {
                let known: Vec<String> = {
                    let rs = state_2.room_state.lock().expect("room_state qable lock");
                    rs.keys().cloned().collect()
                };
                for rid in ClusterState::rooms_for_query(
                    query.key_expr().as_str(),
                    &prefix_for_qable,
                    "state",
                    known,
                ) {
                    let bytes = {
                        let rs = state_2.room_state.lock().expect("room_state qable lock");
                        match rs.get(&rid) {
                            Some(events) => {
                                let msg: StateCatchupMsg = events.into();
                                serde_json::to_vec(&msg).unwrap_or_default()
                            }
                            None => Vec::new(),
                        }
                    };
                    let reply_key = format!("{prefix_for_qable}/{rid}/state");
                    let _ = query.reply(&reply_key, bytes).await;
                }
            }
        });

        // ── The loop's baseline: node-2 is already a peer, so peer_grew is false ──
        let peers: std::collections::HashSet<_> = sess_1.info().peers_zid().await.collect();
        assert!(
            !peers.is_empty(),
            "precondition: the handshake is in the baseline the loop would take"
        );
        let dirty: Vec<String> = Vec::new();

        const POLL: Duration = Duration::from_secs(5);
        const INTERVAL: Duration = Duration::from_secs(20);
        let mut planner = PassPlanner::new(INTERVAL);
        let tick = || PollTick {
            poll: POLL,
            peer_grew: false,
            backstop_delay: INTERVAL,
            dirty: &dirty,
        };

        // Before the interval an idle node asks nothing at all.
        for i in 0..3 {
            let plan = planner.plan(tick());
            assert!(
                !plan.execute,
                "poll {i}: nothing moved and the interval has not elapsed — asking here \
                 would turn the clock into a per-poll query"
            );
        }

        // At the interval the wildcard is due — with no pass ever executed.
        let mut due_at = None;
        for i in 3..12 {
            let plan = planner.plan(tick());
            if plan.execute {
                assert_eq!(
                    plan.scope,
                    PassScope::Full,
                    "the clock buys a wildcard, not a targeted pass"
                );
                assert!(plan.full_due, "the pass came from the clock");
                due_at = Some(i);
                break;
            }
        }
        let due_at = due_at.unwrap_or_else(|| {
            panic!(
                "the interval clock never fired a wildcard: node-1 has a peer holding a \
                 room and would stay empty forever, with nothing in any log"
            )
        });

        // ── The wildcard pass itself: node-1 asks for everything and converges ────
        //   One wildcard per interval is what production does, so the test is allowed
        //   as many passes as convergence takes — bounded, and the number is printed
        //   rather than assumed to be one. A single GET here would be a race with the
        //   queryable's propagation across sessions, not a property of the fix.
        const MAX_PASSES: usize = 5;
        let mut learned: Vec<String> = Vec::new();
        let mut passes = 0usize;
        while passes < MAX_PASSES && !learned.iter().any(|r| r == room_id) {
            passes += 1;
            let replies = sess_1
                .get(&state_wild)
                .timeout(Duration::from_secs(3))
                .await
                .expect("wildcard GET");
            // Measured: without this the five "passes" issue five GETs within about 1 ms of
            // each other (5 passes, 0 replies, whole loop 0-1 ms — that is a failing run),
            // so MAX_PASSES was five simultaneous attempts at the same instant, not five
            // attempts spread over time. A retry that does not let the world move is not a
            // retry. 50 ms x 5 passes = 250 ms of waiting, which is why the settle above is
            // the primary guard and this is the belt to its braces.
            tokio::time::sleep(Duration::from_millis(50)).await;
            while let Ok(Ok(reply)) =
                tokio::time::timeout(Duration::from_secs(1), replies.recv_async()).await
            {
                let sample = match reply.result() {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("wildcard reply error: {e}");
                        continue;
                    }
                };
                let reply_key = sample.key_expr().as_str().to_string();
                let Some(rid) = ClusterState::room_from_key(&reply_key, &prefix, "state") else {
                    continue;
                };
                let bytes = sample.payload().to_bytes();
                if bytes.is_empty() {
                    continue;
                }
                let msg: StateCatchupMsg = serde_json::from_slice(&bytes).expect("parse");
                for ev in msg.into_events() {
                    state_1
                        .apply_remote_state_event(ev)
                        .expect("apply_remote_state_event node-1");
                }
                learned.push(rid);
            }
        }

        assert!(
            learned.iter().any(|r| r == room_id),
            "node-1 never learned {room_id} on {passes} clock wildcard(s). \
             Learned: {learned:?}"
        );
        {
            let rs = state_1.room_state.lock().expect("room_state lock node-1");
            let events = rs
                .get(room_id)
                .unwrap_or_else(|| panic!("node-1 has no state for {room_id}"));
            assert!(
                events.iter().any(|e| {
                    e.event_type == "m.room.name"
                        && e.content.get("name").and_then(|v| v.as_str())
                            == Some("Late Handshake")
                }),
                "node-1 learned the room_id but not its state: {events:?}"
            );
        }
        println!(
            "late handshake: startup pass found {startup_rooms} room(s), clock wildcard \
             due at poll {due_at} of 15, node-1 learned {} room(s) on pass {passes}/{MAX_PASSES}",
            learned.len()
        );
    }
    // cluster:redaction_replicates:start
    //   purpose: A redaction issued on one node must take effect on every node. It
    //            did not: `redacts` was attached to the client event AFTER the Pdu
    //            was built, and a Pdu carries only content — so the redaction
    //            replicated as an m.room.redaction that named no target, and every
    //            other node went on serving the original message body. "Delete this
    //            message" worked on whichever node you happened to be talking to.
    //
    //            Now the target rides in content as well (room version 11 puts it
    //            there anyway), and the receiving drain records it.
    //
    //   input:  none (all resources constructed in-test)
    //   output: node B's /sync shows the target masked (content {}, with
    //           redacted_because) while an unrelated message in the room is untouched
    //   sideEffects: opens two real Zenoh sessions
    // cluster:redaction_replicates:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn redaction_replicates_to_other_nodes() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/redaction-cluster-test");
        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;

        let state_a = AppState::with_cluster(ClusterConfig::new(
            sess_a,
            prefix.to_string(),
            "node-a".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));
        let state_b = AppState::with_cluster(ClusterConfig::new(
            sess_b,
            prefix.to_string(),
            "node-b".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));
        state_a
            .key_store
            .insert("node-b", state_b.signer.verifying_key_bytes());
        state_b
            .key_store
            .insert("node-a", state_a.signer.verifying_key_bytes());

        let server_a = TestServer::new(router(state_a.clone()));
        let server_b = TestServer::new(router(state_b.clone()));

        // A serves the cluster queryables: node-b's acquisition of the room (below) is
        // answered by a targeted state pull, not by wire arrival ordering.
        assert!(
            state_a.cluster_serve().await.is_none(),
            "node-a must serve its queryables for node-b's targeted catch-up"
        );

        let (an, av) = register_and_bearer(&server_a, "alice").await;
        let (bn, bv) = register_and_bearer(&server_b, "bob").await;

        let room_alias = "redaction-cluster-room";
        server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(an.clone(), av.clone())
            .json(&json!({ "room_alias_name": room_alias, "preset": "public_chat" }))
            .await
            .assert_status_ok();
        let room_id = format!("!{room_alias}:node-a");
        state_b.ensure_room_state(&room_id);
        mrgd::test_util::wait_for_join_rules(&state_b, &room_id).await;
        server_b
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/join"))
            .add_header(bn.clone(), bv.clone())
            .await
            .assert_status_ok();

        // Open both sinks before publishing anything.
        let _ = server_a.get("/_matrix/client/v3/sync").await;
        let _ = server_b.get("/_matrix/client/v3/sync").await;
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // alice sends two messages on node-a, then redacts the first.
        let mut ids = Vec::new();
        for (i, body) in ["secret", "kept"].iter().enumerate() {
            let resp = server_a
                .put(&format!(
                    "/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-red-{i}"
                ))
                .add_header(an.clone(), av.clone())
                .json(&json!({ "msgtype": "m.text", "body": body }))
                .await;
            resp.assert_status_ok();
            let b: Value = resp.json();
            ids.push(b["event_id"].as_str().expect("event_id").to_string());
        }
        let target = ids[0].clone();

        server_a
            .put(&format!(
                "/_matrix/client/v3/rooms/{room_id}/redact/{target}/txn-red-x"
            ))
            .add_header(an.clone(), av.clone())
            .json(&json!({ "reason": "cross-node" }))
            .await
            .assert_status_ok();

        // Let the message deltas AND the redaction delta reach node-b.
        let mut masked = false;
        let mut last_seen = Value::Null;
        for _ in 0..40 {
            tokio::time::sleep(tokio::time::Duration::from_millis(25)).await;
            let body: Value = server_b
                .get("/_matrix/client/v3/sync")
                .add_header(bn.clone(), bv.clone())
                .await
                .json();
            let events = body["rooms"]["join"][&room_id]["timeline"]["events"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            if let Some(ev) = events.iter().find(|e| e["event_id"] == target.as_str()) {
                last_seen = ev.clone();
                if ev["content"] == json!({}) {
                    masked = true;
                    break;
                }
            }
        }

        assert!(
            masked,
            "node B must mask the event alice redacted on node A. A redaction only \
             carries its target in content over the wire, so this fails if redact.rs \
             stops putting `redacts` there, or if the cluster drain stops recording it. \
             Last seen on B: {last_seen}"
        );
        assert!(
            last_seen["unsigned"]["redacted_because"].is_object(),
            "the masked event must carry redacted_because on node B too: {last_seen}"
        );

        // The other message must be untouched — a redaction masks one event, not a room.
        let body: Value = server_b
            .get("/_matrix/client/v3/sync")
            .add_header(bn.clone(), bv.clone())
            .await
            .json();
        let events = body["rooms"]["join"][&room_id]["timeline"]["events"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let kept = events
            .iter()
            .find(|e| e["event_id"] == ids[1].as_str())
            .expect("the second message must have replicated to B");
        assert_eq!(
            kept["content"]["body"], "kept",
            "an unrelated message must not be masked: {kept}"
        );
    }
    // cluster:gc_not_refilled_by_peer:start
    //   purpose: The reason garbage collection on a grow-only set is hard: the peer
    //            that has not collected still holds everything, and hands it back at
    //            the first opportunity — a live delta, or a catch-up reply carrying the
    //            whole room. Without the depth watermark a collected node refills as
    //            fast as it prunes, and with the mid-life re-query now running on a
    //            timer it would refill on a schedule.
    //
    //            Node B collects; node A (which has not) keeps talking to it. B must
    //            take the NEW event and refuse the old ones.
    //
    //   input:  none (all resources constructed in-test)
    //   output: B stays collected across a live delta and a full-history delta, while
    //           still accepting the event sent after collection
    //   sideEffects: opens two real Zenoh sessions
    // cluster:gc_not_refilled_by_peer:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn gc_not_refilled_by_peer() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();

        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/gc-cluster-test");
        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;

        let state_a = AppState::with_cluster(ClusterConfig::new(
            sess_a,
            prefix.to_string(),
            "node-a".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));
        // Serve node-a's queryables: without them node-b has nothing to pull from, and
        // acquisition below rides the live-sample race alone — a sample published before
        // node-b entered the set is dropped (selective drop) and join_rules is then
        // unobtainable, which failed this test exactly when delivery won that race.
        assert!(
            state_a.cluster_serve().await.is_none(),
            "node-a must serve its queryables for node-b's targeted catch-up"
        );
        let state_b = AppState::with_cluster(ClusterConfig::new(
            sess_b,
            prefix.to_string(),
            "node-b".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));
        state_a
            .key_store
            .insert("node-b", state_b.signer.verifying_key_bytes());
        state_b
            .key_store
            .insert("node-a", state_a.signer.verifying_key_bytes());

        let server_a = TestServer::new(router(state_a.clone()));
        let server_b = TestServer::new(router(state_b.clone()));
        let (an, av) = register_and_bearer(&server_a, "alice").await;
        let (bn, bv) = register_and_bearer(&server_b, "bob").await;

        let alias = "gc-cluster-room";
        server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(an.clone(), av.clone())
            .json(&json!({ "room_alias_name": alias, "preset": "public_chat" }))
            .await
            .assert_status_ok();
        let room_id = format!("!{alias}:node-a");
        state_b.ensure_room_state(&room_id);
        // Deliberate set-entry acquires the room: one targeted catch-up, the same
        // primitive the join-404 path uses (src/routes/room_state.rs). Without it the
        // room is in the set but nothing asks for its state — the node runs no pass
        // loop, and any live sample published before the entry above was already
        // dropped by the selective gate, leaving join_rules unobtainable.
        {
            let cluster = state_b.cluster.as_ref().expect("node-b has a cluster");
            let session = cluster.session();
            let prefix = cluster.key_prefix().to_string();
            let data_dir = state_b.persist.data_dir.clone();
            let _converged = mrgd::catchup::catchup_room(
                &state_b,
                &session,
                &prefix,
                data_dir.as_deref(),
                &room_id,
                cluster.catchup_config().timeout,
                "gc set-entry catch-up",
                cluster.catchup_config().max_response_bytes,
            )
            .await;
        }
        mrgd::test_util::wait_for_join_rules(&state_b, &room_id).await;
        server_b
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/join"))
            .add_header(bn.clone(), bv.clone())
            .await
            .assert_status_ok();

        let _ = server_a.get("/_matrix/client/v3/sync").await;
        let _ = server_b.get("/_matrix/client/v3/sync").await;
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;

        // A sends six; wait for B to have them all.
        for i in 0..6 {
            server_a
                .put(&format!(
                    "/_matrix/client/v3/rooms/{room_id}/send/m.room.message/gc-tx-{i}"
                ))
                .add_header(an.clone(), av.clone())
                .json(&json!({ "msgtype": "m.text", "body": format!("old {i}") }))
                .await
                .assert_status_ok();
        }
        let mut b_len = 0usize;
        for _ in 0..40 {
            tokio::time::sleep(tokio::time::Duration::from_millis(25)).await;
            let _ = server_b
                .get("/_matrix/client/v3/sync")
                .add_header(bn.clone(), bv.clone())
                .await;
            b_len = state_b
                .rooms
                .lock()
                .unwrap()
                .get(&room_id)
                .map(|l| l.len())
                .unwrap_or(0);
            if b_len >= 6 {
                break;
            }
        }
        assert!(
            b_len >= 6,
            "precondition: node B must first receive the six events, got {b_len}"
        );

        // ── B collects, A does not ────────────────────────────────────────────
        let dropped = state_b.collect_room_log_to(&room_id, 2);
        assert!(dropped > 0, "B must actually collect something");
        let after_collect = state_b.rooms.lock().unwrap().get(&room_id).unwrap().len();
        let watermark = state_b
            .rooms
            .lock()
            .unwrap()
            .get(&room_id)
            .unwrap()
            .collected_depth();
        assert!(watermark > 0, "collecting must raise the watermark");

        // ── A sends one more; B must take it and only it ──────────────────────
        server_a
            .put(&format!(
                "/_matrix/client/v3/rooms/{room_id}/send/m.room.message/gc-tx-new"
            ))
            .add_header(an.clone(), av.clone())
            .json(&json!({ "msgtype": "m.text", "body": "after the collection" }))
            .await
            .assert_status_ok();

        let mut got_new = false;
        for _ in 0..40 {
            tokio::time::sleep(tokio::time::Duration::from_millis(25)).await;
            let _ = server_b
                .get("/_matrix/client/v3/sync")
                .add_header(bn.clone(), bv.clone())
                .await;
            let rooms = state_b.rooms.lock().unwrap();
            let log = rooms.get(&room_id).unwrap();
            if log
                .ordered()
                .iter()
                .any(|p| String::from_utf8_lossy(&p.content).contains("after the collection"))
            {
                got_new = true;
                break;
            }
        }
        assert!(got_new, "B must still accept events sent AFTER it collected");

        let len_now = state_b.rooms.lock().unwrap().get(&room_id).unwrap().len();
        assert_eq!(
            len_now,
            after_collect + 1,
            "B gained exactly the one new event. Anything more means node A's traffic              put collected history back — the failure the watermark exists to prevent."
        );

        // ── and the hard case: A offers its ENTIRE history, as catch-up does ───
        let full = state_a.rooms.lock().unwrap().get(&room_id).unwrap().delta();
        assert!(
            full.pdus.len() > len_now,
            "precondition: A still holds more than B does"
        );
        {
            let mut rooms_b = state_b.rooms.lock().unwrap();
            let log_b = rooms_b.get_mut(&room_id).unwrap();
            log_b.apply_delta_verified(&full, &state_b.key_store);
        }
        let len_after_full = state_b.rooms.lock().unwrap().get(&room_id).unwrap().len();
        assert_eq!(
            len_after_full, len_now,
            "a full-history delta from an uncollected peer — exactly what a catch-up \
             pass delivers — must not refill node B"
        );
    }

    // obfs:locator_is_dispatchable_and_psk_gates_the_link:start
    //   purpose: Guard the [patch.crates-io] entries in Cargo.toml that swap in the
    //            bsdOS zenoh-link fork. Zenoh 1.x has no runtime link registry, so a
    //            new transport is only reachable if the dispatcher was compiled in;
    //            drop those two lines and every `obfs/` locator silently becomes an
    //            unknown scheme. Also asserts the property the scope-separation record (kept private) §5 leans
    //            on: the PSK, not the address, is what admits a peer.
    //   input:  a session listening on an obfs locator with an inline PSK, then a
    //           peer dialling the same address with a DIFFERENT PSK
    //   output: the listener opens (dispatcher present); the mismatched peer
    //           exchanges nothing
    //   sideEffects: binds a loopback port; opens real Zenoh sessions
    // obfs:locator_is_dispatchable_and_psk_gates_the_link:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn obfs_locator_is_dispatchable_and_psk_gates_the_link() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();

        // Two distinct 32-byte PSKs, base64 as the endpoint config expects.
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let psk_ok = STANDARD.encode([7u8; 32]);
        let psk_bad = STANDARD.encode([9u8; 32]);
        let key = "obfstest/dispatch";

        // This used to be `let port = 7473;` — the only hard-coded port in the whole test
        // tree, while every other cluster test asks the OS for a free one. A constant is not
        // a test property, it is a shared resource nobody declared: anything else on this
        // host holding 7473 fails the whole test, and it did, at the `.expect` that used to
        // open the listener, with "Cannot create a new obfs listener on 127.0.0.1:7473:
        // Address already in use (os error 48)" — reproduced on demand by parking a
        // foreign listener on 7473 and running this test.
        //
        // So: ask the OS, and retry, because "free at the probe" is not "free at the bind".
        // The probe releases the port before zenoh takes it, so the window is real — a
        // non-test process on this host can win it. Retrying over a fresh port turns "the
        // host held our number" into "we ask again", which is what every other cluster test
        // in this file already relies on.
        const OBFS_LISTEN_ATTEMPTS: usize = 5;
        let mut last_listen_err = String::new();
        let (port, sess_a) = {
            let mut built = None;
            for attempt in 1..=OBFS_LISTEN_ATTEMPTS {
                let port = mrgd::test_util::free_loopback_port();
                // NOTE the `#`, not `?`: zenoh separates endpoint *config* with `#` and
                // endpoint *metadata* with `?`, and the PSK is config. With `?` the
                // listener binds and then fails PSK load at first use — which looks like a
                // working obfs endpoint right up until nothing can connect to it.
                let listen = format!("obfs/127.0.0.1:{port}#obfs_psk_base64={psk_ok}");
                let mut cfg_a = zenoh::Config::default();
                cfg_a
                    .insert_json5("listen/endpoints", &format!("[\"{listen}\"]"))
                    .expect("obfs listen endpoint must be accepted — if this fails, the \
                             zenoh-link patch in Cargo.toml is missing");
                // Scouting off so the only possible path is the obfs link under test;
                // with it on, a peer can converge over a loopback link we are not testing.
                cfg_a.insert_json5("scouting/multicast/enabled", "false").unwrap();
                cfg_a.insert_json5("scouting/gossip/enabled", "false").unwrap();
                match zenoh::open(cfg_a).await {
                    Ok(sess) => {
                        built = Some((port, sess));
                        break;
                    }
                    Err(e) => {
                        last_listen_err = e.to_string();
                        eprintln!(
                            "obfs listener: port {port} was taken between the probe and the \
                             bind ({e}); asking for another (attempt {attempt}/\
                             {OBFS_LISTEN_ATTEMPTS})"
                        );
                    }
                }
            }
            built.unwrap_or_else(|| {
                panic!(
                    "session with an obfs listener must open after {OBFS_LISTEN_ATTEMPTS} \
                     different ports; last error: {last_listen_err}"
                )
            })
        };

        // A peer with the WRONG PSK: same address, same key expression.
        let mut cfg_bad = zenoh::Config::default();
        cfg_bad
            .insert_json5(
                "connect/endpoints",
                &format!("[\"obfs/127.0.0.1:{port}#obfs_psk_base64={psk_bad}\"]"),
            )
            .unwrap();
        // Dial-only: without this the default listen (tcp/[::]:0, every interface) is opened.
        cfg_bad.insert_json5("listen/endpoints", "[]").unwrap();
        cfg_bad.insert_json5("scouting/multicast/enabled", "false").unwrap();
        cfg_bad.insert_json5("scouting/gossip/enabled", "false").unwrap();
        let sess_bad = zenoh::open(cfg_bad).await.expect("session opens");

        let sub = sess_a.declare_subscriber(key).await.expect("subscriber");
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
        sess_bad.put(key, b"from the wrong key".to_vec()).await.ok();
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

        assert!(
            sub.try_recv().ok().flatten().is_none(),
            "a peer holding the wrong PSK must not be able to publish into this \
             session — the PSK is the scope boundary (the scope-separation record (kept private) §6 interlock 5)"
        );

        sess_bad.close().await.ok();
        sess_a.close().await.ok();
    }

    // cluster:join_peer_known_room_is_200:start
    //   purpose: The cluster branch of room_is_known (src/routes/room_state.rs): a room
    //            this node holds a subscription for but has no local state for yet is
    //            KNOWN — a 404 here would refuse every mid-acquisition join — and
    //            joining it must still wait for the room's join_rules to arrive: a rule
    //            the node cannot see is not a licence, so the first join is 403 and
    //            only after the state has been pulled does the join succeed. The
    //            subscription is opened the way the invite path opens it (secret
    //            recorded, then ensure_subscribed, no pull); the state arrives through
    //            the node's own catch-up passes over <prefix>/r/<hash>/catchup, served
    //            by node-a's queryable. A typo in the cluster branch would ship as
    //            "join refuses every room the node subscribed to but has not caught
    //            up yet", surfacing only on the stand, mid-regression.
    //   input:  two clustered nodes; alice creates a public room on node-a; node-b
    //            records the invite (secret + subscription) without catching up
    //   output: () — asserts known-not-404, first join 403, join 200 after replication
    //   sideEffects: two real Zenoh sessions on loopback, background sink tasks;
    //                serialised on ZENOH_TEST_LOCK like every other mesh test
    // cluster:join_peer_known_room_is_200:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn join_peer_known_room_is_200() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/join-peer-known");

        // node-a serves the catch-up queryable node-b's passes ask.
        let state_a = AppState::with_cluster(ClusterConfig::new(
            sess_a,
            prefix.to_string(),
            "node-a".to_string(),
        ).with_registration_gate(mrgd::state::RegistrationGate::Open));
        assert!(
            state_a.cluster_serve().await.is_none(),
            "node-a must serve its queryables for node-b's targeted catch-up"
        );

        // node-b: started, with a safety-net pass every second — the state pull below
        // rides it. The requery loop sleeps POLL between checks and the planner gates a
        // Full pass on INTERVAL, so both must be short: with poll at an hour the safety
        // net never fires inside the test budget and acquisition rides a startup-pass
        // race instead (same shape as line-2933's config).
        let mut cc = fast_catchup();
        cc.interval = std::time::Duration::from_secs(1);
        cc.poll = std::time::Duration::from_millis(200);
        let state_b = AppState::with_cluster_started(
            ClusterConfig::new(sess_b, prefix.to_string(), "node-b".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open).with_catchup(cc),
        )
        .await;

        // TOFU both ways: without this, the pulled PDUs would be rejected and the
        // state would never arrive.
        state_b
            .key_store
            .insert("node-a", state_a.signer.verifying_key_bytes());
        state_a
            .key_store
            .insert("node-b", state_b.signer.verifying_key_bytes());

        let server_a = TestServer::new(router(state_a.clone()));
        let server_b = TestServer::new(router(state_b.clone()));

        let (auth_a_name, auth_a_val) = register_and_bearer(&server_a, "alice").await;
        let (auth_b_name, auth_b_val) = register_and_bearer(&server_b, "bob").await;

        let create: Value = server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(auth_a_name.clone(), auth_a_val.clone())
            .json(&json!({ "name": "peer-known-room", "preset": "public_chat" }))
            .await
            .json();
        let room_id = create["room_id"]
            .as_str()
            .expect("room_id from createRoom")
            .to_string();

        // The premise, before any acquisition: node-b holds nothing local for the room.
        assert!(
            !state_b.rooms.lock().expect("rooms lock").contains_key(&room_id),
            "premise broken: node-b already has a room log for {room_id}, so this test \
             would pass without the cluster branch"
        );
        assert!(
            !state_b
                .room_state
                .lock()
                .expect("room_state lock")
                .contains_key(&room_id),
            "premise broken: node-b already has room state for {room_id}, so this test \
             would pass without the cluster branch"
        );

        // The invite is recorded the way the invite receipt records it — secret, then
        // subscription, WITHOUT the immediate targeted catch-up: this is exactly the
        // mid-acquisition window the cluster branch of room_is_known exists for.
        record_invite(&state_b, &state_a, &room_id, "@bob:node-b").await;

        assert!(
            state_b
                .cluster
                .as_ref()
                .expect("node-b has a cluster")
                .list_room_ids()
                .iter()
                .any(|r| r == &room_id),
            "premise broken: the recorded invite did not open the room's sink, so the \
             cluster branch would stay untested"
        );
        // Known-but-stateless: the cluster branch must answer TRUE here — a 404 on the
        // join below would be the regression this test exists to catch.
        assert!(
            mrgd::routes::room_state::room_is_known(&state_b, &room_id),
            "a room the node holds a subscription for must be known without local state: \
             the cluster branch of room_is_known"
        );

        // Joining needs the room's join_rules, and this node has none for it yet: a rule
        // it cannot see is not a licence, so the join is refused (not 404 — the room IS
        // known) until the state has been pulled.
        let early = server_b
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/join"))
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .await;
        assert_eq!(
            early.status_code(),
            403,
            "no join_rules known locally: must not be treated as open: {:?}",
            early.text()
        );

        // The node's own passes pull the room over the catch-up channel; once the
        // (public_chat) state is here, the room is joinable.
        mrgd::test_util::wait_for_join_rules(&state_b, &room_id).await;
        let resp = server_b
            .post(&format!("/_matrix/client/v3/rooms/{room_id}/join"))
            .add_header(auth_b_name.clone(), auth_b_val.clone())
            .await;
        assert_eq!(
            resp.status_code(),
            200,
            "a room this node subscribes to must be joinable once its state arrived: {:?}",
            resp.text()
        );
        let joined: Value = resp.json();
        assert_eq!(
            joined["room_id"], room_id,
            "the answer must name the room that was asked for: {joined}"
        );
    }

    // ── Startup phases (cluster_serve / cluster_join / with_cluster_started) ─────────

    /// Catch-up timings for tests: no peer wait, short deadlines, no clock safety net.
    fn fast_catchup() -> mrgd::catchup::CatchupConfig {
        mrgd::catchup::CatchupConfig {
            peer_wait: std::time::Duration::ZERO,
            key_wait: std::time::Duration::from_secs(10),
            interval: std::time::Duration::ZERO,
            settle: std::time::Duration::ZERO,
            poll: std::time::Duration::from_secs(1),
            timeout: std::time::Duration::from_secs(2),
            max_response_bytes: mrgd::catchup_policy::CATCHUP_MAX_RESPONSE_BYTES_DEFAULT,
        }
    }

    fn started_cfg(sess: zenoh::Session, prefix: &str, name: &str) -> ClusterConfig {
        ClusterConfig::new(sess, prefix.to_string(), name.to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open).with_catchup(fast_catchup())
    }

    // test:record_invite:start
    //   purpose: Record on `state` the invite exactly as handle_invite_sample records
    //            one — room secret via selective_note_invite, then ensure_subscribed —
    //            but WITHOUT the immediate targeted catch-up the receipt also runs.
    //            This is the restart-replay boundary (restore_pending_invites +
    //            build_startup_set): an invite recorded while the node was away puts
    //            the room in the selective set and opens the subscription, and only a
    //            later pass pulls the room. Tests that isolate ONE pass trigger use
    //            this as their acquisition step, because the deliberate acquisitions
    //            are creator, ensure_room_state, join/invite and targeted catch-up —
    //            wire discovery is gated (docs/selective-replication.md section 4).
    //   input:  state — the acquiring node; inviter — the clustered node holding the
    //           room secret (the creator, or the node whose HTTP invite was accepted);
    //           room_id; user_id — a LOCAL user of state
    //   output: () — panics when the secret is missing, the user is not local, or the
    //           subscription fails
    //   sideEffects: writes the room secret + hash maps on state; opens the room's
    //                selective sink (one Zenoh subscriber + task)
    // test:record_invite:end
    async fn record_invite(
        state: &std::sync::Arc<AppState>,
        inviter: &AppState,
        room_id: &str,
        user_id: &str,
    ) {
        let secret = inviter
            .cluster
            .as_ref()
            .expect("inviter is clustered")
            .room_secret(room_id)
            .unwrap_or_else(|| panic!("inviter holds no room secret for {room_id}"));
        assert!(
            mrgd::routes::room_state::selective_note_invite(state, room_id, &secret, user_id),
            "invite must be recorded for the local user {user_id}"
        );
        state
            .cluster
            .as_ref()
            .expect("state is clustered")
            .ensure_subscribed(room_id)
            .await
            .expect("invite subscription opens");
    }

    fn alive_tasks() -> usize {
        tokio::runtime::Handle::current().metrics().num_alive_tasks()
    }

    /// Wait (bounded) until every Weak is dead and the runtime is back at `baseline` tasks.
    async fn wait_gone(weaks: &[std::sync::Weak<AppState>], baseline: usize) -> bool {
        for _ in 0..100 {
            if weaks.iter().all(|w| w.upgrade().is_none()) && alive_tasks() <= baseline {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        false
    }

    // cluster:drop_leaves_no_tasks:start
    //   purpose: Dropping the last Arc<AppState> of started nodes stops every task the
    //            catch-up phases and discovery spawned, and frees the state. Includes a
    //            control: a task that holds a strong Arc keeps the state alive past the
    //            drop, so a strong Arc in a background task would make this test fail.
    // cluster:drop_leaves_no_tasks:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn drop_leaves_no_tasks_and_detects_a_strong_arc() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sa, sb] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/drop-tasks");
        let base = alive_tasks();
        let a = AppState::with_cluster_started(started_cfg(sa, &prefix, "node-a")).await;
        let b = AppState::with_cluster_started(started_cfg(sb, &prefix, "node-b")).await;
        assert!(alive_tasks() >= base + 8, "the phases must really be running tasks");
        let (wa, wb) = (std::sync::Arc::downgrade(&a), std::sync::Arc::downgrade(&b));

        // Control: a strong Arc held by a task must be visible to the detector.
        let strong = a.clone();
        let holder = tokio::spawn(async move {
            let _keep = strong;
            std::future::pending::<()>().await
        });
        drop(a);
        drop(b);
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(wa.upgrade().is_some(), "control: a task holding a strong Arc keeps the state");
        holder.abort();
        let _ = holder.await;

        assert!(
            wait_gone(&[wa, wb], base).await,
            "tasks or state left after drop (alive {} > baseline {base})",
            alive_tasks()
        );
    }

    // A panic in the test body drops the state while unwinding; nothing may be left.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn drop_during_panic_leaves_no_tasks() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sa] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/drop-panic");
        let base = alive_tasks();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let body = tokio::spawn(async move {
            let a = AppState::with_cluster_started(started_cfg(sa, &prefix, "node-a")).await;
            let _ = tx.send(std::sync::Arc::downgrade(&a));
            panic!("test body panics with the state alive");
        });
        let weak = rx.await.expect("state was built");
        let joined = body.await;
        assert!(joined.is_err_and(|e| e.is_panic()), "the body must have panicked");
        assert!(wait_gone(&[weak], base).await, "tasks or state left after a panic");
    }

    // Drop is neither blocking nor a panic outside any tokio runtime context.
    #[test]
    fn drop_outside_runtime_does_not_block_or_panic() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let _zg = rt.block_on(mrgd::test_util::ZENOH_TEST_LOCK.acquire()).unwrap();
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/drop-outside");
        let state = rt.block_on(async {
            let [sa] = mrgd::test_util::open_mesh().await;
            AppState::with_cluster_started(started_cfg(sa, &prefix, "node-a")).await
        });
        let (tx, rx) = std::sync::mpsc::channel();
        let h = std::thread::spawn(move || {
            drop(state); // plain thread: no runtime entered
            let _ = tx.send(());
        });
        rx.recv_timeout(std::time::Duration::from_secs(10))
            .expect("drop outside a runtime must not block");
        h.join().expect("drop outside a runtime must not panic");
        drop(rt);
    }

    // Calling a phase again does nothing: no new tasks, no second token.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn repeated_phases_do_not_start_twice() {
        use std::time::Duration;
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sa, sb] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/repeat-phase");
        let a = AppState::with_cluster_started(started_cfg(sa, &prefix, "node-a")).await;
        let n0 = alive_tasks();
        assert!(a.cluster_serve().await.is_none(), "second serve returns the first result");
        tokio::time::timeout(Duration::from_secs(2), a.cluster_join())
            .await
            .expect("second join returns at once (no second startup pass)");
        assert_eq!(alive_tasks(), n0, "a repeated phase must not spawn tasks");

        let seen = sb
            .liveliness()
            .declare_subscriber(format!("{prefix}/_peer/*"))
            .history(true)
            .await
            .unwrap();
        let mut tokens = 0;
        while let Ok(Ok(_)) = tokio::time::timeout(Duration::from_secs(2), seen.recv_async()).await {
            tokens += 1;
        }
        assert_eq!(tokens, 1, "exactly one presence token for the node");
    }

    // cluster:token_order:start
    //   purpose: The presence token appears only after the discovery subscription is up
    //            and the queryables answer, in the order the binary uses: serve, OTK claim
    //            queryable, join. The subscription is delayed by the test hook.
    // cluster:token_order:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn presence_token_comes_after_subscription_and_queryables() {
        use std::time::Duration;
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sa, sb] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/token-order");
        let sub = sb
            .liveliness()
            .declare_subscriber(format!("{prefix}/_peer/*"))
            .history(true)
            .await
            .unwrap();
        let a = AppState::with_cluster(
            started_cfg(sa, &prefix, "node-a").with_discovery_delay_ms(1500),
        );
        let t0 = std::time::Instant::now();
        assert!(a.cluster_serve().await.is_none());
        mrgd::routes::keys::serve_otk_claims(a.clone()).await.unwrap();
        a.ensure_room_state("!tok:node-a");
        let a2 = a.clone();
        let join = tokio::spawn(async move { a2.cluster_join().await });

        assert!(
            tokio::time::timeout(Duration::from_millis(1000), sub.recv_async()).await.is_err(),
            "no token while the discovery subscription is still being declared"
        );
        let sample = tokio::time::timeout(Duration::from_secs(10), sub.recv_async())
            .await
            .expect("token must appear")
            .unwrap();
        assert!(matches!(sample.kind(), zenoh::sample::SampleKind::Put));
        assert!(t0.elapsed() >= Duration::from_millis(1400), "token before the subscription");
        let cluster = a.cluster.as_ref().unwrap();
        assert!(cluster.discovery_ready().is_ready(), "token before the subscription was ready");
        let key = format!("{prefix}/{}/state", mrgd::substrate::keyexpr::encode_segment("!tok:node-a"));
        let replies = sb.get(&key).timeout(Duration::from_secs(3)).await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(4), replies.recv_async()).await;
        assert!(matches!(first, Ok(Ok(_))), "the state queryable must answer when the token shows");
        join.await.unwrap();
    }

    // cluster:limiter_late_peer:start
    //   purpose: A late peer reported by both sources (token and poll) for 300 simulated
    //            seconds costs one pass, and the limiter's sets are the same at the end
    //            as right after that pass (no growth), with no timer needed.
    // cluster:limiter_late_peer:end
    #[test]
    fn late_peer_does_not_grow_the_limiter_set_in_300_simulated_seconds() {
        use mrgd::requery_backoff::FrontLimiter;
        use std::time::Duration;
        let mut l = FrontLimiter::new();
        l.mark_seen("zid-old");
        let mut passes = 0;
        let mut snap: Option<String> = None;
        for step in 0..3000u64 {
            let now = Duration::from_millis(step * 100);
            if step == 50 {
                assert!(l.front("zid-late", now), "first sighting is a front");
            } else if step > 50 && step % 50 == 0 {
                assert!(!l.front("zid-late", now), "a repeat report is an echo");
            }
            if let Some(p) = l.due(now) {
                passes += 1;
                assert_eq!(p, vec!["zid-late".to_string()]);
            }
            if passes == 1 && snap.is_none() {
                snap = Some(format!("{l:?}"));
            }
        }
        assert_eq!(passes, 1);
        assert_eq!(snap.as_deref(), Some(format!("{l:?}").as_str()), "sets grew");
        assert!(l.next_wake(Duration::from_secs(300)).is_none(), "idle: no timer");
    }

    // cluster:mixed_pair:start
    //   purpose: Mixed pair. Node L plays an older build: it declares no presence token.
    //            Node N is new and starts after the room was written. N holds the room
    //            through a RECORDED INVITE (secret + subscription, the restart-replay
    //            boundary) but has no key of L, so nothing L-signed can be applied yet
    //            and the live samples were all missed. Once the key is there N converges
    //            through its own periodic passes (poll and safety-net interval), not
    //            through any token of L.
    // cluster:mixed_pair:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn mixed_pair_tokenless_node_converges_through_poll_and_safety_net() {
        use std::time::Duration;
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sl, sn] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/mixed-pair");

        // L: the older node, no token; it writes the room before N exists.
        let l = AppState::with_cluster_started(
            started_cfg(sl, &prefix, "node-l").with_skip_presence_token(true),
        )
        .await;
        let server_l = TestServer::new(router(l.clone()));
        let (an, av) = register_and_bearer(&server_l, "alice").await;
        let create = server_l
            .post("/_matrix/client/v3/createRoom")
            .add_header(an.clone(), av.clone())
            .json(&json!({ "room_alias_name": "mixed", "preset": "public_chat", "visibility": "public" }))
            .await;
        create.assert_status_ok();
        let room_id = create.json::<Value>()["room_id"].as_str().unwrap().to_string();
        server_l
            .put(&format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-mixed"))
            .add_header(an.clone(), av.clone())
            .json(&json!({ "msgtype": "m.text", "body": "from the older node" }))
            .await
            .assert_status_ok();
        let want = l.lock_rooms().get(&room_id).map(|r| r.len()).unwrap();
        assert!(want >= 1);

        // N: new, started after the write. A recorded invite puts the room in its set
        // and opens the subscription, but N has no key of L yet — every L-signed event
        // would fail verification, so its passes must come back empty for now.
        let mut cc = fast_catchup();
        cc.interval = Duration::from_secs(1);
        cc.poll = Duration::from_millis(200);
        let n = AppState::with_cluster_started(
            ClusterConfig::new(sn.clone(), prefix.clone(), "node-n".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_catchup(cc)
                .with_discovery_delay_ms(1500),
        )
        .await;
        let server_n = TestServer::new(router(n.clone()));
        let _bob = register_and_bearer(&server_n, "bob").await;
        record_invite(&n, &l, &room_id, "@bob:node-n").await;
        let have = n.lock_rooms().get(&room_id).map(|r| r.len()).unwrap_or(0);
        assert!(have < want, "N must not have L's events before it trusts L's key");

        // The older node is visible only through the poll: it declared no token.
        let seen = sn
            .liveliness()
            .declare_subscriber(format!("{prefix}/_peer/*"))
            .history(true)
            .await
            .unwrap();
        let mut tokens = Vec::new();
        while let Ok(Ok(s)) = tokio::time::timeout(Duration::from_secs(2), seen.recv_async()).await {
            tokens.push(s.key_expr().as_str().to_string());
        }
        assert_eq!(tokens.len(), 1, "only the new node declares a token: {tokens:?}");

        n.key_store.insert("node-l", l.signer.verifying_key_bytes());
        let mut got = 0;
        for _ in 0..300 {
            got = n.lock_rooms().get(&room_id).map(|r| r.len()).unwrap_or(0);
            if got >= want {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(got, want, "N must converge on L's room through periodic passes");
    }


    // cluster:late_subscriber_startup_pass:start
    //   purpose: The late-subscriber hole, first half, under the acquisition contract:
    //            node B holds the room through a RECORDED INVITE (secret + subscription,
    //            no pull) while a room event is written on node A — B's wildcard
    //            subscription is not yet declared (test hook delay), so no live sample
    //            can ever reach B's sink for it. With the safety-net timer off
    //            (interval 0) B converges only because its startup pass asked A's
    //            catch-up queryable. The mechanism is asserted, not just the result: a
    //            test tap on B's session saw the live put before B's subscription was
    //            ready and none after; A's catch-up queryable saw a query during B's
    //            join (A runs no pass of its own, so the query is B's); B holds the
    //            event right after join returns.
    // cluster:late_subscriber_startup_pass:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn late_subscriber_event_arrives_through_the_startup_pass() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use std::time::{Duration, Instant};
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sa, sb] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/late-sub-startup");

        // A: serves its queryables only (no join, so it starts no pass of its own).
        // The room carries a secret, so B's pass asks the catch-up channel.
        let a = AppState::with_cluster(started_cfg(sa.clone(), &prefix, "node-a"));
        assert!(a.cluster_serve().await.is_none());
        let cu_queries = Arc::new(AtomicUsize::new(0));
        let hq = cu_queries.clone();
        let _spy = sa
            .declare_queryable(format!("{prefix}/r/*/catchup"))
            .callback(move |_q| {
                hq.fetch_add(1, Ordering::SeqCst);
            })
            .await
            .unwrap();

        // B: interval 0 (no clock), wildcard subscription delayed by the hook; trusts
        // A's key.
        let b = AppState::with_cluster(
            started_cfg(sb.clone(), &prefix, "node-b").with_discovery_delay_ms(5000),
        );
        b.key_store.insert("node-a", a.signer.verifying_key_bytes());
        assert!(b.cluster_serve().await.is_none());
        let ready = b.cluster.as_ref().unwrap().discovery_ready();
        assert!(!ready.is_ready(), "B's subscription must not be up yet");

        // Live tap on B's session: samples that reach B's side before / after its subscription.
        let (live_before, live_after) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (lb, la, rd) = (live_before.clone(), live_after.clone(), ready.clone());
        let _tap = sb
            .declare_subscriber(format!("{prefix}/**"))
            .callback(move |_s| {
                if rd.is_ready() { la.fetch_add(1, Ordering::SeqCst) } else { lb.fetch_add(1, Ordering::SeqCst) };
            })
            .await
            .unwrap();

        // The event, written on A.
        let server_a = TestServer::new(router(a.clone()));
        let (an, av) = register_and_bearer(&server_a, "alice").await;
        let create = server_a
            .post("/_matrix/client/v3/createRoom")
            .add_header(an.clone(), av.clone())
            .json(&json!({ "room_alias_name": "latesub", "preset": "public_chat", "visibility": "public" }))
            .await;
        create.assert_status_ok();
        let room_id = create.json::<Value>()["room_id"].as_str().unwrap().to_string();
        server_a
            .put(&format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-latesub"))
            .add_header(an, av)
            .json(&json!({ "msgtype": "m.text", "body": "before B listens" }))
            .await
            .assert_status_ok();
        let want = a.lock_rooms().get(&room_id).map(|r| r.len()).unwrap();
        assert!(want >= 1);

        // Control: the put really went out live while B had no subscription.
        let deadline = Instant::now() + Duration::from_secs(20);
        while live_before.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(live_before.load(Ordering::SeqCst) >= 1, "A's live put never reached B's session");
        assert!(!ready.is_ready(), "the event must be written before B's subscription is up");
        assert_eq!(b.lock_rooms().get(&room_id).map_or(0, |r| r.len()), 0, "B must not have it yet");
        assert_eq!(cu_queries.load(Ordering::SeqCst), 0, "no catch-up query before B's acquisition");

        // B acquires the room the restart-replay way: the invite is recorded (secret +
        // subscription) but nothing pulls — interval 0 and no join yet, so the room is
        // held and still empty.
        let server_b = TestServer::new(router(b.clone()));
        let _bn = register_and_bearer(&server_b, "bob").await;
        record_invite(&b, &a, &room_id, "@bob:node-b").await;
        assert_eq!(
            b.lock_rooms().get(&room_id).map_or(0, |r| r.len()),
            0,
            "recording an invite must not pull the room; the pass trigger does"
        );
        assert_eq!(
            cu_queries.load(Ordering::SeqCst),
            0,
            "no catch-up query between the acquisition and B's join"
        );

        // B joins: its startup pass is the only way left.
        tokio::time::timeout(Duration::from_secs(40), b.cluster_join())
            .await
            .expect("B's join must finish");
        let got = b.lock_rooms().get(&room_id).map_or(0, |r| r.len());
        assert_eq!(got, want, "B's startup pass must have fetched A's events");
        assert!(
            cu_queries.load(Ordering::SeqCst) >= 1,
            "A's catch-up queryable must have been asked by B's startup pass"
        );
        assert_eq!(
            live_after.load(Ordering::SeqCst),
            0,
            "no live sample may reach B after its subscription is up: the event came from the pass"
        );
    }

    // cluster:late_subscriber_front:start
    //   purpose: The late-subscriber hole, mirror half, under the acquisition contract.
    //            B holds an event A lacks (written in an earlier, unlinked life of B and
    //            replayed from its journal) and B's session reaches A only after A's
    //            re-query loop took its peer baseline; nothing was published to A live,
    //            whatever the timing of the link. A HOLDS THE ROOM through a recorded
    //            invite taken in B's first life (secret + subscription, no pull), so
    //            the room is in A's selective set and its passes may ask for it — the
    //            trigger is the point. A's poll is set so long it never fires and its
    //            interval is 0, so the only trigger left is B's presence token (the
    //            front). A pulls B's event: B's catch-up queryable saw a query from
    //            B's own startup pass and one from A's front pass, a tap on A's session
    //            saw no live sample, and A's session peer set is still exactly B.
    // cluster:late_subscriber_front:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn late_peer_event_arrives_through_the_token_front() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use std::time::{Duration, Instant};
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/late-sub-front");
        let (addr_a, addr_b1, addr_b) = (
            mrgd::test_util::free_loopback_addr(),
            mrgd::test_util::free_loopback_addr(),
            mrgd::test_util::free_loopback_addr(),
        );
        let dir_b = std::env::temp_dir().join(format!("mhs_latefront_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir_b);
        std::fs::create_dir_all(&dir_b).unwrap();
        let mut cc = fast_catchup();
        cc.poll = Duration::from_secs(3600); // the poll never reports a peer in this test

        // A: up first, no peer, no clock. It listens and dials nobody.
        let sa = mrgd::test_util::open_at(&addr_a, &[]).await;
        let a = AppState::with_cluster_started(
            ClusterConfig::new(sa.clone(), prefix.clone(), "node-a".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_catchup(cc)
                .with_skip_presence_token(true),
        )
        .await;
        assert_eq!(sa.info().peers_zid().await.count(), 0, "A starts without any peer");
        let live = Arc::new(AtomicUsize::new(0));
        let lv = live.clone();
        // The wildcard subscriber {prefix}/** also sees control/metadata plane keys that
        // A legitimately holds (peer presence token <prefix>/_peer/<zid>, device-list
        // changes <prefix>/__device_list__/changes). None is room event data, so count
        // only samples under the room-data namespace <prefix>/r/<hash>/ as "live".
        // Real room data arriving live (without a catch-up pass) would be an isolation
        // hole; this test must observe none.
        let prefix_r = format!("{prefix}/r/");
        let _tap = sa
            .declare_subscriber(format!("{prefix}/**"))
            .callback(move |s| {
                if s.key_expr().as_str().starts_with(&prefix_r) {
                    lv.fetch_add(1, Ordering::SeqCst);
                }
            })
            .await
            .unwrap();

        // B, first life: a session of its own that nobody dials and that dials nobody, so
        // nothing it writes can reach A. The event goes to B's journal and B shuts down.
        let sb1 = mrgd::test_util::open_at(&addr_b1, &[]).await;
        let b1 = AppState::with_cluster(
            ClusterConfig::new(sb1.clone(), prefix.clone(), "node-b".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_catchup(cc)
                .with_data_dir(Some(dir_b.clone())),
        );
        let server_b1 = TestServer::new(router(b1.clone()));
        let (bn, bv) = register_and_bearer(&server_b1, "bob").await;
        let create = server_b1
            .post("/_matrix/client/v3/createRoom")
            .add_header(bn.clone(), bv.clone())
            .json(&json!({ "room_alias_name": "latefront", "preset": "public_chat", "visibility": "public" }))
            .await;
        create.assert_status_ok();
        let room_id = create.json::<Value>()["room_id"].as_str().unwrap().to_string();
        server_b1
            .put(&format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-latefront"))
            .add_header(bn, bv)
            .json(&json!({ "msgtype": "m.text", "body": "written while apart" }))
            .await
            .assert_status_ok();
        let want = b1.lock_rooms().get(&room_id).map(|r| r.len()).unwrap();
        assert!(want >= 1);
        assert_eq!(sa.info().peers_zid().await.count(), 0, "A must still be alone: the write was not live");

        // A acquires the room while B is away: alice is invited, the secret is recorded
        // and A subscribes — but nothing pulls (A's poll never fires, its interval is 0),
        // so A holds an empty room and the pull must wait for a trigger.
        let server_a = TestServer::new(router(a.clone()));
        let _an = register_and_bearer(&server_a, "alice").await;
        record_invite(&a, &b1, &room_id, "@alice:node-a").await;

        drop(server_b1);
        drop(b1);
        sb1.close().await.unwrap();

        // B, second life: same journal and same node key, a fresh session that dials A. The
        // event comes back from disk, not from a send, so nothing is published to A.
        let sb = mrgd::test_util::open_at(&addr_b, &[addr_a.clone()]).await;
        let b = AppState::with_cluster(
            ClusterConfig::new(sb.clone(), prefix.clone(), "node-b".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_catchup(cc)
                .with_data_dir(Some(dir_b.clone())),
        );
        mrgd::persist::replay_from_dir(&b, &dir_b).expect("B replays its journal");
        a.key_store.insert("node-b", b.signer.verifying_key_bytes());
        let want_b = b.lock_rooms().get(&room_id).map_or(0, |r| r.len());
        assert_eq!(want_b, want, "B must hold the event again after its restart");
        assert_eq!(
            a.lock_rooms().get(&room_id).map_or(0, |r| r.len()),
            0,
            "A must not have B's event"
        );

        // The link is up before B declares anything: wait for it, no timing assumed.
        let deadline = Instant::now() + Duration::from_secs(30);
        while sa.info().peers_zid().await.count() == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(sa.info().peers_zid().await.count(), 1, "B's session must be linked to A");

        // B's catch-up queryable count: declared before B's own startup pass, which asks
        // it once (as in the cold-start twin), so a second query can only be A's front.
        let cu_queries = Arc::new(AtomicUsize::new(0));
        let hq = cu_queries.clone();
        let _spy = sb
            .declare_queryable(format!("{prefix}/r/*/catchup"))
            .callback(move |_q| {
                hq.fetch_add(1, Ordering::SeqCst);
            })
            .await
            .unwrap();
        assert!(b.cluster_serve().await.is_none());
        // B's token follows as a front for A; A's loop took its baseline with no peer.
        tokio::time::timeout(Duration::from_secs(40), b.cluster_join())
            .await
            .expect("B's join must finish");

        let deadline = Instant::now() + Duration::from_secs(60);
        let mut got = 0;
        while Instant::now() < deadline {
            got = a.lock_rooms().get(&room_id).map_or(0, |r| r.len());
            if got >= want {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(got, want, "A must pull B's event on B's token front");
        assert!(
            cu_queries.load(Ordering::SeqCst) >= 2,
            "B's queryable must be asked by B's own startup pass and by A's front pass"
        );
        assert_eq!(live.load(Ordering::SeqCst), 0, "no live sample may reach A: the event came from the pass");
        let peers: Vec<String> = sa.info().peers_zid().await.map(|z| z.to_string()).collect();
        assert_eq!(peers, vec![sb.zid().to_string()], "the peer set must be exactly B, no growth");
        let _ = std::fs::remove_dir_all(&dir_b);
    }

    // cluster:cold_start_token_after_poll_sighting:start
    //   purpose: Cold start of a pair linked at transport level from the beginning. A's
    //            discovery subscription is delayed by the hook and B writes an event
    //            meanwhile (no live sample can be taken by A's subscription). B declares
    //            no queryable until A's startup pass is over, so that pass misses it.
    //            A's re-query loop then starts with B already in the session peer set and
    //            without any token of B; A's poll is too long to ever fire and the
    //            interval is 0. B then joins and declares its token. A HOLDS THE ROOM
    //            through a recorded invite (secret + subscription, taken after A's own
    //            startup pass), so the room is in A's selective set and only the trigger
    //            is under test. Contract: the first token of a zid is a front even for a
    //            zid A already saw on the transport, so A passes and takes the event.
    //            Asserted: A's tap saw the put only before its subscription was ready
    //            and none after, A lacked the event after its startup pass, B's
    //            catch-up queryable was asked more than B's own startup query (one
    //            catch-up query), and A holds the event.
    // cluster:cold_start_token_after_poll_sighting:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn token_of_a_peer_seen_on_the_transport_still_fronts_a_pass() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use std::time::{Duration, Instant};
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sa, sb] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/cold-token-front");
        let mut cc = fast_catchup();
        cc.poll = Duration::from_secs(3600);

        let a = AppState::with_cluster(
            ClusterConfig::new(sa.clone(), prefix.clone(), "node-a".to_string()).with_registration_gate(mrgd::state::RegistrationGate::Open)
                .with_catchup(cc)
                .with_discovery_delay_ms(5000),
        );
        let b = AppState::with_cluster(started_cfg(sb.clone(), &prefix, "node-b"));
        a.key_store.insert("node-b", b.signer.verifying_key_bytes());
        assert!(a.cluster_serve().await.is_none());
        let ready = a.cluster.as_ref().unwrap().discovery_ready();
        assert!(!ready.is_ready());
        let (live_before, live_after) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (lb, la, rd) = (live_before.clone(), live_after.clone(), ready.clone());
        // The wildcard subscriber {prefix}/** also sees control/metadata plane keys that
        // A legitimately holds (peer presence token <prefix>/_peer/<zid>, device-list
        // changes <prefix>/__device_list__/changes). None is room event data, so count
        // only samples under the room-data namespace <prefix>/r/<hash>/ as "live".
        // Real room data arriving live (without a catch-up pass) would be an isolation
        // hole; this test must observe none. Same contract as the tap of
        // late_peer_event_arrives_through_the_token_front.
        let prefix_r = format!("{prefix}/r/");
        let _tap = sa
            .declare_subscriber(format!("{prefix}/**"))
            .callback(move |s| {
                if rd.is_ready() {
                    if s.key_expr().as_str().starts_with(&prefix_r) {
                        la.fetch_add(1, Ordering::SeqCst);
                    }
                } else {
                    lb.fetch_add(1, Ordering::SeqCst);
                }
            })
            .await
            .unwrap();
        let a2 = a.clone();
        let a_join = tokio::spawn(async move { a2.cluster_join().await });

        // B writes while A's subscription is not up and B has no queryable.
        let server_b = TestServer::new(router(b.clone()));
        let (bn, bv) = register_and_bearer(&server_b, "bob").await;
        let create = server_b
            .post("/_matrix/client/v3/createRoom")
            .add_header(bn.clone(), bv.clone())
            .json(&json!({ "room_alias_name": "coldtok", "preset": "public_chat", "visibility": "public" }))
            .await;
        create.assert_status_ok();
        let room_id = create.json::<Value>()["room_id"].as_str().unwrap().to_string();
        server_b
            .put(&format!("/_matrix/client/v3/rooms/{room_id}/send/m.room.message/txn-coldtok"))
            .add_header(bn, bv)
            .json(&json!({ "msgtype": "m.text", "body": "before A listens" }))
            .await
            .assert_status_ok();
        let want = b.lock_rooms().get(&room_id).map(|r| r.len()).unwrap();
        assert!(want >= 1);
        let deadline = Instant::now() + Duration::from_secs(20);
        while live_before.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(live_before.load(Ordering::SeqCst) >= 1, "B's live put never reached A's session");
        assert!(!ready.is_ready(), "the event must be written before A's subscription is up");
        assert!(sa.info().peers_zid().await.count() >= 1, "B must be on A's transport already");

        // A's startup pass runs now and finds nothing: B serves no queryable yet.
        tokio::time::timeout(Duration::from_secs(40), a_join).await.expect("A's join").unwrap();
        assert_eq!(a.lock_rooms().get(&room_id).map_or(0, |r| r.len()), 0, "A's startup pass must miss it");

        // A acquires the room AFTER its startup pass: alice is invited, the secret is
        // recorded and A subscribes — nothing pulls (poll too long, interval 0), so the
        // room sits in A's set, empty, waiting for a trigger.
        let server_a = TestServer::new(router(a.clone()));
        let _an = register_and_bearer(&server_a, "alice").await;
        record_invite(&a, &b, &room_id, "@alice:node-a").await;

        // B comes up: queryables, then token.
        let cu_queries = Arc::new(AtomicUsize::new(0));
        let h = cu_queries.clone();
        let _spy = sb
            .declare_queryable(format!("{prefix}/r/*/catchup"))
            .callback(move |_q| {
                h.fetch_add(1, Ordering::SeqCst);
            })
            .await
            .unwrap();
        assert!(b.cluster_serve().await.is_none());
        tokio::time::timeout(Duration::from_secs(40), b.cluster_join()).await.expect("B's join");

        let deadline = Instant::now() + Duration::from_secs(60);
        let mut got = 0;
        while Instant::now() < deadline {
            got = a.lock_rooms().get(&room_id).map_or(0, |r| r.len());
            if got >= want {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(got, want, "A must pull B's event on B's first token");
        assert!(
            cu_queries.load(Ordering::SeqCst) >= 2,
            "B's queryable must be asked by B's own startup pass and by A's front pass"
        );
        assert_eq!(live_after.load(Ordering::SeqCst), 0, "no live sample may reach A after its subscription");
    }

    // cluster:room_sink_task_dies_with_state:start
    //   purpose: After the last Arc<AppState> is gone, the drain task of every room sink
    //            is finished, also when the owner of the state panics. Observed through
    //            the tasks' abort handles, which do not own them.
    // cluster:room_sink_task_dies_with_state:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn room_sink_task_dies_with_state_even_on_panic() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sa, _sb] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/sink-life");
        let a = AppState::with_cluster_started(started_cfg(sa, &prefix, "node-a")).await;
        let cluster = a.cluster.as_ref().unwrap().clone();
        let mut handles = Vec::new();
        for room in ["!one:node-a", "!two:node-a"] {
            let sink = cluster.sink_for(room).await.unwrap();
            handles.push(sink.task_abort_handle());
        }
        drop(cluster);
        assert!(handles.iter().all(|h| !h.is_finished()), "sink tasks run while the state lives");
        let weak = std::sync::Arc::downgrade(&a);
        let owner = tokio::spawn(async move {
            let _a = a;
            panic!("owner panics holding the state");
        });
        assert!(owner.await.unwrap_err().is_panic());
        for _ in 0..100 {
            if weak.upgrade().is_none() && handles.iter().all(|h| h.is_finished()) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(weak.upgrade().is_none(), "state freed after the panic");
        assert!(handles.iter().all(|h| h.is_finished()), "room sink tasks must be gone");
    }

    // cluster:otk_task_dies_with_state:start
    //   purpose: The serve_otk_claims task holds no strong Arc: after the state is dropped
    //            (normally, and when its owner panics) the state is freed and the runtime
    //            is back at its baseline task count.
    // cluster:otk_task_dies_with_state:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn otk_task_dies_with_state_even_on_panic() {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sa, sb] = mrgd::test_util::open_mesh().await;
        let prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/otk-life");
        let base = alive_tasks();
        let a = AppState::with_cluster_started(started_cfg(sa, &prefix, "node-a")).await;
        mrgd::routes::keys::serve_otk_claims(a.clone()).await.unwrap();
        let weak = std::sync::Arc::downgrade(&a);
        assert!(alive_tasks() > base, "the OTK task runs while the state lives");
        drop(a);
        assert!(wait_gone(&[weak], base).await, "normal drop: state freed, task gone");

        let b = AppState::with_cluster_started(started_cfg(sb, &prefix, "node-b")).await;
        mrgd::routes::keys::serve_otk_claims(b.clone()).await.unwrap();
        let weak = std::sync::Arc::downgrade(&b);
        let owner = tokio::spawn(async move {
            let _b = b;
            panic!("owner panics holding the state");
        });
        assert!(owner.await.unwrap_err().is_panic());
        assert!(wait_gone(&[weak], base).await, "panic: state freed, task gone");
    }
}
