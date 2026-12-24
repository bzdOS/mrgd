// START_AI_HEADER
// MODULE: matrix-hs/src/scripting_test.rs
// PURPOSE: Tests for the DC++-style Lua scripting hook `on_room_visible`.
//          Proves:
//            (1) Scripting::default() is a no-op (no script => spec default:
//                a user never sees rooms they are not joined to).
//            (2) load_dir dispatches on_room_visible: the granted user becomes
//                visible, everyone else stays spec-default.
//            (3) Full /sync round-trip: with a script granting @aki visibility,
//                aki's /sync returns a room aki is NOT a member of; a control
//                user (carol) still does NOT see it. This guards the hook wiring
//                in routes/sync.rs::build_join_rooms.
// DEPENDENCIES: axum-test, serde_json, matrix_hs::{router, AppState}, runtime::scripting
// END_AI_HEADER

mod tests {
    use axum_test::TestServer;
    use serde_json::{json, Value};
    use std::fs;

    use runtime::scripting::Scripting;
    use mrgd::{hub_host, router, AppState};

    // ---- unit: the Scripting engine itself ----

    #[test]
    fn default_is_noop_spec_default() {
        let s = Scripting::default();
        assert!(
            !s.on_room_visible("@aki:localhost", "!room:localhost"),
            "no script loaded => on_room_visible must return spec default (false)"
        );
    }

    #[test]
    fn load_dir_dispatches_hook_for_granted_user_only() {
        let dir = "/tmp/mhs_scripting_unit_test";
        let _ = fs::remove_dir_all(dir);
        fs::create_dir_all(dir).unwrap();
        fs::write(
            format!("{dir}/vis.lua"),
            "function on_room_visible(u, r) return u == \"@aki:localhost\" end\n",
        )
        .unwrap();

        let s = Scripting::default();
        s.load_dir(dir).expect("sandbox load_dir must accept the test script");

        assert!(
            s.on_room_visible("@aki:localhost", "!anything:localhost"),
            "aki must be granted visibility by the script"
        );
        assert!(
            !s.on_room_visible("@other:localhost", "!anything:localhost"),
            "non-aki must keep spec default (not visible)"
        );

        let _ = fs::remove_dir_all(dir);
    }

    // ---- integration: the hook is honoured by /sync ----

    fn server_with_script(server_name: &str, lua_body: &str) -> TestServer {
        let state = AppState::with_server_name(server_name.to_string());
        let dir = format!("/tmp/mhs_scripting_itest_{server_name}");
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(format!("{dir}/hook.lua"), lua_body).unwrap();
        state
            .scripting
            .load_dir(&dir)
            .expect("sandbox load_dir must accept the test script");
        TestServer::new(router(state))
    }

    async fn register(
        server: &TestServer,
        user: &str,
    ) -> (axum::http::HeaderName, axum::http::HeaderValue) {
        let ch: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({ "username": user, "password": "pw" }))
            .await
            .json();
        let sess = ch["session"].as_str().expect("uia session").to_string();
        let reg: Value = server
            .post("/_matrix/client/v3/register")
            .json(&json!({
                "username": user,
                "password": "pw",
                "auth": { "type": "m.login.dummy", "session": sess }
            }))
            .await
            .json();
        let token = reg["access_token"].as_str().expect("access_token");
        (
            axum::http::HeaderName::from_static("authorization"),
            axum::http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        )
    }

    // test:sync_visibility_hook_grants_unjoined_room:start
    //   purpose: alice creates a room. aki (NOT a member) must see it in /sync
    //            because the Lua on_room_visible grants @aki:localhost visibility.
    //            carol (control, not granted) must NOT see it — proves the hook
    //            only extends visibility, never narrows, and only for granted users.
    // test:sync_visibility_hook_grants_unjoined_room:end
    #[tokio::test]
    async fn sync_visibility_hook_grants_unjoined_room() {
        let server = server_with_script(
            "localhost",
            "function on_room_visible(u, r) return u == \"@aki:localhost\" end\n",
        );

        // alice creates a room (alice is joined to it).
        let (a_hn, a_hv) = register(&server, "alice").await;
        let create: Value = server
            .post("/_matrix/client/v3/createRoom")
            .add_header(a_hn, a_hv)
            .json(&json!({}))
            .await
            .json();
        let room_id = create["room_id"].as_str().expect("room_id").to_string();

        // aki is NOT a member of alice's room, but the script grants visibility.
        let (aki_hn, aki_hv) = register(&server, "aki").await;
        let sync: Value = server
            .get("/_matrix/client/v3/sync")
            .add_header(aki_hn, aki_hv)
            .await
            .json();
        let joined = sync["rooms"]["join"].as_object().expect("rooms.join map");
        assert!(
            joined.contains_key(&room_id),
            "aki must SEE alice's room via on_room_visible; got keys: {:?}",
            joined.keys().collect::<Vec<_>>()
        );

        // carol (no grant) must NOT see alice's room — spec default preserved.
        let (c_hn, c_hv) = register(&server, "carol").await;
        let sync_c: Value = server
            .get("/_matrix/client/v3/sync")
            .add_header(c_hn, c_hv)
            .await
            .json();
        let joined_c = sync_c["rooms"]["join"].as_object().expect("rooms.join map");
        assert!(
            !joined_c.contains_key(&room_id),
            "carol must NOT see alice's room (spec default); got keys: {:?}",
            joined_c.keys().collect::<Vec<_>>()
        );

        let _ = fs::remove_dir_all("/tmp/mhs_scripting_itest_localhost");
    }

    // test:hub_view_package_card_guard:start
    //   purpose: Guard for the hub view card after the projection moved into
    //            the plugin package: the shipped plugins/hub package, loaded by
    //            the real scripting host over a fixture hub, gives one card per
    //            task root with the root event, every answer and a sender
    //            signature on each. The numbers are asserted by name (not just
    //            "non-empty"), so a drift in the card shape fails here.
    //   input:  temp fixture hub (projects/alpha.md, tasks.nodeone.events.jsonl
    //           with t1 add + report + attempt + close and t2 add) and a
    //           synthetic vocabulary binding the thread role.
    //   output: thread widget data: cards=2, t1 root sender=head, answers=2,
    //           answer senders [dev, dev], t2 root sender=head, t2 answers=0;
    //           package byte length and sha256 printed by name.
    //   sideEffects: creates/removes the fixture temp dir; no env changes.
    // test:hub_view_package_card_guard:end
    #[test]
    fn hub_view_package_card_guard() {
        use std::path::Path;

        let dir = std::env::temp_dir().join(format!("mhs_cardguard_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let hub = dir.join("hub");
        fs::create_dir_all(hub.join("projects")).unwrap();
        fs::write(hub.join("projects").join("alpha.md"), "# Alpha Project\n").unwrap();
        fs::write(
            hub.join("tasks.nodeone.events.jsonl"),
            [
                r#"{"ev":"add","id":"t1","project":"alpha","agent":"head","ts":100,"text":"ship the card"}"#,
                r#"{"ev":"report","id":"t1","project":"alpha","agent":"dev","ts":101,"kind":"report","text":"first answer"}"#,
                r#"{"ev":"attempt","id":"t1","project":"alpha","agent":"dev","ts":102,"kind":"attempt","text":"second answer"}"#,
                r#"{"ev":"close","id":"t1","project":"alpha","agent":"head","ts":103,"status":"done"}"#,
                r#"{"ev":"add","id":"t2","project":"alpha","agent":"head","ts":104,"text":"other root"}"#,
            ]
            .join("\n")
                + "\n",
        )
        .unwrap();
        let vocab = dir.join("VOCAB.md");
        fs::write(
            &vocab,
            "# Synthetic widget vocabulary (card guard)\n\
             Thread: `FakeThreadCard` and `FakeThreadReply` — thread\n\
             Board: `FakeBoard` — kanban\n\
             Fallback: `HubFallback`\n",
        )
        .unwrap();

        let pkg = Path::new(env!("CARGO_MANIFEST_DIR")).join("plugins/hub");
        let s = Scripting::default();
        s.load_dir(pkg.to_str().expect("utf-8 package path"))
            .expect("hub package must load under the sandbox");
        s.set_hub_dir(&hub);
        s.set_widgets_vocab(&vocab);

        let manifest_text =
            fs::read_to_string(pkg.join("manifest.toml")).expect("read hub manifest");
        let manifest = runtime::manifest::parse_manifest(&manifest_text)
            .expect("hub manifest parses");
        let version = manifest.min_widget_set.version.clone();

        let (bytes, pointer) = s
            .hub_view_package("!hub-alpha:hubd", &version, "HubFallback")
            .expect("hub_widget_view hook exists")
            .expect("package builds");
        let pkg_json: Value = serde_json::from_slice(&bytes).expect("package bytes are JSON");
        let thread = pkg_json
            .get("widgets")
            .and_then(|w| w.as_array())
            .and_then(|ws| {
                ws.iter()
                    .find(|w| w.get("role").and_then(|r| r.as_str()) == Some("thread"))
            })
            .expect("a thread role widget is present");
        assert_eq!(
            thread.get("type").and_then(|t| t.as_str()),
            Some("FakeThreadCard"),
            "thread widget name comes from the vocabulary"
        );
        let data = thread.get("data").expect("thread carries card data");
        let cards = data.get("cards").and_then(|c| c.as_array()).expect("cards array");
        assert_eq!(data.get("n").and_then(|n| n.as_i64()), Some(2), "two task roots");
        assert_eq!(cards.len(), 2, "one card per task root");

        let t1 = cards
            .iter()
            .find(|c| c.get("id").and_then(|i| i.as_str()) == Some("t1"))
            .expect("t1 card present");
        let root_sender = t1
            .get("root")
            .and_then(|r| r.get("sender"))
            .and_then(|s| s.as_str())
            .expect("t1 root carries a sender signature");
        assert_eq!(root_sender, "head");
        let answers = t1.get("answers").and_then(|a| a.as_array()).expect("answers");
        let senders: Vec<&str> = answers
            .iter()
            .map(|a| a.get("sender").and_then(|s| s.as_str()).unwrap_or("?"))
            .collect();
        assert_eq!(answers.len(), 3, "t1 carries the report, the attempt and the close");
        assert_eq!(senders, vec!["dev", "dev", "head"], "answers keep their writer's signature");

        let t2 = cards
            .iter()
            .find(|c| c.get("id").and_then(|i| i.as_str()) == Some("t2"))
            .expect("t2 card present");
        assert_eq!(
            t2.get("root").and_then(|r| r.get("sender")).and_then(|s| s.as_str()),
            Some("head")
        );
        assert_eq!(t2.get("n_answers").and_then(|n| n.as_i64()), Some(0));

        eprintln!(
            "CARD_GUARD widget=FakeThreadCard cards=2 t1_root_sender=head t1_answers=3 \
             t1_answer_senders={senders:?} t2_root_sender=head t2_answers=0 \
             package_bytes={} package_sha256={}",
            bytes.len(),
            pointer.sha256
        );
        let _ = fs::remove_dir_all(&dir);
    }

    // ───────────── C2 plugin outbox → hub journal ─────────────
    // Fixture hub directory + real plugins/hub plugin + the hub replicator
    // tick: the plugin queues typed writes through hub_send, the tick drains
    // them after materialise under MATRIX_HS_HUB_DECISIONS and appends them
    // to journal.<node>.jsonl via the ingest_* append class. No network, no
    // stand, only a temp hub fixture.

    fn c2_tmp(tag: &str) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU32, Ordering};
        static N: AtomicU32 = AtomicU32::new(0);
        let d = std::env::temp_dir().join(format!(
            "mhs_c2_{tag}_{}_{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(d.join(".mxstate")).unwrap();
        fs::create_dir_all(d.join("projects")).unwrap();
        fs::write(d.join("projects").join("alpha.md"), "# Alpha\n").unwrap();
        d
    }

    fn c2_cfg(dir: &std::path::Path, decisions: bool) -> runtime::hub::HubReplicConfig {
        runtime::hub::HubReplicConfig {
            hub_dir: dir.to_path_buf(),
            node: "hubtest".to_string(),
            poll_ms: 40,
            state_dir: dir.join(".mxstate"),
            readonly: false,
            per_project: false,
            send_cmd: None,
            owner_mxid: None,
            owner_name: None,
            notice_gap_ms: 60_000,
            notice_clock: Default::default(),
            operators: vec!["@role:hubtest".to_string()],
            keep: Default::default(),
            decisions,
        }
    }

    fn c2_plugin(dir: &std::path::Path) -> Scripting {
        let pkg = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("plugins/hub");
        let s = Scripting::default();
        s.load_dir(pkg.to_str().expect("utf-8 plugin path"))
            .expect("hub plugin must load under the sandbox");
        s.set_hub_dir(dir);
        s
    }

    async fn c2_wait_for(mut pred: impl FnMut() -> bool) -> bool {
        for _ in 0..100 {
            if pred() {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
        }
        pred()
    }

    fn c2_has(path: &std::path::Path, marker: &str) -> bool {
        fs::read_to_string(path)
            .map(|s| s.contains(marker))
            .unwrap_or(false)
    }

    // test:c2_plugin_outbox_answer_is_applied_after_materialise:start
    //   purpose: A role-chat answer queued by plugins/hub through hub_send as
    //            {kind="answer", card, value="yes"} is drained by the hub tick
    //            after materialise and appended to this node's journal through
    //            the ingest append class.
    //   input:  temp fixture hub dir, real plugins/hub, driver decisions=true.
    //   output: journal.hubtest.jsonl holds one decision: yes line for the card.
    //   sideEffects: temp fixture dir; spawned driver task.
    // test:c2_plugin_outbox_answer_is_applied_after_materialise:end
    #[tokio::test]
    async fn c2_plugin_outbox_answer_is_applied_after_materialise() {
        let dir = c2_tmp("answer");
        let state = AppState::with_server_name("hubtest".to_string());
        let plugin = c2_plugin(&dir);
        let queued = plugin
            .on_message("@role:hubtest", "!hub-alpha:hubd", "answer card-z yes")
            .expect("on_message hook exists")
            .expect("on_message must not error");
        assert!(queued, "the answer form must queue a plugin outbox write");

        assert!(runtime::hub::spawn_with(
            std::sync::Arc::new(hub_host::HubState::new(state.clone())),
            c2_cfg(&dir, true),
        ));
        let journal = dir.join("journal.hubtest.jsonl");
        assert!(
            c2_wait_for(|| c2_has(&journal, "decision: yes ref=card-z from=plugin:answer")).await,
            "plugin answer write must reach the journal: {:?}",
            fs::read_to_string(&journal).ok()
        );
        let text = fs::read_to_string(&journal).unwrap_or_default();
        assert_eq!(
            text.lines().filter(|l| l.starts_with("decision:")).count(),
            1,
            "one answer write files exactly one line: {text}"
        );
    }

    // test:c2_plugin_outbox_reaction_maps_to_no:start
    //   purpose: A ❌ reaction delivered to plugins/hub on_reaction maps to
    //            value=no in the typed outbox write and the hub tick appends
    //            the `decision: no` journal line named after the card.
    //   input:  temp fixture hub dir, real plugins/hub, driver decisions=true.
    //   output: journal.hubtest.jsonl holds decision: no ref=card-r from=plugin:reaction.
    //   sideEffects: temp fixture dir; spawned driver task.
    // test:c2_plugin_outbox_reaction_maps_to_no:end
    #[tokio::test]
    async fn c2_plugin_outbox_reaction_maps_to_no() {
        let dir = c2_tmp("reaction");
        let state = AppState::with_server_name("hubtest".to_string());
        let plugin = c2_plugin(&dir);
        let queued = plugin
            .on_reaction("@role:hubtest", "!hub-alpha:hubd", "card-r", "❌")
            .expect("on_reaction hook exists")
            .expect("on_reaction must not error");
        assert!(queued, "❌ must queue a reaction outbox write");

        assert!(runtime::hub::spawn_with(
            std::sync::Arc::new(hub_host::HubState::new(state.clone())),
            c2_cfg(&dir, true),
        ));
        let journal = dir.join("journal.hubtest.jsonl");
        assert!(
            c2_wait_for(|| c2_has(&journal, "decision: no ref=card-r from=plugin:reaction")).await,
            "❌ reaction must file decision: no: {:?}",
            fs::read_to_string(&journal).ok()
        );
        let text = fs::read_to_string(&journal).unwrap_or_default();
        assert!(
            !text.contains("decision: yes"),
            "❌ must not file a yes line: {text}"
        );
    }

    // test:c2_outbox_skipped_when_switch_off:start
    //   purpose: With MATRIX_HS_HUB_DECISIONS off (decisions=false) a queued
    //            plugin answer write is drained but never appended: the switch
    //            is the only write authority. Liveness: the tick seeded the hub
    //            room in AppState before the assertion.
    //   input:  temp fixture hub dir, real plugins/hub, driver decisions=false.
    //   output: no decision: line in journal.hubtest.jsonl after several ticks.
    //   sideEffects: temp fixture dir; spawned driver task.
    // test:c2_outbox_skipped_when_switch_off:end
    #[tokio::test]
    async fn c2_outbox_skipped_when_switch_off() {
        let dir = c2_tmp("off");
        let state = AppState::with_server_name("hubtest".to_string());
        let plugin = c2_plugin(&dir);
        assert!(
            plugin
                .on_message("@role:hubtest", "!hub-alpha:hubd", "answer card-off yes")
                .expect("on_message hook exists")
                .expect("on_message must not error")
        );
        assert!(runtime::hub::spawn_with(
            std::sync::Arc::new(hub_host::HubState::new(state.clone())),
            c2_cfg(&dir, false),
        ));
        let ticked = c2_wait_for(|| {
            state
                .room_state
                .lock()
                .map(|rs| rs.contains_key("!hubd-hub:hubd"))
                .unwrap_or(false)
        })
        .await;
        assert!(ticked, "the driver must run at least one tick");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let journal = dir.join("journal.hubtest.jsonl");
        let text = fs::read_to_string(&journal).unwrap_or_default();
        assert!(
            !text.contains("decision:"),
            "switch off must skip the plugin outbox append: {text}"
        );
    }

    // test:c2_outbox_cursor_does_not_duplicate:start
    //   purpose: A repeated plugin delivery of the same write (queued twice
    //            before the tick and again after it) appends exactly one journal
    //            line, and the hubrep-outbox.seen cursor records the key once.
    //   input:  temp fixture hub dir, real plugins/hub, driver decisions=true.
    //   output: one decision: yes line; one non-empty line in hubrep-outbox.seen.
    //   sideEffects: temp fixture hub dir; spawned driver task.
    // test:c2_outbox_cursor_does_not_duplicate:end
    #[tokio::test]
    async fn c2_outbox_cursor_does_not_duplicate() {
        let dir = c2_tmp("dedup");
        let state = AppState::with_server_name("hubtest".to_string());
        let plugin = c2_plugin(&dir);
        for _ in 0..2 {
            assert!(
                plugin
                    .on_message("@role:hubtest", "!hub-alpha:hubd", "answer card-dup yes")
                    .expect("on_message hook exists")
                    .expect("on_message must not error")
            );
        }
        assert!(runtime::hub::spawn_with(
            std::sync::Arc::new(hub_host::HubState::new(state.clone())),
            c2_cfg(&dir, true),
        ));
        let journal = dir.join("journal.hubtest.jsonl");
        assert!(
            c2_wait_for(|| c2_has(&journal, "decision: yes ref=card-dup from=plugin:answer")).await,
            "first delivery must reach the journal"
        );
        // Redeliver the same write after the cursor was written.
        assert!(
            plugin
                .on_message("@role:hubtest", "!hub-alpha:hubd", "answer card-dup yes")
                .expect("on_message hook exists")
                .expect("on_message must not error")
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let text = fs::read_to_string(&journal).unwrap_or_default();
        assert_eq!(
            text.lines().filter(|l| l.starts_with("decision:")).count(),
            1,
            "duplicate delivery must not append twice: {text}"
        );
        let seen = fs::read_to_string(dir.join(".mxstate").join("hubrep-outbox.seen"))
            .unwrap_or_default();
        assert_eq!(
            seen.lines().filter(|l| !l.trim().is_empty()).count(),
            1,
            "cursor must advance exactly once, seen: {seen:?}"
        );
        assert!(
            seen.contains("answer:card-dup:yes"),
            "cursor keeps the stable write key: {seen:?}"
        );
    }
}
