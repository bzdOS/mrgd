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

#[cfg(test)]
mod tests {
    use axum_test::TestServer;
    use serde_json::{json, Value};
    use std::fs;

    use runtime::scripting::Scripting;
    use crate::{router, AppState};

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
}
