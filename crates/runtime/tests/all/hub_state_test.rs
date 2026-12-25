// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_state_test.rs
// PURPOSE: Golden test of GET /_mrgd/hub_state: the endpoint's JSON equals the
//          hub-rooms state model built from the same mirror, AND equals a
//          literal expected document; the card key comes from the crate; the
//          endpoint is read-only and refuses a missing token. Runs on a hubd
//          copy created in $TMPDIR, never against a live hub.
// DEPENDENCIES: axum-test, serde_json, mrgd::{router, AppState, auth},
//          hub_rooms, runtime (no cluster)
// END_AI_HEADER

mod tests {
    use mrgd::{auth, router, AppState};
    use axum::http::{HeaderName, HeaderValue};
    use axum_test::TestServer;
    use hub_rooms::{build_hub_state, task_root_key, HubStateInput};
    use serde_json::{json, Value};
    use std::path::{Path, PathBuf};

    // CONTRACT: Fresh per-test hubd copy with the mirror layout the bridge
    // reads: project dirs, task events, a journal and two queue files.
    fn hub_copy(tag: &str) -> test_dir::TestDir {
        let dir = test_dir::TestDir::new(format!("mhs_hubstate_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("projects")).unwrap();
        std::fs::create_dir_all(dir.join("queues")).unwrap();
        std::fs::write(dir.join("projects").join("alpha.md"), "# Alpha\n").unwrap();
        std::fs::write(
            dir.join("tasks.node.events.jsonl"),
            [
                r#"{"ev":"add","id":"t1","project":"alpha"}"#,
                r#"{"ev":"add","id":"t2","project":"beta"}"#,
                r#"{"ev":"close","id":"t1","project":"alpha"}"#,
            ]
            .join("\n")
                + "\n",
        )
        .unwrap();
        std::fs::write(
            dir.join("journal.node.jsonl"),
            [
                r#"{"ts":1000,"project":"alpha","agent":"dev","kind":"note","text":"hello","task":"t1"}"#,
                r#"{"ts":1001,"project":"beta","agent":"head","kind":"decision","text":"✅ accepted","task":"t2"}"#,
                r#"{"ts":1002,"project":"alpha","agent":"head","kind":"verdict","text":"❌ rejected","task":"t1"}"#,
            ]
            .join("\n")
                + "\n",
        )
        .unwrap();
        std::fs::write(
            dir.join("queues").join("dev.node.queue.md"),
            "## 2026-12-04 15:09 · from head\nrun the tests\n",
        )
        .unwrap();
        std::fs::write(
            dir.join("queues").join("owner.queue.md"),
            "## 2026-12-04 15:10 · from head\ndecide\n",
        )
        .unwrap();
        dir
    }

    // CONTRACT: Every file under dir as (relative path, bytes), sorted.
    fn snapshot(dir: &Path) -> Vec<(String, Vec<u8>)> {
        fn walk(root: &Path, dir: &Path, out: &mut Vec<(String, Vec<u8>)>) {
            let Ok(entries) = std::fs::read_dir(dir) else { return };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(root, &path, out);
                } else {
                    let rel = path.strip_prefix(root).unwrap().to_string_lossy().to_string();
                    out.push((rel, std::fs::read(&path).unwrap()));
                }
            }
        }
        let mut out = Vec::new();
        walk(dir, dir, &mut out);
        out.sort();
        out
    }

    // CONTRACT: The expected document, written out by hand from the fixture.
    fn expected() -> Value {
        json!({
            "tasks": [
                {"id": "t1", "status": "done"},
                {"id": "t2", "status": "open"},
            ],
            "journal": [
                {"ts": 1000, "project": "alpha", "agent": "dev", "kind": "note", "task": "t1", "text": "hello"},
                {"ts": 1001, "project": "beta", "agent": "head", "kind": "decision", "task": "t2", "text": "✅ accepted"},
                {"ts": 1002, "project": "alpha", "agent": "head", "kind": "verdict", "task": "t1", "text": "❌ rejected"},
            ],
            "queue": [
                {"role": "dev", "node": "node", "ts": "2026-12-04 15:09", "from": "head", "body": "run the tests"},
                {"role": "owner", "node": null, "ts": "2026-12-04 15:10", "from": "head", "body": "decide"},
            ],
            "decisions": [
                {"task": "t1", "project": "alpha", "decision": "❌"},
                {"task": "t2", "project": "beta", "decision": "✅"},
            ],
        })
    }

    // test:hub_state_endpoint_equals_crate_model:start
    //   purpose: GET /_mrgd/hub_state with a Bearer token answers the literal
    //            golden document, which is also exactly what the hub-rooms
    //            model builds from the same mirror text.
    //   input:  the fixture copy, a signed token
    //   output: 200 and three equal documents
    //   sideEffects: creates and removes the temp copy
    // test:hub_state_endpoint_equals_crate_model:end
    #[tokio::test]
    async fn hub_state_endpoint_equals_crate_model() {
        let dir = hub_copy("golden");
        let state = AppState::new();
        state.set_hub_dir(Some(dir.clone()));
        state.set_hub_operators(vec!["@tester:localhost".to_string()]);
        let token = auth::sign_token(&state.token_secret, "@tester:localhost", "DEV1", 0);
        let server = TestServer::new(router(state));
        let response = server
            .get("/_mrgd/hub_state")
            .add_header(
                HeaderName::from_static("authorization"),
                HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
            )
            .await;
        response.assert_status_ok();
        let served: Value = response.json();
        let input = HubStateInput {
            task_events: vec![
                r#"{"ev":"add","id":"t1","project":"alpha"}"#.to_string(),
                r#"{"ev":"add","id":"t2","project":"beta"}"#.to_string(),
                r#"{"ev":"close","id":"t1","project":"alpha"}"#.to_string(),
            ],
            journal_lines: vec![
                r#"{"ts":1000,"project":"alpha","agent":"dev","kind":"note","text":"hello","task":"t1"}"#.to_string(),
                r#"{"ts":1001,"project":"beta","agent":"head","kind":"decision","text":"✅ accepted","task":"t2"}"#.to_string(),
                r#"{"ts":1002,"project":"alpha","agent":"head","kind":"verdict","text":"❌ rejected","task":"t1"}"#.to_string(),
            ],
            queue_files: vec![
                (
                    "dev.node.queue.md".to_string(),
                    "## 2026-12-04 15:09 · from head\nrun the tests\n".to_string(),
                ),
                (
                    "owner.queue.md".to_string(),
                    "## 2026-12-04 15:10 · from head\ndecide\n".to_string(),
                ),
            ],
        };
        let model = build_hub_state(&input).to_json();
        assert_eq!(served, expected());
        assert_eq!(model, expected());
        let _ = std::fs::remove_dir_all(&dir);
    }

    // test:card_key_comes_from_the_crate:start
    //   purpose: The task-root card key is the crate's function, and the
    //            runtime hub module re-exports the crate's content key (no
    //            second definition on the server side).
    //   input:  none
    //   output: the exact key for a root and for an edit
    //   sideEffects: none
    // test:card_key_comes_from_the_crate:end
    #[test]
    fn card_key_comes_from_the_crate() {
        assert_eq!(
            task_root_key("mrgd", "t1", 0, None),
            json!({"kind": "task-root", "project": "mrgd", "task": "t1", "version": 0})
        );
        assert_eq!(
            task_root_key("mrgd", "t1", 1, Some("$root")),
            json!({"kind": "task-root", "project": "mrgd", "task": "t1", "version": 1, "root": "$root"})
        );
        assert_eq!(
            runtime::hub::PROJECT_CONTENT_KEY,
            hub_rooms::PROJECT_CONTENT_KEY
        );
    }

    // test:hub_state_is_read_only_and_needs_a_token:start
    //   purpose: Without a Bearer token the endpoint refuses (M_MISSING_TOKEN),
    //            and a served read changes no file in the hub copy.
    //   input:  the fixture copy, no token then a token
    //   output: 401, then 200 with the copy byte-identical
    //   sideEffects: creates and removes the temp copy
    // test:hub_state_is_read_only_and_needs_a_token:end
    #[tokio::test]
    async fn hub_state_is_read_only_and_needs_a_token() {
        let dir = hub_copy("readonly");
        let before = snapshot(&dir);
        let state = AppState::new();
        state.set_hub_dir(Some(dir.clone()));
        state.set_hub_operators(vec!["@tester:localhost".to_string()]);
        let token = auth::sign_token(&state.token_secret, "@tester:localhost", "DEV1", 0);
        let state_secret = state.token_secret.clone();
        let server = TestServer::new(router(state));

        let refused = server.get("/_mrgd/hub_state").await;
        refused.assert_status_unauthorized();
        let body: Value = refused.json();
        assert_eq!(body["errcode"], "M_MISSING_TOKEN");

        let ok = server
            .get("/_mrgd/hub_state")
            .add_header(
                HeaderName::from_static("authorization"),
                HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
            )
            .await;
        ok.assert_status_ok();

        let other = auth::sign_token(&state_secret, "@other:localhost", "DEV2", 0);
        for method_path in ["/_mrgd/hub_state", "/_mrgd/hub_sync"] {
            server
                .get(method_path)
                .add_header(
                    HeaderName::from_static("authorization"),
                    HeaderValue::from_str(&format!("Bearer {other}")).unwrap(),
                )
                .await
                .assert_status_forbidden();
        }
        assert_eq!(snapshot(&dir), before, "the endpoint wrote into the hub copy");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
