// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_sync_test.rs
// PURPOSE: Contract test of the client-facing hub sync surface
//          (GET/POST /_mrgd/hub_sync) on a fixture hub catalog: the three
//          status values offline -> synced(time) -> syncing, the call's effect
//          on the catalog, that a status read writes nothing, and that both
//          methods refuse a missing token. Local bare peer under $TMPDIR,
//          never a live hub.
// DEPENDENCIES: axum-test, serde_json, mrgd::{auth, router, AppState}
// END_AI_HEADER

mod tests {
    use mrgd::{auth, router, AppState};
    use axum::http::{HeaderName, HeaderValue};
    use axum_test::TestServer;
    use serde_json::Value;
    use std::path::{Path, PathBuf};
    use runtime::hub_git::{ref_target, register_peer_carrier};
    use std::sync::Arc;

    // tmp:start
    //   purpose: unique throwaway root under the system temp dir
    //   input:   tag for the test
    //   output:  created empty directory path
    //   sideEffects: removes any previous same-named dir, then creates it
    // tmp:end
    fn tmp(tag: &str) -> test_dir::TestDir {
        let dir = test_dir::TestDir::new(format!(
            "mhs_hubsync_surface_{tag}_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    // Fixtures on the same in-process git library the node uses.
    fn init(dir: &Path, bare: bool) {
        let mut options = git2::RepositoryInitOptions::new();
        options.bare(bare).initial_head("main");
        git2::Repository::init_opts(dir, &options).unwrap();
    }

    fn add_remote(dir: &Path, name: &str, url: &str) {
        git2::Repository::open(dir)
            .unwrap()
            .remote(name, url)
            .unwrap();
    }

    fn commit_all(dir: &Path, message: &str) {
        let repo = git2::Repository::open(dir).unwrap();
        let mut index = repo.index().unwrap();
        index
            .add_all(["*"], git2::IndexAddOption::DEFAULT, None)
            .unwrap();
        index.write().unwrap();
        let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
        let who = git2::Signature::now("node", "node@example.com").unwrap();
        let parent = repo.head().unwrap().peel_to_commit().unwrap();
        repo.commit(Some("HEAD"), &who, &who, message, &tree, &[&parent])
            .unwrap();
    }

    fn show(dir: &Path, spec: &str) -> String {
        let repo = git2::Repository::open(dir).unwrap();
        let blob = repo.revparse_single(spec).unwrap().peel_to_blob().unwrap();
        let text = String::from_utf8_lossy(blob.content()).into_owned();
        text
    }

    // bearer:start
    //   purpose: the Authorization header a client sends
    //   input:   access token
    //   output:  header name and value
    //   sideEffects: none
    // bearer:end
    fn bearer(token: &str) -> (HeaderName, HeaderValue) {
        (
            HeaderName::from_static("authorization"),
            HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        )
    }

    async fn status(server: &TestServer, token: &str) -> Value {
        let (name, value) = bearer(token);
        let response = server.get("/_mrgd/hub_sync").add_header(name, value).await;
        response.assert_status_ok();
        response.json()
    }

    // snapshot:start
    //   purpose: every file under a directory as (relative path, bytes),
    //            sorted, to prove a status read changes nothing
    //   input:   root
    //   output:  sorted list
    //   sideEffects: reads the tree
    // snapshot:end
    fn snapshot(root: &Path) -> Vec<(String, Vec<u8>)> {
        fn walk(root: &Path, dir: &Path, out: &mut Vec<(String, Vec<u8>)>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(root, &path, out);
                } else {
                    let rel = path
                        .strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .to_string();
                    out.push((rel, std::fs::read(&path).unwrap()));
                }
            }
        }
        let mut out = Vec::new();
        walk(root, root, &mut out);
        out.sort();
        out
    }

    // test:hub_sync_surface_reports_three_states_on_fixture_hub:start
    //   purpose: The whole client contract on a fixture catalog with a local
    //            bare peer: offline before any peer, synced with the time of
    //            the success after the call, syncing while a call is in
    //            flight, and synced again after it. A status read is pure.
    //   input:   none (temp catalog and bare peer under the temp dir)
    //   output:  assertions on the JSON bodies and on the catalog
    //   sideEffects: creates local repos/files in a temp dir only
    // test:hub_sync_surface_reports_three_states_on_fixture_hub:end
    #[tokio::test]
    async fn hub_sync_surface_reports_three_states_on_fixture_hub() {
        let root = tmp("three");
        let hub = root.join("hub");
        std::fs::create_dir_all(hub.join("projects")).unwrap();
        std::fs::write(hub.join("projects").join("card.md"), "v1").unwrap();
        init(&hub, false);

        let state = AppState::new();
        state.set_hub_dir(Some(hub.clone()));
        state.set_hub_operators(vec!["@tester:localhost".to_string()]);
        let token = auth::sign_token(&state.token_secret, "@tester:localhost", "DEV1", 0);
        let server = TestServer::new(router(state.clone()));
        let probe = TestServer::new(router(state.clone()));

        // Both methods refuse a missing token.
        server.get("/_mrgd/hub_sync").await.assert_status_unauthorized();
        server
            .post("/_mrgd/hub_sync")
            .await
            .assert_status_unauthorized();

        // offline: no peer is configured yet. A status read writes nothing.
        let before = snapshot(&hub);
        let offline = status(&server, &token).await;
        assert_eq!(offline, serde_json::json!({"state": "offline"}));
        assert_eq!(snapshot(&hub), before, "the status read wrote into the hub");

        // A local bare peer; the call publishes the catalog to it.
        let peer = root.join("peer.git");
        let peer_s = peer.to_str().unwrap();
        init(&peer, true);
        add_remote(&hub, "origin", peer_s);

        let (name, value) = bearer(&token);
        let response = server
            .post("/_mrgd/hub_sync")
            .add_header(name, value)
            .await;
        response.assert_status_ok();
        let synced: Value = response.json();
        assert_eq!(synced["state"], "synced");
        let at = synced["last_success_ms"]
            .as_u64()
            .expect("synced carries the time of the last success");
        assert!(at > 0);

        // The status read reports the same success and its time.
        let read = status(&server, &token).await;
        assert_eq!(read["state"], "synced");
        assert!(read["last_success_ms"].as_u64().unwrap() >= at);

        // A local commit leaves the catalog ahead of the peer, so the next
        // call must publish. A second peer on the node's own transport, walked
        // after "origin", holds the call until the test releases it, which is
        // the in-flight window.
        std::fs::write(hub.join("projects").join("card.md"), "v2-local").unwrap();
        commit_all(&hub, "node: v2");
        let marker = root.join("release-peer");
        let release = marker.clone();
        register_peer_carrier(Arc::new(move |repo, _remote, _url, branch| {
            for _ in 0..400 {
                if release.exists() {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            Ok(ref_target(repo, &format!("refs/heads/{branch}")))
        }));
        add_remote(&hub, "slow", "mrgd://slow");

        let call_token = token.clone();
        let call = tokio::spawn(async move {
            let (name, value) = bearer(&call_token);
            server
                .post("/_mrgd/hub_sync")
                .add_header(name, value)
                .await
        });
        let mut saw_syncing = false;
        for _ in 0..1000 {
            if status(&probe, &token).await["state"] == "syncing" {
                saw_syncing = true;
                std::fs::write(&marker, "go").unwrap();
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let response = call.await.unwrap();
        assert!(saw_syncing, "the in-flight call was never visible as syncing");
        response.assert_status_ok();
        let finished: Value = response.json();
        assert_eq!(finished["state"], "synced");
        assert_eq!(status(&probe, &token).await["state"], "synced");

        // The node's commit reached the peer.
        assert_eq!(show(&peer, "main:projects/card.md"), "v2-local");

        let _ = std::fs::remove_dir_all(&root);
    }
}
