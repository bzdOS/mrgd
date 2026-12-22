// START_AI_HEADER
// MODULE: crates/runtime/tests/seam_remote_parity.rs
// PURPOSE: Seam acceptance: one and the same Lua plugin produces the same named
//          hook results on an in-process carrier and on a remote carrier reached
//          through a client trait over the client-server API. Both carriers load
//          the same package from plugins/hub and the same fixture hub data; the
//          results are compared key by key and a divergence lists every key.
// DEPENDENCIES: runtime::scripting::Scripting, runtime::manifest::Pointer,
//          serde_json, std. No live hub, no network, no writes outside temp dirs.
// PUBLIC_API: none (integration test crate).
// END_AI_HEADER

#[cfg(feature = "scripting")]
mod parity {
    use runtime::scripting::Scripting;
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, Mutex};

    const ROOM: &str = "!hub-demo:hubd";
    const WIDGET_VERSION: &str = "1.0.0";
    const FALLBACK: &str = "HubFallback";
    const SNAPSHOT_PATH: &str = "/_matrix/client/v3/hub/snapshot";

    // fixture_hooks_lua:start
    //   purpose: The hook half of the plugin fixture: named callbacks over the
    //            read-only hub surface, including one that queues an outgoing
    //            message, so the named result carries both answers and events.
    //            Loaded after the package, so its hooks replace the package's
    //            hooks of the same name.
    //   input:  none (Lua source text).
    //   output: the Lua source of the hook file.
    //   sideEffects: none.
    // fixture_hooks_lua:end
    fn fixture_hooks_lua() -> &'static str {
        r#"
function on_room_visible(user, room)
    return hub_plugin_overview(room).rooms > 0
end

function on_message(user, room, body)
    local overview = hub_plugin_overview(room)
    hub_send(room, "seen:" .. tostring(overview.events))
    return overview.events > 0
end

function on_command(user, room, command, args)
    return tostring(command) == "ping" and hub_plugin_overview(room).tail > 0
end

function on_timer(now)
    return now > 0
end
"#
    }

    // fixture_files:start
    //   purpose: The hub data both carriers must see: one project card, one task
    //            event log with an open and a close, and one journal tail.
    //   input:  none.
    //   output: relative path to file text, in the on-disk hub format.
    //   sideEffects: none.
    // fixture_files:end
    // START_mrgd
    // END_mrgd
    fn fixture_files() -> BTreeMap<String, String> {
        let mut files = BTreeMap::new();
        files.insert(
            "projects/demo.md".to_string(),
            "# Demo\n\n- slug: demo\n\n## Digest\n\ndemo digest\n\n## Facts\n\ndemo facts\n"
                .to_string(),
        );
        files.insert(
            "tasks.node.events.jsonl".to_string(),
            "{\"id\":\"demo-1\",\"ev\":\"open\",\"project\":\"demo\"}\n{\"id\":\"demo-1\",\"ev\":\"close\",\"project\":\"demo\"}\n"
                .to_string(),
        );
        files.insert(
            "journal.node.jsonl".to_string(),
            "{\"line\":\"task: demo-1 created\",\"project\":\"demo\"}\n{\"line\":\"task: demo-1 closed\",\"project\":\"demo\"}\n"
                .to_string(),
        );
        files
    }

    // base_dir:start
    //   purpose: A fresh directory under the OS temp dir, unique per test tag
    //            and process, so no carrier reads another carrier's files.
    //   input:  test tag.
    //   output: the directory path, emptied before use.
    //   sideEffects: removes a previous directory with the same name.
    // base_dir:end
    static SEQ: AtomicU64 = AtomicU64::new(0);

    fn base_dir(tag: &str) -> PathBuf {
        let n = SEQ.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "seam_remote_parity_{tag}_{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create fixture base dir");
        dir
    }

    // write_files:start
    //   purpose: Materialise a snapshot of relative path to text into a directory.
    //   input:  destination directory and the snapshot.
    //   output: none.
    //   sideEffects: creates parent directories and writes each file.
    // write_files:end
    fn write_files(dir: &Path, files: &BTreeMap<String, String>) {
        for (rel, text) in files {
            let path = dir.join(rel);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).expect("create snapshot parent dir");
            }
            std::fs::write(&path, text).expect("write snapshot file");
        }
    }

    // scripts_dir:start
    //   purpose: A flat scripts directory holding the real hub package module
    //            from plugins/hub plus the hook fixture, so both carriers load
    //            byte-identical Lua.
    //   input:  base directory.
    //   output: the scripts directory path.
    //   sideEffects: copies the package module and writes the hook file.
    // scripts_dir:end
    fn scripts_dir(base: &Path) -> PathBuf {
        let dir = base.join("scripts");
        std::fs::create_dir_all(&dir).expect("create scripts dir");
        let package = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../plugins/hub/hub.lua");
        let module = std::fs::read_to_string(&package).expect("read the hub package module");
        std::fs::write(dir.join("hub.lua"), module).expect("write the hub package module");
        // Scripts load in name order and the last definition of a hook wins.
        std::fs::write(dir.join("zz_fixture_hooks.lua"), fixture_hooks_lua())
            .expect("write the hook fixture");
        dir
    }

    // named_results:start
    //   purpose: Run the plugin's named hooks through one carrier's scripting
    //            host and collect a name -> answer map covering the rendered
    //            view, membership, message, command, timer and outgoing events.
    //   input:  the carrier's scripting host and the project room id.
    //   output: ordered named results.
    //   sideEffects: drains the host outbox.
    // named_results:end
    fn named_results(s: &Scripting, room: &str) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        match s.hub_view_package(room, WIDGET_VERSION, FALLBACK) {
            Some(Ok((bytes, pointer))) => {
                out.insert(
                    "view.json".to_string(),
                    String::from_utf8_lossy(&bytes).into_owned(),
                );
                out.insert("view.sha256".to_string(), pointer.sha256);
                out.insert(
                    "view.widget_set_version".to_string(),
                    pointer.widget_set_version,
                );
                out.insert("view.fallback_text".to_string(), pointer.fallback_text);
            }
            Some(Err(err)) => {
                out.insert("view.error".to_string(), err);
            }
            None => {
                out.insert("view.missing".to_string(), "none".to_string());
            }
        }
        out.insert(
            "room_visible".to_string(),
            format!("{}", s.on_room_visible("@ops:test", room)),
        );
        out.insert(
            "message".to_string(),
            format!("{:?}", s.on_message("@ops:test", room, "hello")),
        );
        out.insert(
            "command".to_string(),
            format!("{:?}", s.on_command("@ops:test", room, "ping", "")),
        );
        out.insert("timer".to_string(), format!("{:?}", s.on_timer(1234)));
        out.insert("sends".to_string(), format!("{:?}", s.take_sends()));
        out
    }

    // cs_api:start
    //   purpose: The client trait over the client-server API used by the remote
    //            carrier. Only two shaped calls are needed: fetch a hub snapshot
    //            and publish one during catch-up. The transport is in-process so
    //            the test stays deterministic and touches no live service.
    //   input:  path and optional JSON body.
    //   output: JSON response text or an error reason.
    //   sideEffects: as the node's snapshot handler.
    // cs_api:end
    trait CsApi {
        fn get(&self, path: &str) -> Result<String, String>;
        fn post(&self, path: &str, body: &str) -> Result<String, String>;
    }

    // cs_node:start
    //   purpose: One node of the two-node fixture. It owns a snapshot map and
    //            answers the two client-server shaped calls over its own state.
    //   input:  node name and optional initial snapshot.
    //   output: the node value (Arc shares the snapshot).
    //   sideEffects: none beyond its own memory.
    // cs_node:end
    struct CsNode {
        node: String,
        files: Mutex<BTreeMap<String, String>>,
    }

    impl CsNode {
        fn new(node: &str, files: BTreeMap<String, String>) -> Self {
            CsNode {
                node: node.to_string(),
                files: Mutex::new(files),
            }
        }

        fn name(&self) -> &str {
            &self.node
        }
    }

    impl CsApi for CsNode {
        fn get(&self, path: &str) -> Result<String, String> {
            if path != SNAPSHOT_PATH {
                return Err(format!("{}: no such resource {}", self.node, path));
            }
            let files = self.files.lock().map_err(|e| e.to_string())?;
            serde_json::to_string(&*files).map_err(|e| e.to_string())
        }

        fn post(&self, path: &str, body: &str) -> Result<String, String> {
            if path != SNAPSHOT_PATH {
                return Err(format!("{}: no such resource {}", self.node, path));
            }
            let files: BTreeMap<String, String> =
                serde_json::from_str(body).map_err(|e| e.to_string())?;
            let mut guard = self.files.lock().map_err(|e| e.to_string())?;
            *guard = files;
            Ok("ok".to_string())
        }
    }

    // cs_cluster:start
    //   purpose: The two-node fixture: origin serves the fixture snapshot, peer
    //            starts empty and catches up through the client trait before the
    //            remote carrier runs the plugin against the peer's bus.
    //   input:  fixture snapshot.
    //   output: the cluster with both nodes.
    //   sideEffects: none until catch_up is called.
    // cs_cluster:end
    struct CsCluster {
        origin: Arc<CsNode>,
        peer: Arc<CsNode>,
    }

    impl CsCluster {
        fn new(files: BTreeMap<String, String>) -> Self {
            CsCluster {
                origin: Arc::new(CsNode::new("origin", files)),
                peer: Arc::new(CsNode::new("peer", BTreeMap::new())),
            }
        }

        fn catch_up(&self) -> BTreeMap<String, String> {
            let body = self
                .origin
                .get(SNAPSHOT_PATH)
                .expect("origin serves a snapshot");
            let answer = self
                .peer
                .post(SNAPSHOT_PATH, &body)
                .expect("peer accepts a snapshot");
            assert_eq!(answer, "ok", "catch-up answer");
            let text = self
                .peer
                .get(SNAPSHOT_PATH)
                .expect("peer serves its snapshot");
            serde_json::from_str(&text).expect("peer snapshot is JSON")
        }
    }

    // carrier:start
    //   purpose: The two carriers of the same plugin: in-process data directory,
    //            and a remote node reached over the client-server API. Both hold
    //            the same scripts directory and expose the same scripting host.
    //   input:  fixture hub data and scripts directory.
    //   output: a carrier with a ready scripting host.
    //   sideEffects: writes the carrier's hub data into its own temp directory.
    // carrier:end
    struct Carrier {
        hub_dir: PathBuf,
        scripts_dir: PathBuf,
    }

    impl Carrier {
        fn in_process(base: &Path, files: &BTreeMap<String, String>) -> Self {
            let hub_dir = base.join("in-process-hub");
            std::fs::create_dir_all(&hub_dir).expect("create in-process hub dir");
            write_files(&hub_dir, files);
            Carrier {
                hub_dir,
                scripts_dir: scripts_dir(base),
            }
        }

        fn remote(base: &Path, files: BTreeMap<String, String>) -> Self {
            let cluster = CsCluster::new(files);
            let fetched = cluster.catch_up();
            let hub_dir = base.join("remote-hub");
            std::fs::create_dir_all(&hub_dir).expect("create remote hub dir");
            write_files(&hub_dir, &fetched);
            Carrier {
                hub_dir,
                scripts_dir: scripts_dir(base),
            }
        }

        fn scripting(&self) -> Scripting {
            let s = Scripting::default();
            s.set_hub_dir(&self.hub_dir);
            // Without the package's vocabulary the view is one fallback widget
            // that carries no hub data at all.
            s.set_widgets_vocab(
                &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../plugins/hub/widgets.md"),
            );
            s.load_dir(self.scripts_dir.to_str().expect("scripts path is utf8"))
                .expect("the plugin loads on both carriers");
            s
        }
    }

    // diff_named:start
    //   purpose: Compare named results by key and return every divergence with
    //            its key and both answers, plus keys present on only one side.
    //   input:  the two named result maps.
    //   output: ordered list of divergence lines.
    //   sideEffects: none.
    // diff_named:end
    fn diff_named(a: &BTreeMap<String, String>, b: &BTreeMap<String, String>) -> Vec<String> {
        let mut out = Vec::new();
        for (key, left) in a {
            match b.get(key) {
                Some(right) if right == left => {}
                Some(right) => out.push(format!("{key}: in-process={left:?} remote={right:?}")),
                None => out.push(format!("{key}: in-process={left:?} remote=<missing>")),
            }
        }
        for (key, right) in b {
            if !a.contains_key(key) {
                out.push(format!("{key}: in-process=<missing> remote={right:?}"));
            }
        }
        out
    }

    #[test]
    fn same_plugin_same_named_result_on_both_carriers() {
        let base = base_dir("parity");
        let files = fixture_files();
        let local = Carrier::in_process(&base, &files);
        let remote = Carrier::remote(&base, files);
        let local_results = named_results(&local.scripting(), ROOM);
        let remote_results = named_results(&remote.scripting(), ROOM);
        // Equal answers prove nothing unless the hub data reached them.
        for (key, part) in [
            ("view.json", "demo-1"),
            ("message", "true"),
            ("sends", "seen:2"),
        ] {
            assert!(
                local_results.get(key).is_some_and(|v| v.contains(part)),
                "{key} must carry the fixture data: {local_results:#?}"
            );
        }
        let differences = diff_named(&local_results, &remote_results);
        assert!(
            differences.is_empty(),
            "one plugin, two carriers, different named results: {differences:#?}"
        );
    }

    #[test]
    fn a_changed_remote_snapshot_is_reported_by_named_key() {
        let base = base_dir("divergence");
        let mut files = fixture_files();
        files.insert("tasks.node.events.jsonl".to_string(), String::new());
        let local = Carrier::in_process(&base, &fixture_files());
        let remote = Carrier::remote(&base, files);
        let local_results = named_results(&local.scripting(), ROOM);
        let remote_results = named_results(&remote.scripting(), ROOM);
        let differences = diff_named(&local_results, &remote_results);
        assert!(
            !differences.is_empty(),
            "a diverged remote bus must FAIL with a named list"
        );
        for key in ["view.json:", "message:", "sends:"] {
            assert!(
                differences.iter().any(|line| line.starts_with(key)),
                "the divergence must name {key} {differences:#?}"
            );
        }
    }
}
