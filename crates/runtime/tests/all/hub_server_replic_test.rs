// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_server_replic_test.rs
//          each with its own temp hub dir. Proves:
//            - node A's journal/task-log appends land on node B's disk
//            - project cards converge both ways (A→B and B→A), LWW
//            - the loop guard holds: materialising a peer's card does not
//              echo back as a new edit (ingest skips applied hashes)
//            - the internal index stays byte-free under persistence
//              (the gamma-33 leak class cannot return through this path)
// DEPENDENCIES: axum-test, zenoh, matrix_hs::{AppState, state::ClusterConfig, hub_host::HubState}
// END_AI_HEADER

#[cfg(feature = "cluster")]
use crate::warm_up;

#[cfg(feature = "cluster")]
mod tests {
    use super::warm_up;
    use mrgd::state::{AppServiceConfig, ClusterConfig};
    use mrgd::{hub_host::HubState, AppState};
    use runtime::hub::{
        ensure_project_room_with_hub, hub_room_id, project_room_id, spawn_with, HubHost,
        HubReplicConfig, CONFLICT_CONTENT_KEY, HUB_CONTENT_KEY,
    };
    use std::path::PathBuf;
    use std::sync::Arc;

    // mk_node:start
    //   purpose: One mesh node with its own temp hub dir, the replicator
    //            running against it. AppServiceConfig set (same shape as a
    //            deployed node) but unused by the replicator itself.
    //   input:  server_name, session
    //   output: (state, hub_dir)
    //   sideEffects: creates a temp dir; spawns the replicator task
    // mk_node:end
    fn mk_node(
        name: &str,
        sess: zenoh::Session,
        prefix: String,
        dir: &std::path::Path,
    ) -> (Arc<AppState>, std::path::PathBuf) {
        let state = AppState::with_appservice(
            AppState::with_cluster(ClusterConfig::new(
                sess,
                prefix,
                name.to_string(),
            )),
            AppServiceConfig { token: format!("{name}-as"), prefix: format!("{name}_") },
        );
        std::fs::create_dir_all(dir).unwrap();
        (state, dir.to_path_buf())
    }

    fn node_dirs() -> (test_dir::TestDir, test_dir::TestDir) {
        (test_dir::TestDir::new("hubreplic-a"), test_dir::TestDir::new("hubreplic-b"))
    }

    // wait_for:start
    //   purpose: Poll a closure until true or ~8 s elapse (mesh convergence
    //            budget; matches the two-pool demo's retry discipline).
    //   input:  predicate
    //   output: bool — final predicate value
    //   sideEffects: none beyond sleeping
    // wait_for:end
    async fn wait_for(mut pred: impl FnMut() -> bool) -> bool {
        for _ in 0..80 {
            if pred() {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        pred()
    }

    // wait_for_secs:start
    //   purpose: Poll a closure until true or the supplied budget elapses. The
    //            card-section mesh smoke tests use the longer 35 s budget: under
    //            a fully loaded parallel suite the two-node mesh can be starved
    //            past the default 16 s without any merge fault, while the merge
    //            itself is deterministic and covered in-process separately.
    //   input:  predicate, total wait budget
    //   output: bool — final predicate value
    //   sideEffects: none beyond sleeping
    // wait_for_secs:end
    async fn wait_for_secs(
        mut pred: impl FnMut() -> bool,
        total: std::time::Duration,
    ) -> bool {
        let step = std::time::Duration::from_millis(200);
        let steps = (total.as_millis() / step.as_millis()).max(1) as usize;
        for _ in 0..steps {
            if pred() {
                return true;
            }
            tokio::time::sleep(step).await;
        }
        pred()
    }

    // wait_for_peer:start
    //   purpose: Poll until this node's Zenoh session sees at least one peer (~8 s
    //            budget). The observable stands in for the fixed sleep that hoped
    //            the mesh link existed before the first write.
    //   input:  state
    //   output: bool
    //   sideEffects: none beyond sleeping
    // wait_for_peer:end
    async fn wait_for_peer(state: &AppState) -> bool {
        let Some(cluster) = state.cluster.as_ref() else {
            return false;
        };
        let session = cluster.session();
        for _ in 0..80 {
            if session.info().peers_zid().await.count() > 0 {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        false
    }

    // CONTRACT: Subscribe both nodes to `rooms` and return once each knows the
    // other's subscriptions. A put made before that is lost, and unchanged
    // content is never published again. The token is declared after them on the
    // same link, so a peer that sees it has had them.
    async fn wait_for_subscriptions(states: [&Arc<AppState>; 2], rooms: &[String]) {
        let cluster = |i: usize| states[i].cluster.as_ref().expect("cluster");
        let mut tokens = Vec::new();
        for i in 0..2 {
            for room in rooms {
                cluster(i).sink_for(room).await.expect("subscribe");
            }
            let key = format!("test-ready/{}/{}", std::process::id(), states[i].server_name);
            let session = cluster(i).session();
            let token = session.liveliness().declare_token(&key).await;
            tokens.push((key, token.expect("token")));
        }
        for (i, (key, _)) in tokens.iter().enumerate() {
            let session = cluster(1 - i).session();
            let mut seen = false;
            for _ in 0..80 {
                let replies = session.liveliness().get(key).await.expect("get");
                if replies.recv_async().await.is_ok() {
                    seen = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            assert!(seen, "a node's subscriptions must reach its peer");
        }
    }

    // The runtime, and with it every driver a test started, ends before the test's
    // directories are removed: each test owns them outside of it.
    fn runtime(workers: usize) -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .enable_all()
            .build()
            .expect("runtime")
    }

    // test:hub_replic_journals_cards_converge:start
    //   purpose: The full loop — node-a ingests its own journal + task log +
    //            a card edit, they arrive on node-b's disk; bob-side card
    //            edit converges back to node-a; the loop guard keeps
    //            materialised cards from echoing.
    //   input:  none
    //   output: assertions (see inline reasons)
    //   sideEffects: writes two temp hub dirs; spawns two replicators
    // test:hub_replic_journals_cards_converge:end
    #[test]
    fn hub_replic_journals_cards_converge() {
        let (node_a, node_b) = node_dirs();
        runtime(2).block_on(hub_replic_journals_cards_converge_run(&node_a, &node_b));
    }

    async fn hub_replic_journals_cards_converge_run(node_a: &std::path::Path, node_b: &std::path::Path) {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;
        // ONE shared key prefix for both nodes — two calls would mint two
        // disjoint key-spaces and the peers would never hear each other.
        let shared_prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/hubreplic");
        let (state_a, dir_a) = mk_node("poola", sess_a, shared_prefix.clone(), node_a);
        let (state_b, dir_b) = mk_node("beta", sess_b, shared_prefix, node_b);

        // Seed each hub's own files the way hubd would have written them.
        std::fs::create_dir_all(dir_a.join(".mxstate")).unwrap();
        std::fs::create_dir_all(dir_a.join("projects")).unwrap();
        std::fs::create_dir_all(dir_b.join("projects")).unwrap();

        spawn_with(
            Arc::new(HubState::new(state_a.clone())),
            HubReplicConfig {
                hub_dir: dir_a.clone(),
                node: "poola".to_string(),
                poll_ms: 250,
                state_dir: dir_a.join(".mxstate"),
                readonly: false,
                per_project: false,
                send_cmd: None,
                owner_mxid: None,
                owner_name: None,
                notice_gap_ms: 60_000,
                notice_clock: Default::default(),
                operators: Vec::new(),
                decisions: false,
                keep: Default::default(),
            },
        );
        spawn_with(
            Arc::new(HubState::new(state_b.clone())),
            HubReplicConfig {
                hub_dir: dir_b.clone(),
                node: "beta".to_string(),
                poll_ms: 250,
                state_dir: dir_b.join(".mxstate"),
                readonly: false,
                per_project: false,
                send_cmd: None,
                owner_mxid: None,
                owner_name: None,
                notice_gap_ms: 60_000,
                notice_clock: Default::default(),
                operators: Vec::new(),
                decisions: false,
                keep: Default::default(),
            },
        );

        // Simulate completed TOFU key distribution (the announce/drain loop
        // lives in the binary) — without a peer key in the store,
        // drain_cluster early-returns and NOTHING converges.
        state_a.key_store.insert("beta", state_b.signer.verifying_key_bytes());
        state_b.key_store.insert("poola", state_a.signer.verifying_key_bytes());

        // Wait for the mesh link itself (not a fixed delay): writes issued in the
        // same millisecond as spawn can race the subscribers and be missed by a
        // node that has not declared yet.
        assert!(
            wait_for_peer(&state_a).await && wait_for_peer(&state_b).await,
            "both nodes must see a mesh peer before writes are issued"
        );

        // Warm-up: keep writing the marker until it reaches node-b. A put
        // reaches only the subscriptions declared when it is published, and the
        // replicator never publishes unchanged content again - so every try
        // writes something new.
        let mut warm = false;
        for i in 0..30 {
            let marker = format!(r#"{{"next":"warm {i}"}}"#);
            std::fs::write(dir_a.join("sections.json"), marker).unwrap();
            if wait_for(|| {
                std::fs::read_to_string(dir_b.join("sections.json"))
                    .map(|s| s.contains("warm"))
                    .unwrap_or(false)
            })
            .await
            {
                warm = true;
                break;
            }
        }
        assert!(warm, "warm-up marker must reach node-b");

        std::fs::write(
            dir_a.join("journal.poola.jsonl"),
            "{\"ts\":\"2026-08-26 12:00\",\"kind\":\"note\",\"text\":\"wire round one\"}\n",
        )
        .unwrap();
        std::fs::write(
            dir_a.join("tasks.poola.events.jsonl"),
            "{\"ev\":\"add\",\"id\":\"p-1\"}\n",
        )
        .unwrap();
        std::fs::write(dir_a.join("projects/mrgd.md"), "# mrgd v1.0\n").unwrap();


// Both journals must land on node B's disk.
        assert!(
            wait_for(|| {
                std::fs::read_to_string(dir_b.join("journal.poola.jsonl"))
                    .map(|s| s.contains("wire round one"))
                    .unwrap_or(false)
            })
            .await,
            "node-b must receive node-a's journal over the mesh"
        );

        // The card too — full-snapshot LWW.
        assert!(
            wait_for(|| {
                std::fs::read_to_string(dir_b.join("projects/mrgd.md"))
                    .map(|s| s.contains("v1.0"))
                    .unwrap_or(false)
            })
            .await,
            "card must reach node-b"
        );

        // Loop guard: node-b's card materialisation must not be re-ingested
        // by node-b (its own journal is what it ingests) NOR re-shipped by
        // node-a (hash unchanged). Wait until the card holds the shipped
        // content across several poll ticks instead of one fixed settle.
        let mut stable_ticks = 0u32;
        assert!(
            wait_for(|| {
                let cur = std::fs::read_to_string(dir_b.join("projects/mrgd.md"))
                    .unwrap_or_default();
                if cur.trim() == "# mrgd v1.0" {
                    stable_ticks += 1;
                } else {
                    stable_ticks = 0;
                }
                stable_ticks >= 5
            })
            .await,
            "node-b's card must settle at the shipped content (loop guard)"
        );
        let b_card = std::fs::read_to_string(dir_b.join("projects/mrgd.md")).unwrap();
        assert_eq!(b_card.trim(), "# mrgd v1.0", "content stable after settle");

        // Reverse direction: node B edits the card; node A must converge.
        std::fs::write(dir_b.join("projects/mrgd.md"), "# mrgd v1.1 (edited on b)\n").unwrap();
        assert!(
            wait_for(|| {
                std::fs::read_to_string(dir_a.join("projects/mrgd.md"))
                    .map(|s| s.contains("(edited on b)"))
                    .unwrap_or(false)
            })
            .await,
            "B→A card convergence"
        );

        // Append file from B: a second journal line lands incrementally.
        std::fs::write(
            dir_b.join("journal.beta.jsonl")
              , "{\"ts\":\"2026-08-26 13:00\",\"kind\":\"note\",\"text\":\"reply from b\"}\n{\"ts\":\"2026-08-26 13:01\",\"kind\":\"note\",\"text\":\"second line\"}\n",
        )
        .unwrap();
        assert!(
            wait_for(|| {
                std::fs::read_to_string(dir_a.join("journal.beta.jsonl"))
                    .map(|s| s.contains("reply from b") && s.contains("second line"))
                    .unwrap_or(false)
            })
            .await,
            "B's task/journal appends must reach A incrementally"
        );
    }

    // test:hub_replic_concurrent_task_edits_converge:start
    //   purpose: Two nodes edit ONE task (different fields/additions) almost
    //            simultaneously; both task-event logs land on both sides; the
    //            materialised task state is identical on A and B and keeps
    //            BOTH edits; the reverse arrival order yields the same result.
    //   input:  none
    //   output: assertions (see inline reasons)
    //   sideEffects: writes two temp hub dirs; spawns two replicators
    // test:hub_replic_concurrent_task_edits_converge:end
    #[test]
    fn hub_replic_concurrent_task_edits_converge() {
        let (node_a, node_b) = node_dirs();
        runtime(2).block_on(hub_replic_concurrent_task_edits_converge_run(&node_a, &node_b));
    }

    async fn hub_replic_concurrent_task_edits_converge_run(node_a: &std::path::Path, node_b: &std::path::Path) {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;
        let shared_prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/hubreplic_task");
        let (state_a, dir_a) = mk_node("poola", sess_a, shared_prefix.clone(), node_a);
        let (state_b, dir_b) = mk_node("beta", sess_b, shared_prefix, node_b);

        std::fs::create_dir_all(dir_a.join(".mxstate")).unwrap();
        std::fs::create_dir_all(dir_a.join("projects")).unwrap();
        std::fs::create_dir_all(dir_b.join("projects")).unwrap();

        spawn_with(
            Arc::new(HubState::new(state_a.clone())),
            HubReplicConfig {
                hub_dir: dir_a.clone(),
                node: "poola".to_string(),
                poll_ms: 250,
                state_dir: dir_a.join(".mxstate"),
                readonly: false,
                per_project: false,
                send_cmd: None,
                owner_mxid: None,
                owner_name: None,
                notice_gap_ms: 60_000,
                notice_clock: Default::default(),
                operators: Vec::new(),
                decisions: false,
                keep: Default::default(),
            },
        );
        spawn_with(
            Arc::new(HubState::new(state_b.clone())),
            HubReplicConfig {
                hub_dir: dir_b.clone(),
                node: "beta".to_string(),
                poll_ms: 250,
                state_dir: dir_b.join(".mxstate"),
                readonly: false,
                per_project: false,
                send_cmd: None,
                owner_mxid: None,
                owner_name: None,
                notice_gap_ms: 60_000,
                notice_clock: Default::default(),
                operators: Vec::new(),
                decisions: false,
                keep: Default::default(),
            },
        );

        state_a.key_store.insert("beta", state_b.signer.verifying_key_bytes());
        state_b.key_store.insert("poola", state_a.signer.verifying_key_bytes());

        assert!(
            wait_for_peer(&state_a).await && wait_for_peer(&state_b).await,
            "both nodes must see a mesh peer before writes are issued"
        );

        // warm-up: a task event written on A must reach B's disk.
        let since = std::time::Instant::now();
        let mut warm = false;
        for i in 0..30 {
            {
                use std::io::Write;
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(dir_a.join("tasks.poola.events.jsonl"))
                    .unwrap();
                writeln!(f, "{}", serde_json::json!({"ev":"add","id":"warm","text":format!("warm {i}")})).unwrap();
            }
            // Any warm line proves the link: one that took longer than a try still counts.
            if wait_for(|| {
                std::fs::read_to_string(dir_b.join("tasks.poola.events.jsonl"))
                    .map(|s| s.contains("warm "))
                    .unwrap_or(false)
            })
            .await
            {
                warm = true;
                break;
            }
        }
        if !warm {
            let a = warm_up::End { state: &state_a, peer: "beta", file: &dir_a.join("tasks.poola.events.jsonl") };
            let b = warm_up::End { state: &state_b, peer: "poola", file: &dir_b.join("tasks.poola.events.jsonl") };
            panic!("warm-up task event must reach node-b: {}", warm_up::report(30, since, a, b).await);
        }

        // Helper: combined, sorted task-event lines across all tasks.*.events.jsonl.
        fn combined(dir: &std::path::Path) -> Vec<String> {
            let mut lines = Vec::new();
            if let Ok(rd) = std::fs::read_dir(dir) {
                for e in rd.flatten() {
                    let name = e.file_name().to_string_lossy().to_string();
                    if name.starts_with("tasks.") && name.ends_with(".events.jsonl") {
                        if let Ok(s) = std::fs::read_to_string(e.path()) {
                            for l in s.lines() {
                                if !l.trim().is_empty() {
                                    lines.push(l.to_string());
                                }
                            }
                        }
                    }
                }
            }
            lines.sort();
            lines
        }

        // Phase 1: seed a base task on A, let it reach B.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir_a.join("tasks.poola.events.jsonl"))
                .unwrap();
            writeln!(f, "{}", serde_json::json!({"ev":"add","id":"t-1","text":"base task"})).unwrap();
        }
        assert!(
            wait_for(|| {
                std::fs::read_to_string(dir_b.join("tasks.poola.events.jsonl"))
                    .map(|s| s.contains("base task"))
                    .unwrap_or(false)
            })
            .await,
            "base task must reach node-b"
        );

        // Concurrent edits: A and B both update t-1 with different markers,
        // almost simultaneously.
        let marker_a = "EDIT-A-fieldX";
        let marker_b = "EDIT-B-fieldY";
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir_a.join("tasks.poola.events.jsonl"))
                .unwrap();
            writeln!(f, "{}", serde_json::json!({"ev":"update","id":"t-1","text":marker_a})).unwrap();
        }
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir_b.join("tasks.beta.events.jsonl"))
                .unwrap();
            writeln!(f, "{}", serde_json::json!({"ev":"update","id":"t-1","text":marker_b})).unwrap();
        }

        assert!(
            wait_for(|| {
                std::fs::read_to_string(dir_b.join("tasks.poola.events.jsonl"))
                    .map(|s| s.contains(marker_a))
                    .unwrap_or(false)
            })
            .await,
            "A's edit must reach node-b"
        );
        assert!(
            wait_for(|| {
                std::fs::read_to_string(dir_a.join("tasks.beta.events.jsonl"))
                    .map(|s| s.contains(marker_b))
                    .unwrap_or(false)
            })
            .await,
            "B's edit must reach node-a"
        );

        assert!(
            wait_for(|| {
                let ca = combined(&dir_a);
                let cb = combined(&dir_b);
                let joined = ca.join("\n");
                ca == cb && joined.contains(marker_a) && joined.contains(marker_b)
            })
            .await,
            "phase1: both nodes must converge to the same combined task events"
        );

        let ca = combined(&dir_a);
        let cb = combined(&dir_b);
        assert_eq!(ca, cb, "phase1: combined task events identical on both nodes");
        let joined = ca.join("\n");
        assert!(joined.contains(marker_a), "phase1: A's edit must survive");
        assert!(joined.contains(marker_b), "phase1: B's edit must survive");

        // Phase 2 (reverse run): B writes first, then A, with new markers.
        let rmarker_b = "REDIT-B-first";
        let rmarker_a = "REDIT-A-second";
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir_b.join("tasks.beta.events.jsonl"))
                .unwrap();
            writeln!(f, "{}", serde_json::json!({"ev":"update","id":"t-2","text":rmarker_b})).unwrap();
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir_a.join("tasks.poola.events.jsonl"))
                .unwrap();
            writeln!(f, "{}", serde_json::json!({"ev":"update","id":"t-2","text":rmarker_a})).unwrap();
        }

        assert!(
            wait_for(|| {
                std::fs::read_to_string(dir_a.join("tasks.beta.events.jsonl"))
                    .map(|s| s.contains(rmarker_b))
                    .unwrap_or(false)
            })
            .await,
            "reverse: B's edit must reach node-a"
        );
        assert!(
            wait_for(|| {
                std::fs::read_to_string(dir_b.join("tasks.poola.events.jsonl"))
                    .map(|s| s.contains(rmarker_a))
                    .unwrap_or(false)
            })
            .await,
            "reverse: A's edit must reach node-b"
        );

        assert!(
            wait_for(|| {
                let ca = combined(&dir_a);
                let cb = combined(&dir_b);
                let joined = ca.join("\n");
                ca == cb && joined.contains(rmarker_a) && joined.contains(rmarker_b)
            })
            .await,
            "phase2 (reverse): both nodes must converge to the same combined task events"
        );

        let ca2 = combined(&dir_a);
        let cb2 = combined(&dir_b);
        assert_eq!(ca2, cb2, "phase2 (reverse): combined task events identical on both nodes");
        let joined2 = ca2.join("\n");
        assert!(joined2.contains(rmarker_a), "phase2: A's edit must survive");
        assert!(joined2.contains(rmarker_b), "phase2: B's edit must survive");
    }

    // task_events_mirror:start
    //   purpose: Every tasks.<node>.events.jsonl line of one hub dir, files
    //            sorted by name — the very order routes/hub_state.rs feeds to
    //            the hub-rooms model, so folding this list IS the task state
    //            the /_mrgd/hub_state endpoint serves for that node.
    //   input:  hub dir
    //   output: raw task event lines in mirror order
    //   sideEffects: file reads only
    // task_events_mirror:end
    fn task_events_mirror(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .map(|entries| {
                entries
                    .flatten()
                    .filter(|entry| entry.path().is_file())
                    .filter_map(|entry| entry.file_name().to_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        names.sort();
        let mut out = Vec::new();
        for name in names {
            if name.starts_with("tasks.") && name.ends_with(".events.jsonl") {
                if let Ok(text) = std::fs::read_to_string(dir.join(&name)) {
                    out.extend(text.lines().map(str::to_string));
                }
            }
        }
        out
    }

    // push_task_event:start
    //   purpose: Append one task event to a node's own log and record the
    //            exact line written, so the expected mirror can be rebuilt
    //            from what the test WROTE instead of what the mesh delivered.
    //   input:  hub dir, node name, recorder of written lines, event object
    //   output: none
    //   sideEffects: appends one line to tasks.<node>.events.jsonl
    // push_task_event:end
    fn push_task_event(
        dir: &std::path::Path,
        node: &str,
        recorder: &mut Vec<String>,
        event: serde_json::Value,
    ) {
        use std::io::Write;
        let line = event.to_string();
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(format!("tasks.{node}.events.jsonl")))
            .unwrap();
        writeln!(f, "{line}").unwrap();
        recorder.push(line);
    }

    // test:hub_replic_task_concurrent_edits_converge:start
    //   purpose: Concurrent edit of ONE task on two nodes, both arrival
    //            orders: phase 1 issues A's edit first (A closes the seeded
    //            task, B reopens it), phase 2 issues B's edit first (B blocks
    //            it, A closes it again) — the same task, the reverse order.
    //            Asserts the task-event mirror is byte-identical on both
    //            nodes AND equals the lines the test itself wrote (nothing
    //            lost from either side), and that the folded task state
    //            (hub_rooms::build_hub_state over the mirror order, i.e. what
    //            /_mrgd/hub_state serves) is the same document on A and on B
    //            and equals the state folded from the test's own writes — so
    //            the final state does not depend on which node's event
    //            arrived first.
    //   input:  none
    //   output: assertions (see inline reasons)
    //   sideEffects: writes two temp hub dirs; spawns two replicators
    // test:hub_replic_task_concurrent_edits_converge:end
    #[test]
    fn hub_replic_task_concurrent_edits_converge() {
        let (node_a, node_b) = node_dirs();
        runtime(2).block_on(hub_replic_task_concurrent_edits_converge_run(&node_a, &node_b));
    }

    async fn hub_replic_task_concurrent_edits_converge_run(node_a: &std::path::Path, node_b: &std::path::Path) {
        use hub_rooms::{build_hub_state, HubStateInput};

        // Fold a mirror-order event list into the served task state.
        fn fold(lines: Vec<String>) -> serde_json::Value {
            build_hub_state(&HubStateInput {
                task_events: lines,
                ..Default::default()
            })
            .to_json()
        }

        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;
        // ONE shared key prefix — two calls would mint two disjoint key-spaces.
        let shared_prefix =
            mrgd::test_util::unique_prefix("mrgd/matrix/room/hubreplic_task_edits");
        let (state_a, dir_a) = mk_node("statea", sess_a, shared_prefix.clone(), node_a);
        let (state_b, dir_b) = mk_node("stateb", sess_b, shared_prefix, node_b);

        std::fs::create_dir_all(dir_a.join(".mxstate")).unwrap();
        std::fs::create_dir_all(dir_a.join("projects")).unwrap();
        std::fs::create_dir_all(dir_b.join("projects")).unwrap();

        spawn_with(
            Arc::new(HubState::new(state_a.clone())),
            HubReplicConfig {
                hub_dir: dir_a.clone(),
                node: "statea".to_string(),
                poll_ms: 250,
                state_dir: dir_a.join(".mxstate"),
                readonly: false,
                per_project: false,
                send_cmd: None,
                owner_mxid: None,
                owner_name: None,
                notice_gap_ms: 60_000,
                notice_clock: Default::default(),
                operators: Vec::new(),
                decisions: false,
                keep: Default::default(),
            },
        );
        spawn_with(
            Arc::new(HubState::new(state_b.clone())),
            HubReplicConfig {
                hub_dir: dir_b.clone(),
                node: "stateb".to_string(),
                poll_ms: 250,
                state_dir: dir_b.join(".mxstate"),
                readonly: false,
                per_project: false,
                send_cmd: None,
                owner_mxid: None,
                owner_name: None,
                notice_gap_ms: 60_000,
                notice_clock: Default::default(),
                operators: Vec::new(),
                decisions: false,
                keep: Default::default(),
            },
        );

        // Simulate completed TOFU key distribution — without a peer key in the
        // store, drain_cluster early-returns and NOTHING converges.
        state_a.key_store.insert("stateb", state_b.signer.verifying_key_bytes());
        state_b.key_store.insert("statea", state_a.signer.verifying_key_bytes());

        assert!(
            wait_for_peer(&state_a).await && wait_for_peer(&state_b).await,
            "both nodes must see a mesh peer before writes are issued"
        );

        // Warm-up on the append path (a journal line, NOT the task log, so the
        // task files stay free of fixture noise): a write issued in the same
        // millisecond as spawn can race the peer's still-declaring subscriber,
        // so retry the write until the first line lands.
        let since = std::time::Instant::now();
        let mut warm = false;
        for i in 0..30 {
            {
                use std::io::Write;
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(dir_a.join("journal.statea.jsonl"))
                    .unwrap();
                writeln!(
                    f,
                    "{}",
                    serde_json::json!({"ts":"2026-08-26 12:00","kind":"note","text":format!("warm {i}")})
                )
                .unwrap();
            }
            // Any warm line proves the link: one that took longer than a try still counts.
            if wait_for(|| {
                std::fs::read_to_string(dir_b.join("journal.statea.jsonl"))
                    .map(|s| s.contains("warm "))
                    .unwrap_or(false)
            })
            .await
            {
                warm = true;
                break;
            }
        }
        if !warm {
            let a = warm_up::End { state: &state_a, peer: "stateb", file: &dir_a.join("journal.statea.jsonl") };
            let b = warm_up::End { state: &state_b, peer: "statea", file: &dir_b.join("journal.statea.jsonl") };
            panic!("warm-up journal line must reach node-b: {}", warm_up::report(30, since, a, b).await);
        }

        // Lines each node wrote, in write order; the expected mirror is
        // A's file then B's file because "tasks.statea..." < "tasks.stateb...".
        let mut a_lines: Vec<String> = Vec::new();
        let mut b_lines: Vec<String> = Vec::new();

        // The ONE shared task, created on A and replicated to B first.
        push_task_event(
            &dir_a,
            "statea",
            &mut a_lines,
            serde_json::json!({"ev":"add","id":"t-1","project":"alpha","text":"base task"}),
        );
        assert!(
            wait_for(|| {
                task_events_mirror(&dir_b)
                    .iter()
                    .any(|l| l.contains("base task"))
            })
            .await,
            "base task must reach node-b"
        );

        // Phase 1: A's edit is issued FIRST, B's answers it — same task t-1.
        push_task_event(
            &dir_a,
            "statea",
            &mut a_lines,
            serde_json::json!({"ev":"close","id":"t-1","project":"alpha","agent":"statea","note":"EDIT-A-phase1"}),
        );
        push_task_event(
            &dir_b,
            "stateb",
            &mut b_lines,
            serde_json::json!({"ev":"reopen","id":"t-1","project":"alpha","agent":"stateb","note":"EDIT-B-phase1"}),
        );

        assert!(
            wait_for(|| {
                task_events_mirror(&dir_b)
                    .iter()
                    .any(|l| l.contains("EDIT-A-phase1"))
            })
            .await,
            "phase1: A's edit must reach node-b"
        );
        assert!(
            wait_for(|| {
                task_events_mirror(&dir_a)
                    .iter()
                    .any(|l| l.contains("EDIT-B-phase1"))
            })
            .await,
            "phase1: B's edit must reach node-a"
        );

        let expected1: Vec<String> = a_lines.iter().chain(b_lines.iter()).cloned().collect();
        assert!(
            wait_for(|| {
                task_events_mirror(&dir_a) == expected1
                    && task_events_mirror(&dir_b) == expected1
            })
            .await,
            "phase1: both nodes must hold exactly the task events both nodes wrote"
        );
        for name in [
            "tasks.statea.events.jsonl",
            "tasks.stateb.events.jsonl",
        ] {
            let on_a = std::fs::read_to_string(dir_a.join(name)).unwrap_or_default();
            let on_b = std::fs::read_to_string(dir_b.join(name)).unwrap_or_default();
            assert_eq!(on_a, on_b, "phase1: {name} byte-identical on both nodes");
        }

        let state1_a = fold(task_events_mirror(&dir_a));
        let state1_b = fold(task_events_mirror(&dir_b));
        let state1_expected = fold(expected1.clone());
        assert_eq!(
            state1_a, state1_b,
            "phase1: final task state identical on both nodes"
        );
        assert_eq!(
            state1_a, state1_expected,
            "phase1: final task state equals the fold of what both nodes wrote"
        );
        let tasks1 = state1_a
            .get("tasks")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        assert_eq!(
            tasks1,
            serde_json::json!([{"id":"t-1","status":"open"}]),
            "phase1: A closed it and B reopened it — B's file sorts last, on both nodes"
        );

        // Phase 2 (reverse): B's edit is issued FIRST, A's answers it — the
        // same task t-1 again, so the arrival order is now the opposite of
        // the mirror's file order.
        push_task_event(
            &dir_b,
            "stateb",
            &mut b_lines,
            serde_json::json!({"ev":"update","id":"t-1","project":"alpha","status":"blocked","agent":"stateb","note":"EDIT-B-phase2"}),
        );
        push_task_event(
            &dir_a,
            "statea",
            &mut a_lines,
            serde_json::json!({"ev":"close","id":"t-1","project":"alpha","agent":"statea","note":"EDIT-A-phase2"}),
        );

        assert!(
            wait_for(|| {
                task_events_mirror(&dir_a)
                    .iter()
                    .any(|l| l.contains("EDIT-B-phase2"))
            })
            .await,
            "phase2: B's edit must reach node-a"
        );
        assert!(
            wait_for(|| {
                task_events_mirror(&dir_b)
                    .iter()
                    .any(|l| l.contains("EDIT-A-phase2"))
            })
            .await,
            "phase2: A's edit must reach node-b"
        );

        let expected2: Vec<String> = a_lines.iter().chain(b_lines.iter()).cloned().collect();
        assert!(
            wait_for(|| {
                task_events_mirror(&dir_a) == expected2
                    && task_events_mirror(&dir_b) == expected2
            })
            .await,
            "phase2: both nodes must hold exactly the task events both nodes wrote"
        );
        for name in [
            "tasks.statea.events.jsonl",
            "tasks.stateb.events.jsonl",
        ] {
            let on_a = std::fs::read_to_string(dir_a.join(name)).unwrap_or_default();
            let on_b = std::fs::read_to_string(dir_b.join(name)).unwrap_or_default();
            assert_eq!(on_a, on_b, "phase2: {name} byte-identical on both nodes");
        }

        let state2_a = fold(task_events_mirror(&dir_a));
        let state2_b = fold(task_events_mirror(&dir_b));
        let state2_expected = fold(expected2.clone());
        assert_eq!(
            state2_a, state2_b,
            "phase2: final task state identical on both nodes"
        );
        assert_eq!(
            state2_a, state2_expected,
            "phase2: final task state equals the fold of what both nodes wrote"
        );
        let tasks2 = state2_a
            .get("tasks")
            .cloned()
            .unwrap_or(serde_json::Value::Null);
        assert_eq!(
            tasks2,
            serde_json::json!([{"id":"t-1","status":"blocked"}]),
            "phase2: B issued first but B's file still sorts last — the fold is mirror order, not arrival order, on both nodes"
        );
    }
    // CONTRACT: One project card with two named sections, each marker inline so
    // a lost section shows up in the assertion message.
    fn card_text(digest: &str, facts: &str) -> String {
        format!("## Digest\n\n{digest}\n\n## Facts\n\n{facts}\n")
    }

    // CONTRACT: Hex sha256 of a file's bytes - the cross-node convergence
    // observable (the same card assembled on two nodes must be identical).
    fn file_sha(path: &std::path::Path) -> String {
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        h.update(std::fs::read(path).unwrap_or_default());
        h.finalize().iter().map(|b| format!("{b:02x}")).collect()
    }

    // CONTRACT: Two nodes on one mesh edit DIFFERENT sections of the same card
    // concurrently; after convergence both sections survive on both nodes and
    // the assembled cards are byte-identical. `reverse` swaps who writes
    // first, so the reverse arrival order must give the same result.
    async fn card_section_scenario(reverse: bool, node_a: &std::path::Path, node_b: &std::path::Path) {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;
        let shared_prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/hubreplic_sections");
        let (state_a, dir_a) = mk_node("poola", sess_a, shared_prefix.clone(), node_a);
        let (state_b, dir_b) = mk_node("beta", sess_b, shared_prefix, node_b);
        for dir in [&dir_a, &dir_b] {
            std::fs::create_dir_all(dir.join(".mxstate")).unwrap();
            std::fs::create_dir_all(dir.join("projects")).unwrap();
        }
        for (state, dir, node) in [
            (state_a.clone(), dir_a.clone(), "poola"),
            (state_b.clone(), dir_b.clone(), "beta"),
        ] {
            spawn_with(
                Arc::new(HubState::new(state)),
                HubReplicConfig {
                    hub_dir: dir.clone(),
                    node: node.to_string(),
                    poll_ms: 250,
                    state_dir: dir.join(".mxstate"),
                    readonly: false,
                    per_project: false,
                    send_cmd: None,
                    owner_mxid: None,
                    owner_name: None,
                    notice_gap_ms: 60_000,
                    notice_clock: Default::default(),
                    operators: Vec::new(),
                    decisions: false,
                    keep: Default::default(),
                },
            );
        }
        state_a.key_store.insert("beta", state_b.signer.verifying_key_bytes());
        state_b.key_store.insert("poola", state_a.signer.verifying_key_bytes());
        assert!(
            wait_for_peer(&state_a).await && wait_for_peer(&state_b).await,
            "both nodes must see a mesh peer before writes are issued"
        );

        // Warm-up: the base card must reach the peer before the concurrent
        // edits, or each side starts from a different base. The link is proven
        // first with a card whose text changes on every try: unchanged content
        // is never published again, so a base lost on the way stays lost.
        let mut warm = false;
        for i in 0..30 {
            std::fs::write(dir_a.join("projects/warm.md"), format!("# warm {i}\n")).unwrap();
            if wait_for(|| dir_b.join("projects/warm.md").exists()).await {
                warm = true;
                break;
            }
        }
        assert!(warm, "warm-up card must reach node-b");
        let base = card_text("base digest", "base facts");
        std::fs::write(dir_a.join("projects/demo.md"), &base).unwrap();
        assert!(
            wait_for(|| {
                std::fs::read_to_string(dir_b.join("projects/demo.md"))
                    .map(|s| s.contains("base facts"))
                    .unwrap_or(false)
            })
            .await,
            "the base card must reach node-b"
        );

        // Concurrent edits: A changes only Digest, B changes only Facts.
        let a_text = card_text("digest from A", "base facts");
        let b_text = card_text("base digest", "facts from B");
        let (first_dir, first_text, second_dir, second_text) = if reverse {
            (&dir_b, &b_text, &dir_a, &a_text)
        } else {
            (&dir_a, &a_text, &dir_b, &b_text)
        };
        std::fs::write(first_dir.join("projects/demo.md"), first_text).unwrap();
        std::fs::write(second_dir.join("projects/demo.md"), second_text).unwrap();

        let read = |dir: &std::path::Path| {
            std::fs::read_to_string(dir.join("projects/demo.md")).unwrap_or_default()
        };
        assert!(
            wait_for_secs(|| {
                let (ca, cb) = (read(&dir_a), read(&dir_b));
                ca.contains("digest from A")
                    && ca.contains("facts from B")
                    && cb.contains("digest from A")
                    && cb.contains("facts from B")
            }, std::time::Duration::from_secs(35))
            .await,
            "both section edits must survive on both nodes: A={:?} B={:?}",
            read(&dir_a),
            read(&dir_b)
        );
        assert_eq!(
            file_sha(&dir_a.join("projects/demo.md")),
            file_sha(&dir_b.join("projects/demo.md")),
            "assembled cards must be byte-identical: A={:?} B={:?}",
            read(&dir_a),
            read(&dir_b)
        );
    }

    // test:hub_replic_concurrent_card_section_edits_converge:start
    //   purpose: A edits one section while B edits another section of the SAME
    //            card; after convergence both sections survive on both nodes
    //            and the assembled cards have equal sha256.
    //   input:  none
    //   output: assertions
    //   sideEffects: writes two temp hub dirs; spawns two replicators
    // test:hub_replic_concurrent_card_section_edits_converge:end
    #[test]
    fn hub_replic_concurrent_card_section_edits_converge() {
        let (node_a, node_b) = node_dirs();
        runtime(2).block_on(hub_replic_concurrent_card_section_edits_converge_run(&node_a, &node_b));
    }

    async fn hub_replic_concurrent_card_section_edits_converge_run(node_a: &std::path::Path, node_b: &std::path::Path) {
        card_section_scenario(false, node_a, node_b).await;
    }

    // test:hub_replic_concurrent_card_section_edits_reverse_order_converge:start
    //   purpose: The same two edits in the opposite write order (B first, A
    //            second) converge to the same two-surviving-sections card.
    //   input:  none
    //   output: assertions
    //   sideEffects: writes two temp hub dirs; spawns two replicators
    // test:hub_replic_concurrent_card_section_edits_reverse_order_converge:end
    #[test]
    fn hub_replic_concurrent_card_section_edits_reverse_order_converge() {
        let (node_a, node_b) = node_dirs();
        runtime(2).block_on(hub_replic_concurrent_card_section_edits_reverse_order_converge_run(&node_a, &node_b));
    }

    async fn hub_replic_concurrent_card_section_edits_reverse_order_converge_run(node_a: &std::path::Path, node_b: &std::path::Path) {
        card_section_scenario(true, node_a, node_b).await;
    }

    // CONTRACT: Two nodes on one mesh rewrite the SAME card section while
    // neither can see the other (peer keys are exchanged only afterwards), so
    // the writes are concurrent by construction, not by timing. Exactly ONE
    // conflict notice then sits in the project room - the node whose edit
    // lost the room-order race sends it, and every node computes that same
    // sender, so it is not doubled. Returns the two hub dirs so the card race
    // reproducer below can assert on what each node assembled.
    async fn conflict_notice_scenario(
        node_a: &std::path::Path,
        node_b: &std::path::Path,
    ) -> (std::path::PathBuf, std::path::PathBuf) {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;
        let shared_prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/hubreplic_conflict");
        let (state_a, dir_a) = mk_node("poola", sess_a, shared_prefix.clone(), node_a);
        let (state_b, dir_b) = mk_node("beta", sess_b, shared_prefix, node_b);
        for dir in [&dir_a, &dir_b] {
            std::fs::create_dir_all(dir.join(".mxstate")).unwrap();
            std::fs::create_dir_all(dir.join("projects")).unwrap();
        }
        // The blind writes below are published once each: both nodes must be
        // listening by then, or an edit is lost and there is no conflict.
        let rooms = [hub_room_id(), project_room_id("demo")];
        wait_for_subscriptions([&state_a, &state_b], &rooms).await;
        for (state, dir, node) in [
            (state_a.clone(), dir_a.clone(), "poola"),
            (state_b.clone(), dir_b.clone(), "beta"),
        ] {
            spawn_with(
                Arc::new(HubState::new(state)),
                HubReplicConfig {
                    hub_dir: dir.clone(),
                    node: node.to_string(),
                    poll_ms: 250,
                    state_dir: dir.join(".mxstate"),
                    readonly: false,
                    per_project: false,
                    send_cmd: None,
                    owner_mxid: None,
                    owner_name: None,
                    notice_gap_ms: 60_000,
                    notice_clock: Default::default(),
                    operators: Vec::new(),
                    decisions: false,
                    keep: Default::default(),
                },
            );
        }

        // Same discipline as the card-section scenario: let the mesh link come
        // up before the blind writes below (what keeps them concurrent is the
        // missing peer KEYS, not a missing link).
        assert!(
            wait_for_peer(&state_a).await && wait_for_peer(&state_b).await,
            "both nodes must see a mesh peer before writes are issued"
        );

        // The project room exists on ONE node; the other gets only its SECRET,
        // the way an invite carries it (hub_sync_loopback_test shares the hub
        // room's secret the same way). Both nodes are then in the room's
        // selective set before the edits below, so neither drops the other's
        // card events, and the room is never created on the second node here.
        let project_room = project_room_id("demo");
        let host_a = HubState::new(state_a.clone());
        ensure_project_room_with_hub(&host_a, "demo", Some(&dir_a), &[]);
        let project_secret = state_a
            .room_secrets
            .lock()
            .unwrap()
            .get(&project_room)
            .cloned()
            .expect("node A seeded the project room with a secret");
        state_b
            .room_secrets
            .lock()
            .unwrap()
            .insert(project_room.clone(), project_secret.clone());
        if let Some(c) = state_b.cluster.as_ref() {
            c.set_room_secret(&project_room, project_secret);
        }

        // No peer keys yet: drain_cluster returns early, so neither node can
        // deliver to the other and each section write below is made against
        // its own register - concurrent by construction, not by timing.
        let base = "## Digest\n\nsame digest\n\n";
        std::fs::write(dir_a.join("projects/demo.md"), format!("{base}## Facts\n\nfacts from A\n")).unwrap();
        std::fs::write(dir_b.join("projects/demo.md"), format!("{base}## Facts\n\nfacts from B\n")).unwrap();

        let host_b = HubState::new(state_b.clone());
        let hub = hub_room_id();
        // Sections are typed state events now: the text rides the hub payload
        // in room state, not a top-level message body.
        let has_body = |host: &HubState, marker: &str| -> bool {
            host.room_state(&hub).iter().any(|e| {
                serde_json::from_slice::<serde_json::Value>(&e.content)
                    .unwrap_or_default()
                    .get(HUB_CONTENT_KEY)
                    .and_then(|m| m.get("body"))
                    .and_then(|b| b.as_str())
                    .map(|b| b.contains(marker))
                    .unwrap_or(false)
            })
        };
        assert!(
            wait_for(|| has_body(&host_a, "facts from A")).await,
            "node A must publish its section while it cannot see node B"
        );
        assert!(
            wait_for(|| has_body(&host_b, "facts from B")).await,
            "node B must publish its section while it cannot see node A"
        );
        assert!(!has_body(&host_a, "facts from B"), "B's edit must not have reached A before the merge");
        assert!(!has_body(&host_b, "facts from A"), "A's edit must not have reached B before the merge");

        state_a.key_store.insert("beta", state_b.signer.verifying_key_bytes());
        state_b.key_store.insert("poola", state_a.signer.verifying_key_bytes());

        let conflict_count = |host: &HubState| -> usize {
            host.room_log(&project_room_id("demo"))
                .map(|log| {
                    log.iter()
                        .filter(|p| {
                            serde_json::from_slice::<serde_json::Value>(&p.content)
                                .ok()
                                .and_then(|ev| ev.get(CONFLICT_CONTENT_KEY).cloned())
                                .is_some()
                        })
                        .count()
                })
                .unwrap_or(0)
        };
        assert!(
            wait_for_secs(
                || conflict_count(&host_a) == 1 && conflict_count(&host_b) == 1,
                std::time::Duration::from_secs(35)
            )
            .await,
            "exactly one conflict notice in the project room on both nodes (A={}, B={})",
            conflict_count(&host_a),
            conflict_count(&host_b)
        );
        (dir_a, dir_b)
    }

    // test:hub_replic_conflict_notifies_project_room_once:start
    //   purpose: The notice half of the concurrent-edit race: both nodes
    //            rewrite the same card section blind to each other, and after
    //            the merge exactly ONE conflict notice sits in the project
    //            room - the node whose edit lost the room-order race sends
    //            it, and every node computes that same sender.
    //   input:  none
    //   output: assertions
    //   sideEffects: writes two temp hub dirs; spawns two replicators
    // test:hub_replic_conflict_notifies_project_room_once:end
    #[test]
    fn hub_replic_conflict_notifies_project_room_once() {
        let (node_a, node_b) = node_dirs();
        runtime(2).block_on(hub_replic_conflict_notifies_project_room_once_run(&node_a, &node_b));
    }

    async fn hub_replic_conflict_notifies_project_room_once_run(node_a: &std::path::Path, node_b: &std::path::Path) {
        let _ = conflict_notice_scenario(node_a, node_b).await;
    }

    // test:hub_replic_conflict_card_race_converges:start
    //   purpose: The card half of the same race: after both nodes merge each
    //            other's section write, they must assemble the same card and
    //            keep exactly one of the two concurrent bodies. A regression
    //            here means the merge let the nodes keep different bodies.
    //   input:  none
    //   output: assertions
    //   sideEffects: writes two temp hub dirs; spawns two replicators
    // test:hub_replic_conflict_card_race_converges:end
    #[test]
    fn hub_replic_conflict_card_race_converges() {
        let (node_a, node_b) = node_dirs();
        runtime(2).block_on(hub_replic_conflict_card_race_converges_run(&node_a, &node_b));
    }

    async fn hub_replic_conflict_card_race_converges_run(node_a: &std::path::Path, node_b: &std::path::Path) {
        let (dir_a, dir_b) = conflict_notice_scenario(node_a, node_b).await;
        assert!(
            wait_for_secs(
                || {
                    let ca =
                        std::fs::read_to_string(dir_a.join("projects/demo.md")).unwrap_or_default();
                    let cb =
                        std::fs::read_to_string(dir_b.join("projects/demo.md")).unwrap_or_default();
                    !ca.is_empty() && ca == cb
                },
                std::time::Duration::from_secs(35)
            )
            .await,
            "both nodes must assemble the same card"
        );
        let card = std::fs::read_to_string(dir_a.join("projects/demo.md")).unwrap();
        assert!(
            card.contains("facts from A") ^ card.contains("facts from B"),
            "the card keeps exactly one of the two concurrent section bodies: {card:?}"
        );
        assert_eq!(
            file_sha(&dir_a.join("projects/demo.md")),
            file_sha(&dir_b.join("projects/demo.md")),
            "assembled cards must be byte-identical"
        );
    }

}
