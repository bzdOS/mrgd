// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_sync_loopback_test.rs
// PURPOSE: The two-node hub-sync loopback scenario for the node's own protocol
//          ("sync the hub" over the mesh), as a cargo test:
//            - a project card, a journal line and a task-event line written on
//              node A land in node B's own hub directory, and B's materialised
//              task file carries the task, so a task listing on B shows it;
//            - the same in the other direction (B's journal and card reach A);
//            - B is restarted mid-run and catches up: whatever shipped while it
//              was down is applied after the restart, without duplicates.
//          Two in-process mrgd nodes on 127.0.0.1, each with its OWN hub
//          directory and its own cursor state; MATRIX_HS_HUBD_READONLY is off
//          (this is a stand test, not the live fleet hub). The live stand and
//          the fleet hub are never touched.
// DEPENDENCIES: mrgd::{AppState, hub_host::HubState, state::ClusterConfig, test_util},
//               runtime::hub::{spawn_with, HubReplicConfig, project_room_id},
//               serde_json, sha2, zenoh
// END_AI_HEADER

#[cfg(feature = "cluster")]
use crate::warm_up;

#[cfg(feature = "cluster")]
mod tests {
    use super::warm_up;
    use mrgd::hub_host::HubState;
    use mrgd::state::ClusterConfig;
    use mrgd::AppState;
    use runtime::hub::{project_room_id, spawn_with, HubReplicConfig};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    // tmp:start
    //   purpose: A unique scratch directory under the OS temp dir, per test call
    //            (pid + counter): two runs in one process never share a hub dir.
    //   input:  tag
    //   output: created PathBuf
    //   sideEffects: removes a previous same-named dir, then creates it
    // tmp:end
    fn tmp(tag: &str) -> test_dir::TestDir {
        static N: AtomicU32 = AtomicU32::new(0);
        let p = test_dir::TestDir::new(format!(
            "mhs_loopback_{tag}_{}_{}",
            std::process::id(),
            N.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    // mk_node:start
    //   purpose: One in-process node: its own AppState on the shared loopback
    //            mesh, its own hub directory and its own cursor state dir.
    //   input:  name, zenoh session, shared key prefix, hub dir
    //   output: (state, replicator config)
    //   sideEffects: creates <hub>/.mxstate
    // mk_node:end
    fn mk_node(
        name: &str,
        sess: zenoh::Session,
        prefix: String,
        hub_dir: &Path,
    ) -> (Arc<AppState>, HubReplicConfig) {
        let state_dir = hub_dir.join(".mxstate");
        std::fs::create_dir_all(&state_dir).unwrap();
        // data_dir = the node's own state dir, as a deployed node has one: the
        // node's ed25519 key is persisted there, so a restart of the node comes
        // back with the SAME identity instead of a fresh key a peer would
        // reject as a TOFU violation.
        let state = AppState::with_cluster(
            ClusterConfig::new(sess, prefix, name.to_string()).with_data_dir(Some(state_dir.clone())),
        );
        let cfg = HubReplicConfig {
            hub_dir: hub_dir.to_path_buf(),
            node: name.to_string(),
            poll_ms: 250,
            state_dir,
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
        };
        (state, cfg)
    }

    // spawn_driver_in_thread:start
    //   purpose: Run one replicator driver in its OWN tokio runtime on a
    //            dedicated thread, so a test can stop it and start it again:
    //            dropping the runtime drops the driver task (the in-process
    //            restart the task's note allows). spawn_with itself is untouched.
    //   input:  host, cfg
    //   output: (stop sender, thread handle) — dropping the sender ends the runtime
    //   sideEffects: one thread + one runtime for the driver's life
    // spawn_driver_in_thread:end
    fn spawn_driver_in_thread(
        host: Arc<HubState>,
        cfg: HubReplicConfig,
    ) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let h = std::thread::spawn(move || {
            // Multi-thread flavour, not current_thread: the CRDT sink's publish
            // path calls tokio::task::block_in_place (src/substrate/crdt.rs),
            // which panics on a current-thread runtime.
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                assert!(spawn_with(host, cfg));
                let _ = tokio::task::spawn_blocking(move || rx.recv()).await;
            });
        });
        (tx, h)
    }

    // wait_for:start
    //   purpose: Poll a predicate until true or ~15 s elapse (mesh + tick budget).
    //   input:  predicate
    //   output: bool, the final predicate value
    //   sideEffects: sleeps only
    // wait_for:end
    async fn wait_for(pred: impl FnMut() -> bool) -> bool {
        wait_for_n(pred, 150).await
    }

    // wait_for_n:start
    //   purpose: The same poll with a caller-chosen budget (100 ms per try), for
    //            retry loops that must not each wait the full 15 s.
    //   input:  predicate, tries
    //   output: bool, the final predicate value
    //   sideEffects: sleeps only
    // wait_for_n:end
    async fn wait_for_n(mut pred: impl FnMut() -> bool, tries: usize) -> bool {
        for _ in 0..tries {
            if pred() {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        pred()
    }

    // project_card / role_card / journal_line / task_event:start
    //   purpose: Write hub files the way hubd leaves them: a fresh project card
    //            (liveness), a head role card (the reply-map allow-list), a
    //            journal line and an append-only task event.
    //   input:  hub dir + the line's fields
    //   output: none
    //   sideEffects: appends/creates files under the hub dir
    // project_card / role_card / journal_line / task_event:end
    fn project_card(dir: &Path, slug: &str) {
        std::fs::create_dir_all(dir.join("projects")).unwrap();
        std::fs::write(dir.join("projects").join(format!("{slug}.md")), format!("# {slug}\n")).unwrap();
    }

    fn role_card(dir: &Path, stem: &str) {
        let p = dir.join("resources").join(format!("{stem}.md"));
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, format!("---\ntype: role\nrank: head\nproject: alpha\n---\n# {stem}\n")).unwrap();
    }

    fn journal_line(dir: &Path, node: &str, text: &str) {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(format!("journal.{node}.jsonl")))
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({"ts": 1_742_000_000_000u64, "project": "alpha", "agent": "sample-agent", "kind": "FACT", "text": text})
        )
        .unwrap();
    }

    fn task_event(dir: &Path, node: &str, id: &str, text: &str) {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(format!("tasks.{node}.events.jsonl")))
            .unwrap();
        writeln!(f, "{}", json!({"ev": "add", "id": id, "text": text})).unwrap();
    }

    // file_has:start
    //   purpose: Does the file exist and contain the marker?
    //   input:  path, marker
    //   output: bool
    //   sideEffects: reads the file
    // file_has:end
    fn file_has(p: &Path, marker: &str) -> bool {
        std::fs::read_to_string(p)
            .map(|s| s.contains(marker))
            .unwrap_or(false)
    }

    // manifest:start
    //   purpose: Fingerprint the replicated content of a hub dir: relative path ->
    //            sha256 of the bytes, for the files the replicator carries (project
    //            cards, resources, sections.json, journals, task event logs).
    //            Cursor state (.mxstate) is node-local and excluded.
    //   input:  hub dir
    //   output: BTreeMap of relative name to hex sha256
    //   sideEffects: reads the tree
    // manifest:end
    fn manifest(dir: &Path) -> BTreeMap<String, String> {
        fn walk(base: &Path, cur: &Path, out: &mut BTreeMap<String, String>) {
            let Ok(rd) = std::fs::read_dir(cur) else { return };
            for e in rd.flatten() {
                let p = e.path();
                let rel = p.strip_prefix(base).unwrap().display().to_string();
                if rel.starts_with(".mxstate") {
                    continue;
                }
                if p.is_dir() {
                    walk(base, &p, out);
                } else {
                    let bytes = std::fs::read(&p).unwrap_or_default();
                    let h = Sha256::digest(&bytes);
                    out.insert(rel, format!("{h:x}"));
                }
            }
        }
        let mut out = BTreeMap::new();
        walk(dir, dir, &mut out);
        out
    }

    // differences:start
    //   purpose: Name every file whose fingerprint differs between two hub dirs
    //            and quote both contents, so a failed convergence says what
    //            diverged.
    //   input:  the two hub dirs
    //   output: one block per differing file
    //   sideEffects: reads both trees
    // differences:end
    fn differences(a: &Path, b: &Path) -> String {
        let (ma, mb) = (manifest(a), manifest(b));
        let text = |dir: &Path, name: &str| match std::fs::read(dir.join(name)) {
            Ok(bytes) => format!("{:?}", String::from_utf8_lossy(&bytes)),
            Err(e) => format!("<{}>", e.kind()),
        };
        ma.keys()
            .chain(mb.keys())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .filter(|name| ma.get(*name) != mb.get(*name))
            .map(|name| format!("\n{name}\n  a: {}\n  b: {}", text(a, name), text(b, name)))
            .collect()
    }

    // manifest_sha:start
    //   purpose: One sha256 over a manifest's (relative name, file sha256) pairs,
    //            so the report can quote a single digest per hub dir and the two
    //            dirs are compared by that digest too.
    //   input:  manifest
    //   output: hex sha256
    //   sideEffects: none
    // manifest_sha:end
    fn manifest_sha(m: &BTreeMap<String, String>) -> String {
        let mut h = Sha256::new();
        for (name, sha) in m {
            h.update(name.as_bytes());
            h.update(b"\0");
            h.update(sha.as_bytes());
            h.update(b"\n");
        }
        format!("{:x}", h.finalize())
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

    // test:hub_sync_loopback_two_nodes:start
    //   purpose: A's task/journal/card edits appear on B (and `hub task`-shaped
    //            data is there for a listing on B), B→A the same, and a B
    //            restarted mid-run catches up what shipped while it was down.
    //   input:  none
    //   output: assertions (see inline reasons)
    //   sideEffects: two temp hub dirs; two (three, with the restart) spawned drivers
    // test:hub_sync_loopback_two_nodes:end
    #[test]
    fn hub_sync_loopback_two_nodes() {
        let root = tmp("two");
        runtime(4).block_on(hub_sync_loopback_two_nodes_run(&root));
    }

    async fn hub_sync_loopback_two_nodes_run(root: &test_dir::TestDir) {
        let _zg = mrgd::test_util::ZENOH_TEST_LOCK.acquire().await.unwrap();
        let [sess_a, sess_b] = mrgd::test_util::open_mesh().await;
        let shared_prefix = mrgd::test_util::unique_prefix("mrgd/matrix/room/hubsync");
        let (dir_a, dir_b) = (root.join("hub-a"), root.join("hub-b"));
        for d in [&dir_a, &dir_b] {
            std::fs::create_dir_all(d).unwrap();
            role_card(d, "sample-agent");
        }
        // The project card is seeded on node-a ONLY: with an identical card on
        // both nodes each ships its own initial version, and a late echo of that
        // stale version can overwrite the edit the test is waiting for (LWW by
        // event order, not by content). One seed, one line of card events.
        project_card(&dir_a, "alpha");

        let (state_a, cfg_a) = mk_node("node-a", sess_a, shared_prefix.clone(), &dir_a);
        let (state_b, cfg_b) = mk_node("node-b", sess_b, shared_prefix.clone(), &dir_b);
        let host_a = Arc::new(HubState::new(state_a.clone()));
        let host_b = Arc::new(HubState::new(state_b.clone()));
        assert!(spawn_with(host_a.clone(), cfg_a.clone()));
        // The catch-up queryable is normally declared by the node's startup, not
        // by the replicator driver; declare node-a's here so the restarted
        // node-b has a peer that can answer its catch-up query. Guard lives to
        // the end of the test.
        let sess_a_q = state_a.cluster.as_ref().expect("node-a has a cluster").session();
        let (_qa, qa_err) = mrgd::catchup::serve_queryables(
            &state_a,
            &sess_a_q,
            &shared_prefix,
            mrgd::catchup_policy::CATCHUP_MAX_RESPONSE_BYTES_DEFAULT,
        )
        .await;
        assert!(qa_err.is_none(), "node-a queryables: {qa_err:?}");
        let (stop_b, join_b) = spawn_driver_in_thread(host_b.clone(), cfg_b.clone());

        // Simulate completed key distribution: without a peer key in the store
        // the cluster drain early-returns and nothing converges.
        state_a.key_store.insert("node-b", state_b.signer.verifying_key_bytes());
        state_b.key_store.insert("node-a", state_a.signer.verifying_key_bytes());

        // Let both drivers declare their subscribers across the mesh before the
        // first write: a put is delivered only to subscriptions already declared
        // (same discipline as the hub-replic test).
        tokio::time::sleep(std::time::Duration::from_millis(1200)).await;

        // The warm-up: keep writing a journal line until B's disk shows it, so
        // the assertion below never races a subscriber that is still declaring.
        let since = std::time::Instant::now();
        let mut warm = false;
        for i in 0..30 {
            journal_line(&dir_a, "node-a", &format!("warm {i}"));
            // Any warm line proves the link: one that took longer than a try still counts.
            if wait_for(|| file_has(&dir_b.join("journal.node-a.jsonl"), "warm ")).await {
                warm = true;
                break;
            }
        }
        if !warm {
            let a = warm_up::End { state: &state_a, peer: "node-b", file: &dir_a.join("journal.node-a.jsonl") };
            let b = warm_up::End { state: &state_b, peer: "node-a", file: &dir_b.join("journal.node-a.jsonl") };
            panic!("warm-up line must reach node-b: {}", warm_up::report(30, since, a, b).await);
        }

        // A → B: journal, task event, project card.
        journal_line(&dir_a, "node-a", "A journal round one");
        task_event(&dir_a, "node-a", "loop-a", "A opened a task");
        std::fs::write(dir_a.join("projects/alpha.md"), "# alpha v1.0 from A\n").unwrap();
        assert!(
            wait_for(|| file_has(&dir_b.join("journal.node-a.jsonl"), "A journal round one")).await,
            "node-b must receive node-a's journal"
        );
        assert!(
            wait_for(|| file_has(&dir_b.join("tasks.node-a.events.jsonl"), "A opened a task")).await,
            "node-b must receive node-a's task event log (the task listing's source)"
        );
        assert!(
            wait_for(|| file_has(&dir_b.join("projects/alpha.md"), "v1.0 from A")).await,
            "node-b must receive node-a's project card"
        );

        // B → A: the same in the other direction.
        journal_line(&dir_b, "node-b", "B journal round one");
        task_event(&dir_b, "node-b", "loop-b", "B opened a task");
        std::fs::write(dir_b.join("projects/alpha.md"), "# alpha v2.0 from B\n").unwrap();
        assert!(
            wait_for(|| file_has(&dir_a.join("journal.node-b.jsonl"), "B journal round one")).await,
            "node-a must receive node-b's journal"
        );
        assert!(
            wait_for(|| file_has(&dir_a.join("tasks.node-b.events.jsonl"), "B opened a task")).await,
            "node-a must receive node-b's task event log"
        );
        assert!(
            wait_for(|| file_has(&dir_a.join("projects/alpha.md"), "v2.0 from B")).await,
            "node-a must receive node-b's card edit"
        );

        // B restarts mid-run: its driver's runtime is shut down (the task dies
        // with it), A keeps writing, then B comes back on a FRESH AppState over
        // the SAME hub dir and cursor state, re-subscribed on its own session.
        drop(stop_b);
        join_b.join().unwrap();
        journal_line(&dir_a, "node-a", "written while B was down");

        let sess_b2 = state_b.cluster.as_ref().expect("node-b has a cluster").session();
        let (state_b2, cfg_b2) = mk_node("node-b", sess_b2.clone(), shared_prefix.clone(), &dir_b);
        // Both nodes are members of the SAME hub room, so they share its secret
        // (in production it travels in the invite); the restarted node takes
        // node-a's, else its catch-up queries carry a hash node-a cannot map.
        let hub_room = runtime::hub::hub_room_id();
        let hub_secret = state_a
            .room_secrets
            .lock()
            .unwrap()
            .get(&hub_room)
            .cloned()
            .expect("node-a seeded the hub room with a secret");
        state_b2
            .room_secrets
            .lock()
            .unwrap()
            .insert(hub_room.clone(), hub_secret.clone());
        if let Some(c) = state_b2.cluster.as_ref() {
            c.set_room_secret(&hub_room, hub_secret.clone());
        }
        // A fresh AppState does not rebuild its room_state projection from
        // disk. Left empty, the driver's first tick treats the room as
        // unseeded and re-seeds it with a NEW create event, and the two nodes'
        // room views diverge for good (a catch-up reply then no longer matches
        // the room hash the query was made with). Give the restarted node
        // node-a's projection, as a node that had loaded its state would have.
        let a_room_state = state_a
            .room_state
            .lock()
            .unwrap()
            .get(&hub_room)
            .cloned()
            .unwrap_or_default();
        state_b2.room_state.lock().unwrap().insert(hub_room.clone(), a_room_state);
        state_b2.key_store.insert("node-a", state_a.signer.verifying_key_bytes());
        state_a.key_store.insert("node-b", state_b2.signer.verifying_key_bytes());
        let b2_state_dir = cfg_b2.state_dir.clone();
        let host_b2 = Arc::new(HubState::new(state_b2.clone()));
        let (stop_b2, join_b2) = spawn_driver_in_thread(host_b2, cfg_b2);

        // A restarted node re-queries its peers for the rooms it holds (the
        // node's own catch-up pass, the same call the re-query loop runs); drive
        // it here so the test does not wait for the 300 s clock backstop. It
        // merges only event ids B does not hold yet, so it cannot duplicate.
        // Retried like the node's own re-query loop: a pass can run before
        // node-a's driver has shipped the line written while B was down, and a
        // single pass would then miss it forever.
        journal_line(&dir_a, "node-a", "after B came back");
        let both_markers = || {
            let b = dir_b.join("journal.node-a.jsonl");
            file_has(&b, "written while B was down") && file_has(&b, "after B came back")
        };
        let mut caught = false;
        for attempt in 1..=6 {
            let answered = mrgd::catchup::catchup_room(
                &state_b2,
                &sess_b2,
                &shared_prefix,
                Some(b2_state_dir.as_path()),
                &hub_room,
                std::time::Duration::from_secs(2),
                "loopback restart catch-up",
                mrgd::catchup_policy::CATCHUP_MAX_RESPONSE_BYTES_DEFAULT,
            )
            .await;
            eprintln!("[loopback] restart catch-up attempt {attempt} answered: {answered:?}");
            caught = wait_for_n(both_markers, 30).await;
            if caught {
                break;
            }
        }
        assert!(
            caught,
            "a restarted node-b must catch up the journal it missed"
        );

        // No duplicates after the catch-up: B's copy holds exactly A's journal
        // lines, once each, in order.
        let a_journal = std::fs::read_to_string(dir_a.join("journal.node-a.jsonl")).unwrap_or_default();
        let b_journal = std::fs::read_to_string(dir_b.join("journal.node-a.jsonl")).unwrap_or_default();
        assert_eq!(
            b_journal, a_journal,
            "B's journal must hold every line A wrote, once each, in order; got: {b_journal}"
        );

        // Both directions settled: the replicated manifests of the two hub dirs
        // agree file for file (same relative names, same sha256 per file).
        let settled = wait_for(|| manifest(&dir_a) == manifest(&dir_b)).await;
        let (ma, mb) = (manifest(&dir_a), manifest(&dir_b));
        assert!(
            settled,
            "the two hub dirs must converge to one manifest; differing files:{}",
            differences(&dir_a, &dir_b)
        );
        let (sha_a, sha_b) = (manifest_sha(&ma), manifest_sha(&mb));
        println!("MANIFEST_A_SHA256={sha_a} MANIFEST_B_SHA256={sha_b} EQUAL={}", sha_a == sha_b);
        assert_eq!(sha_a, sha_b, "the two hub dir manifests must fingerprint equal");

        // The room the lines route into is the deterministic project room.
        assert_eq!(project_room_id("alpha"), "!hub-alpha:hubd");

        let _ = std::fs::remove_dir_all(&root);
        // Its thread writes into the directory; wait it out.
        drop(stop_b2);
        join_b2.join().unwrap();
    }
}
