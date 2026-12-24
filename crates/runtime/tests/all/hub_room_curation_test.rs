// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_room_curation_test.rs
// PURPOSE: Room curation — the liveness gate and the keep-list:
//            - (в) the tick's ensure step creates NO room for a queue entity whose
//              file mtime is older than the 7-day threshold, and the room returns
//              through the regular ensure step once the entity is alive again
//            - a keep-listed queue entity is alive whatever its mtime — its room is
//              created on the tick
//            - the project side: a journal line of a dead project (card older than
//              14 days) creates no room, while the live project beside it publishes
//              normally
//          The bridge runs READONLY against a TEMP hub copy (mirrors prod; cursors
//          land in the temp data dir) — never a real hub, never a write into the hub.
// DEPENDENCIES: mrgd::{AppState, hubd_bridge, hub_replic}, tokio (no cluster)
// END_AI_HEADER

mod room_curation_tests {
    use mrgd::hubd_bridge::{
        prune_dead_rooms, prune_dead_rooms_for_operators, prune_dead_rooms_for_operators_seen,
        queue_room_id, spawn_with, BridgeConfig,
    };
    use runtime::hub::{project_room_id, spawn_with as hub_spawn_with, HubReplicConfig};
    use mrgd::AppState;
    use serde_json::{json, Value};
    use std::collections::{HashMap, HashSet};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::{Duration, SystemTime};

    // CONTRACT: Unique per-test temp root (pid + counter). Layout mirrors the
    // readonly harness: hub copy under srv/hub, cursors under data/ — data must sit
    // OUTSIDE the hub tree or the readonly config refuses (fail-closed).
    fn tmp(tag: &str) -> test_dir::TestDir {
        static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let p = test_dir::TestDir::new(format!(
            "mrgd-roomcur-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(p.join("srv/hub/queues")).unwrap();
        std::fs::create_dir_all(p.join("srv/hub/projects")).unwrap();
        std::fs::create_dir_all(p.join("data")).unwrap();
        p
    }

    // CONTRACT: The hub copy inside the temp root.
    fn hub(root: &Path) -> PathBuf {
        root.join("srv/hub")
    }

    // CONTRACT: Set a file's atime/mtime to now - age_secs — the liveness observable.
    fn set_age(path: &Path, age_secs: u64) {
        let t = SystemTime::now() - Duration::from_secs(age_secs);
        let f = std::fs::File::options().write(true).open(path).expect("open for mtime");
        f.set_times(std::fs::FileTimes::new().set_accessed(t).set_modified(t))
            .expect("set_times");
    }

    // CONTRACT: A queue file in hubd's on-disk shape.
    fn queue_file(root: &Path, role: &str, text: &str) -> PathBuf {
        let p = hub(root).join("queues").join(format!("{role}.Alpha.queue.md"));
        std::fs::write(&p, text).unwrap();
        p
    }

    // CONTRACT: Readonly bridge config over the temp hub (prod shape: READONLY=1,
    // cursors in the temp data dir); `keep` is the MATRIX_HS_HUBD_KEEP list.
    fn bridge_cfg(root: &Path, keep: &str) -> BridgeConfig {
        let mut m: HashMap<&str, String> = HashMap::new();
        m.insert("MATRIX_HS_HUBD_QUEUES_DIR", hub(root).join("queues").display().to_string());
        m.insert("MATRIX_HS_HUBD_HUB_DIR", hub(root).display().to_string());
        m.insert("MATRIX_HS_HUBD_NODE", "Alpha".to_string());
        m.insert("MATRIX_HS_HUBD_POLL_MS", "50".to_string());
        m.insert("MATRIX_HS_DATA_DIR", root.join("data").display().to_string());
        m.insert("MATRIX_HS_HUBD_READONLY", "1".to_string());
        if !keep.is_empty() {
            m.insert("MATRIX_HS_HUBD_KEEP", keep.to_string());
        }
        BridgeConfig::from_lookup(&|k| m.get(k).cloned()).expect("bridge cfg")
    }

    // CONTRACT: Per-project replicator config over the temp hub (same shape the
    // per-project room tests use; state cursor beside the temp hub copy).
    fn replic_cfg(root: &Path, keep: &str) -> HubReplicConfig {
        HubReplicConfig {
            hub_dir: hub(root),
            node: "me".to_string(),
            poll_ms: 50,
            state_dir: hub(root).join(".mxstate"),
            readonly: false,
            per_project: true,
            send_cmd: None,
            owner_mxid: None,
            owner_name: None,
            notice_gap_ms: 60_000,
            notice_clock: Default::default(),
            operators: Vec::new(),
            decisions: false,
            keep: keep
                .split(|c: char| c == ',' || c.is_whitespace())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect(),
        }
    }

    // CONTRACT: Has this room been seeded (m.room.create present)? Same probe the
    // ensure step itself uses.
    fn room_created(state: &Arc<AppState>, room_id: &str) -> bool {
        state
            .room_state
            .lock()
            .map(|rs| {
                rs.get(room_id)
                    .map(|v| v.iter().any(|e| e.event_type == "m.room.create" && e.state_key.is_empty()))
                    .unwrap_or(false)
            })
            .unwrap_or(false)
    }

    // CONTRACT: Bodies of every m.room.message in the room, DAG order.
    fn room_bodies(state: &Arc<AppState>, room_id: &str) -> Vec<String> {
        let rooms = state.rooms.lock().unwrap();
        rooms
            .get(room_id)
            .map(|log| {
                log.ordered()
                    .iter()
                    .filter_map(|p| {
                        let v: Value = serde_json::from_slice(&p.content).ok()?;
                        Some(v.get("body")?.as_str()?.to_string())
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    // CONTRACT: Poll every 50 ms for up to 8 s; returns the final verdict.
    async fn wait_for(mut pred: impl FnMut() -> bool) -> bool {
        for _ in 0..160 {
            if pred() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        pred()
    }

    // CONTRACT: A fresh project card — the project liveness source.
    fn project_card(root: &Path, slug: &str) {
        std::fs::write(hub(root).join("projects").join(format!("{slug}.md")), format!("# {slug}\n")).unwrap();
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

    // test:ensure_step_skips_dead_queue_entity:start
    //   purpose: (в) With a live and a dead queue entity in the hub copy, the tick's
    //            ensure step seeds and fills the live room and creates NO room for
    //            the dead one (mtime > 7 days); touching the dead file revives it and
    //            the room returns through the regular ensure step on the next tick.
    //   input:  temp hub copy; readonly bridge spawned against it
    //   output: assertions on room existence and ingest
    //   sideEffects: temp dir; spawned driver task
    // test:ensure_step_skips_dead_queue_entity:end
    #[test]
    fn ensure_step_skips_dead_queue_entity() {
        let root = tmp("queue");
        runtime(2).block_on(ensure_step_skips_dead_queue_entity_run(&root));
    }

    async fn ensure_step_skips_dead_queue_entity_run(root: &test_dir::TestDir) {
        let live = queue_file(&root, "liveq", "\n## 2026-11-30 10:00 · from andrey\nlive line\n");
        let dead = queue_file(&root, "deadq", "\n## 2026-10-01 10:00 · from andrey\ndead line\n");
        set_age(&dead, 8 * 86_400 + 60); // старше порога QUEUE_LIVE_SECS (7 суток)

        let state = AppState::new();
        assert!(spawn_with(state.clone(), bridge_cfg(&root, "")));

        let live_room = queue_room_id("liveq");
        let dead_room = queue_room_id("deadq");

        // The live entity's room is created AND filled — the tick really ran.
        assert!(
            wait_for(|| room_created(&state, &live_room)).await,
            "live entity must get its room on the tick"
        );
        assert!(
            wait_for(|| !room_bodies(&state, &live_room).is_empty()).await,
            "live entity's queue content must be ingested"
        );

        // (в) The dead entity gets no room — allow ~20 poll ticks to prove absence.
        tokio::time::sleep(Duration::from_millis(1000)).await;
        assert!(
            !room_created(&state, &dead_room),
            "ensure must not seed a room for an entity older than the threshold"
        );
        assert!(
            !state.aliases.lock().unwrap().keys().any(|a| a.contains("deadq")),
            "no alias for a dead entity either"
        );

        // Revival: touch the file → the regular ensure step brings the room back.
        set_age(&live, 0); // keep the live file obviously live
        set_age(&dead, 0);
        assert!(
            wait_for(|| room_created(&state, &dead_room)).await,
            "a revived entity must get its room back through the ensure step"
        );
    }

    // test:keep_entity_is_alive_despite_stale_mtime:start
    //   purpose: (keep) MATRIX_HS_HUBD_KEEP entities are alive whatever their mtime —
    //            the stale queue file's room is still created on the tick.
    //   input:  temp hub copy with one stale entity listed in keep
    //   output: assertions on room existence
    //   sideEffects: temp dir; spawned driver task
    // test:keep_entity_is_alive_despite_stale_mtime:end
    #[test]
    fn keep_entity_is_alive_despite_stale_mtime() {
        let root = tmp("keep");
        runtime(2).block_on(keep_entity_is_alive_despite_stale_mtime_run(&root));
    }

    async fn keep_entity_is_alive_despite_stale_mtime_run(root: &test_dir::TestDir) {
        let stale = queue_file(&root, "keptq", "\n## 2026-10-01 10:00 · from andrey\nold line\n");
        set_age(&stale, 30 * 86_400); // мёртвая по mtime, но в keep-списке

        let state = AppState::new();
        assert!(spawn_with(state.clone(), bridge_cfg(&root, "keptq")));

        assert!(
            wait_for(|| room_created(&state, &queue_room_id("keptq"))).await,
            "a keep-listed entity must be alive despite its stale mtime"
        );
    }

    // test:journal_of_dead_project_creates_no_room:start
    //   purpose: The project side of the same rule: a journal line for a project
    //            whose card is older than 14 days creates NO room, while the live
    //            project beside it publishes its line normally.
    //   input:  temp hub copy with fresh/stale cards + journal lines for both
    //   output: assertions on both project rooms
    //   sideEffects: temp dir; spawned driver task
    // test:journal_of_dead_project_creates_no_room:end
    #[test]
    fn journal_of_dead_project_creates_no_room() {
        let root = tmp("proj");
        runtime(2).block_on(journal_of_dead_project_creates_no_room_run(&root));
    }

    async fn journal_of_dead_project_creates_no_room_run(root: &test_dir::TestDir) {
        project_card(&root, "liveproj");
        project_card(&root, "deadproj");
        set_age(&hub(&root).join("projects/deadproj.md"), 15 * 86_400); // старше 14 суток
        std::fs::write(
            hub(&root).join("journal.me.jsonl"),
            concat!(
                "{\"ts\":1,\"project\":\"liveproj\",\"agent\":\"a-one\",\"kind\":\"FACT\",\"text\":\"live line\"}\n",
                "{\"ts\":2,\"project\":\"deadproj\",\"agent\":\"a-one\",\"kind\":\"FACT\",\"text\":\"dead line\"}\n",
            ),
        )
        .unwrap();

        let state = AppState::with_server_name("hubtest".to_string());
        assert!(hub_spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), replic_cfg(&root, "")));

        let live_room = project_room_id("liveproj");
        let dead_room = project_room_id("deadproj");
        assert!(
            wait_for(|| !room_bodies(&state, &live_room).is_empty()).await,
            "a live project's journal line must publish: {:?}",
            room_bodies(&state, &live_room)
        );
        tokio::time::sleep(Duration::from_millis(1000)).await;
        assert!(
            !room_created(&state, &dead_room),
            "a dead project's line must not create a room"
        );
        assert!(
            !room_bodies(&state, &dead_room).iter().any(|b| b.contains("dead line")),
            "a dead project's line must not be published anywhere"
        );
    }

    // CONTRACT: Does the room's current state carry an event of this type?
    fn room_state_has(state: &Arc<AppState>, room_id: &str, ty: &str) -> bool {
        state
            .room_state
            .lock()
            .map(|rs| {
                rs.get(room_id)
                    .map(|v| v.iter().any(|e| e.event_type == ty))
                    .unwrap_or(false)
            })
            .unwrap_or(false)
    }

    // CONTRACT: Event types in the room's current state (a failed assertion's evidence).
    fn room_state_types(state: &Arc<AppState>, room_id: &str) -> Vec<String> {
        state
            .room_state
            .lock()
            .map(|rs| {
                rs.get(room_id)
                    .map(|v| v.iter().map(|e| e.event_type.clone()).collect())
                    .unwrap_or_default()
            })
            .unwrap_or_default()
    }

    // test:existing_room_gets_avatar_after_project_goes_dead:start
    //   purpose: A project room already in the store keeps its face when the
    //            project card ages out of the live window: the tick's ensure
    //            pass tops up its avatar without inviting, seeding or renaming.
    //   input:  temp hub copy with a stale card; the room pre-seeded in state
    //   output: m.room.avatar appears; no m.room.name, no m.room.create
    //   sideEffects: temp dir; spawned driver task
    // test:existing_room_gets_avatar_after_project_goes_dead:end
    #[test]
    fn existing_room_gets_avatar_after_project_goes_dead() {
        let root = tmp("avatar");
        runtime(2).block_on(existing_room_gets_avatar_after_project_goes_dead_run(&root));
    }

    async fn existing_room_gets_avatar_after_project_goes_dead_run(root: &test_dir::TestDir) {
        project_card(&root, "ghostproj");
        set_age(&hub(&root).join("projects/ghostproj.md"), 15 * 86_400);

        let state = AppState::with_server_name("hubtest".to_string());
        let room = project_room_id("ghostproj");
        state.ensure_room_state(&room);
        assert!(hub_spawn_with(
            std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())),
            replic_cfg(&root, "")
        ));

        assert!(
            wait_for(|| room_state_has(&state, &room, "m.room.avatar")).await,
            "an existing room must keep an avatar after its project card ages out: {:?}",
            room_state_types(&state, &room)
        );
        assert!(
            !room_state_has(&state, &room, "m.room.name"),
            "the dead project's card must not rename the room: {:?}",
            room_state_types(&state, &room)
        );
        assert!(
            !room_created(&state, &room),
            "the dead project must not seed a room: {:?}",
            room_state_types(&state, &room)
        );
    }

    // ── prune helpers ─────────────────────────────────────────────────────────

    // CONTRACT: Character tag unique enough for test event ids (room/user ids are
    // distinct in every call).
    fn id_tag(s: &str) -> String {
        s.chars().filter(|c| c.is_ascii_alphanumeric()).collect()
    }

    // CONTRACT: Append raw client events to a room journal, the exact record shape
    // persist writes and replay reads.
    fn write_journal(data_dir: &Path, room_id: &str, events: &[Value]) {
        use std::io::Write as _;
        let path = data_dir
            .join("rooms")
            .join(format!("{}.jsonl", mrgd::persist::sanitize_filename(room_id)));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(&path).unwrap();
        for ev in events {
            writeln!(f, "{ev}").unwrap();
        }
    }

    // CONTRACT: m.room.create journal event for the room.
    fn create_ev(room_id: &str) -> Value {
        json!({
            "event_id": format!("$create-{}", id_tag(room_id)),
            "type": "m.room.create", "room_id": room_id,
            "sender": "@bridge:hubd", "state_key": "", "origin_server_ts": 1,
            "content": { "creator": "@bridge:hubd" },
        })
    }

    // CONTRACT: m.room.member journal event; id distinct per (room, user, membership, ts).
    fn member_ev(room_id: &str, user: &str, membership: &str, ts: u64) -> Value {
        json!({
            "event_id": format!("$mem-{}-{}-{ts}-{membership}", id_tag(room_id), id_tag(user)),
            "type": "m.room.member", "room_id": room_id,
            "sender": user, "state_key": user, "origin_server_ts": ts,
            "content": { "membership": membership },
        })
    }

    // CONTRACT: m.room.message journal event (the room's readable history).
    fn message_ev(room_id: &str, sender: &str, body: &str, ts: u64) -> Value {
        json!({
            "event_id": format!("$msg-{}-{ts}", id_tag(room_id)),
            "type": "m.room.message", "room_id": room_id,
            "sender": sender, "origin_server_ts": ts,
            "content": { "msgtype": "m.text", "body": body },
        })
    }

    // CONTRACT: The last membership recorded for `user` in the room's journal ON DISK
    // (journal order = replay's last-wins order).
    fn journal_member(data_dir: &Path, room_id: &str, user: &str) -> Option<String> {
        let path = data_dir
            .join("rooms")
            .join(format!("{}.jsonl", mrgd::persist::sanitize_filename(room_id)));
        let text = std::fs::read_to_string(path).ok()?;
        let mut out = None;
        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            let ev: Value = serde_json::from_str(line).ok()?;
            if ev["type"] == "m.room.member" && ev["state_key"] == user {
                out = ev["content"]["membership"].as_str().map(str::to_string);
            }
        }
        out
    }

    // CONTRACT: The user's membership in a replayed state — what a restarted server
    // would hold (replay keeps one member event per key, journal-last wins).
    fn replayed_member(state: &Arc<AppState>, room_id: &str, user: &str) -> Option<String> {
        state.room_state.lock().unwrap().get(room_id).and_then(|v| {
            v.iter()
                .filter(|e| e.event_type == "m.room.member" && e.state_key == user)
                .last()
                .and_then(|e| e.content.get("membership").and_then(|m| m.as_str()).map(str::to_string))
        })
    }

    // test:prune_leaves_dead_room_history_survives:start
    //   purpose: (б) prune leaves the named user out of the dead entity's room and
    //            counts exactly (left: the dead room, remaining: the live one). The
    //            dead room and its history are never deleted — after a replay (what a
    //            restart performs) the owner is out while the other participant is
    //            still in and reads the old history over GET /messages.
    //   input:  temp hub copy (fresh + stale queue) with both room journals in a temp
    //           data dir
    //   output: assertions on counters, both journal tails, the replayed state and the
    //           /messages response
    //   sideEffects: temp dir; one appended leave line; in-process test server
    // test:prune_leaves_dead_room_history_survives:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prune_leaves_dead_room_history_survives() {
        let root = tmp("prune");
        queue_file(&root, "liveq", "\n## 2026-11-30 10:00 · from x\nalive\n");
        set_age(&queue_file(&root, "deadq", "\n## 2026-10-01 10:00 · from x\ndead\n"), 8 * 86_400 + 60);
        let data = root.join("data");
        let dead_room = queue_room_id("deadq");
        let live_room = queue_room_id("liveq");
        let owner = "@owner:hubtest";
        let other = "@other:hubtest";
        write_journal(
            &data,
            &dead_room,
            &[
                create_ev(&dead_room),
                member_ev(&dead_room, owner, "join", 1),
                member_ev(&dead_room, other, "join", 2),
                message_ev(&dead_room, other, "history line", 3),
            ],
        );
        write_journal(
            &data,
            &live_room,
            &[create_ev(&live_room), member_ev(&live_room, owner, "join", 4)],
        );

        let counts = prune_dead_rooms(
            &data,
            Some(&hub(&root).join("queues")),
            None,
            owner,
            &HashSet::new(),
        )
        .expect("prune must succeed");
        assert_eq!(
            (counts.left, counts.remaining),
            (1, 1),
            "exactly the dead room pruned, the live room kept"
        );

        // Only the membership line was appended — rooms and history stay on disk.
        assert_eq!(journal_member(&data, &dead_room, owner).as_deref(), Some("leave"));
        assert_eq!(journal_member(&data, &live_room, owner).as_deref(), Some("join"));
        assert!(
            std::fs::read_to_string(
                data.join("rooms").join(format!("{}.jsonl", mrgd::persist::sanitize_filename(&dead_room)))
            )
            .unwrap()
            .contains("history line"),
            "the dead room's history must still be in its journal"
        );

        // Replay = the state a restarted server would hold.
        let state = AppState::with_server_name("hubtest".to_string());
        mrgd::persist::replay_from_dir(&state, &data).expect("replay");
        assert_eq!(replayed_member(&state, &dead_room, owner).as_deref(), Some("leave"));
        assert_eq!(
            replayed_member(&state, &dead_room, other).as_deref(),
            Some("join"),
            "the other participant must not be touched"
        );

        // The other participant reads the dead room's history over the CS-API.
        state
            .register_user("other", &mrgd::auth::hash_password("pw-other").expect("hash"), "DEV1", false)
            .expect("register reader");
        let token = mrgd::auth::sign_token(&state.token_secret, other, "DEV1", 0);
        let server = axum_test::TestServer::new(mrgd::router(state.clone()));
        let resp = server
            .get(&format!("/_matrix/client/v3/rooms/{dead_room}/messages?dir=b&limit=10"))
            .add_header(
                axum::http::HeaderName::from_static("authorization"),
                axum::http::HeaderValue::from_str(&format!("Bearer {token}")).expect("bearer"),
            )
            .await;
        resp.assert_status_ok();
        let body: Value = resp.json();
        let chunk = body["chunk"].as_array().expect("chunk array");
        assert!(
            chunk.iter().any(|ev| ev["content"]["body"] == "history line"),
            "the dead room's history must be readable by the other participant: {body}"
        );
    }

    // test:keep_entity_survives_prune:start
    //   purpose: (г) A keep-listed entity survives prune whatever its mtime: the
    //            user stays in the keep-listed stale room (counted as remaining) and
    //            is left only in the non-keep dead room beside it.
    //   input:  temp hub copy with two stale queues, one keep-listed; both journals
    //   output: assertions on counters and both journal tails
    //   sideEffects: temp dir; one appended leave line in the non-keep room only
    // test:keep_entity_survives_prune:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn keep_entity_survives_prune() {
        let root = tmp("keep2");
        set_age(&queue_file(&root, "keptq", "\n## 2026-10-01 10:00 · from x\nkept\n"), 30 * 86_400);
        set_age(&queue_file(&root, "goneq", "\n## 2026-10-01 10:00 · from x\ngone\n"), 30 * 86_400);
        let data = root.join("data");
        let kept_room = queue_room_id("keptq");
        let gone_room = queue_room_id("goneq");
        let owner = "@owner:hubtest";
        write_journal(
            &data,
            &kept_room,
            &[create_ev(&kept_room), member_ev(&kept_room, owner, "join", 1)],
        );
        write_journal(
            &data,
            &gone_room,
            &[create_ev(&gone_room), member_ev(&gone_room, owner, "join", 2)],
        );

        let keep: HashSet<String> = ["keptq".to_string()].into_iter().collect();
        let counts =
            prune_dead_rooms(&data, Some(&hub(&root).join("queues")), None, owner, &keep).expect("prune");
        assert_eq!((counts.left, counts.remaining), (1, 1), "only the non-keep dead room pruned");
        assert_eq!(
            journal_member(&data, &kept_room, owner).as_deref(),
            Some("join"),
            "a keep-listed entity must survive prune"
        );
        assert_eq!(journal_member(&data, &gone_room, owner).as_deref(), Some("leave"));
    }

    // test:owner_sync_sees_only_live_room:start
    //   purpose: (а) With a hub copy holding a live and a dead queue entity, the
    //            owner's /sync contains the live room and NOT the dead one: the gate
    //            never seeds the dead room at all (so it can enter nobody's list),
    //            while the live room is created, filled and joined by the owner (the
    //            end state of the bridge's invite→accept path, applied directly to
    //            avoid process-env races between parallel tests).
    //   input:  temp hub copy (fresh + stale queue), readonly bridge over it, owner
    //           token minted from the state's own secret
    //   output: assertions on /sync rooms.join (live present, dead absent) and on the
    //           state (the dead room was never created)
    //   sideEffects: temp dir; spawned bridge task; in-process test server
    // test:owner_sync_sees_only_live_room:end
    #[test]
    fn owner_sync_sees_only_live_room() {
        let root = tmp("sync");
        runtime(2).block_on(owner_sync_sees_only_live_room_run(&root));
    }

    async fn owner_sync_sees_only_live_room_run(root: &test_dir::TestDir) {
        queue_file(&root, "liveq", "\n## 2026-11-30 10:00 · from x\nalive\n");
        set_age(&queue_file(&root, "deadq", "\n## 2026-10-01 10:00 · from x\ndead\n"), 8 * 86_400 + 60);

        let state = AppState::with_server_name("hubtest".to_string());
        assert!(spawn_with(state.clone(), bridge_cfg(&root, "")));
        let live_room = queue_room_id("liveq");
        let dead_room = queue_room_id("deadq");

        assert!(wait_for(|| room_created(&state, &live_room)).await, "the live room must be seeded");
        assert!(
            wait_for(|| !room_bodies(&state, &live_room).is_empty()).await,
            "the live room must carry the ingested queue content"
        );

        state
            .apply_remote_state_event(mrgd::state::StateEvent {
                event_type: "m.room.member".to_string(),
                state_key: "@owner:hubtest".to_string(),
                sender: "@owner:hubtest".to_string(),
                content: json!({ "membership": "join" }),
                event_id: "$owner-join-liveq".to_string(),
                room_id: live_room.clone(),
                origin_server_ts: 42,
            })
            .expect("owner join into the live room");

        // ~20 further poll ticks to prove the dead room is never seeded.
        tokio::time::sleep(Duration::from_millis(1000)).await;
        assert!(!room_created(&state, &dead_room), "the dead room must never be created");

        // The owner's /sync holds only the live room.
        state
            .register_user("owner", &mrgd::auth::hash_password("pw-owner").expect("hash"), "OWNDEV", false)
            .expect("register owner");
        let token = mrgd::auth::sign_token(&state.token_secret, "@owner:hubtest", "OWNDEV", 0);
        let server = axum_test::TestServer::new(mrgd::router(state.clone()));
        let resp = server
            .get("/_matrix/client/v3/sync")
            .add_header(
                axum::http::HeaderName::from_static("authorization"),
                axum::http::HeaderValue::from_str(&format!("Bearer {token}")).expect("bearer"),
            )
            .await;
        resp.assert_status_ok();
        let body: Value = resp.json();
        let join = body["rooms"]["join"].as_object().expect("rooms.join object");
        assert!(
            join.contains_key(live_room.as_str()),
            "the owner's /sync must contain the live room: {join:?}"
        );
        assert!(
            !join.contains_key(dead_room.as_str()),
            "the owner's /sync must NOT contain the dead room: {join:?}"
        );
    }

    // test:operators_leave_dead_room_once:start
    //   purpose: Every configured operator is left out of a dead-entity room on a
    //            curation tick, and a second tick emits no further leave event.
    //   input:  temp hub copy with one stale queue; a dead room journal joining two operators
    //   output: first tick left=2, second tick left=0, one leave line per operator in the journal
    //   sideEffects: temp dir; two appended leave lines
    // test:operators_leave_dead_room_once:end
    #[test]
    fn operators_leave_dead_room_once() {
        let root = tmp("opprune");
        set_age(
            &queue_file(&root, "deadq", "\n## 2026-10-01 10:00 · from x\ndead\n"),
            8 * 86_400 + 60,
        );
        let data = root.join("data");
        let room = queue_room_id("deadq");
        let ops = ["@op1:hubtest".to_string(), "@op2:hubtest".to_string()];
        write_journal(
            &data,
            &room,
            &[
                create_ev(&room),
                member_ev(&room, &ops[0], "join", 1),
                member_ev(&room, &ops[1], "join", 2),
            ],
        );
        let queues = hub(&root).join("queues");

        let first = prune_dead_rooms_for_operators(
            &data,
            Some(&queues),
            None,
            &ops,
            &HashSet::new(),
        )
        .expect("first curation tick must succeed");
        assert_eq!(first.left, 2, "both operators leave the dead room");

        let second = prune_dead_rooms_for_operators(
            &data,
            Some(&queues),
            None,
            &ops,
            &HashSet::new(),
        )
        .expect("second curation tick must succeed");
        assert_eq!(second.left, 0, "a repeated tick must emit no leave event");

        for op in &ops {
            assert_eq!(
                journal_member(&data, &room, op).as_deref(),
                Some("leave"),
                "operator {op} must be left, exactly once"
            );
        }
        let text = std::fs::read_to_string(
            data.join("rooms").join(format!("{}.jsonl", mrgd::persist::sanitize_filename(&room))),
        )
        .unwrap();
        assert_eq!(
            text.lines().filter(|l| l.contains("\"membership\":\"leave\"")).count(),
            2,
            "exactly one leave line per operator, no duplicates"
        );
    }

    // test:tick_reads_a_journal_once_until_it_changes:start
    //   purpose: The curation tick keeps what it read: a pass over an unchanged
    //            journal does not open it, yet the entity's liveness is still judged
    //            on every pass. The journal is swapped for unparseable bytes of the
    //            same size and mtime — a pass that re-read it would find no room and
    //            leave nobody; the entity then dies and the operator must be left.
    //   input:  temp hub copy with one live queue; its room journal joining one operator
    //   output: pass 1 remaining=1; pass 2 (entity dead, journal unreadable as events,
    //           stamp unchanged) left=1; pass 3 left=0
    //   sideEffects: temp dir; one appended leave line
    // test:tick_reads_a_journal_once_until_it_changes:end
    #[test]
    fn tick_reads_a_journal_once_until_it_changes() {
        let root = tmp("opseen");
        let qf = queue_file(&root, "seenq", "\n## 2026-12-01 10:00 · from x\nalive\n");
        let data = root.join("data");
        let room = queue_room_id("seenq");
        let ops = ["@op1:hubtest".to_string()];
        write_journal(&data, &room, &[create_ev(&room), member_ev(&room, &ops[0], "join", 1)]);
        let queues = hub(&root).join("queues");
        let journal =
            data.join("rooms").join(format!("{}.jsonl", mrgd::persist::sanitize_filename(&room)));
        let mut seen = HashMap::new();

        let first = prune_dead_rooms_for_operators_seen(
            &data, Some(&queues), None, &ops, &HashSet::new(), &mut seen,
        )
        .expect("first pass");
        assert_eq!((first.left, first.remaining), (0, 1), "live entity: the operator stays");

        let meta = std::fs::metadata(&journal).unwrap();
        let mut junk = "x".repeat(meta.len() as usize - 1);
        junk.push('\n');
        std::fs::write(&journal, junk).unwrap();
        std::fs::File::options()
            .write(true)
            .open(&journal)
            .unwrap()
            .set_modified(meta.modified().unwrap())
            .unwrap();
        set_age(&qf, 8 * 86_400 + 60);

        let second = prune_dead_rooms_for_operators_seen(
            &data, Some(&queues), None, &ops, &HashSet::new(), &mut seen,
        )
        .expect("second pass");
        assert_eq!(
            second.left, 1,
            "the entity died: the pass must decide from what it read, without re-reading \
             an unchanged journal"
        );

        let third = prune_dead_rooms_for_operators_seen(
            &data, Some(&queues), None, &ops, &HashSet::new(), &mut seen,
        )
        .expect("third pass");
        assert_eq!(third.left, 0, "the appended leave is read back: no second leave");
        let text = std::fs::read_to_string(&journal).unwrap();
        let last: serde_json::Value =
            serde_json::from_str(text.lines().last().unwrap()).expect("appended event");
        assert_eq!(last["content"]["membership"], "leave");
        assert_eq!(last["state_key"], ops[0].as_str());
    }

    // test:rest_window_reopens_no_unchanged_journal:start
    //   purpose: The rest window of the curation tick: while the node's room
    //            journals are unchanged, a window of bridge passes (one PruneSeen
    //            map kept across them, exactly as the tick keeps it) opens none of
    //            them and reads zero bytes, yet still judges every entity's
    //            liveness; a real journal change is read again on the next pass.
    //            Class anchor: prune_dead_rooms_for_operators (b30cb4a).
    //   input:  temp hub copy with live queue and project entities; each entity's
    //           room journal joining the operator
    //   output: the warm pass opens every entity journal; each of 20 window passes
    //           reports journal_opens == 0 and journal_read_bytes == 0 with the
    //           same remaining count; after appending to one journal exactly one
    //           journal is opened again
    //   sideEffects: temp dir; one appended message line
    // test:rest_window_reopens_no_unchanged_journal:end
    #[test]
    fn rest_window_reopens_no_unchanged_journal() {
        let root = tmp("restwindow");
        for role in ["restq1", "restq2", "restq3"] {
            queue_file(&root, role, "\n## 2026-12-01 10:00 · from x\nalive\n");
        }
        for slug in ["restproj1", "restproj2"] {
            project_card(&root, slug);
        }
        let data = root.join("data");
        let ops = ["@op1:hubtest".to_string()];
        let rooms: Vec<String> = ["restq1", "restq2", "restq3"]
            .iter()
            .map(|r| queue_room_id(r))
            .chain(["restproj1", "restproj2"].iter().map(|s| project_room_id(s)))
            .collect();
        for (i, room) in rooms.iter().enumerate() {
            write_journal(
                &data,
                room,
                &[create_ev(room), member_ev(room, &ops[0], "join", i as u64 + 1)],
            );
        }
        let queues = hub(&root).join("queues");
        let hub_dir = hub(&root);
        let mut seen = HashMap::new();

        let warm = prune_dead_rooms_for_operators_seen(
            &data, Some(&queues), Some(&hub_dir), &ops, &HashSet::new(), &mut seen,
        )
        .expect("warm pass");
        assert_eq!(warm.remaining, rooms.len(), "every entity alive: the operator stays");
        assert_eq!(warm.journal_opens, rooms.len(), "the warm pass reads every entity journal once");
        assert!(warm.journal_read_bytes > 0, "the warm pass reads real bytes");

        for tick in 0..20 {
            let pass = prune_dead_rooms_for_operators_seen(
                &data, Some(&queues), Some(&hub_dir), &ops, &HashSet::new(), &mut seen,
            )
            .expect("rest pass");
            assert_eq!(pass.journal_opens, 0, "tick {tick}: an unchanged journal must not be opened");
            assert_eq!(
                pass.journal_read_bytes, 0,
                "tick {tick}: an unchanged journal must read zero bytes"
            );
            assert_eq!(pass.remaining, rooms.len(), "tick {tick}: liveness is still judged");
            assert_eq!(pass.left, 0, "tick {tick}: nobody is left from a live room");
        }

        // A real change is read again, exactly once: the rest window is not blind.
        {
            use std::io::Write as _;
            let journal = data
                .join("rooms")
                .join(format!("{}.jsonl", mrgd::persist::sanitize_filename(&rooms[0])));
            std::fs::OpenOptions::new()
                .append(true)
                .open(&journal)
                .unwrap()
                .write_all(
                    b"{\"event_id\":\"$rest-note\",\"type\":\"m.room.message\",\"room_id\":\"\",\
                      \"sender\":\"@x:hubtest\",\"content\":{\"body\":\"x\"}}\n",
                )
                .unwrap();
        }
        let after = prune_dead_rooms_for_operators_seen(
            &data, Some(&queues), Some(&hub_dir), &ops, &HashSet::new(), &mut seen,
        )
        .expect("pass after the change");
        assert_eq!(after.journal_opens, 1, "the changed journal is read again, exactly once");
        assert!(after.journal_read_bytes > 0, "the changed journal's bytes are read");
    }

    // test:tick_never_opens_a_client_room_journal:start
    //   purpose: Curation concerns entity rooms only, and the journal file is named
    //            after the room id — a client room's journal is not opened at all.
    //            The client room here holds bytes that are not UTF-8: opening it as
    //            text fails the whole pass.
    //   input:  temp hub copy with one stale queue; a dead entity room and a client
    //           room whose journal is not valid UTF-8
    //   output: the pass succeeds, left=1; the client room journal is byte-identical
    //   sideEffects: temp dir; one appended leave line in the entity room
    // test:tick_never_opens_a_client_room_journal:end
    #[test]
    fn tick_never_opens_a_client_room_journal() {
        let root = tmp("opclient");
        set_age(
            &queue_file(&root, "deadc", "\n## 2026-10-01 10:00 · from x\ndead\n"),
            8 * 86_400 + 60,
        );
        let data = root.join("data");
        let room = queue_room_id("deadc");
        let ops = ["@op1:hubtest".to_string()];
        write_journal(&data, &room, &[create_ev(&room), member_ev(&room, &ops[0], "join", 1)]);
        let client = data
            .join("rooms")
            .join(format!("{}.jsonl", mrgd::persist::sanitize_filename("!room_1_ab:hubtest")));
        let raw: &[u8] = &[0xff, 0xfe, b'\n'];
        std::fs::write(&client, raw).unwrap();

        let counts = prune_dead_rooms_for_operators(
            &data,
            Some(&hub(&root).join("queues")),
            None,
            &ops,
            &HashSet::new(),
        )
        .expect("a client room journal must not be opened by curation");
        assert_eq!(counts.left, 1);
        assert_eq!(std::fs::read(&client).unwrap(), raw);
    }
}
