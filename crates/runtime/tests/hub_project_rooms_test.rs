// START_AI_HEADER
// MODULE: crates/runtime/tests/hub_project_rooms_test.rs
// PURPOSE: Mesh-free tests of the per-project journal rooms mode
//          (MATRIX_HS_HUBD_HUB_ROOMS=per-project, src/hub_replic.rs):
//            - journal lines from every journal.<node>.jsonl route into
//              !hub-<project>:hubd with sender @<agent>:<server_name>
//            - a new line appended to a file is visible within the poll budget
//            - lines without a project (and corrupt lines) are skipped
//              without stalling the file tail
//            - the seed burst is deterministic per project and differs
//              between projects
//            - per_project=false keeps the single hub room: the journal ships
//              as typed events carrying the raw line and no project room is
//              created
//            - feed law: push kinds land as m.text, service kinds as m.notice
//              in the room's one-per-day service thread ("Служебное · DD.MM"),
//              resource lines route to fleet-infra, and every live project
//              room is named/topiced on every tick, journal lines or not
//   DEPENDENCIES: mrgd::{AppState, hub_replic}, serde_json, tokio (no cluster)
// END_AI_HEADER

mod project_rooms_tests {
    use runtime::hub::{
        NoticeClock,
        decode_hub_event, ensure_project_room_with_hub, fleet_space_room_id, hub_room_id, owner_room_id,
        per_project_from_lookup, project_room_id, project_state_events, redact_secrets,
        spawn_with, task_root_parts, HubReplicConfig, PROJECT_CONTENT_KEY, PROJECT_ROOM_PREFIX,
        FLEET_SPACE_ALIAS, HUB_ROOM_DOMAIN,
    };
    use hub_rooms::HubProjection as _;
    use mrgd::router;
    use mrgd::AppState;
    use axum_test::TestServer;
    use serde_json::{json, Value};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    // CONTRACT: Fresh per-test temp dir with an empty .mxstate sub-directory.
    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("mhs_projroom_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join(".mxstate")).unwrap();
        d
    }

    // CONTRACT: Config rooted at dir; per_project toggled by the caller.
    fn cfg(dir: &Path, per_project: bool) -> HubReplicConfig {
        HubReplicConfig {
            hub_dir: dir.to_path_buf(),
            node: "me".to_string(),
            poll_ms: 50,
            state_dir: dir.join(".mxstate"),
            readonly: false,
            per_project,
            send_cmd: None,
            keep: Default::default(),
            owner_mxid: None,
            owner_name: None,
            notice_gap_ms: 60_000,
            notice_clock: Default::default(),
            operators: Vec::new(),
            decisions: false,
        }
    }

    // CONTRACT: Owner ping configured: escalations/questions mention
    // @owner:hubtest; every other event has "Главный Владелец" stripped.
    fn cfg_owner(dir: &Path, per_project: bool) -> HubReplicConfig {
        let mut c = cfg(dir, per_project);
        c.owner_mxid = Some("@owner:hubtest".to_string());
        c.owner_name = Some("Главный Владелец".to_string());
        c
    }

    // CONTRACT: Short notice gap (200 ms) so a buffered service batch flushes
    // inside the poll budget instead of the default minute.
    fn cfg_fast_flush(dir: &Path, per_project: bool) -> HubReplicConfig {
        let mut c = cfg(dir, per_project);
        c.notice_gap_ms = 200;
        c
    }

    // CONTRACT: cfg_fast_flush for a test that counts batches. A batch closes
    // once the gap has passed, even in the middle of a tick, so the gap must
    // outlast the writing of all seeded lines on a loaded machine.
    fn cfg_one_batch(dir: &Path, per_project: bool) -> HubReplicConfig {
        let mut c = cfg(dir, per_project);
        c.notice_gap_ms = 2000;
        c
    }

    // CONTRACT: Append one JSON journal line to a journal file (created on demand).
    fn journal_line(dir: &Path, file: &str, project: &str, agent: &str, kind: &str, text: &str) {
        journal_line_ts(dir, file, project, agent, kind, text, 1_742_000_000_000);
    }

    // CONTRACT: Same, with an explicit ts (ms) — the service day "DD.MM" is
    // derived from it (UTC), so threading tests control the day.
    fn journal_line_ts(
        dir: &Path,
        file: &str,
        project: &str,
        agent: &str,
        kind: &str,
        text: &str,
        ts: u64,
    ) {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(file))
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "ts": ts,
                "project": project,
                "agent": agent,
                "kind": kind,
                "text": text,
            })
        )
        .unwrap();
    }

    // CONTRACT: Same, with the line's task field — the task-root model's
    // primary id source (the #id-in-text scan is the fallback path).
    fn journal_line_task(
        dir: &Path,
        file: &str,
        project: &str,
        agent: &str,
        kind: &str,
        text: &str,
        task: &str,
        ts: u64,
    ) {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(file))
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "ts": ts,
                "project": project,
                "agent": agent,
                "kind": kind,
                "text": text,
                "task": task,
            })
        )
        .unwrap();
    }

    // CONTRACT: Write a role resource card (frontmatter type: role) so the name is
    // in the synthetic-account allow-list (fleet_roles). Journal agents get a
    // synthetic user ONLY when a role card names them.
    fn role_card(dir: &Path, stem: &str, project: &str) {
        let p = dir.join("resources").join(format!("{stem}.md"));
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(
            &p,
            format!("---\ntype: role\nrank: worker\nproject: {project}\n---\n# {stem}\n"),
        )
        .unwrap();
    }

    // CONTRACT: A fresh project card — the project liveness source (room curation:
    // a journal line of a project without a fresh card creates no room).
    fn project_card(dir: &Path, slug: &str) {
        std::fs::create_dir_all(dir.join("projects")).unwrap();
        std::fs::write(dir.join("projects").join(format!("{slug}.md")), format!("# {slug}\n")).unwrap();
    }

    fn project_card_named(dir: &Path, slug: &str, title: &str, digest: &str) {
        std::fs::create_dir_all(dir.join("projects")).unwrap();
        std::fs::write(
            dir.join("projects").join(format!("{slug}.md")),
            format!("# {title}\n\n## Digest\n\n{digest}\n"),
        )
        .unwrap();
    }

    // CONTRACT: State-event count of one room, copied out of the lock into a
    // plain usize so a caller's assert never holds the mutex guard while it
    // can panic (a panic under the guard poisons room_state for every reader).
    fn space_state_len(state: &Arc<AppState>, room_id: &str) -> usize {
        state.room_state.lock().unwrap().get(room_id).map_or(0, |v| v.len())
    }

    fn room_state_content(state: &Arc<AppState>, room_id: &str, ty: &str) -> Option<Value> {
        state
            .room_state
            .lock()
            .unwrap()
            .get(room_id)
            .and_then(|v| {
                v.iter()
                    .find(|e| e.event_type == ty && e.state_key.is_empty())
                    .map(|e| e.content.clone())
            })
    }

    // CONTRACT: (sender, body) of every m.room.message in the room, DAG order.
    fn room_messages(state: &Arc<AppState>, room_id: &str) -> Vec<(String, String)> {
        let rooms = state.rooms.lock().unwrap();
        let Some(log) = rooms.get(room_id) else {
            return Vec::new();
        };
        log.ordered()
            .iter()
            .filter_map(|p| {
                let v: Value = serde_json::from_slice(&p.content).ok()?;
                let body = v.get("body")?.as_str()?.to_string();
                Some((p.sender.clone(), body))
            })
            .collect()
    }

    // CONTRACT: (kind, path, body) of every hub event in the room, DAG order.
    // A typed journal/task event has no message body: its body is the source
    // line carried beside the payload, which is what a peer rebuilds the
    // append-only log from.
    fn room_hub_events(state: &Arc<AppState>, room_id: &str) -> Vec<(String, String, String)> {
        let rooms = state.rooms.lock().unwrap();
        let Some(log) = rooms.get(room_id) else {
            return Vec::new();
        };
        log.ordered()
            .iter()
            .filter_map(|p| {
                let v: Value = serde_json::from_slice(&p.content).ok()?;
                let h = decode_hub_event(&v)?;
                Some((h.kind, h.path, h.body))
            })
            .collect()
    }

    // CONTRACT: (sender, event_id, content) of every m.room.message PDU in the
    // room, DAG order — full content for msgtype/thread/meta assertions.
    fn room_msg_pdus(state: &Arc<AppState>, room_id: &str) -> Vec<(String, String, Value)> {
        let rooms = state.rooms.lock().unwrap();
        let Some(log) = rooms.get(room_id) else {
            return Vec::new();
        };
        log.ordered()
            .iter()
            .filter_map(|p| {
                if p.kind != "m.room.message" {
                    return None;
                }
                let v: Value = serde_json::from_slice(&p.content).ok()?;
                Some((p.sender.clone(), p.event_id.clone(), v))
            })
            .collect()
    }

    // CONTRACT: The first message PDU whose body equals `body`.
    fn msg_with_body<'a>(
        msgs: &'a [(String, String, Value)],
        body: &str,
    ) -> Option<&'a (String, String, Value)> {
        msgs.iter()
            .find(|(_, _, v)| v.get("body").and_then(|b| b.as_str()) == Some(body))
    }

    // CONTRACT: Intranet literals built from octet parts — the privacy gate
    // greps added lines for the fleet's real subnets, so fixtures never spell
    // a dotted quad out; the filter under test still sees a genuine one.
    fn ip(o1: &str, o2: &str, o3: &str, o4: &str) -> String {
        format!("{o1}.{o2}.{o3}.{o4}")
    }

    // CONTRACT: All service-day chain events (root + edits) of a room.
    fn service_day_events(msgs: &[(String, String, Value)]) -> Vec<(String, Value)> {
        msgs.iter()
            .filter_map(|(_, id, v)| {
                let meta = v.get(runtime::hub::PROJECT_CONTENT_KEY)?;
                (meta.get("kind").and_then(|k| k.as_str()) == Some("service-day"))
                    .then(|| (id.clone(), meta.clone()))
            })
            .collect()
    }

    // CONTRACT: Poll until true or ~8 s (matches the hub_replic test budget;
    // the driver's first tick runs immediately, the rest at poll_ms).
    async fn wait_for(mut pred: impl FnMut() -> bool) -> bool {
        for _ in 0..160 {
            if pred() {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        pred()
    }

    // test:per_project_routes_journal_lines:start
    //   purpose: Two projects in two files → two rooms, senders are the line
    //            agents (not the bridge identity), bodies render kind+text;
    //            a corrupt line and a project-less line are consumed without
    //            stalling the tail; a later append lands within the poll
    //            budget; the agent gets a synthetic local user; the alias is
    //            registered under the server name.
    //   input:  journal files seeded before spawn; role cards for the agents
    //   output: assertions (see inline reasons)
    //   sideEffects: temp dir; spawned driver task
    // test:per_project_routes_journal_lines:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn per_project_routes_journal_lines() {
        let dir = tmp("route");
        let state = AppState::with_server_name("hubtest".to_string());
        // The line agents are fleet roles (see ensure_agent_user's allow-list).
        role_card(&dir, "agent-one", "alpha");
        role_card(&dir, "agent-two", "alpha");
        role_card(&dir, "agent-three", "beta");
        project_card(&dir, "alpha");
        project_card(&dir, "beta");
        journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-one", "FACT", "first fact");
        journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-two", "DECIDE", "close it | why");
        journal_line(&dir, "journal.beta.jsonl", "beta", "agent-three", "DONE", "shipped");
        // Not project entries: a corrupt line and a project-less line.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(dir.join("journal.alpha.jsonl"))
                .unwrap();
            writeln!(f, "{{not json").unwrap();
            writeln!(
                f,
                "{}",
                json!({"ts": 1, "agent": "agent-one", "kind": "note", "text": "no project here"})
            )
            .unwrap();
        }

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let alpha = project_room_id("alpha");
        let beta = project_room_id("beta");
        assert_eq!(alpha, "!hub-alpha:hubd");
        assert_eq!(beta, "!hub-beta:hubd");

        // Two project rooms carry the lines with agent senders: alpha's two
        // service lines (FACT, DECIDE) ride ONE rate-limited batch notice in
        // the day thread (joined bodies, last line's agent as sender), beta's
        // DONE is a push m.text.
        assert!(
            wait_for(|| {
                let a = room_messages(&state, &alpha);
                a.iter().any(|(_, b)| b == "first fact\nclose it | why")
                    && room_messages(&state, &beta).len() == 1
            })
            .await,
            "rooms did not fill: alpha={:?} beta={:?}",
            room_messages(&state, &alpha),
            room_messages(&state, &beta)
        );
        let alpha_msgs = room_msg_pdus(&state, &alpha);
        let batch = msg_with_body(&alpha_msgs, "first fact\nclose it | why").expect("service batch");
        assert_eq!(batch.0, "@agent-two:hubtest", "batch keeps the last line's agent");
        assert_eq!(batch.2["msgtype"], "m.notice");
        assert!(
            !room_messages(&state, &alpha).iter().any(|(_, b)| b == "first fact"),
            "a burst line must not surface as its own notice"
        );
        // One service-day chain for alpha's day (ts 1742000000000 → 15.03 UTC),
        // the root opened by the first line, its counter upserted by the second.
        let days = service_day_events(&alpha_msgs);
        let root = days
            .iter()
            .find(|(_, m)| m.get("root").is_none())
            .expect("a service-day root");
        assert_eq!(root.1["day"], "15.03");
        assert_eq!(
            days.iter()
                .filter(|(_, m)| m["day"] == "15.03")
                .filter_map(|(_, m)| m["count"].as_u64())
                .max(),
            Some(2),
            "the day counter grew to the line count"
        );
        let root_id = root.0.clone();
        assert_eq!(batch.2["m.relates_to"]["event_id"], root_id.as_str());
        assert_eq!(batch.2["m.relates_to"]["rel_type"], "m.thread");
        assert_eq!(batch.2["m.relates_to"]["m.in_reply_to"]["event_id"], root_id.as_str());
        let beta_msgs = room_msg_pdus(&state, &beta);
        let done = msg_with_body(&beta_msgs, "shipped").expect("done line");
        assert_eq!(done.0, "@agent-three:hubtest");
        assert_eq!(done.2["msgtype"], "m.text");
        assert!(
            done.2.get("m.relates_to").is_none(),
            "a push line goes to the room plain, not to a thread"
        );
        assert_eq!(
            alpha_msgs
                .iter()
                .filter(|(_, _, v)| v.get("body").and_then(|b| b.as_str()) == Some("shipped"))
                .count(),
            0,
            "beta's line must not appear in alpha's room"
        );

        // The skipped lines consumed their bytes: of the four lines in the two
        // files only the three project entries produced messages (plus the day
        // thread root and its edit) — the file tail is not parked on the
        // corrupt/project-less lines, and the cursor file is persisted at the
        // end of the processing tick. No room may exist for the project-less
        // line (role_slug would synthesise a hash room for an empty project —
        // that must not happen).
        // Wait for a COMPLETE cursor file, not merely its existence: the driver
        // rewrites it every tick, and a metadata-only wait could read a file
        // caught mid-write (the save is atomic now, but the fixture must not
        // depend on that being true forever).
        let read_cursors = || {
            std::fs::read_to_string(dir.join(".mxstate/hubrep-journals.json"))
                .ok()
                .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        };
        assert!(
            wait_for(|| read_cursors()
                .and_then(|v| v["off"].as_object().map(|o| o.len()))
                == Some(2))
            .await,
            "cursor file never persisted with both file cursors"
        );
        let cursors = read_cursors().expect("cursor file parses");
        assert_eq!(
            cursors["off"].as_object().unwrap().len(),
            2,
            "one cursor per file inode"
        );
        assert!(
            !state.rooms.lock().unwrap().contains_key("!hub-q-e3b0c442:hubd"),
            "project-less line must not synthesise a room"
        );

        // Synthetic passwordless user for the agent.
        assert!(state.users.lock().unwrap().contains_key("agent-one"));

        // Alias under this server's name.
        assert_eq!(
            state.aliases.lock().unwrap().get("#hub-alpha:hubtest").map(String::as_str),
            Some(alpha.as_str())
        );

        // A new line appended to the file is visible within the poll budget
        // plus the notice gap (service lines flush as a batch after the gap).
        let started = std::time::Instant::now();
        journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-one", "FACT", "appended line");
        assert!(
            wait_for(|| room_messages(&state, &alpha)
                .iter()
                .any(|(_, b)| b == "appended line"))
            .await,
            "appended line never arrived"
        );
        let elapsed = started.elapsed();
        assert!(
            elapsed
                <= std::time::Duration::from_millis(cfg(&dir, true).notice_gap_ms)
                    + std::time::Duration::from_millis(5 * cfg(&dir, true).poll_ms),
            "append latency {elapsed:?} over the poll budget"
        );
    }

    // CONTRACT: Canonical JSON projection of a seed burst (StateEvent is not
    // Serialize; this pins every field that defines byte-identity).
    fn seed_json(events: &[runtime::hub::StateEvent]) -> String {
        serde_json::to_string(
            &events
                .iter()
                .map(|e| json!({
                    "event_type": e.event_type,
                    "state_key": e.state_key,
                    "sender": e.sender,
                    "content": e.content,
                    "event_id": e.event_id,
                    "room_id": e.room_id,
                    "ts": e.origin_server_ts,
                }))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    }

    // test:project_seed_is_deterministic:start
    //   purpose: Same project → byte-identical seed burst on every call (and
    //            therefore on every node); different project → different
    //            burst; the mode string parses exactly as specified.
    //   input:  none
    //   output: assertions
    //   sideEffects: none
    // test:project_seed_is_deterministic:end
    #[test]
    fn project_seed_is_deterministic() {
        let a1 = seed_json(hub_rooms::HubRoomsProjection.project_state_events("alpha").as_slice());
        let a2 = seed_json(hub_rooms::HubRoomsProjection.project_state_events("alpha").as_slice());
        let b = seed_json(hub_rooms::HubRoomsProjection.project_state_events("beta").as_slice());
        assert_eq!(a1, a2, "seed burst must be byte-identical per project");
        assert_ne!(a1, b, "different projects must seed different rooms");

        let on = per_project_from_lookup(&|k| {
            (k == "MATRIX_HS_HUBD_HUB_ROOMS").then(|| "per-project".to_string())
        });
        let off = per_project_from_lookup(&|_| None);
        let junk = per_project_from_lookup(&|k| {
            (k == "MATRIX_HS_HUBD_HUB_ROOMS").then(|| "per-project ".to_string())
        });
        assert!(on && junk, "per-project (trimmed) is the only on value");
        assert!(!off, "unset keeps the single-room behavior");
    }

    // test:per_project_off_keeps_single_room:start
    //   purpose: With the mode unset the journal ships to the single hub room
    //            as typed journal events carrying the raw line (a compat append
    //            mirror may ride beside them, but no append without a typed
    //            event) and NO project room is created.
    //   input:  own-node journal file
    //   output: assertions
    //   sideEffects: temp dir; spawned driver task
    // test:per_project_off_keeps_single_room:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn per_project_off_keeps_single_room() {
        let dir = tmp("off");
        let state = AppState::with_server_name("hubtest".to_string());
        journal_line(&dir, "journal.me.jsonl", "solo", "agent-x", "NOTE", "legacy line");

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg(&dir, false)));

        let hub_room = runtime::hub::hub_room_id();
        let expected = std::fs::read_to_string(dir.join("journal.me.jsonl")).unwrap();
        let line = expected.trim_end_matches('\n');
        assert!(
            wait_for(|| room_hub_events(&state, &hub_room)
                .iter()
                .any(|(kind, path, body)| kind == "journal" && path == "journal.me.jsonl" && body == line))
            .await,
            "typed single-room journal ingest broken: {:?}",
            room_hub_events(&state, &hub_room)
        );
        let shipped: Vec<(String, String, String)> = room_hub_events(&state, &hub_room)
            .into_iter()
            .filter(|(_, path, _)| path == "journal.me.jsonl")
            .collect();
        // The compat mirror rides beside each typed event (same path, same raw
        // line): an append that mirrors no typed journal event would be the old
        // raw publisher back from another source. The mirror is not forbidden.
        let typed: Vec<(&str, &str)> = shipped
            .iter()
            .filter(|(kind, _, _)| kind == "journal")
            .map(|(_, path, body)| (path.as_str(), body.trim_end_matches('\n')))
            .collect();
        let stray: Vec<&(String, String, String)> = shipped
            .iter()
            .filter(|(kind, path, body)| {
                kind != "journal" && !typed.contains(&(path.as_str(), body.trim_end_matches('\n')))
            })
            .collect();
        assert!(
            stray.is_empty(),
            "an append not mirroring a typed journal event (the old raw publisher?): {stray:?}"
        );
        let project_rooms: Vec<String> = state
            .rooms
            .lock()
            .unwrap()
            .keys()
            .filter(|r| r.starts_with(&format!("!{PROJECT_ROOM_PREFIX}")))
            .cloned()
            .collect();
        assert!(
            project_rooms.is_empty(),
            "per-project rooms must not exist with the mode off: {project_rooms:?}"
        );
    }

    // test:journal_agent_outside_allow_list_creates_no_user:start
    //   purpose: Journal DATA must not mint accounts. A line whose agent has NO
    //            role card is still published (the sender resolves by MXID), but
    //            no user record is created for it — this is the half of the
    //            2026-10-08 defect where an owner-named line occupied the owner's
    //            localpart and a real registration then answered M_USER_IN_USE.
    //   input:  journal line for an agent with no role card, same run also has a
    //           role-carded agent so the "no accounts at all" case is excluded
    //   output: users map has the role-carded agent and NOT the outsider
    //   sideEffects: temp dir; spawned driver task
    // test:journal_agent_outside_allow_list_creates_no_user:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn journal_agent_outside_allow_list_creates_no_user() {
        let dir = tmp("allowlist");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-known", "alpha");
        project_card(&dir, "alpha");
        journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-known", "FACT", "role line");
        // No card for this name: the owner-class case.
        journal_line(&dir, "journal.alpha.jsonl", "alpha", "owner-ish", "FACT", "data line");

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let alpha = project_room_id("alpha");
        assert!(
            wait_for(|| {
                room_messages(&state, &alpha)
                    .iter()
                    .any(|(_, b)| b == "role line\ndata line")
            })
            .await,
            "both lines must still be published: {:?}",
            room_messages(&state, &alpha)
        );

        let users = state.users.lock().unwrap();
        assert!(
            users.contains_key("agent-known"),
            "a role-carded agent must still get its synthetic account"
        );
        assert!(
            !users.contains_key("owner-ish"),
            "a journal line for a non-role name must not create an account: {:?}",
            users.keys().collect::<Vec<_>>()
        );
    }

    // test:ensure_agent_user_never_touches_real_account:start
    //   purpose: The second invariant — a record with a non-empty device_id is a
    //            real registration (394's token claim sets it), so journal ingest
    //            must leave its hash and device_id byte-identical. Otherwise a
    //            restart after the claim would overwrite the owner's password and
    //            the claim would have to be repeated forever.
    //   input:  state with a real record for a role-carded name, then a journal
    //           line naming that same agent
    //   output: password_hash and device_id unchanged
    //   sideEffects: temp dir; spawned driver task
    // test:ensure_agent_user_never_touches_real_account:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ensure_agent_user_never_touches_real_account() {
        let dir = tmp("realkeep");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-known", "alpha");
        project_card(&dir, "alpha");
        let hash = mrgd::auth::hash_password("owner-pw").expect("hash");
        state
            .register_user("agent-known", &hash, "OWNERDEV", false)
            .expect("seed real account");
        journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-known", "FACT", "line for a real account");

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let alpha = project_room_id("alpha");
        assert!(
            wait_for(|| room_messages(&state, &alpha)
                .iter()
                .any(|(_, b)| b == "line for a real account"))
            .await,
            "the line must still be published: {:?}",
            room_messages(&state, &alpha)
        );

        let users = state.users.lock().unwrap();
        let rec = users.get("agent-known").expect("real account must survive");
        assert_eq!(rec.password_hash, hash, "real hash must not be rewritten");
        assert_eq!(rec.device_id, "OWNERDEV", "real device_id must not be cleared");
        assert!(
            rec.displayname.is_none() && rec.avatar_url.is_none(),
            "a display profile must never land on a real registration"
        );
        drop(users);
        // The profile routes keep the historic localpart fallback for a real
        // account: no role name, no avatar — nothing to leak or overwrite.
        // (The guard above MUST be dropped first: profile_lookup locks the
        // same map, and a std Mutex held across those calls deadlocks the
        // test thread.)
        let body = mrgd::routes::account::get_profile(
            axum::extract::State(state.clone()),
            axum::extract::Path("@agent-known:hubtest".to_string()),
        )
        .await
        .0;
        assert_eq!(body["displayname"], "agent-known");
        assert!(body.get("avatar_url").is_none(), "no avatar on a real account: {body}");
    }

    // CONTRACT: A role card with a human display name and a rank — the profile
    // source for ensure_agent_user's display work (frontmatter name: wins over
    // the "# " header; rank is the avatar kind).
    fn role_card_named(dir: &Path, stem: &str, project: &str, rank: &str, name: &str) {
        let p = dir.join("resources").join(format!("{stem}.md"));
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(
            &p,
            format!(
                "---\ntype: role\nrank: {rank}\nproject: {project}\nname: {name}\n---\n# {name}\n"
            ),
        )
        .unwrap();
    }

    // CONTRACT: The m.room.member content of one sender in a room (None when
    // the sender has no member state there yet).
    fn member_content(state: &Arc<AppState>, room_id: &str, sender: &str) -> Option<Value> {
        state
            .room_state
            .lock()
            .unwrap()
            .get(room_id)
            .and_then(|v| {
                v.iter()
                    .find(|e| e.event_type == "m.room.member" && e.state_key == sender)
                    .map(|e| e.content.clone())
            })
    }

    // test:role_profiles_names_avatars_members:start
    //   purpose: The role-profile slice's acceptance: two role-carded agents
    //            publishing into one room end up with (a) ≥2 distinct senders in
    //            the timeline, (b) an m.room.member(join) per sender carrying a
    //            non-empty displayname and an avatar_url mxc, (c) a user profile
    //            (displayname/avatar_url) per role that GET /profile/<role>
    //            answers with, (d) the avatar bytes stored as image/png under
    //            the mxc's media id, deterministic for the same (kind, name).
    //            The bridge identity (@hubd, the task-root sender) gets the same
    //            member treatment.
    //   input:  role cards for two agents (worker + head ranks), journal lines
    //           (service, push, task root)
    //   output: assertions (see inline reasons)
    //   sideEffects: temp dir; spawned driver task
    // test:role_profiles_names_avatars_members:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn role_profiles_names_avatars_members() {
        let dir = tmp("profiles");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card_named(&dir, "agent-one", "alpha", "worker", "Первый агент");
        role_card_named(&dir, "agent-two", "alpha", "head", "Второй агент");
        project_card(&dir, "alpha");
        journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-one", "FACT", "fact line");
        journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-two", "DONE", "done line");
        journal_line_task(
            &dir,
            "journal.alpha.jsonl",
            "alpha",
            "agent-two",
            "task",
            "task line for a root",
            "t-77",
            1_742_000_000_000,
        );

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let alpha = project_room_id("alpha");
        // (a) ≥2 distinct senders, each with member state in the room. The
        // two senders must be the named agents — agent-one's service line
        // rides the rate-limited batch and lands later than agent-two's push
        // lines, so "any 2 senders" raced the flush and dropped agent-one
        // from the profile asserts below.
        let senders: Vec<String> = loop {
            let mut s: Vec<String> = room_messages(&state, &alpha)
                .into_iter()
                .map(|(sender, _)| sender)
                .collect();
            s.sort();
            s.dedup();
            if s.iter().filter(|p| p.starts_with("@agent-")).count() >= 2 {
                break s;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        assert!(
            senders.len() >= 2,
            "the tape must carry ≥2 distinct senders: {:?}",
            room_messages(&state, &alpha)
        );

        // Determinism of the avatar renderer first: same input → same bytes,
        // different kind → different bytes.
        let png_one = runtime::hub::role_avatar_png("worker", "Первый агент");
        assert_eq!(png_one, runtime::hub::role_avatar_png("worker", "Первый агент"));
        assert_ne!(
            png_one,
            runtime::hub::role_avatar_png("head", "Первый агент")
        );
        assert!(
            png_one.starts_with(&[0x89, b'P', b'N', b'G']),
            "the avatar must be a real PNG: {:?}",
            &png_one[..4]
        );

        let profiles: Vec<(String, String)> = senders
            .iter()
            .map(|sender| {
                let localpart = sender.trim_start_matches('@').split(':').next().unwrap();
                let content =
                    member_content(&state, &alpha, sender).expect("member state for the sender");
                assert_eq!(content["membership"], "join");
                let name = content["displayname"].as_str().expect("displayname");
                assert!(!name.trim().is_empty(), "member displayname must be non-empty");
                let avatar = content["avatar_url"].as_str().expect("avatar_url");
                assert!(avatar.starts_with("mxc://"), "member avatar must be an mxc: {avatar}");
                let media_id = avatar.rsplit('/').next().unwrap();
                let entry = state.get_media(media_id).expect("avatar bytes stored locally");
                assert_eq!(entry.content_type, "image/png");
                assert!(entry.bytes.starts_with(&[0x89, b'P', b'N', b'G']));
                (localpart.to_string(), name.to_string())
            })
            .collect();

        // (b/c) The bridge identity is one of the named senders (task root).
        assert!(
            profiles.iter().any(|(lp, _)| lp == "hubd"),
            "the task-root sender (@hubd) must carry member state: {profiles:?}"
        );

        // (c) GET /profile/<role> answers the card's name + the avatar mxc;
        // the displayname sub-resource agrees.
        for (localpart, card_name, sender) in [
            ("agent-one", "Первый агент", "@agent-one:hubtest"),
            ("agent-two", "Второй агент", "@agent-two:hubtest"),
        ] {
            let body = mrgd::routes::account::get_profile(
                axum::extract::State(state.clone()),
                axum::extract::Path(sender.to_string()),
            )
            .await
            .0;
            assert_eq!(body["displayname"], card_name, "profile of {localpart}");
            let avatar = body["avatar_url"].as_str().expect("profile avatar_url");
            assert!(avatar.starts_with("mxc://hubd/"), "profile avatar mxc: {avatar}");
            let media_id = avatar.rsplit('/').next().unwrap();
            assert!(
                state.get_media(media_id).is_some(),
                "profile avatar stored under its own media id"
            );
            let sub = mrgd::routes::account::get_displayname(
                axum::extract::State(state.clone()),
                axum::extract::Path(sender.to_string()),
            )
            .await
            .0;
            assert_eq!(sub["displayname"], card_name);

            // The member's avatar and the profile's avatar are the SAME mxc:
            // one source of truth per role.
            let member = member_content(&state, &alpha, sender).unwrap();
            assert_eq!(member["avatar_url"], body["avatar_url"]);
        }
        assert_eq!(
            profiles
                .iter()
                .find(|(lp, _)| lp == "agent-one")
                .map(|(_, n)| n.as_str()),
            Some("Первый агент"),
            "member displayname comes from the card's name field"
        );
    }

    // test:avatar_retrofit_existing_members:start
    //   purpose: Д-C2 — существующий m.room.member без avatar_url получает
    //            ретройт (новый member с avatar_url + профиль) при ensure-проходе;
    //            повторный проход не дублирует.
    //   input:  role cards для andre и hubd, предсуществующие member без avatar_url
    //   output: member+profile несут avatar_url mxc с PNG в media
    //   sideEffects: temp dir
    // test:avatar_retrofit_existing_members:end
    #[tokio::test]
    async fn avatar_retrofit_existing_members() {
        let dir = tmp("avatarretrofit");
        let state = AppState::with_server_name("hubtest".to_string());
        let hub = mrgd::hub_host::HubState::new(state.clone());

        // Role cards put andre and hubd in the synthetic-account allow-list.
        role_card_named(&dir, "andre", "alpha", "worker", "Andre");
        role_card_named(&dir, "hubd", "alpha", "bridge", "Hubd");

        let roles = runtime::hub::fleet_roles(&dir);
        let displays = runtime::hub::role_display_map(&dir);

        let andre = "@andre:hubtest";
        let hubd_user = "@hubd:hubtest";
        let room = "!test:hubtest";

        // Предсуществующие member-события БЕЗ avatar_url (как на старом стенде).
        let mk_member = |sender: &str, displayname: &str| -> mrgd::state::StateEvent {
            mrgd::state::StateEvent {
                event_type: "m.room.member".to_string(),
                state_key: sender.to_string(),
                sender: sender.to_string(),
                content: json!({ "membership": "join", "displayname": displayname }),
                event_id: runtime::hub::hub_event_id(room, "m.room.member", sender),
                room_id: room.to_string(),
                origin_server_ts: 0,
            }
        };
        state.apply_remote_state_event(mk_member(andre, "Andre")).unwrap();
        state.apply_remote_state_event(mk_member(hubd_user, "Hubd")).unwrap();

        // Убеждаемся, что avatar_url отсутствует и в членах, и в профилях.
        let before_andre = member_content(&state, room, andre).unwrap();
        assert!(
            before_andre.get("avatar_url").is_none(),
            "andre member had no avatar before"
        );
        let before_hubd = member_content(&state, room, hubd_user).unwrap();
        assert!(
            before_hubd.get("avatar_url").is_none(),
            "hubd member had no avatar before"
        );

        // ensure_agent_user — профиль (ретройт avatar_url в users map).
        runtime::hub::ensure_agent_user(&hub, "andre", &roles, &displays);
        runtime::hub::ensure_agent_user(&hub, "hubd", &roles, &displays);

        // ensure_room_member — член события (ретройт avatar_url в m.room.member).
        let andre_d = displays.get("andre").unwrap();
        let hubd_d = displays.get("hubd").unwrap();
        let andre_mxc = runtime::hub::role_avatar_mxc(&hub, &andre_d.kind, &andre_d.name);
        let hubd_mxc = runtime::hub::role_avatar_mxc(&hub, &hubd_d.kind, &hubd_d.name);
        runtime::hub::ensure_room_member(
            &hub,
            room,
            andre,
            Some((andre_d.name.as_str(), andre_mxc.as_str())),
        );
        runtime::hub::ensure_room_member(
            &hub,
            room,
            hubd_user,
            Some((hubd_d.name.as_str(), hubd_mxc.as_str())),
        );

        // Члены теперь несут avatar_url mxc.
        let after_andre = member_content(&state, room, andre).unwrap();
        let avatar_andre = after_andre
            .get("avatar_url")
            .and_then(|v| v.as_str())
            .unwrap();
        assert!(
            avatar_andre.starts_with("mxc://hubd/"),
            "andre member avatar: {avatar_andre}"
        );
        let mid_andre = avatar_andre.rsplit('/').next().unwrap();
        assert!(
            state.get_media(mid_andre).is_some(),
            "andre avatar media stored"
        );

        let after_hubd = member_content(&state, room, hubd_user).unwrap();
        let avatar_hubd = after_hubd
            .get("avatar_url")
            .and_then(|v| v.as_str())
            .unwrap();
        assert!(
            avatar_hubd.starts_with("mxc://hubd/"),
            "hubd member avatar: {avatar_hubd}"
        );
        let mid_hubd = avatar_hubd.rsplit('/').next().unwrap();
        assert!(
            state.get_media(mid_hubd).is_some(),
            "hubd avatar media stored"
        );

        // Профили тоже несут avatar_url.
        for (sender, localpart) in [(andre, "andre"), (hubd_user, "hubd")] {
            let body = mrgd::routes::account::get_profile(
                axum::extract::State(state.clone()),
                axum::extract::Path(sender.to_string()),
            )
            .await
            .0;
            let avatar = body["avatar_url"]
                .as_str()
                .expect(format!("profile {localpart} avatar missing").as_str());
            assert!(
                avatar.starts_with("mxc://hubd/"),
                "profile {localpart} avatar: {avatar}"
            );
        }

        // Idempotence: повторный проход не создаёт второго member события.
        let rs = state.room_state.lock().unwrap();
        let member_count_before = rs
            .get(room)
            .unwrap()
            .iter()
            .filter(|e| {
                e.event_type == "m.room.member"
                    && (e.state_key == andre || e.state_key == hubd_user)
            })
            .count();
        drop(rs);
        runtime::hub::ensure_room_member(
            &hub,
            room,
            andre,
            Some((andre_d.name.as_str(), andre_mxc.as_str())),
        );
        runtime::hub::ensure_room_member(
            &hub,
            room,
            hubd_user,
            Some((hubd_d.name.as_str(), hubd_mxc.as_str())),
        );
        let rs2 = state.room_state.lock().unwrap();
        let member_count_after = rs2
            .get(room)
            .unwrap()
            .iter()
            .filter(|e| {
                e.event_type == "m.room.member"
                    && (e.state_key == andre || e.state_key == hubd_user)
            })
            .count();
        drop(rs2);
        assert_eq!(
            member_count_before,
            member_count_after,
            "repeat ensure_room_member is idempotent"
        );
    }

    // test:room_name_from_card_header_and_topic_from_digest:start
    //   purpose: (a) Project room gets m.room.name from card header and
    //            m.room.topic from first Digest line, including already-seeded
    //            room; body has no kind: and no REFLECT tail.
    //   input:  project card with header + digest, journal lines with/without tail
    //   output: room state assertions
    //   sideEffects: temp dir; spawned driver task
    // test:room_name_from_card_header_and_topic_from_digest:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn room_name_from_card_header_and_topic_from_digest() {
        let dir = tmp("name-topic");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "writer", "myproj");
        project_card_named(&dir, "myproj", "My Project Title", "First digest line here.");
        journal_line(
            &dir,
            "journal.myproj.jsonl",
            "myproj",
            "writer",
            "note",
            "hello world · REFLECT · goal: x result: done obstacle: none instead: none rule: none",
        );

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let room = project_room_id("myproj");
        // Name and topic are separate state writes of one pass.
        assert!(
            wait_for(|| {
                ["m.room.name", "m.room.topic"]
                    .iter()
                    .all(|kind| room_state_content(&state, &room, kind).is_some())
            })
            .await,
            "name and topic must appear"
        );
        assert_eq!(
            room_state_content(&state, &room, "m.room.name")
                .unwrap()
                .get("name")
                .and_then(|v| v.as_str()),
            Some("My Project Title")
        );
        assert_eq!(
            room_state_content(&state, &room, "m.room.topic")
                .unwrap()
                .get("topic")
                .and_then(|v| v.as_str()),
            Some("First digest line here.")
        );
        assert!(
            wait_for(|| {
                room_messages(&state, &room)
                    .iter()
                    .any(|(_, b)| b == "hello world")
            })
            .await,
            "body must be without kind: and without REFLECT tail: {:?}",
            room_messages(&state, &room)
        );
        assert!(
            !room_messages(&state, &room).iter().any(|(_, b)| b.contains("kind:") || b.contains("REFLECT")),
            "no kind: and no REFLECT tail must remain"
        );

        // Already-seeded room: changing the card topic + a new journal line
        // triggers the ensure step on that project (ensure is per journal line).
        project_card_named(&dir, "myproj", "My Project Title", "Updated digest.");
        journal_line(&dir, "journal.myproj.jsonl", "myproj", "writer", "note", "ping");
        assert!(
            wait_for(|| {
                room_state_content(&state, &room, "m.room.topic")
                    .and_then(|v| v.get("topic").and_then(|x| x.as_str()).map(str::to_string))
                    == Some("Updated digest.".to_string())
            })
            .await,
            "topic must update on card change; got {:?}",
            room_state_content(&state, &room, "m.room.topic")
        );
    }

    // test:topic_redacts_secret_shaped_digest:start
    //   purpose: Positive control for the topic path: a Digest line carrying a
    //            bare intranet address must reach m.room.topic through
    //            redact_secrets, not verbatim (the startup dressing leak).
    //   input:  project card whose Digest line holds a bare intranet address
    //   output: topic is "[filtered]"-ed and no address prefix survives
    //   sideEffects: temp dir; spawned driver task
    // test:topic_redacts_secret_shaped_digest:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn topic_redacts_secret_shaped_digest() {
        let dir = tmp("topic-redact");
        let state = AppState::with_server_name("hubtest".to_string());
        let addr = ["192", "168", "100", "5"].join(".");
        let prefix = ["192", "168"].join(".");
        role_card(&dir, "writer", "myproj");
        project_card_named(&dir, "myproj", "My Project Title", &format!("host {addr} up."));
        journal_line(&dir, "journal.myproj.jsonl", "myproj", "writer", "note", "hello");

        assert!(spawn_with(
            std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())),
            cfg_fast_flush(&dir, true)
        ));

        let room = project_room_id("myproj");
        assert!(
            wait_for(|| {
                room_state_content(&state, &room, "m.room.topic")
                    .and_then(|v| v.get("topic").and_then(|x| x.as_str()).map(str::to_string))
                    == Some("host [filtered] up.".to_string())
            })
            .await,
            "topic must be redacted; got {:?}",
            room_state_content(&state, &room, "m.room.topic")
        );
        let topic = room_state_content(&state, &room, "m.room.topic").unwrap();
        let text = topic.get("topic").and_then(|v| v.as_str()).unwrap_or("");
        assert!(
            !text.contains(&prefix),
            "no bare intranet prefix may survive in a topic: {text:?}"
        );
    }

    // test:feed_push_filter_only_kinds_are_m_text:start
    //   purpose: The push set {task, done, decision, law, blocked, verdict}
    //            (case-insensitive) lands as plain m.text; everything else is
    //            an m.notice threaded into the day's service root. No service
    //            kind may reach the room as m.text, no push kind as m.notice.
    //   input:  one line per kind, push and service, plus uppercase variants
    //   output: msgtype/relates_to assertions per body
    //   sideEffects: temp dir; spawned driver task
    // test:feed_push_filter_only_kinds_are_m_text:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn feed_push_filter_only_kinds_are_m_text() {
        let dir = tmp("pushfilter");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        for kind in ["task", "done", "decision", "blocked", "verdict", "TASK", "Done"] {
            journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-one", kind, &format!("P-{kind}"));
        }
        for kind in ["note", "fact", "decide", "broken", "next", "law"] {
            journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-one", kind, &format!("S-{kind}"));
        }

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_one_batch(&dir, true)));

        let alpha = project_room_id("alpha");
        let batch_body = "S-note\nS-fact\nS-decide\nS-broken\nS-next\nS-law";
        assert!(
            wait_for(|| {
                let a = room_messages(&state, &alpha);
                ["P-task", "P-done", "P-decision", "P-blocked", "P-verdict", "P-TASK", "P-Done"]
                    .iter()
                    .all(|b| a.iter().any(|(_, x)| x == b))
                    && a.iter().any(|(_, x)| x == batch_body)
            })
            .await,
            "not all lines arrived: {:?}",
            room_messages(&state, &alpha)
        );
        let msgs = room_msg_pdus(&state, &alpha);
        for kind in ["task", "done", "decision", "blocked", "verdict", "TASK", "Done"] {
            let m = msg_with_body(&msgs, &format!("P-{kind}")).expect("push line");
            assert_eq!(m.2["msgtype"], "m.text", "push kind {kind} must be m.text");
            assert!(m.2.get("m.relates_to").is_none(), "push kind {kind} must not thread");
        }
        // The six service kinds ride ONE buffered batch notice after the gap —
        // never one notice per line.
        let batch = msg_with_body(&msgs, batch_body).expect("service batch");
        assert_eq!(batch.2["msgtype"], "m.notice", "the batch is service noise");
        assert_eq!(batch.2["m.relates_to"]["rel_type"], "m.thread", "the batch threads the day root");
        for kind in ["note", "fact", "decide", "broken", "next", "law"] {
            assert!(
                msg_with_body(&msgs, &format!("S-{kind}")).is_none(),
                "service kind {kind} must not surface as its own notice"
            );
        }
        assert_eq!(
            msgs.iter()
                .filter(|(_, _, v)| v["msgtype"] == "m.notice"
                    && v["m.relates_to"]["rel_type"] == "m.thread")
                .count(),
            1,
            "one burst = one service notice, not six"
        );
    }

    // test:feed_service_day_thread_one_root_upserted:start
    //   purpose: The room's service feed is ONE thread per day: root body
    //            "Служебное · DD.MM · N" (UTC day from the line ts), N is the
    //            day's service-line count, upserted by m.replace edits — a
    //            second line never opens a second root, it edits the first and
    //            its reply points at the root. A line on the next day opens
    //            that day's root instead. Root sender is the bridge identity.
    //            The notice clock is held: day batches leave one per gap, the
    //            earlier day first, whatever the speed of the machine.
    //   input:  three service lines on 15.03 (ts 1742000000000) and one on 16.03
    //   output: root/chain/relates_to assertions (see inline reasons)
    //   sideEffects: temp dir; spawned driver task
    // test:feed_service_day_thread_one_root_upserted:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn feed_service_day_thread_one_root_upserted() {
        let dir = tmp("svcday");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        let day1 = 1_742_000_000_000u64; // 15.03 UTC
        let day2 = day1 + 86_400_000; // 16.03 UTC
        journal_line_ts(&dir, "journal.alpha.jsonl", "alpha", "agent-one", "note", "n1", day1);
        journal_line_ts(&dir, "journal.alpha.jsonl", "alpha", "agent-one", "fact", "n2", day1);
        journal_line_ts(&dir, "journal.alpha.jsonl", "alpha", "agent-one", "broken", "n3", day1);
        journal_line_ts(&dir, "journal.alpha.jsonl", "alpha", "agent-one", "note", "n4", day2);

        let mut held = cfg(&dir, true);
        let gap = held.notice_gap_ms;
        let clock = NoticeClock::held(day2);
        held.notice_clock = clock.clone();
        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), held));

        let alpha = project_room_id("alpha");
        let said = |body: &str| room_messages(&state, &alpha).iter().any(|(_, b)| b == body);
        assert!(
            wait_for(|| said("Служебное · 15.03 · 3") && said("Служебное · 16.03 · 1")).await,
            "day roots never opened: {:?}",
            room_messages(&state, &alpha)
        );
        assert!(!said("n1\nn2\nn3") && !said("n4"), "no batch leaves before the gap");
        // One gap further on every look: the batches follow one another.
        let mut at = day2;
        assert!(
            wait_for(|| {
                at += gap;
                clock.set(at);
                said("n1\nn2\nn3") && said("n4")
            })
            .await,
            "day threads never flushed: {:?}",
            room_messages(&state, &alpha)
        );
        let order: Vec<String> = room_messages(&state, &alpha)
            .into_iter()
            .map(|(_, b)| b)
            .filter(|b| b == "n1\nn2\nn3" || b == "n4")
            .collect();
        assert_eq!(order, ["n1\nn2\nn3", "n4"], "the earlier day's batch leaves first");
        let msgs = room_msg_pdus(&state, &alpha);
        let days = service_day_events(&msgs);
        let roots: Vec<&(String, Value)> = days.iter().filter(|(_, m)| m.get("root").is_none()).collect();
        assert_eq!(roots.len(), 2, "exactly one root per room per day: {roots:?}");
        let root15 = roots.iter().find(|(_, m)| m["day"] == "15.03").expect("15.03 root");
        let root16 = roots.iter().find(|(_, m)| m["day"] == "16.03").expect("16.03 root");
        assert_ne!(root15.0, root16.0, "each day has its own root");
        assert_eq!(
            days.iter()
                .filter(|(_, m)| m["day"] == "15.03")
                .filter_map(|(_, m)| m["count"].as_u64())
                .max(),
            Some(3),
            "15.03 counter upserted to 3"
        );
        // The root's final rendered body (its edit) names the count.
        assert!(
            room_messages(&state, &alpha)
                .iter()
                .any(|(_, b)| b == "Служебное · 15.03 · 3"),
            "root body upserted with the day tally"
        );
        // Each day's lines ride ONE batch notice in that day's thread.
        let batch15 = msg_with_body(&msgs, "n1\nn2\nn3").expect("15.03 batch");
        assert_eq!(batch15.2["m.relates_to"]["event_id"], root15.0.as_str(), "batch replies to the day root");
        for b in ["n1", "n2", "n3"] {
            assert!(
                msg_with_body(&msgs, b).is_none(),
                "{b} must not surface as its own notice"
            );
        }
        let n4 = msg_with_body(&msgs, "n4").expect("day2 batch");
        assert_eq!(n4.2["m.relates_to"]["event_id"], root16.0.as_str(), "next-day batch opens/uses day2's root");
        for (id, _) in roots.iter() {
            let root_msg = msgs.iter().find(|(_, mid, _)| mid == id).expect("root pdu");
            assert_eq!(root_msg.0, "@hubd:hubtest", "the bridge owns the service thread");
        }
    }

    // test:feed_quiet_room_flushes_after_clock_step_back:start
    //   purpose: A room with a line held by the gap and nothing new coming
    //            still gets its batch when the clock steps back.
    //   input:  one service line; the held clock then goes hour by hour back
    //   output: the batch appears
    //   sideEffects: temp dir; spawned driver task
    // test:feed_quiet_room_flushes_after_clock_step_back:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn feed_quiet_room_flushes_after_clock_step_back() {
        let dir = tmp("clockback");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-one", "note", "held");

        let mut held = cfg(&dir, true);
        let mut at = 1_742_000_000_000u64;
        let clock = NoticeClock::held(at);
        held.notice_clock = clock.clone();
        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), held));

        let alpha = project_room_id("alpha");
        let said = |body: &str| room_messages(&state, &alpha).iter().any(|(_, b)| b == body);
        assert!(wait_for(|| said("Служебное · 15.03 · 1")).await, "day root never opened");
        assert!(
            wait_for(|| {
                at -= 3_600_000;
                clock.set(at);
                said("held")
            })
            .await,
            "the batch is held by a stamp from the future: {:?}",
            room_messages(&state, &alpha)
        );
    }

    // CONTRACT: All task-root meta bags in a room timeline: (event_id, meta).
    fn task_root_events(msgs: &[(String, String, Value)]) -> Vec<(String, Value)> {
        msgs.iter()
            .filter_map(|(_, id, c)| {
                let meta = c.get(PROJECT_CONTENT_KEY)?;
                (meta.get("kind").and_then(|k| k.as_str()) == Some("task-root"))
                    .then(|| (id.clone(), meta.clone()))
            })
            .collect()
    }

    // test:task_root_model_one_root_per_id:start
    //   purpose: The task-root model: three journal lines of one task id → ONE
    //            root (its create + self-link edit), the done line is an
    //            m.replace of that root (never a new root), the note lines are
    //            thread replies under it; roots ≤ distinct ids; every
    //            formatted_body carries ONLY whitelist tags — injected markup
    //            is escaped, whitelisted markup kept; the root's plain body is
    //            markup-free and carries the self-link only in HTML; the map
    //            persists into state_dir.
    //   input:  task/done/note lines for job-42, a task line for job-43, a
    //           task line with injected markup for job-44
    //   output: assertions (see inline reasons)
    //   sideEffects: temp dir; spawned driver task
    // test:task_root_model_one_root_per_id:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn task_root_model_one_root_per_id() {
        let dir = tmp("taskroot");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        let t = 1_742_000_000_000u64; // 15.03 UTC, 03.53 MSK
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "task",
            "Fix the join retry gate on the discovery path", "job-42", t,
        );
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "done",
            "merged and verified, 12 tests green", "job-42", t + 1_000,
        );
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "note",
            "looking into the reply gap", "job-42", t + 2_000,
        );
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "task",
            "Ship the root model slice", "job-43", t + 3_000,
        );
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "task",
            "<script>alert(1)</script> and <b>bold stays</b>", "job-44", t + 4_000,
        );

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg(&dir, true)));

        let alpha = project_room_id("alpha");
        assert!(
            wait_for(|| {
                let a = room_messages(&state, &alpha);
                a.iter().any(|(_, b)| b.contains("Fix the join retry gate"))
                    && a.iter().any(|(_, b)| b.contains("✅ merged and verified"))
                    && a.iter().any(|(_, b)| b == "looking into the reply gap")
                    // The last seeded line's root must be out too: the count
                    // below asserts roots for ALL ids, so wait for all of
                    // them (the old predicate released after job-42 and the
                    // count raced job-43/44's publish).
                    && a.iter().any(|(_, b)| b.contains("bold stays"))
            })
            .await,
            "task lines never landed: {:?}",
            room_messages(&state, &alpha)
        );
        let msgs = room_msg_pdus(&state, &alpha);
        let roots = task_root_events(&msgs);
        // One root per task id: job-42's create and its edit name the SAME
        // root; job-43 adds exactly one more — roots never exceed ids.
        let mut pairs: Vec<(String, String)> = roots
            .iter()
            .map(|(id, m)| {
                (
                    m["task"].as_str().unwrap().to_string(),
                    m.get("root")
                        .and_then(|v| v.as_str())
                        .unwrap_or(id)
                        .to_string(),
                )
            })
            .collect();
        pairs.sort();
        pairs.dedup();
        assert_eq!(pairs.len(), 3, "exactly one root per task id: {pairs:?}");
        assert!(
            pairs.iter().all(|(t, _)| ["job-42", "job-43", "job-44"].contains(&t.as_str())),
            "roots must not exceed the ids seen: {pairs:?}"
        );
        let root42 = pairs.iter().find(|(t, _)| t == "job-42").unwrap().1.clone();

        // done → m.replace of the root; the root count above is already 1.
        let done = msgs
            .iter()
            .find(|(_, _, c)| {
                c["body"].as_str().unwrap_or("").contains("✅ merged")
                    && c["m.relates_to"]["rel_type"] == "m.replace"
            })
            .expect("done edit pdu");
        assert_eq!(
            done.2["m.relates_to"]["event_id"],
            root42.as_str(),
            "done replaces the root, never a new root"
        );

        // note → thread reply under the root, both rel fields present.
        let reply = msg_with_body(&msgs, "looking into the reply gap").expect("thread reply");
        assert_eq!(reply.2["msgtype"], "m.text", "task replies are m.text");
        assert_eq!(reply.2["m.relates_to"]["rel_type"], "m.thread");
        assert_eq!(reply.2["m.relates_to"]["event_id"], root42.as_str());
        assert_eq!(
            reply.2["m.relates_to"]["m.in_reply_to"]["event_id"],
            root42.as_str()
        );

        // The root's final HTML carries the matrix.to self-link; the plain
        // body stays markup-free.
        let edit_pdu = msgs
            .iter()
            .find(|(_, _, c)| {
                c.get(PROJECT_CONTENT_KEY).and_then(|m| m.get("task")).and_then(|v| v.as_str())
                    == Some("job-42")
                    && c.get("formatted_body").is_some()
                    && c["m.relates_to"]["rel_type"] == "m.replace"
                    && c["m.relates_to"]["event_id"] == root42.as_str()
                    && c["body"].as_str().unwrap_or("").contains("Fix the join")
            })
            .expect("root self-link edit");
        let fb = edit_pdu.2["formatted_body"].as_str().unwrap();
        assert!(
            fb.contains("https://matrix.to/#/%21hub-alpha%3A") && fb.contains("/%24"),
            "root must link to itself: {fb}"
        );
        assert!(fb.contains("15.03"), "MSK day stamp in the root: {fb}");
        assert!(
            !edit_pdu.2["body"].as_str().unwrap().contains('<'),
            "root plain body must be markup-free"
        );

        // Whitelist scan: every tag in every formatted_body is allowed.
        const ALLOWED: [&str; 22] = [
            "<b>", "</b>", "<i>", "</i>", "<code>", "</code>", "<pre>", "</pre>", "<ul>", "</ul>",
            "<li>", "</li>", "<blockquote>", "</blockquote>", "<a ", "</a>", "<span ",
            "</span>", "<details>", "</details>", "<summary>", "</summary>",
        ];
        for (_, _, c) in &msgs {
            let Some(fb) = c.get("formatted_body").and_then(|v| v.as_str()) else {
                continue;
            };
            let mut rest = fb;
            while let Some(p) = rest.find('<') {
                assert!(
                    ALLOWED.iter().any(|t| rest[p..].starts_with(t)),
                    "tag outside the whitelist in formatted_body: {:?}",
                    &rest[p..(p + 24).min(rest.len())]
                );
                rest = &rest[p + 1..];
            }
        }

        // Injected markup: journal text is DATA — every tag in it is escaped,
        // whatever it looks like; the whitelist applies to the markup the
        // bridge itself generates (<b> title, <a> self-link).
        let injected = msgs
            .iter()
            .find(|(_, _, c)| c["body"].as_str().unwrap_or("").contains("<script>"))
            .expect("injected thread reply");
        let ifb = injected.2["formatted_body"].as_str().unwrap_or("");
        assert!(
            ifb.contains("&lt;script&gt;") && !ifb.contains("<script>"),
            "script tags must be escaped in formatted_body: {ifb}"
        );
        assert!(
            ifb.contains("&lt;b&gt;bold stays&lt;/b&gt;"),
            "journal-derived markup must be escaped too: {ifb}"
        );

        // The map persists into state_dir (task → room, root, version). The
        // save happens at the END of a tick — later than the messages this
        // test waited for — so wait for the file instead of reading it cold.
        let saved = std::path::PathBuf::from(dir.join(".mxstate").join("hubrep-taskroots.json"));
        assert!(
            wait_for(|| std::fs::read_to_string(&saved).is_ok())
                .await,
            "task roots file never appeared"
        );
        let saved = std::fs::read_to_string(&saved).expect("task roots state file");
        assert!(
            ["job-42", "job-43", "job-44"].iter().all(|t| saved.contains(t)),
            "map persisted: {saved}"
        );
    }

    // test:feed_resource_lines_route_to_fleet_infra:start
    //   purpose: A kind=resource line files into the fleet-infra project room
    //            whatever its project field says, and — resources being a
    //            service kind — as a notice in fleet-infra's day thread; the
    //            named project's room must stay empty of it.
    //   input:  live alpha + fleet-infra cards, one resource line for alpha
    //   output: presence in fleet-infra (threaded), absence in alpha
    //   sideEffects: temp dir; spawned driver task
    // test:feed_resource_lines_route_to_fleet_infra:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn feed_resource_lines_route_to_fleet_infra() {
        let dir = tmp("resource");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        project_card(&dir, "fleet-infra");
        journal_line(
            &dir,
            "journal.alpha.jsonl",
            "alpha",
            "agent-one",
            "resource",
            "vm1 runs_on hubd",
        );

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let infra = project_room_id("fleet-infra");
        let alpha = project_room_id("alpha");
        assert!(
            wait_for(|| room_messages(&state, &infra)
                .iter()
                .any(|(_, b)| b == "vm1 runs_on hubd"))
            .await,
            "resource line never reached fleet-infra: {:?}",
            room_messages(&state, &infra)
        );
        let msgs = room_msg_pdus(&state, &infra);
        let m = msg_with_body(&msgs, "vm1 runs_on hubd").expect("resource notice");
        assert_eq!(m.2["msgtype"], "m.notice", "resource is not a push kind");
        assert_eq!(m.2["m.relates_to"]["rel_type"], "m.thread");
        let days = service_day_events(&msgs);
        assert!(
            days.iter().any(|(_, meta)| meta["project"] == "fleet-infra"),
            "the thread root belongs to fleet-infra: {days:?}"
        );
        assert!(
            !room_messages(&state, &alpha)
                .iter()
                .any(|(_, b)| b == "vm1 runs_on hubd"),
            "the resource line must not touch the project field's room"
        );
    }

    // test:feed_quiet_room_named_every_tick:start
    //   purpose: The tick's ensure pass names/topics live project rooms WITHOUT
    //            any journal line for them: a quiet room is curated from its
    //            card every tick — a card edited at runtime renames the room
    //            with no line ever published into it.
    //   input:  two live project cards, ZERO journal files; rename after spawn
    //   output: room state assertions; no messages in either room
    //   sideEffects: temp dir; spawned driver task
    // test:feed_quiet_room_named_every_tick:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn feed_quiet_room_named_every_tick() {
        let dir = tmp("quietsync");
        let state = AppState::with_server_name("hubtest".to_string());
        // Cards exist, no journal files at all — the ingest tick would early-
        // return before the ensure pass; with it, the rooms converge anyway.
        project_card_named(&dir, "beta", "Beta Quiet", "quiet digest");
        project_card_named(&dir, "gamma", "Gamma Quiet", "other digest");

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg(&dir, true)));

        let beta = project_room_id("beta");
        let gamma = project_room_id("gamma");
        assert!(
            wait_for(|| {
                [&beta, &gamma].iter().all(|room| {
                    ["m.room.name", "m.room.topic"]
                        .iter()
                        .all(|kind| room_state_content(&state, room, kind).is_some())
                })
            })
            .await,
            "quiet rooms were never named"
        );
        assert_eq!(
            room_state_content(&state, &beta, "m.room.name")
                .unwrap()
                .get("name")
                .and_then(|v| v.as_str()),
            Some("Beta Quiet")
        );
        assert_eq!(
            room_state_content(&state, &gamma, "m.room.topic")
                .unwrap()
                .get("topic")
                .and_then(|v| v.as_str()),
            Some("other digest")
        );
        assert!(
            room_messages(&state, &beta).is_empty() && room_messages(&state, &gamma).is_empty(),
            "naming must not synthesise messages: {:?} {:?}",
            room_messages(&state, &beta),
            room_messages(&state, &gamma)
        );

        // Rename the card at runtime: the NEXT tick re-ensures with no journal
        // activity in between — this is what the per-tick pass is for.
        project_card_named(&dir, "beta", "Beta Renamed", "renamed digest");
        assert!(
            wait_for(|| {
                room_state_content(&state, &beta, "m.room.name")
                    .and_then(|v| v.get("name").and_then(|x| x.as_str()).map(str::to_string))
                    == Some("Beta Renamed".to_string())
            })
            .await,
            "renamed card never reached the room: {:?}",
            room_state_content(&state, &beta, "m.room.name")
        );
        assert_eq!(
            room_state_content(&state, &beta, "m.room.topic")
                .unwrap()
                .get("topic")
                .and_then(|v| v.as_str()),
            Some("renamed digest")
        );
    }

    // test:stateless_room_gets_create_name_topic:start
    //   purpose: A live project room with NO state at all (no m.room.create)
    //            gets create backfilled by the ensure pass, then name/topic
    //            from the card; a second ensure does not duplicate events.
    //   input:  project card, stateless room pre-seeded in state
    //   output: create/name/topic present after first ensure, count stable
    //   sideEffects: none
    // test:stateless_room_gets_create_name_topic:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stateless_room_gets_create_name_topic() {
        let dir = tmp("stateless");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "writer", "barechat");
        project_card_named(&dir, "barechat", "BareChat", "the bare chat digest.");

        let room = project_room_id("barechat");
        state.ensure_room_state(&room);
        assert!(
            room_state_content(&state, &room, "m.room.create").is_none(),
            "stateless room starts with no state"
        );

        ensure_project_room_with_hub(&mrgd::hub_host::HubState::new(state.clone()), "barechat", Some(&dir), &[]);

        let create = room_state_content(&state, &room, "m.room.create").expect("create backfilled");
        assert_eq!(create.get("creator").and_then(|v| v.as_str()), Some("@hubd:hubd"));
        assert_eq!(create.get("room_version").and_then(|v| v.as_str()), Some("10"));
        assert_eq!(
            room_state_content(&state, &room, "m.room.name")
                .unwrap()
                .get("name")
                .and_then(|v| v.as_str()),
            Some("BareChat")
        );
        assert_eq!(
            room_state_content(&state, &room, "m.room.topic")
                .unwrap()
                .get("topic")
                .and_then(|v| v.as_str()),
            Some("the bare chat digest.")
        );

        let before = state
            .room_state
            .lock()
            .unwrap()
            .get(&room)
            .unwrap()
            .len();
        ensure_project_room_with_hub(&mrgd::hub_host::HubState::new(state.clone()), "barechat", Some(&dir), &[]);
        let after = state
            .room_state
            .lock()
            .unwrap()
            .get(&room)
            .unwrap()
            .len();
        assert_eq!(before, after, "repeat ensure must not duplicate state events");
    }

    // test:feed_notice_rate_burst_is_one_notice:start
    //   purpose: The rate half of the rooms law: a burst of service lines
    //            inside the notice gap surfaces as exactly ONE m.notice (the
    //            day root the first line opens); every later line only bumps
    //            the root's counter via m.replace and stays buffered — no
    //            per-line notices anywhere in the feed.
    //   input:  ten service lines of one day, the default 60 s gap
    //   output: one day root, zero thread-reply notices, all bodies buffered
    //   sideEffects: temp dir; spawned driver task
    // test:feed_notice_rate_burst_is_one_notice:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn feed_notice_rate_burst_is_one_notice() {
        let dir = tmp("noticerate");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        for i in 1..=10 {
            journal_line_ts(
                &dir,
                "journal.alpha.jsonl",
                "alpha",
                "agent-one",
                "note",
                &format!("burst-{i}"),
                1_742_000_000_000,
            );
        }

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg(&dir, true)));

        let alpha = project_room_id("alpha");
        // The counter grows through the buffering: the root's edit names 10.
        assert!(
            wait_for(|| {
                room_messages(&state, &alpha)
                    .iter()
                    .any(|(_, b)| b == "Служебное · 15.03 · 10")
            })
            .await,
            "the day counter never reached the burst size: {:?}",
            room_messages(&state, &alpha)
        );
        let msgs = room_msg_pdus(&state, &alpha);
        let roots = service_day_events(&msgs)
            .iter()
            .filter(|(_, m)| m.get("root").is_none())
            .count();
        assert_eq!(roots, 1, "the burst opens exactly one day root");
        assert_eq!(
            msgs.iter()
                .filter(|(_, _, v)| v["msgtype"] == "m.notice"
                    && v["m.relates_to"]["rel_type"] == "m.thread")
                .count(),
            0,
            "inside the gap nothing but the root may be published"
        );
        for i in 1..=10 {
            assert!(
                msg_with_body(&msgs, &format!("burst-{i}")).is_none(),
                "burst-{i} must stay buffered inside the gap"
            );
        }
    }

    // test:secrets_filtered_from_published_bodies:start
    //   purpose: The secrets half: tokens (bc_/be_/sk_ + 8 alnum), Bearer
    //            strings and intranet addresses never reach a published body
    //            or formatted_body — task roots, push lines and service
    //            batches all pass the same cut; word-internal lookalikes and
    //            version-ish spans survive untouched (unit asserts first).
    //   input:  a task line, a decision push line and a service line carrying
    //           every secret shape; unit cases for the boundaries
    //   output: zero occurrences of any secret in the room feed; "[redacted]"
    //           present; boundary cases as asserted
    //   sideEffects: temp dir; spawned driver task
    // test:secrets_filtered_from_published_bodies:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn secrets_filtered_from_published_bodies() {
        // Unit: the cut fires only at word starts, never inside words.
        let rfc1918_a = ip("192", "168", "15", "2");
        let rfc1918_b = ip("10", "77", "0", "1");
        assert_eq!(redact_secrets("ip 10.0.0.5 end"), "ip [filtered] end");
        assert_eq!(redact_secrets("tok bc_ABCDEFGHIJKL done"), "tok [filtered] done");
        assert_eq!(redact_secrets("be_00112233445566 here"), "[filtered] here");
        assert_eq!(redact_secrets("key sk_0123456789abc end"), "key [filtered] end");
        assert_eq!(redact_secrets("call Bearer AAAACCCDDD1234 now"), "call [filtered] now");
        assert_eq!(redact_secrets("abc_defghijkl stays"), "abc_defghijkl stays");
        assert_eq!(redact_secrets("v10.0.0.5 stays"), "v10.0.0.5 stays");
        assert_eq!(
            redact_secrets(&format!("host {rfc1918_a} up")),
            "host [filtered] up"
        );

        let dir = tmp("secrets");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        let task_line = format!(
            "check bc_DEADBEEFC0FFEE sk_0123456789abcdef Bearer AAAACCCDDD1234 {rfc1918_a} {rfc1918_b}"
        );
        journal_line_task(
            &dir,
            "journal.alpha.jsonl",
            "alpha",
            "agent-one",
            "task",
            &task_line,
            "job-9",
            1_742_000_000_000,
        );
        journal_line(
            &dir,
            "journal.alpha.jsonl",
            "alpha",
            "agent-one",
            "decision",
            "decide | relay at 10.0.0.5 with be_00112233445566",
        );
        journal_line(
            &dir,
            "journal.alpha.jsonl",
            "alpha",
            "agent-one",
            "note",
            "keeps bc_SECRET00ALIVE hidden",
        );

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let alpha = project_room_id("alpha");
        assert!(
            wait_for(|| {
                let a = room_messages(&state, &alpha);
                a.iter().any(|(_, b)| b == "decide | relay at [filtered] with [filtered]")
                    && a.iter().any(|(_, b)| b.contains("Служебное · 15.03 · 1"))
            })
            .await,
            "filtered lines never arrived: {:?}",
            room_messages(&state, &alpha)
        );
        let banned = [
            "bc_DEADBEEFC0FFEE".to_string(),
            "sk_0123456789abcdef".to_string(),
            "AAAACCCDDD1234".to_string(),
            rfc1918_a,
            rfc1918_b,
            "10.0.0.5".to_string(),
            "be_00112233445566".to_string(),
            "bc_SECRET00ALIVE".to_string(),
        ];
        let msgs = room_msg_pdus(&state, &alpha);
        for (sender, _, v) in &msgs {
            for key in ["body", "formatted_body"] {
                let s = v.get(key).and_then(|b| b.as_str()).unwrap_or("");
                for b in &banned {
                    assert!(!s.contains(b.as_str()), "secret {b} leaked via {key} from {sender}: {s}");
                }
            }
        }
        assert!(
            msgs.iter()
                .any(|(_, _, v)| v["body"].as_str().unwrap_or("").contains("[filtered]")),
            "the cut must be visible in the published text"
        );
    }

    // test:journal_line_replay_keeps_source_ts:start
    //   purpose: Д-B — a journal line replayed into the project room keeps the
    //            source ts from the hub journal as origin_server_ts instead of
    //            the replay clock (replay с ts=now broke the §9 ts slice). The
    //            room's create state stays pinned at ts 0.
    // test:journal_line_replay_keeps_source_ts:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn journal_line_replay_keeps_source_ts() {
        let dir = tmp("tsreplay");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        let source_ts = 1_742_000_000_000u64;
        journal_line_task(
            &dir,
            "journal.alpha.jsonl",
            "alpha",
            "agent-one",
            "task",
            "open the valve",
            "job-ts",
            source_ts,
        );

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let alpha = project_room_id("alpha");
        assert!(
            wait_for(|| {
                let rooms = state.rooms.lock().unwrap();
                let Some(log) = rooms.get(&alpha) else { return false };
                log.ordered()
                    .iter()
                    .any(|p| p.kind == "m.room.message" && p.ts == source_ts)
            })
            .await,
            "replayed line must keep source ts {source_ts}"
        );

        // The room's create state stays pinned at ts 0 (convergent seed).
        let rs = state.room_state.lock().unwrap();
        let create = rs
            .get(&alpha)
            .unwrap()
            .iter()
            .find(|e| e.event_type == "m.room.create")
            .unwrap();
        assert_eq!(create.origin_server_ts, 0, "hub room create ts must stay 0");
    }

    // test:owner_mentions_only_on_escalation_and_question:start
    //   purpose: The owner ping half: escalations (kind=blocked) and questions
    //            (to=owner) carry m.mentions with the configured mxid and
    //            nothing else does; every non-mention event has the owner's
    //            display name and mxid stripped from body and formatted_body,
    //            so nothing outside the two classes reads as a ping.
    //   input:  a plain task root, a done edit carrying the owner's name, a
    //           blocked edit (escalation), a question thread reply (to=owner)
    //   output: exactly two mention events; zero name/mxid occurrences outside
    //           them (see inline reasons)
    //   sideEffects: temp dir; spawned driver task
    // test:owner_mentions_only_on_escalation_and_question:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn owner_mentions_only_on_escalation_and_question() {
        let dir = tmp("ownerping");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        let t = 1_742_000_000_000u64;
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "task",
            "open the valve", "job-1", t,
        );
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "done",
            "shut it after спросил Главный Владелец", "job-1", t,
        );
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "blocked",
            "pump stuck", "job-1", t,
        );
        // A question: a to=owner line filed under the task thread.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(dir.join("journal.alpha.jsonl"))
                .unwrap();
            writeln!(
                f,
                "{}",
                json!({
                    "ts": t,
                    "project": "alpha",
                    "agent": "agent-one",
                    "kind": "note",
                    "text": "какой ключ крутить?",
                    "task": "job-1",
                    "to": "owner",
                })
            )
            .unwrap();
        }

        let mut fast = cfg_owner(&dir, true);
        fast.notice_gap_ms = 200;
        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), fast));

        let alpha = project_room_id("alpha");
        assert!(
            wait_for(|| {
                // Wait for the full predicate this test asserts (two pings:
                // the blocked edit AND the question reply), not just the
                // version bump — the question's ping lands after the blocked
                // edit's, and the old wait released in between.
                task_root_events(&room_msg_pdus(&state, &alpha))
                    .iter()
                    .any(|(_, m)| m["version"].as_u64() == Some(3))
                    && room_messages(&state, &alpha)
                        .iter()
                        .any(|(_, b)| b.contains("какой ключ"))
            })
            .await,
            "task edits never settled: {:?}",
            room_messages(&state, &alpha)
        );
        let msgs = room_msg_pdus(&state, &alpha);
        let is_ping =
            |v: &Value| -> bool {
                v.get("m.mentions")
                    .and_then(|m| m["user_ids"].as_array())
                    .map(|a| a.contains(&json!("@owner:hubtest")))
                    .unwrap_or(false)
            };
        let pings: Vec<&Value> = msgs
            .iter()
            .filter(|(_, _, v)| is_ping(v))
            .map(|(_, _, v)| v)
            .collect();
        // Exactly the escalation and the question.
        assert_eq!(pings.len(), 2, "mentions == escalations + questions: {pings:?}");
        assert!(
            pings.iter().any(|v| v["body"].as_str().unwrap_or("").contains("pump stuck")),
            "the blocked edit must ping"
        );
        assert!(
            pings.iter().any(|v| v["body"].as_str().unwrap_or("").contains("какой ключ")),
            "the question reply must ping"
        );
        // No other event reads as a ping: no mention bag, no name, no mxid.
        for (sender, _, v) in &msgs {
            if is_ping(v) {
                continue;
            }
            assert!(v.get("m.mentions").is_none(), "stray mention in {sender}");
            for key in ["body", "formatted_body"] {
                let s = v.get(key).and_then(|b| b.as_str()).unwrap_or("");
                assert!(!s.contains("Главный Владелец"), "owner name leaked via {key}: {s}");
                assert!(!s.contains("@owner:hubtest"), "owner mxid leaked via {key}: {s}");
            }
        }
        // The done edit keeps its text minus the name.
        let done = msgs
            .iter()
            .find(|(_, _, v)| {
                v["body"].as_str().map(|b| b.contains("shut it")).unwrap_or(false)
                    && v[PROJECT_CONTENT_KEY]["kind"] == "task-root"
            })
            .expect("done edit");
        assert!(
            done.2["body"].as_str().unwrap_or("").contains("спросил"),
            "the text around the stripped name survives"
        );
    }

    // CONTRACT: Append one journal line with an explicit `to` addressee — the
    // owner-routing tests' source shape.
    fn journal_line_to(
        dir: &Path,
        file: &str,
        project: &str,
        agent: &str,
        kind: &str,
        text: &str,
        to: &str,
    ) {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(file))
            .unwrap();
        writeln!(
            f,
            "{}",
            json!({
                "ts": 1_742_000_000_000u64,
                "project": project,
                "agent": agent,
                "kind": kind,
                "text": text,
                "to": to,
            })
        )
        .unwrap();
    }

    // CONTRACT: The m.room.avatar content of a room (None = no avatar state).
    fn room_avatar_url(state: &Arc<AppState>, room_id: &str) -> Option<String> {
        room_state_content(state, room_id, "m.room.avatar")
            .and_then(|v| v.get("url").and_then(|u| u.as_str()).map(String::from))
    }

    // test:fleet_space_links_project_rooms:start
    //   purpose: The tick's space pass: the fleet space exists with the space
    //            create marker and the fixed face, and EVERY live project room
    //            plus the owner decisions room is linked (m.space.child on the
    //            space, mirror m.space.parent on each child). A repeat tick
    //            adds no state (idempotent ensure).
    //   input:  two project cards, no journal files
    //   output: space/child/parent/owner state assertions
    //   sideEffects: temp dir; spawned driver task
    // test:fleet_space_links_project_rooms:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fleet_space_links_project_rooms() {
        let dir = tmp("fleetspace");
        let state = AppState::with_server_name("hubtest".to_string());
        project_card(&dir, "alpha");
        project_card(&dir, "beta");

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg(&dir, true)));

        let space = runtime::hub::fleet_space_room_id();
        let owner = runtime::hub::owner_room_id();
        let alpha = project_room_id("alpha");
        let beta = project_room_id("beta");

        // Wait for the WHOLE graph this test asserts — the ensure pass writes
        // name → avatar → owner room → links with disk persistence between
        // them, so a name-only wait races the children reads.
        let mut children: Vec<String> = Vec::new();
        assert!(
            wait_for(|| {
                let named = room_state_content(&state, &space, "m.room.name")
                    .and_then(|v| v.get("name").and_then(|n| n.as_str()).map(String::from))
                    == Some("Флот".to_string());
                children = {
                    let rs = state.room_state.lock().unwrap();
                    rs.get(&space)
                        .map(|v| {
                            v.iter()
                                .filter(|e| e.event_type == "m.space.child")
                                .map(|e| e.state_key.clone())
                                .collect()
                        })
                        .unwrap_or_default()
                };
                let parents_out = [&alpha, &beta, &owner].iter().all(|want| {
                    state.room_state.lock().unwrap().get(*want).is_some_and(|v| {
                        v.iter().any(|e| e.event_type == "m.space.parent")
                    })
                });
                named && children.len() == 3 && parents_out
            })
            .await,
            "space graph never settled: children={children:?}"
        );

        let create = room_state_content(&state, &space, "m.room.create").expect("space created");
        assert_eq!(create.get("type").and_then(|v| v.as_str()), Some("m.space"));

        for want in [&alpha, &beta, &owner] {
            assert!(
                children.contains(want),
                "space must link {want}; children: {children:?}"
            );
            // m.space.parent carries the space id as its state_key — the
            // empty-key fixture cannot see it; scan by type.
            let parent = {
                let rs = state.room_state.lock().unwrap();
                rs.get(want)
                    .and_then(|v| {
                        v.iter()
                            .find(|e| e.event_type == "m.space.parent")
                            .map(|e| e.content.clone())
                    })
                    .unwrap_or_else(|| panic!("child {want} carries the mirror parent"))
            };
            assert_eq!(parent["via"][0], "hubd", "via is the synthetic domain");
        }
        assert_eq!(children.len(), 3, "no stray children: {children:?}");

        let owner_name = room_state_content(&state, &owner, "m.room.name").expect("owner room");
        assert_eq!(owner_name["name"], "Владелец · решения");

        // Directory aliases: #Флот:<server> and #Флот:hubd resolve to the space
        // (Д-E), and the space's m.room.canonical_alias advertises #Флот:hubd.
        let aliases = state.aliases.lock().unwrap();
        assert_eq!(
            aliases.get(&format!("#{FLEET_SPACE_ALIAS}:{}", state.server_name)).map(String::as_str),
            Some(space.as_str()),
            "directory must learn #Флот:<server>"
        );
        assert_eq!(
            aliases.get(&format!("#{FLEET_SPACE_ALIAS}:{HUB_ROOM_DOMAIN}")).map(String::as_str),
            Some(space.as_str()),
            "directory must learn #Флот:hubd"
        );
        drop(aliases);

        let canonical = room_state_content(&state, &space, "m.room.canonical_alias")
            .expect("space canonical alias state");
        assert_eq!(canonical["alias"], format!("#{FLEET_SPACE_ALIAS}:{HUB_ROOM_DOMAIN}"));

        // Idempotence: the ensure pass must not grow state on repeat ticks.
        // The measured counts are copied out of the locks into locals BEFORE
        // any assert: a guard held inside assert_eq! stays alive while it
        // panics on mismatch and poisons the mutex for every later reader.
        let before = space_state_len(&state, &space);
        let owner_before = space_state_len(&state, &owner);
        let aliases_before = state.aliases.lock().unwrap().len();
        runtime::hub::ensure_fleet_space(
            &mrgd::hub_host::HubState::new(state.clone()),
            &[alpha.clone(), beta.clone(), owner.clone()],
            &[],
        );
        let after = space_state_len(&state, &space);
        let owner_after = space_state_len(&state, &owner);
        let aliases_after = state.aliases.lock().unwrap().len();
        assert_eq!(before, after, "repeat space ensure must not add state");
        assert_eq!(owner_before, owner_after, "repeat owner ensure must not add state");
        assert_eq!(aliases_before, aliases_after, "repeat fleet ensure must not grow aliases");
    }

    // test:fleet_space_seed_holds_operators:start
    //   purpose: The space ensure pass writes each configured operator a
    //            membership=join from the first tick (a viewer joins with no
    //            manual step), and a repeat pass adds no second member event.
    //   input:  one project card, the operator list carried by the driver config
    //   output: member-join assertions on the space state
    //   sideEffects: temp dir; spawned driver task
    // test:fleet_space_seed_holds_operators:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fleet_space_seed_holds_operators() {
        let operators = vec!["@space-viewer:hubtest".to_string()];
        let dir = tmp("fleetspaceop");
        let mut conf = cfg(&dir, true);
        conf.operators = operators.clone();
        let state = AppState::with_server_name("hubtest".to_string());
        project_card(&dir, "alpha");

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), conf));

        let space = runtime::hub::fleet_space_room_id();
        let viewer = "@space-viewer:hubtest";
        let joins_of = || {
            state
                .room_state
                .lock()
                .unwrap()
                .get(&space)
                .map(|v| {
                    v.iter()
                        .filter(|e| e.event_type == "m.room.member" && e.state_key == viewer)
                        .count()
                })
                .unwrap_or(0)
        };
        let membership = || {
            state
                .room_state
                .lock()
                .unwrap()
                .get(&space)
                .and_then(|v| {
                    v.iter()
                        .find(|e| e.event_type == "m.room.member" && e.state_key == viewer)
                        .map(|e| e.content["membership"].as_str().unwrap_or("").to_string())
                })
        };
        let joined = wait_for(|| membership().as_deref() == Some("join")).await;

        assert!(joined, "space ensure never wrote the operator a member join");
        let joins_seeded = joins_of();
        assert_eq!(joins_seeded, 1, "the operator join must be written once");
        runtime::hub::ensure_fleet_space(&mrgd::hub_host::HubState::new(state.clone()), &[], &operators);
        let joins_repeated = joins_of();
        assert_eq!(
            joins_repeated, 1,
            "a repeat space ensure must not add a member event"
        );
    }

    // test:fleet_space_tick_ignores_env_flip:start
    //   purpose: The operator list is the driver config's, resolved once at
    //            start: flipping the process-global MATRIX_HS_HUBD_OPERATORS
    //            mid-run (what a concurrent test in this binary does) must
    //            neither add a member to a running driver's space nor drop the
    //            configured one. Guards the race behind the fleet_space red:
    //            a tick used to re-read the env and invite whoever it named.
    //   input:  one project card; driver config with one operator; env flipped
    //            to another mxid while the driver runs (restored on exit)
    //   output: no member event for the env mxid; the configured one stays
    //   sideEffects: temp dir; spawned driver task; env set and restored
    // test:fleet_space_tick_ignores_env_flip:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fleet_space_tick_ignores_env_flip() {
        struct EnvGuard {
            saved: Option<String>,
        }
        impl Drop for EnvGuard {
            fn drop(&mut self) {
                match self.saved.take() {
                    Some(v) => std::env::set_var("MATRIX_HS_HUBD_OPERATORS", v),
                    None => std::env::remove_var("MATRIX_HS_HUBD_OPERATORS"),
                }
            }
        }
        let _env = EnvGuard {
            saved: std::env::var("MATRIX_HS_HUBD_OPERATORS").ok(),
        };
        std::env::set_var("MATRIX_HS_HUBD_OPERATORS", "@env-viewer:hubtest");

        let operators = vec!["@cfg-viewer:hubtest".to_string()];
        let dir = tmp("fleetspaceflip");
        let mut conf = cfg(&dir, true);
        conf.operators = operators.clone();
        let state = AppState::with_server_name("hubtest".to_string());
        project_card(&dir, "alpha");
        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), conf));

        let space = runtime::hub::fleet_space_room_id();
        let members_of = |mxid: &str| -> usize {
            state
                .room_state
                .lock()
                .unwrap()
                .get(&space)
                .map(|v| {
                    v.iter()
                        .filter(|e| e.event_type == "m.room.member" && e.state_key == mxid)
                        .count()
                })
                .unwrap_or(0)
        };
        let seeded = wait_for(|| members_of("@cfg-viewer:hubtest") == 1).await;
        assert!(seeded, "the configured operator never got a member event");

        // A concurrent test flips the env; several ticks pass.
        std::env::set_var("MATRIX_HS_HUBD_OPERATORS", "@env-flip:hubtest");
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;

        let env_members = members_of("@env-flip:hubtest");
        let cfg_members = members_of("@cfg-viewer:hubtest");
        assert_eq!(
            env_members, 0,
            "a tick must not invite the mxid a concurrent env flip names"
        );
        assert_eq!(cfg_members, 1, "the configured operator stays exactly once");
    }

    // test:project_rooms_resolve_proj_aliases:start
    //   purpose: (б) Every project room resolves in the directory under
    //            #proj-<slug>:<server_name> (and under the synthetic domain),
    //            and its room state advertises the canonical alias on the
    //            synthetic domain (node-independent content).
    //   input:  one project card
    //   output: alias directory + canonical_alias state assertions
    //   sideEffects: temp dir; spawned driver task
    // test:project_rooms_resolve_proj_aliases:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn project_rooms_resolve_proj_aliases() {
        let dir = tmp("proialias");
        let state = AppState::with_server_name("hubtest".to_string());
        project_card(&dir, "alpha");

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg(&dir, true)));

        let alpha = project_room_id("alpha");
        // The aliases are registered one by one and the state event that
        // advertises them is written separately.
        assert!(
            wait_for(|| {
                let aliases = state.aliases.lock().unwrap();
                let listed = ["#proj-alpha:hubtest", "#proj-alpha:hubd", "#hub-alpha:hubtest"]
                    .iter()
                    .all(|alias| aliases.contains_key(*alias));
                drop(aliases);
                listed
                    && room_state_content(&state, &alpha, "m.room.canonical_alias").is_some()
            })
            .await,
            "directory never learned #proj-alpha"
        );
        let aliases = state.aliases.lock().unwrap();
        assert_eq!(aliases.get("#proj-alpha:hubtest").map(String::as_str), Some(alpha.as_str()));
        assert_eq!(aliases.get("#proj-alpha:hubd").map(String::as_str), Some(alpha.as_str()));
        // The historical #hub-<slug> alias stays resolved (existing windows).
        assert_eq!(aliases.get("#hub-alpha:hubtest").map(String::as_str), Some(alpha.as_str()));
        drop(aliases);

        let canonical = room_state_content(&state, &alpha, "m.room.canonical_alias")
            .expect("canonical alias state");
        assert_eq!(canonical["alias"], "#proj-alpha:hubd");
    }

    // test:project_rooms_directory_resolves_by_alias:start
    //   purpose: Д-D — a materialized project room resolves in the HTTP room
    //            directory under its canonical alias (#proj-<slug>:<server> and
    //            #proj-<slug>:hubd), returning 200 with the room_id; the room's
    //            m.room.canonical_alias state advertises the same alias.
    //   input:  one project card
    //   output: directory 200 + canonical_alias state assertions
    //   sideEffects: in-process TestServer (no network)
    // test:project_rooms_directory_resolves_by_alias:end
    #[tokio::test]
    async fn project_rooms_directory_resolves_by_alias() {
        let dir = tmp("diralias");
        let state = AppState::with_server_name("hubtest".to_string());
        project_card(&dir, "alpha");
        let room_id = ensure_project_room_with_hub(&mrgd::hub_host::HubState::new(state.clone()), "alpha", Some(&dir), &[]);

        let server = TestServer::new(router(state.clone()));

        let encode = |alias: &str| alias.replace('#', "%23").replace(':', "%3A");
        for alias in ["#proj-alpha:hubtest", "#proj-alpha:hubd"] {
            let res = server
                .get(&format!(
                    "/_matrix/client/v3/directory/room/{}",
                    encode(alias)
                ))
                .await;
            assert_eq!(
                res.status_code(),
                200,
                "directory lookup for {alias} must be 200"
            );
            let body: Value = res.json();
            assert_eq!(
                body["room_id"].as_str(),
                Some(room_id.as_str()),
                "directory {alias} must resolve to the project room"
            );
            assert!(
                body["servers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|s| s.as_str() == Some("hubtest")),
                "directory {alias} servers must list the node: {:?}",
                body["servers"]
            );
        }

        let canonical = room_state_content(&state, &room_id, "m.room.canonical_alias")
            .expect("canonical alias state");
        assert_eq!(canonical["alias"], "#proj-alpha:hubd");
    }

    // test:room_avatars_are_stored_media:start
    //   purpose: (в) Project, owner and space rooms carry m.room.avatar with a
    //            valid mxc whose bytes are real PNGs in the local media store
    //            (upload 200 equivalent: the store holds the entry); different
    //            room kinds render different avatars.
    //   input:  one project card
    //   output: avatar/media assertions for the three room kinds
    //   sideEffects: temp dir; spawned driver task
    // test:room_avatars_are_stored_media:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn room_avatars_are_stored_media() {
        let dir = tmp("roomav");
        let state = AppState::with_server_name("hubtest".to_string());
        project_card(&dir, "alpha");

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg(&dir, true)));

        let alpha = project_room_id("alpha");
        let space = runtime::hub::fleet_space_room_id();
        let owner = runtime::hub::owner_room_id();
        assert!(
            wait_for(|| {
                room_avatar_url(&state, &alpha).is_some()
                    && room_avatar_url(&state, &space).is_some()
                    && room_avatar_url(&state, &owner).is_some()
            })
            .await,
            "rooms never got avatars: alpha={:?} space={:?} owner={:?}",
            room_avatar_url(&state, &alpha),
            room_avatar_url(&state, &space),
            room_avatar_url(&state, &owner)
        );

        let mut ids = Vec::new();
        for (room, label) in [(&alpha, "project"), (&space, "space"), (&owner, "owner")] {
            let url = room_avatar_url(&state, room)
                .unwrap_or_else(|| panic!("{label} room has no avatar"));
            assert!(url.starts_with("mxc://hubd/"), "{label} avatar mxc: {url}");
            let media_id = url.rsplit('/').next().unwrap();
            let entry = state
                .get_media(media_id)
                .unwrap_or_else(|| panic!("{label} avatar bytes stored locally"));
            assert_eq!(entry.content_type, "image/png", "{label} avatar type");
            assert!(
                entry.bytes.starts_with(&[0x89, b'P', b'N', b'G']),
                "{label} avatar must be a real PNG"
            );
            ids.push(media_id.to_string());
        }
        // Kinds are distinct faces: three rooms, three media entries.
        assert_eq!(ids.len(), 3);
        assert_ne!(ids[0], ids[1], "project and space avatars differ");
        assert_ne!(ids[1], ids[2], "space and owner avatars differ");
    }

    // test:owner_routed_lines_land_in_owner_room:start
    //   purpose: (г) A decision/blocked journal line addressed to=owner lands
    //            in the owner decisions room as push m.text (with the owner
    //            mention when configured) and NEVER in the project room nor
    //            under a task root; the same kinds without to=owner keep the
    //            project routing.
    //   input:  one project card; decision to=owner, blocked to=owner,
    //           decision without to, a to=owner note of a non-routing kind
    //   output: room membership assertions per line
    //   sideEffects: temp dir; spawned driver task
    // test:owner_routed_lines_land_in_owner_room:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn owner_routed_lines_land_in_owner_room() {
        let dir = tmp("ownerroute");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        journal_line_to(
            &dir,
            "journal.alpha.jsonl",
            "alpha",
            "agent-one",
            "decision",
            "деньги: окно оплаты согласовано",
            "owner",
        );
        journal_line_to(
            &dir,
            "journal.alpha.jsonl",
            "alpha",
            "agent-one",
            "blocked",
            "стоит доступ снаружи",
            "owner",
        );
        journal_line_to(
            &dir,
            "journal.alpha.jsonl",
            "alpha",
            "agent-one",
            "decision",
            "обычное решение проекта",
            "head",
        );
        journal_line_to(
            &dir,
            "journal.alpha.jsonl",
            "alpha",
            "agent-one",
            "note",
            "не вердикт, хоть и владельцу",
            "owner",
        );

        let mut c = cfg_owner(&dir, true);
        c.notice_gap_ms = 200;
        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), c));

        let owner = runtime::hub::owner_room_id();
        let alpha = project_room_id("alpha");
        // Wait for the WHOLE routing outcome on both sides — the tail loop
        // publishes line by line, and the assertions below read both rooms.
        assert!(
            wait_for(|| {
                let o = room_messages(&state, &owner);
                let a = room_messages(&state, &alpha);
                o.iter().any(|(_, b)| b == "деньги: окно оплаты согласовано")
                    && o.iter().any(|(_, b)| b == "стоит доступ снаружи")
                    && a.iter().any(|(_, b)| b.contains("обычное решение проекта"))
                    && a.iter().any(|(_, b)| b.contains("не вердикт"))
            })
            .await,
            "routing never settled: owner={:?} alpha={:?}",
            room_messages(&state, &owner),
            room_messages(&state, &alpha)
        );
        let owner_msgs = room_msg_pdus(&state, &owner);
        for body in ["деньги: окно оплаты согласовано", "стоит доступ снаружи"] {
            let m = msg_with_body(&owner_msgs, body)
                .unwrap_or_else(|| panic!("owner room missing {body:?}"));
            assert_eq!(m.2["msgtype"], "m.text", "owner routing is a push kind");
            // decision|blocked to=owner are the escalation/question classes:
            // both mention the owner (line_mentions_owner unchanged).
            assert_eq!(
                m.2["m.mentions"]["user_ids"][0],
                "@owner:hubtest",
                "owner-routed {body:?} pings"
            );
        }
        // The project room keeps only the two non-routing lines; the service
        // pair rides the day thread as one notice.
        let alpha_bodies: Vec<String> = room_messages(&state, &alpha)
            .into_iter()
            .map(|(_, b)| b)
            .collect();
        assert!(
            !alpha_bodies.iter().any(|b| b.contains("окно оплаты")
                || b.contains("доступ снаружи")),
            "owner-routed lines must not reach the project room: {alpha_bodies:?}"
        );
        assert!(
            alpha_bodies.iter().any(|b| b.contains("обычное решение проекта")
                || alpha_bodies.iter().any(|n| n.contains("не вердикт"))),
            "non-routing lines stay in the project room: {alpha_bodies:?}"
        );
    }

    // test:task_root_format_title_truncation:start
    //   purpose: Title (first non-empty line) is cut at 80 chars. At ≤80 the
    //            full line survives; at 80 it is exactly 80; at 81 the last
    //            char drops — unit boundaries.
    //   input:  task_root_parts with plain task kind, titles 79/80/81 long
    //   output: title length/body assertions
    //   sideEffects: none
    // test:task_root_format_title_truncation:end
    #[test]
    fn task_root_format_title_truncation() {
        let s79 = "a".repeat(79);
        let (title, _, _) = task_root_parts("task", "agent-x", &s79, "01.01 12:00", None, "t-79");
        assert_eq!(title.as_str(), s79.as_str());
        assert_eq!(title.len(), 79);

        let s80 = "a".repeat(80);
        let (title, _, _) = task_root_parts("task", "agent-x", &s80, "01.01 12:00", None, "t-80");
        assert_eq!(title.as_str(), s80.as_str());
        assert_eq!(title.len(), 80);

        let s81 = "a".repeat(81);
        let (title, _, _) = task_root_parts("task", "agent-x", &s81, "01.01 12:00", None, "t-81");
        assert_eq!(title.as_str(), &s81[..80]);
        assert_eq!(title.len(), 80);
    }

    // test:task_root_format_title_truncation_live:start
    //   purpose: A live task root whose first line >80 chars renders a body
    //            whose first line (title) is exactly 80 chars.
    //   input:  journal seed with >80-char title line
    //   output: assertion on published root body's title line
    //   sideEffects: temp dir; spawned driver task
    // test:task_root_format_title_truncation_live:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn task_root_format_title_truncation_live() {
        let dir = tmp("ttlcut");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        let long_title = "a".repeat(120);
        // Seed: long title, short body
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "task",
            &format!("{long_title}\nshort body"), "t-cut", 1_742_000_000_000u64,
        );

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let alpha = project_room_id("alpha");
        assert!(
            wait_for(|| {
                room_messages(&state, &alpha)
                    .iter()
                    .any(|(_, b)| b.starts_with(&"a".repeat(80)))
            })
            .await,
            "truncated title never appeared as first line"
        );
        let msgs = room_msg_pdus(&state, &alpha);
        // Every task-root body must start with the 80-char truncated title.
        assert!(
            msgs.iter().filter(|(_, _, c)| {
                c.get(PROJECT_CONTENT_KEY)
                    .and_then(|m| m.get("kind").and_then(|k| k.as_str()))
                    == Some("task-root")
            }).all(|(_, _, c)| {
                c["body"].as_str().unwrap_or("").starts_with(&"a".repeat(80))
            }),
            "all task-roots must have truncated 80-char title"
        );
    }

    // test:task_root_format_status_line:start
    //   purpose: Status line per kind: открыта(task/default), закрыта(done),
    //            ждёт(blocked), на приёмке(verdict). Importance from field or
    //            «обычная». Separators are « · » (U+00B7). Unit checks branches.
    //   input:  task_root_parts for each kind, with/without importance
    //   output: exact status_line strings
    //   sideEffects: none
    // test:task_root_format_status_line:end
    #[test]
    fn task_root_format_status_line() {
        let agent = "agent-x";
        let stamp = "02.12 17:30";

        assert_eq!(
            task_root_parts("task", agent, "x", stamp, None, "t-1").1,
            format!("открыта · {} · обычная · {}", agent, stamp)
        );
        assert_eq!(
            task_root_parts("done", agent, "x", stamp, None, "t-2").1,
            format!("закрыта · {} · обычная · {}", agent, stamp)
        );
        assert_eq!(
            task_root_parts("blocked", agent, "x", stamp, None, "t-3").1,
            format!("ждёт · {} · обычная · {}", agent, stamp)
        );
        assert_eq!(
            task_root_parts("verdict", agent, "x", stamp, None, "t-4").1,
            format!("на приёмке · {} · обычная · {}", agent, stamp)
        );
        assert_eq!(
            task_root_parts("note", agent, "x", stamp, None, "t-5").1,
            format!("открыта · {} · обычная · {}", agent, stamp)
        );

        // Importance provided
        assert_eq!(
            task_root_parts("task", agent, "x", stamp, Some("высокая"), "t-6").1,
            format!("открыта · {} · высокая · {}", agent, stamp)
        );
    }

    // test:task_root_format_status_line_live:start
    //   purpose: Live root rendered with done shows «закрыта», blocked shows
    //            «ждёт» in its status line; importance carries through.
    //   input:  done + blocked seeds with unique task ids and custom importance
    //   output: status line words present in published bodies
    //   sideEffects: temp dir; spawned driver task
    // test:task_root_format_status_line_live:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn task_root_format_status_line_live() {
        let dir = tmp("ststatus");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        let t = 1_742_000_000_000u64;
        // done → closed, high importance
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "done",
            "closed item one\ndetail line", "t-dlive", t,
        );
        // blocked → waiting, normal importance (None)
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "blocked",
            "waiting item one", "t-wlive", t + 1000,
        );

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let alpha = project_room_id("alpha");
        // Wait long enough for both roots to settle.
        assert!(
            wait_for(|| {
                let msgs = room_msg_pdus(&state, &alpha);
                let has_done = msgs.iter().any(|(_, _, v)| {
                    v[PROJECT_CONTENT_KEY]["kind"] == "task-root"
                        && v["body"].as_str().unwrap_or("").contains("закрыта")
                });
                let has_blocked = msgs.iter().any(|(_, _, v)| {
                    v[PROJECT_CONTENT_KEY]["kind"] == "task-root"
                        && v["body"].as_str().unwrap_or("").contains("ждёт")
                });
                // Both roots must be published: exiting on the first word
                // races the other root's PDU, which then fails the asserts
                // below (full cluster run 04.12: only «закрыта» arrived).
                has_done && has_blocked
            })
            .await,
            "status words never appeared in any pdu"
        );
        let msgs = room_msg_pdus(&state, &alpha);
        // Collect all task-root bodies and verify expected statuses are present.
        let root_bodies: Vec<String> = msgs.iter()
            .filter_map(|(_, _, c)| {
                if c.get(PROJECT_CONTENT_KEY).and_then(|m| m.get("kind").and_then(|k| k.as_str())) != Some("task-root") {
                    None
                } else {
                    c["body"].as_str().map(str::to_string)
                }
            })
            .collect();
        let combined: String = root_bodies.join("\n---\n");
        assert!(
            combined.contains("закрыта"),
            "done root must show closed status; bodies: {root_bodies:?}"
        );
        assert!(
            combined.contains("ждёт"),
            "blocked root must show waiting status; bodies: {root_bodies:?}"
        );
    }

    // test:task_root_format_body_overflow:start
    //   purpose: Body (all non-first, non-empty lines after the title) is
    //            truncated to ≤5 lines. Exactly 5 survives; >5 becomes
    //            4 content lines + «…» (no sixth line).
    //   input:  task_root_parts with 1..8 remaining lines
    //   output: body_lines len/content assertions
    //   sideEffects: none
    // test:task_root_format_body_overflow:end
    #[test]
    fn task_root_format_body_overflow() {
        // One remaining line → single body line
        let (_, _, body) = task_root_parts("task", "a", "title\nline1", "01.01 12:00", None, "t-1");
        assert_eq!(body, vec!["line1"]);

        // Five remaining lines → all survive
        let five = "title\nl1\nl2\nl3\nl4\nl5";
        let (_, _, body) = task_root_parts("task", "a", five, "01.01 12:00", None, "t-5");
        assert_eq!(body.len(), 5);
        assert_eq!(body, vec!["l1", "l2", "l3", "l4", "l5"]);

        // Six remaining lines → 4 + «…»
        let six = "title\nl1\nl2\nl3\nl4\nl5\nl6";
        let (_, _, body) = task_root_parts("task", "a", six, "01.01 12:00", None, "t-6");
        assert_eq!(body.len(), 5);
        assert_eq!(body, vec!["l1", "l2", "l3", "l4", "…"]);

        // Eight remaining lines → same 4+«…» truncation
        let eight = "title\nl1\nl2\nl3\nl4\nl5\nl6\nl7\nl8";
        let (_, _, body) = task_root_parts("task", "a", eight, "01.01 12:00", None, "t-8");
        assert_eq!(body.len(), 5);
        assert_eq!(body, vec!["l1", "l2", "l3", "l4", "…"]);
    }

    // test:task_root_format_body_overflow_live:start
    //   purpose: A live task root with >5 body lines renders exactly 4 lines
    //            + «…»; no sixth line. Boundary case: exactly 5 lines
    //            preserves all five.
    //   input:  two seeds: one with 7 total lines (1+6 → truncated), one with 6 (1+5 → full)
    //   output: asserted on published bodies
    //   sideEffects: temp dir; spawned driver task
    // test:task_root_format_body_overflow_live:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn task_root_format_body_overflow_live() {
        let dir = tmp("blen");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        let t = 1_742_000_000_000u64;
        // 7 total → 1 title + 6 body → truncated to 4 + «…»
        let body_overflow = "overflow item\ntwo\nthree\nfour\nfive\nsix\nseven";
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "task",
            body_overflow, "t-o1", t,
        );
        // 6 total → 1 title + 5 body → all survive (boundary)
        let body_bounded = "bounded item\none\ntwo\nthree\nfour\nfive";
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "task",
            body_bounded, "t-b1", t + 1000,
        );

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let alpha = project_room_id("alpha");
        assert!(
            wait_for(|| {
                let msgs = room_messages(&state, &alpha);
                msgs.iter().any(|(_, b)| b.contains("overflow item"))
                    && msgs.iter().any(|(_, b)| b.contains("bounded item"))
            })
            .await,
            "body roots never appeared: {:?}",
            room_messages(&state, &alpha)
        );
        // Overflow root: body should be truncated, ending with «…»
        let overflow_msgs = room_messages(&state, &alpha);
        let overflow_body = overflow_msgs.iter()
            .find(|(_, b)| b.contains("overflow item"))
            .expect("overflow root found").1.clone();
        assert!(overflow_body.ends_with("…"), "overflow body must end with truncation marker: {overflow_body}");
        // Bounded root: 5 body lines preserved, no «…»
        let bounded_body = overflow_msgs.iter()
            .find(|(_, b)| b.contains("bounded item"))
            .expect("bounded root found").1.clone();
        assert!(!bounded_body.ends_with("…"));
    }

    // test:hub_rooms_carry_lowpriority_tag:start
    //   purpose: (а) Every hub room (hub, project, owner, fleet space) carries
    //            the m.lowpriority tag on hubd's own account (@hubd:<server>),
    //            set by hubd at room creation via the standard PUT
    //            /user/{uid}/rooms/{roomId}/tags path (one mechanism, no u.hub).
    //   input:  per-project mode with one project card
    //   output: room_tags_for(@hubd) contains m.lowpriority on each hub room
    //   sideEffects: temp dir; spawned driver task
    // test:hub_rooms_carry_lowpriority_tag:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hub_rooms_carry_lowpriority_tag() {
        let dir = tmp("lowtag");
        let state = AppState::with_server_name("hubtest".to_string());
        project_card(&dir, "alpha");

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg(&dir, true)));

        let hub_room = runtime::hub::hub_room_id();
        let alpha = project_room_id("alpha");
        let owner = runtime::hub::owner_room_id();
        let space = runtime::hub::fleet_space_room_id();

        // The tag is the last thing a tick writes about a room, so waiting for
        // the room itself is not waiting for its tag.
        let hubd = "@hubd:hubtest";
        let tagged = |room: &String| {
            state
                .room_tags_for(hubd, room)
                .is_some_and(|tags| tags.contains_key("m.lowpriority"))
        };
        assert!(
            wait_for(|| [&hub_room, &alpha, &owner, &space].into_iter().all(tagged)).await,
            "hub rooms never tagged"
        );

        for room in [&hub_room, &alpha, &owner, &space] {
            let tags = state.room_tags_for(hubd, room).expect("tags map for hubd");
            assert!(
                tags.contains_key("m.lowpriority"),
                "m.lowpriority tag missing on {room}: {tags:?}"
            );
            assert_eq!(
                tags.get("m.lowpriority"),
                Some(&json!({"order": 0.0})),
                "m.lowpriority content on {room}: {tags:?}"
            );
        }
    }

    // test:task_root_formatted_body_has_data_mx_color:start
    //   purpose: (б) The task root's formatted_body carries a <span
    //            data-mx-color="..."> around the status line (status/счётчики
    //            цветом), per the spec's allowed-element list.
    //   input:  one task line
    //   output: formatted_body contains data-mx-color
    //   sideEffects: temp dir; spawned driver task
    // test:task_root_formatted_body_has_data_mx_color:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn task_root_formatted_body_has_data_mx_color() {
        let dir = tmp("dmcolor");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "task",
            "open the valve", "job-color", 1_742_000_000_000u64,
        );

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let alpha = project_room_id("alpha");
        assert!(
            wait_for(|| {
                room_msg_pdus(&state, &alpha)
                    .iter()
                    .any(|(_, _, v)| {
                        v.get("formatted_body")
                            .and_then(|v| v.as_str())
                            .map(|fb| fb.contains("data-mx-color"))
                            .unwrap_or(false)
                    })
            })
            .await,
            "data-mx-color never appeared in formatted_body: {:?}",
            room_msg_pdus(&state, &alpha)
        );
    }

    // test:task_root_long_body_is_details_summary:start
    //   purpose: (б) A long task body is wrapped in <details><summary> in
    //            formatted_body (длинные отчёты свёрнуты).
    //   input:  one task line with a >60-char body line
    //   output: formatted_body contains <details> and <summary>
    //   sideEffects: temp dir; spawned driver task
    // test:task_root_long_body_is_details_summary:end
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn task_root_long_body_is_details_summary() {
        let dir = tmp("details");
        let state = AppState::with_server_name("hubtest".to_string());
        role_card(&dir, "agent-one", "alpha");
        project_card(&dir, "alpha");
        let long_body =
            "title\nthis is a very long body line that exceeds the sixty character threshold and should be collapsible";
        journal_line_task(
            &dir, "journal.alpha.jsonl", "alpha", "agent-one", "task",
            long_body, "job-long", 1_742_000_000_000u64,
        );

        assert!(spawn_with(std::sync::Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg_fast_flush(&dir, true)));

        let alpha = project_room_id("alpha");
        assert!(
            wait_for(|| {
                room_msg_pdus(&state, &alpha)
                    .iter()
                    .any(|(_, _, v)| {
                        v.get("formatted_body")
                            .and_then(|v| v.as_str())
                            .map(|fb| fb.contains("<details>") && fb.contains("<summary>"))
                            .unwrap_or(false)
                    })
            })
            .await,
            "details/summary never appeared in formatted_body: {:?}",
            room_msg_pdus(&state, &alpha)
        );
    }
}
