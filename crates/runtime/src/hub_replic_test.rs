// START_AI_HEADER
// MODULE: crates/runtime/src/hub_replic_test.rs
// PURPOSE: Operator-decision append (own switch MATRIX_HS_HUB_DECISIONS,
//          default off — NOT materialise, NOT behind MATRIX_HS_HUBD_READONLY):
//          an operator's ✅/❌ reaction on a hub card/task record of a project
//          room files one `decision: yes|no ref=… from=…` line into this node's
//          journal.<node>.jsonl on an ingest tick; a non-operator's reaction
//          and an unset switch file nothing. Single-node harness over TestHub
//          (style after the concurrent-edits loopback test: tmp dir, wait_for
//          polling, spawn_with with an explicit config).
// DEPENDENCIES: runtime::hub::{spawn_with, HubReplicConfig, TestHub, HubHost,
//               hub_room_id, project_room_id}, tokio, serde_json
// END_AI_HEADER

#[cfg(test)]
mod tests {
    use crate::hub::{
        decode_hub_event, hub_room_id, materialise_for_test, project_room_id, sha256_hex,
        spawn_with, HubHost, HubReplicConfig, StateEvent as HubStateEvent, TestHub,
        HUB_CONTENT_KEY,
    };
    use serde_json::{json, Value};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;

    // tmp:start
    //   purpose: Fresh temp hub dir with an empty .mxstate beside it, one per
    //            test tag so the three cases never share a directory.
    //   input:  test tag
    //   output: the directory path
    //   sideEffects: removes any previous dir with the same name
    // tmp:end
    fn tmp(tag: &str) -> test_dir::TestDir {
        let d = test_dir::TestDir::new(format!("mhs_hubdec_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join(".mxstate")).unwrap();
        d
    }

    // wait_for:start
    //   purpose: Poll a closure until true or ~16 s elapse (the same retry
    //            discipline the loopback tests use for mesh convergence).
    //   input:  predicate
    //   output: bool — final predicate value
    //   sideEffects: none beyond sleeping
    // wait_for:end
    async fn wait_for(mut pred: impl FnMut() -> bool) -> bool {
        for _ in 0..80 {
            if pred() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        pred()
    }

    // file_has:start
    //   purpose: Does the file exist and contain the marker?
    //   input:  path, marker
    //   output: bool
    //   sideEffects: none
    // file_has:end
    fn file_has(p: &Path, marker: &str) -> bool {
        std::fs::read_to_string(p)
            .map(|s| s.contains(marker))
            .unwrap_or(false)
    }

    // room_has_body:start
    //   purpose: Does any timeline event of the room carry the marker, in its
    //            message body or anywhere in its content (a typed journal
    //            event has no body: the marker rides the structured payload
    //            and the raw carrier)? Used as the liveness control: the
    //            control line is shipped by the journal ingest, which runs
    //            AFTER the decision scan in the same tick, so its arrival
    //            proves the scan already saw the room.
    //   input:  hub, room id, marker
    //   output: bool
    //   sideEffects: none
    // room_has_body:end
    fn room_has_body(hub: &TestHub, room: &str, marker: &str) -> bool {
        hub.room_events(room).iter().any(|ev| {
            let ev: Value = serde_json::from_slice(ev).unwrap_or(Value::Null);
            ev.get("content").is_some_and(|c| c.to_string().contains(marker))
        })
    }

    // cfg:start
    //   purpose: Driver config over the temp dir. `decisions` is the feature
    //            switch under test; `readonly: true` on every case proves the
    //            decision path runs behind its OWN flag and not behind
    //            MATRIX_HS_HUBD_READONLY (materialise is the readonly-gated
    //            half, this path deliberately is not).
    //   input:  hub dir, decisions switch, operator mxids
    //   output: HubReplicConfig
    //   sideEffects: none
    // cfg:end
    fn cfg(dir: &Path, decisions: bool, operators: &[&str]) -> HubReplicConfig {
        HubReplicConfig {
            hub_dir: dir.to_path_buf(),
            node: "hubtest".to_string(),
            poll_ms: 50,
            state_dir: dir.join(".mxstate"),
            readonly: true,
            per_project: false,
            send_cmd: None,
            owner_mxid: None,
            owner_name: None,
            notice_gap_ms: 60_000,
            notice_clock: Default::default(),
            operators: operators.iter().map(|s| s.to_string()).collect(),
            keep: Default::default(),
            decisions,
        }
    }

    // seed_task:start
    //   purpose: One project room holding one hub task record — an
    //            m.room.message carrying the hub content key, i.e. a card/task
    //            event rather than plain chat.
    //   input:  hub
    //   output: (room id, the record's event id)
    //   sideEffects: inserts one PDU into the hub's room log
    // seed_task:end
    async fn seed_task(hub: &TestHub) -> (String, String) {
        let room = project_room_id("alpha");
        let target = hub
            .insert_event(
                &room,
                "@agent:hubtest",
                "m.room.message",
                serde_json::to_vec(&json!({
                    "msgtype": "m.text",
                    "body": "task one",
                    "net.hubd.hub": {
                        "kind": "task-root",
                        "project": "alpha",
                        "task": "t-1",
                        "version": 0,
                    },
                }))
                .unwrap(),
                b"{}".to_vec(),
                None,
            )
            .await
            .expect("insert task record");
        (room, target)
    }

    // react:start
    //   purpose: One m.reaction from `sender` on `target` with the emoji `key`.
    //   input:  hub, room id, sender mxid, target event id, emoji
    //   output: none
    //   sideEffects: inserts one PDU into the hub's room log
    // react:end
    async fn react(hub: &TestHub, room: &str, sender: &str, target: &str, key: &str) {
        hub.insert_event(
            room,
            sender,
            "m.reaction",
            serde_json::to_vec(&json!({
                "m.relates_to": {
                    "rel_type": "m.reference",
                    "event_id": target,
                    "key": key,
                },
            }))
            .unwrap(),
            b"{}".to_vec(),
            None,
        )
        .await
        .expect("insert reaction");
    }

    // reply:start
    //   purpose: One plain agent m.text reply in a project room — chat, not a
    //            hub record (no net.hubd.hub / net.hubd.queue bag), locally
    //            signed by the test node exactly like the CS-API send path.
    //   input:  hub, room id, sender mxid, body text
    //   output: the inserted event id
    //   sideEffects: inserts one PDU into the hub's room log
    // reply:end
    async fn reply(hub: &TestHub, room: &str, sender: &str, body: &str) -> String {
        hub.insert_event(
            room,
            sender,
            "m.room.message",
            serde_json::to_vec(&json!({
                "msgtype": "m.text",
                "body": body,
            }))
            .unwrap(),
            b"{}".to_vec(),
            None,
        )
        .await
        .expect("insert reply")
    }

    // write_control:start
    //   purpose: A journal line the driver ships on its next tick. Its arrival
    //            in the hub room proves a full tick ran past the decision
    //            scan — the negative cases need that liveness proof.
    //   input:  hub dir
    //   output: none
    //   sideEffects: creates journal.hubtest.jsonl
    // write_control:end
    fn write_control(dir: &Path) {
        std::fs::write(
            dir.join("journal.hubtest.jsonl"),
            "{\"ts\":\"2026-08-26 12:00\",\"kind\":\"note\",\"text\":\"tick-ctl\"}\n",
        )
        .unwrap();
    }

    // test:hub_replic_operator_decision_appended:start
    //   purpose: An operator's ✅ on a hub task record of a project room files
    //            `decision: yes ref=<target> from=<operator>` into this node's
    //            journal on an ingest tick. Runs with readonly on, so it also
    //            pins that the path sits behind MATRIX_HS_HUB_DECISIONS alone.
    //   input:  one project room: a task record + an operator ✅ on it
    //   output: journal.hubtest.jsonl holds the decision line
    //   sideEffects: temp hub dir; one spawned driver
    // test:hub_replic_operator_decision_appended:end
    #[tokio::test]
    async fn hub_replic_operator_decision_appended() {
        let dir = tmp("yes");
        let hub = TestHub::new("hubtest");
        let (room, target) = seed_task(&hub).await;
        react(&hub, &room, "@op:hubtest", &target, "✅").await;

        spawn_with(Arc::new(hub.clone()), cfg(&dir, true, &["@op:hubtest"]));

        let journal = dir.join("journal.hubtest.jsonl");
        assert!(
            wait_for(|| {
                file_has(&journal, &format!("decision: yes ref={target} from=@op:hubtest"))
            })
            .await,
            "operator ✅ on a task record must file `decision: yes ref={target} from=@op:hubtest` into journal.hubtest.jsonl"
        );
    }

    // test:hub_replic_decision_on_a_sealed_hub:start
    //   purpose: A read-only node seals its hub; with the owner switch on the
    //            decision line still lands, and it is the only file written.
    //   input:  one project room: a task record + an operator's mark on it
    //   output: the hub holds journal.hubtest.jsonl and nothing new beside it
    //   sideEffects: temp hub and state dirs; one spawned driver
    // test:hub_replic_decision_on_a_sealed_hub:end
    #[tokio::test]
    async fn hub_replic_decision_on_a_sealed_hub() {
        let dir = tmp("sealed");
        let hub = TestHub::new("hubtest");
        let (room, target) = seed_task(&hub).await;
        react(&hub, &room, "@op:hubtest", &target, "✅").await;
        let mut config = cfg(&dir, true, &["@op:hubtest"]);
        config.state_dir = dir.with_extension("state");
        crate::hub_write::seal(&dir);
        let before = std::fs::read_dir(&dir).unwrap().count();

        spawn_with(Arc::new(hub.clone()), config);

        let journal = dir.join("journal.hubtest.jsonl");
        assert!(
            wait_for(|| file_has(&journal, &format!("decision: yes ref={target}"))).await,
            "the owner's record must pass the seal"
        );
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), before + 1);
    }

    // test:hub_replic_operator_decision_no_verdict:start
    //   purpose: An operator's ❌ on the same shape of target files the `no`
    //            verdict — the emoji maps to the verdict half of the format.
    //   input:  one project room: a task record + an operator ❌ on it
    //   output: journal.hubtest.jsonl holds the decision: no line
    //   sideEffects: temp hub dir; one spawned driver
    // test:hub_replic_operator_decision_no_verdict:end
    #[tokio::test]
    async fn hub_replic_operator_decision_no_verdict() {
        let dir = tmp("no");
        let hub = TestHub::new("hubtest");
        let (room, target) = seed_task(&hub).await;
        react(&hub, &room, "@op:hubtest", &target, "❌").await;

        spawn_with(Arc::new(hub.clone()), cfg(&dir, true, &["@op:hubtest"]));

        let journal = dir.join("journal.hubtest.jsonl");
        assert!(
            wait_for(|| {
                file_has(&journal, &format!("decision: no ref={target} from=@op:hubtest"))
            })
            .await,
            "operator ❌ on a task record must file `decision: no ref={target} from=@op:hubtest` into journal.hubtest.jsonl"
        );
    }

    // test:hub_replic_non_operator_decision_ignored:start
    //   purpose: A reaction from a sender outside the operator list files
    //            nothing — the ACL is the operator list. Liveness: the control
    //            journal line reaches the hub room only after the decision
    //            scan ran in the same tick, so the scan did see the reaction.
    //   input:  one project room: a task record + a stranger's ✅ on it
    //   output: no `decision:` line anywhere in the journal
    //   sideEffects: temp hub dir; one spawned driver
    // test:hub_replic_non_operator_decision_ignored:end
    #[tokio::test]
    async fn hub_replic_non_operator_decision_ignored() {
        let dir = tmp("stranger");
        let hub = TestHub::new("hubtest");
        let (room, target) = seed_task(&hub).await;
        react(&hub, &room, "@stranger:hubtest", &target, "✅").await;
        write_control(&dir);

        spawn_with(Arc::new(hub.clone()), cfg(&dir, true, &["@op:hubtest"]));

        assert!(
            wait_for(|| room_has_body(&hub, &hub_room_id(), "tick-ctl")).await,
            "driver must tick: the control journal line has to reach the hub room"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;

        let journal = dir.join("journal.hubtest.jsonl");
        assert!(
            !file_has(&journal, "decision:"),
            "a reaction from a non-operator must not file a decision line"
        );
    }

    // test:hub_replic_decision_switch_off_ignored:start
    //   purpose: With MATRIX_HS_HUB_DECISIONS unset (decisions: false) even an
    //            operator's ✅ files nothing — the default is off. Same control
    //            line as the ACL case for the liveness proof.
    //   input:  one project room: a task record + an operator ✅ on it, switch off
    //   output: no `decision:` line anywhere in the journal
    //   sideEffects: temp hub dir; one spawned driver
    // test:hub_replic_decision_switch_off_ignored:end
    #[tokio::test]
    async fn hub_replic_decision_switch_off_ignored() {
        let dir = tmp("off");
        let hub = TestHub::new("hubtest");
        let (room, target) = seed_task(&hub).await;
        react(&hub, &room, "@op:hubtest", &target, "✅").await;
        write_control(&dir);

        spawn_with(Arc::new(hub.clone()), cfg(&dir, false, &["@op:hubtest"]));

        assert!(
            wait_for(|| room_has_body(&hub, &hub_room_id(), "tick-ctl")).await,
            "driver must tick: the control journal line has to reach the hub room"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;

        let journal = dir.join("journal.hubtest.jsonl");
        assert!(
            !file_has(&journal, "decision:"),
            "with the decision switch off an operator reaction must not file a decision line"
        );
    }

    // test:hub_replic_agent_reply_filed_with_signature:start
    //   purpose: A role agent's signed m.text answer in a project room is filed
    //            into this node's journal on an ingest tick as one
    //            `reply: from=<mxid> sig=<origin> room=<room> text=<body>` line
    //            carrying the sender's verified signature (the locally signed
    //            mx- origin), behind the same C2 write switch as decisions.
    //   input:  one project room with an operator agent's plain text reply
    //   output: journal.hubtest.jsonl holds exactly the one signed reply line
    //   sideEffects: temp hub dir; one spawned driver
    // test:hub_replic_agent_reply_filed_with_signature:end
    #[tokio::test]
    async fn hub_replic_agent_reply_filed_with_signature() {
        let dir = tmp("reply");
        let hub = TestHub::new("hubtest");
        let room = project_room_id("alpha");
        reply(&hub, &room, "@agent:hubtest", "role answer one").await;

        spawn_with(Arc::new(hub.clone()), cfg(&dir, true, &["@agent:hubtest"]));

        let journal = dir.join("journal.hubtest.jsonl");
        let marker = "reply: from=@agent:hubtest sig=mx-hubtest";
        assert!(
            wait_for(|| file_has(&journal, marker)).await,
            "a signed agent reply must file a journal line carrying {marker:?} and its body"
        );
        let text = std::fs::read_to_string(&journal).unwrap_or_default();
        let reply_lines = text.lines().filter(|l| l.starts_with("reply:")).count();
        assert_eq!(reply_lines, 1, "exactly one reply line, journal:\n{text}");
        assert!(text.contains("text=role answer one"), "reply keeps the body: {text}");
        assert!(
            text.contains("room=!hub-alpha:hubd"),
            "reply names the project room: {text}"
        );
    }

    // test:hub_replic_reply_and_decision_counts:start
    //   purpose: The C2 room→journal mapping in one pass over a task root: an
    //            operator ✅ files exactly one decision line and the agent's
    //            signed reply files exactly one reply line — the task root and
    //            the reaction decision together, counts by name (1 decision,
    //            1 reply), and the two seen cursors each record the one filed
    //            event id. The hub-keyed task root is chat-echo guard material
    //            and is never re-filed as a reply.
    //   input:  one project room: a task record, an operator ✅ on it, an agent reply
    //   output: journal has one decision: yes and one reply: line; seen files 1 id each
    //   sideEffects: temp hub dir; one spawned driver
    // test:hub_replic_reply_and_decision_counts:end
    #[tokio::test]
    async fn hub_replic_reply_and_decision_counts() {
        let dir = tmp("counts");
        let hub = TestHub::new("hubtest");
        let (room, target) = seed_task(&hub).await;
        react(&hub, &room, "@op:hubtest", &target, "✅").await;
        reply(&hub, &room, "@agent:hubtest", "done in room").await;

        spawn_with(
            Arc::new(hub.clone()),
            cfg(&dir, true, &["@op:hubtest", "@agent:hubtest"]),
        );

        let journal = dir.join("journal.hubtest.jsonl");
        assert!(
            wait_for(|| {
                file_has(&journal, &format!("decision: yes ref={target}"))
                    && file_has(&journal, "reply: from=@agent:hubtest")
            })
            .await,
            "both the reaction decision on the task root and the agent reply must reach the journal"
        );

        let text = std::fs::read_to_string(&journal).unwrap_or_default();
        let decisions = text.lines().filter(|l| l.starts_with("decision:")).count();
        let replies = text.lines().filter(|l| l.starts_with("reply:")).count();
        assert_eq!(decisions, 1, "one decision line, journal:\n{text}");
        assert_eq!(
            replies, 1,
            "one reply line (hub-keyed task root echo not re-filed), journal:\n{text}"
        );
        assert!(text.contains("from=@op:hubtest"), "decision names the reactor: {text}");
        assert!(text.contains("sig=mx-hubtest"), "reply carries the signature: {text}");

        let seen_ok = wait_for(|| {
            let d = std::fs::read_to_string(dir.join(".mxstate/hubrep-decisions.seen"))
                .unwrap_or_default();
            let r = std::fs::read_to_string(dir.join(".mxstate/hubrep-replies.seen"))
                .unwrap_or_default();
            d.lines().filter(|l| !l.trim().is_empty()).count() == 1
                && r.lines().filter(|l| !l.trim().is_empty()).count() == 1
        })
        .await;
        assert!(seen_ok, "each seen cursor must record exactly one filed event id");
    }

    // seed_section_state:start
    //   purpose: One typed section state event in the hub room, as a peer
    //            would have published it, at the given version and origin ts.
    //   input:  hub, card path, heading, body, event id, version, origin ts
    //   output: none
    //   sideEffects: applies one state event on the test host
    // seed_section_state:end
    fn seed_section_state(
        hub: &TestHub,
        path: &str,
        heading: &str,
        body: &str,
        id: &str,
        version: u64,
        ts: u64,
    ) {
        hub.apply_state_event(HubStateEvent {
            event_type: "net.hubd.card".to_string(),
            state_key: heading.to_string(),
            sender: "@hubd:hubtest".to_string(),
            content: serde_json::to_vec(&json!({
                HUB_CONTENT_KEY: {
                    "kind": "section",
                    "path": path,
                    "section": heading,
                    "version": version,
                    "order": 0,
                    "gone": false,
                    "base": "",
                    "hash": "",
                    "fallback_text": "digest",
                    "body": body,
                }
            }))
            .unwrap(),
            event_id: id.to_string(),
            room_id: hub_room_id(),
            origin_server_ts: ts,
        })
        .expect("seed section state");
    }

    // seed_timeline_event:start
    //   purpose: One non-hub PDU in the hub room, so materialise has a room log
    //            (and, with no cursor, takes the REBUILD branch instead of the
    //            state-only shortcut).
    //   input:  hub
    //   output: none
    //   sideEffects: inserts one PDU into the hub room log
    // seed_timeline_event:end
    async fn seed_timeline_event(hub: &TestHub) {
        hub.insert_event(
            &hub_room_id(),
            "@hubd:hubtest",
            "m.room.message",
            b"{}".to_vec(),
            b"{}".to_vec(),
            None,
        )
        .await
        .expect("seed timeline event");
    }

    // test:rebuild_applies_state_to_a_fresh_card:start
    //   purpose: A rebuild (no cursor, non-empty room log) materialises typed
    //            section state onto a card that does not exist locally yet.
    //   input:  room has one timeline event and one section state; disk has no card
    //   output: the card file carries the published body
    //   sideEffects: temp hub dir; one materialise call
    // test:rebuild_applies_state_to_a_fresh_card:end
    #[tokio::test]
    async fn rebuild_applies_state_to_a_fresh_card() {
        let dir = tmp("rebuild_apply");
        std::fs::create_dir_all(dir.join("projects")).unwrap();
        let hub = TestHub::new("hubtest");
        seed_timeline_event(&hub).await;
        seed_section_state(
            &hub,
            "projects/demo.md",
            "## Digest",
            "published text",
            "$s1",
            1,
            1,
        );
        let mut c = cfg(&dir, false, &[]);
        c.readonly = false;
        materialise_for_test(&hub, &c).await;
        let text = std::fs::read_to_string(dir.join("projects/demo.md")).unwrap();
        assert!(
            text.contains("published text"),
            "state must materialise on a fresh card: {text:?}"
        );
    }

    // test:rebuild_keeps_unpublished_local_section:start
    //   purpose: A rebuild must not overwrite a local run that differs from its
    //            register with the last published state: the state event
    //            updates the register (so the next ingest ships the edit as a
    //            newer version), the local text stays on disk.
    //   input:  synced card then a local edit; room state holds a newer body
    //   output: assertions on the card and the persisted registers
    //   sideEffects: temp hub dir; two materialise calls
    // test:rebuild_keeps_unpublished_local_section:end
    #[tokio::test]
    async fn rebuild_keeps_unpublished_local_section() {
        let dir = tmp("rebuild_guard");
        std::fs::create_dir_all(dir.join("projects")).unwrap();
        let hub = TestHub::new("hubtest");
        let mut c = cfg(&dir, false, &[]);
        c.readonly = false;
        // First sync: the published run becomes the register.
        seed_section_state(
            &hub,
            "projects/demo.md",
            "## Digest",
            "published text",
            "$s1",
            1,
            1,
        );
        materialise_for_test(&hub, &c).await;
        // An unpublished local edit on top of it, then a peer's newer state
        // and a rebuild (cursor lost: the next pass folds the whole room).
        std::fs::write(dir.join("projects/demo.md"), "## Digest\n\nlocal edit\n").unwrap();
        seed_section_state(
            &hub,
            "projects/demo.md",
            "## Digest",
            "peer text",
            "$s2",
            2,
            2,
        );
        let _ = std::fs::remove_file(dir.join(".mxstate/hubrep-cursor"));
        materialise_for_test(&hub, &c).await;
        let text = std::fs::read_to_string(dir.join("projects/demo.md")).unwrap();
        assert!(
            text.contains("local edit"),
            "local run must survive a rebuild: {text:?}"
        );
        assert!(
            !text.contains("peer text"),
            "state must not overwrite the local run: {text:?}"
        );
        let regs: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join(".mxstate/hubrep-sections.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            regs["projects/demo.md"]["## Digest"]["version"].as_u64(),
            Some(2)
        );
        assert_eq!(
            regs["projects/demo.md"]["## Digest"]["event_id"].as_str(),
            Some("$s2")
        );
    }

    // GuardProjection:start
    //   purpose: The minimal hub projection a per-project driver needs in a
    //            unit test: rooms exist under their identity ids, nothing is
    //            dressed. Same behaviour as the projection of hub.rs's own
    //            notice tests, so whichever installs first is harmless.
    //   input:  the RoomSink calls of the ensure pass
    //   output: room ids
    //   sideEffects: ensures room state on the host
    // GuardProjection:end
    struct GuardProjection;
    impl hub_contract::HubProjection for GuardProjection {
        fn ensure_project_room(
            &self,
            sink: &dyn hub_contract::RoomSink,
            slug: &str,
            room_id_override: Option<&str>,
            _server_name: &str,
            domain: &str,
        ) -> String {
            let id = room_id_override
                .map(str::to_string)
                .unwrap_or_else(|| hub_contract::identity::project_room_id(slug, domain));
            sink.ensure_room_state(&id);
            id
        }
        fn ensure_project_avatar(&self, _sink: &dyn hub_contract::RoomSink, _slug: &str, _room_id: &str) {}
        fn ensure_owner_room(&self, sink: &dyn hub_contract::RoomSink, domain: &str) -> String {
            let id = hub_contract::identity::owner_room_id(domain);
            sink.ensure_room_state(&id);
            id
        }
        fn ensure_fleet_space(
            &self,
            sink: &dyn hub_contract::RoomSink,
            _children: &[String],
            _server_name: &str,
            domain: &str,
        ) -> String {
            let id = hub_contract::identity::fleet_space_room_id(domain);
            sink.ensure_room_state(&id);
            id
        }
        fn project_state_events(&self, _slug: &str) -> Vec<crate::hub::StateEvent> {
            Vec::new()
        }
        fn owner_state_events(&self) -> Vec<crate::hub::StateEvent> {
            Vec::new()
        }
        fn space_state_events(&self) -> Vec<crate::hub::StateEvent> {
            Vec::new()
        }
    }

    fn install_guard_projection() {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| crate::hub::install_projection(Box::new(GuardProjection)));
    }

    // cfg_node:start
    //   purpose: Driver config of one node of the two-node guard: the node's
    //            own name, its own hub dir, and the switches the case needs
    //            (per-project so the own journal ships as typed events too).
    //   input:  hub dir, node name, per-project switch, readonly switch
    //   output: HubReplicConfig
    //   sideEffects: none
    // cfg_node:end
    fn cfg_node(dir: &Path, node: &str, per_project: bool, readonly: bool) -> HubReplicConfig {
        HubReplicConfig {
            hub_dir: dir.to_path_buf(),
            node: node.to_string(),
            poll_ms: 50,
            state_dir: dir.join(".mxstate"),
            readonly,
            per_project,
            send_cmd: None,
            owner_mxid: None,
            owner_name: None,
            notice_gap_ms: 60_000,
            notice_clock: Default::default(),
            operators: Vec::new(),
            decisions: false,
            keep: Default::default(),
        }
    }

    // pointer_pairs:start
    //   purpose: Every (mxc uri, sha256) pointer the node's hub room carries,
    //            from its state events and its timeline - exactly the
    //            attachments a peer has to be able to resolve.
    //   input:  hub
    //   output: sorted, deduplicated pairs
    //   sideEffects: none
    // pointer_pairs:end
    fn pointer_pairs(hub: &TestHub) -> Vec<(String, String)> {
        fn walk(v: &Value, out: &mut Vec<(String, String)>) {
            match v {
                Value::Object(m) => {
                    if let (Some(uri), Some(sha)) = (
                        m.get("mxc_uri").and_then(Value::as_str),
                        m.get("sha256").and_then(Value::as_str),
                    ) {
                        out.push((uri.to_string(), sha.to_string()));
                    }
                    for x in m.values() {
                        walk(x, out);
                    }
                }
                Value::Array(a) => a.iter().for_each(|x| walk(x, out)),
                _ => {}
            }
        }
        let mut out = Vec::new();
        for st in hub.room_state(&hub_room_id()) {
            if let Ok(v) = serde_json::from_slice::<Value>(&st.content) {
                walk(&v, &mut out);
            }
        }
        for ev in hub.room_events(&hub_room_id()) {
            if let Ok(v) = serde_json::from_slice::<Value>(&ev) {
                walk(&v, &mut out);
            }
        }
        out.sort();
        out.dedup();
        out
    }

    // test:hub_replic_media_reaches_peer_view:start
    //   purpose: Two nodes on ONE hub room, each with its OWN media store (the
    //            cluster shape: a blob is stored only by the node that put it).
    //            Node A ships an oversized task-log line and an oversized
    //            journal line; both carriers become mxc pointers whose bytes
    //            live on A alone. Peer B, applying the same room, must pull
    //            those bytes over the mesh by mxc and rebuild both lines - the
    //            media reaching B's view, not just the events.
    //   input:  node A: one >64 KiB task line and one >64 KiB journal line
    //   output: B's task and journal files hold both lines; B's media store
    //           answers each pointer with the exact published bytes
    //   sideEffects: two temp dirs; one spawned driver on A
    // test:hub_replic_media_reaches_peer_view:end
    #[tokio::test]
    async fn hub_replic_media_reaches_peer_view() {
        install_guard_projection();
        let dir_a = tmp("media_peer_a");
        let dir_b = tmp("media_peer_b");
        let hub_a = TestHub::new("nodea");
        let hub_b = TestHub::peer_of(&hub_a, "nodeb");
        let task_line = format!(
            r#"{{"ev":"add","id":"media-1","project":"demo","text":"{}"}}"#,
            "task-media ".repeat(6_000)
        );
        let journal_line = format!(
            r#"{{"ts":1742000000000,"project":"demo","agent":"agent-lead","kind":"note","text":"{}"}}"#,
            "journal-media ".repeat(6_000)
        );
        std::fs::write(dir_a.join("tasks.nodea.events.jsonl"), format!("{task_line}\n")).unwrap();
        std::fs::write(dir_a.join("journal.nodea.jsonl"), format!("{journal_line}\n")).unwrap();

        assert!(
            spawn_with(Arc::new(hub_a.clone()), cfg_node(&dir_a, "nodea", true, false)),
            "node A's driver must start"
        );
        // Both carriers are out, each addressing an attachment.
        let want = [sha256_hex(task_line.as_bytes()), sha256_hex(journal_line.as_bytes())];
        assert!(
            wait_for(|| {
                let pairs = pointer_pairs(&hub_a);
                want.iter().all(|w| pairs.iter().any(|(_, s)| s == w))
            })
            .await,
            "node A must publish both oversized lines as pointer carriers: {:?}",
            pointer_pairs(&hub_a)
        );
        let pairs: Vec<(String, String)> = pointer_pairs(&hub_a)
            .into_iter()
            .filter(|(_, s)| want.contains(s))
            .collect();
        assert_eq!(pairs.len(), 2, "one pointer per oversized line: {pairs:?}");
        // The bytes live on A alone: the peer starts empty.
        for (uri, _) in &pairs {
            assert!(hub_a.get_media(uri).is_some(), "A holds {uri}");
            assert!(hub_b.get_media(uri).is_none(), "B must not hold {uri} before the pull");
        }

        materialise_for_test(&hub_b, &cfg_node(&dir_b, "nodeb", true, false)).await;

        let task_text = std::fs::read_to_string(dir_b.join("tasks.nodea.events.jsonl")).unwrap_or_default();
        let journal_text = std::fs::read_to_string(dir_b.join("journal.nodea.jsonl")).unwrap_or_default();
        assert!(
            task_text.contains(&task_line),
            "B's task view must carry the media-backed line, got {} bytes",
            task_text.len()
        );
        assert!(
            journal_text.contains(&journal_line),
            "B's journal view must carry the media-backed line, got {} bytes",
            journal_text.len()
        );
        for (uri, sha) in &pairs {
            let (_, bytes) = hub_b
                .get_media(uri)
                .unwrap_or_else(|| panic!("B must resolve {uri} by mxc"));
            assert_eq!(sha256_hex(&bytes), sha.as_str(), "B's bytes for {uri} are the published ones");
        }
    }

    // test:hub_replic_task_state_round_trip:start
    //   purpose: One task-log line ships as the task's own state event
    //            (state_key = the task id, the latest version in the room
    //            state) and a peer rebuilds the exact line from the room.
    //   input:  node A: one task line in its own event log
    //   output: A's hub room holds net.hubd.card keyed by the task id; B's
    //           task log carries the line
    //   sideEffects: two temp dirs; one spawned driver on A
    // test:hub_replic_task_state_round_trip:end
    #[tokio::test]
    async fn hub_replic_task_state_round_trip() {
        install_guard_projection();
        let dir_a = tmp("task_state_a");
        let dir_b = tmp("task_state_b");
        let hub_a = TestHub::new("nodea");
        let hub_b = TestHub::peer_of(&hub_a, "nodeb");
        let line = r#"{"ev":"add","id":"rt-1","project":"demo","text":"round trip"}"#;
        std::fs::write(dir_a.join("tasks.nodea.events.jsonl"), format!("{line}\n")).unwrap();

        assert!(
            spawn_with(Arc::new(hub_a.clone()), cfg_node(&dir_a, "nodea", true, false)),
            "node A's driver must start"
        );
        assert!(
            wait_for(|| {
                hub_a.room_state(&hub_room_id()).iter().any(|st| {
                    st.event_type == "net.hubd.card"
                        && st.state_key == "rt-1"
                        && serde_json::from_slice::<Value>(&st.content)
                            .map(|c| {
                                c[HUB_CONTENT_KEY]["kind"] == "task"
                                    && c[HUB_CONTENT_KEY]["task"] == "rt-1"
                                    && c[HUB_CONTENT_KEY]["version"].as_u64() == Some(1)
                            })
                            .unwrap_or(false)
                })
            })
            .await,
            "the task must live as its own state event keyed by the task id: {:?}",
            hub_a.room_state(&hub_room_id())
        );

        materialise_for_test(&hub_b, &cfg_node(&dir_b, "nodeb", true, false)).await;
        let text = std::fs::read_to_string(dir_b.join("tasks.nodea.events.jsonl")).unwrap_or_default();
        assert!(text.contains(line), "B's task log must carry the line, got {text:?}");
    }

    // test:hub_replic_task_edit_history:start
    //   purpose: Two edits of ONE task leave the room state at the last version
    //            while the timeline keeps both, and a peer rebuilds the whole
    //            history in order from them.
    //   input:  node A: add + update of the same task in its event log
    //   output: state version 2; timeline versions {1, 2}; B's task log has
    //           both lines
    //   sideEffects: two temp dirs; one spawned driver on A
    // test:hub_replic_task_edit_history:end
    #[tokio::test]
    async fn hub_replic_task_edit_history() {
        install_guard_projection();
        let dir_a = tmp("task_hist_a");
        let dir_b = tmp("task_hist_b");
        let hub_a = TestHub::new("nodea");
        let hub_b = TestHub::peer_of(&hub_a, "nodeb");
        let l1 = r#"{"ev":"add","id":"hist-1","project":"demo","text":"opened"}"#;
        let l2 = r#"{"ev":"update","id":"hist-1","project":"demo","text":"edited"}"#;
        std::fs::write(dir_a.join("tasks.nodea.events.jsonl"), format!("{l1}\n{l2}\n")).unwrap();

        assert!(
            spawn_with(Arc::new(hub_a.clone()), cfg_node(&dir_a, "nodea", true, false)),
            "node A's driver must start"
        );
        let edit_versions = || -> Vec<u64> {
            hub_a
                .room_events(&hub_room_id())
                .iter()
                .filter_map(|ev| {
                    let wrapper: Value = serde_json::from_slice(ev).ok()?;
                    let content = wrapper.get("content")?;
                    let h = decode_hub_event(content)?;
                    (h.kind == "task-edit" && h.task.as_deref() == Some("hist-1"))
                        .then_some(h.version)
                })
                .collect()
        };
        assert!(
            wait_for(|| {
                let state_ok = hub_a.room_state(&hub_room_id()).iter().any(|st| {
                    st.state_key == "hist-1"
                        && serde_json::from_slice::<Value>(&st.content)
                            .map(|c| c[HUB_CONTENT_KEY]["version"].as_u64() == Some(2))
                            .unwrap_or(false)
                });
                let v = edit_versions();
                state_ok && v.contains(&1) && v.contains(&2)
            })
            .await,
            "state holds the last version while the timeline keeps every edit: {:?} all={:?}",
            edit_versions(),
            hub_a.room_events(&hub_room_id()).iter().filter_map(|ev| {
                let wrapper: Value = serde_json::from_slice(ev).ok()?;
                let content = wrapper.get("content")?;
                let h = decode_hub_event(content)?;
                Some((h.kind, h.task, h.version, h.path))
            }).collect::<Vec<_>>()
        );

        materialise_for_test(&hub_b, &cfg_node(&dir_b, "nodeb", true, false)).await;
        let text = std::fs::read_to_string(dir_b.join("tasks.nodea.events.jsonl")).unwrap_or_default();
        assert!(
            text.contains(l1) && text.contains(l2),
            "B rebuilds the whole history from the timeline: {text:?}"
        );
    }

    // test:hub_replic_journal_body_fallback:start
    //   purpose: A journal line ships as a timeline event whose top-level body
    //            (msgtype m.text) is the text a client without rfw renders, the
    //            same string duplicated in the structured fallback_text; the
    //            raw carrier rides beside it.
    //   input:  one journal line in the node's own journal file
    //   output: assertions on the typed journal event
    //   sideEffects: temp dir; one spawned driver
    // test:hub_replic_journal_body_fallback:end
    #[tokio::test]
    async fn hub_replic_journal_body_fallback() {
        install_guard_projection();
        let dir = tmp("journal_body");
        let hub = TestHub::new("hubtest");
        let line = r#"{"ts":1742000000000,"project":"demo","agent":"agent-lead","kind":"note","text":"readable without rfw"}"#;
        std::fs::write(dir.join("journal.hubtest.jsonl"), format!("{line}\n")).unwrap();
        assert!(
            spawn_with(Arc::new(hub.clone()), cfg_node(&dir, "hubtest", true, false)),
            "the driver must start"
        );
        let journal_event = || -> Option<Value> {
            hub.room_events(&hub_room_id()).iter().find_map(|ev| {
                let ev: Value = serde_json::from_slice(ev).ok()?;
                (ev["content"][HUB_CONTENT_KEY]["kind"] == "journal").then_some(ev)
            })
        };
        assert!(
            wait_for(|| journal_event().is_some()).await,
            "no typed journal event in the hub room"
        );
        let ev = journal_event().unwrap();
        let content = &ev["content"];
        assert_eq!(content["msgtype"], "m.text", "a plain client must see a text message: {content}");
        let body = content["body"].as_str().unwrap_or_default();
        assert!(body.contains("readable without rfw"), "body carries the text: {content}");
        assert_eq!(
            body,
            content[HUB_CONTENT_KEY]["fallback_text"].as_str().unwrap_or_default(),
            "the body is duplicated in fallback_text: {content}"
        );
        assert!(
            content["net.hubd.raw"]["line"]
                .as_str()
                .unwrap_or_default()
                .contains("readable without rfw"),
            "the raw carrier rides beside the payload: {content}"
        );
    }

    // test:hub_replic_oversized_journal_pointer_budget:start
    //   purpose: A journal line over the 64 KiB event budget ships as an mxc
    //            pointer carrier inside the budget; the publishing node holds
    //            the bytes (put) and a peer resolves them by mxc (fetch), the
    //            bytes verifying against the pointer's sha256 and size.
    //   input:  node A: one ~80 KiB journal line
    //   output: assertions on the pointer event, the budget and the media
    //   sideEffects: temp dir; one spawned driver on A
    // test:hub_replic_oversized_journal_pointer_budget:end
    #[tokio::test]
    async fn hub_replic_oversized_journal_pointer_budget() {
        install_guard_projection();
        let dir_a = tmp("journal_ptr_a");
        let hub_a = TestHub::new("nodea");
        let hub_b = TestHub::peer_of(&hub_a, "nodeb");
        let line = format!(
            r#"{{"ts":1742000000000,"project":"demo","agent":"agent-lead","kind":"note","text":"{}"}}"#,
            "oversized ".repeat(8_000)
        );
        std::fs::write(dir_a.join("journal.nodea.jsonl"), format!("{line}\n")).unwrap();
        let want = sha256_hex(line.as_bytes());
        assert!(
            spawn_with(Arc::new(hub_a.clone()), cfg_node(&dir_a, "nodea", true, false)),
            "node A's driver must start"
        );
        let pointer_event = || -> Option<Value> {
            hub_a.room_events(&hub_room_id()).iter().find_map(|ev| {
                let ev: Value = serde_json::from_slice(ev).ok()?;
                (ev["content"][HUB_CONTENT_KEY]["kind"] == "journal"
                    && ev["content"]["net.hubd.raw"]["pointer"]["sha256"].as_str() == Some(want.as_str()))
                    .then_some(ev)
            })
        };
        assert!(
            wait_for(|| pointer_event().is_some()).await,
            "an oversized journal line must ship as a pointer carrier"
        );
        let ev = pointer_event().unwrap();
        let content = &ev["content"];
        let len = serde_json::to_vec(content).unwrap().len();
        assert!(len <= 65_536, "event content {len} bytes is over the 64 KiB budget");
        let pointer = &content["net.hubd.raw"]["pointer"];
        assert_eq!(pointer["bytes"].as_u64(), Some(line.len() as u64), "pointer size");
        let uri = pointer["mxc_uri"].as_str().expect("pointer uri");
        // put: the publishing node stored the bytes; fetch: the peer pulls them.
        assert!(hub_a.get_media(uri).is_some(), "A holds {uri}");
        assert!(hub_b.get_media(uri).is_none(), "B must not hold {uri} before the pull");
        let (_, bytes) = hub_b.fetch_media(uri).await.unwrap_or_else(|| panic!("B must resolve {uri}"));
        assert_eq!(sha256_hex(&bytes), want, "the fetched bytes are the published ones");
    }
}
