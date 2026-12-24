// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_project_reply_test.rs
// PURPOSE: Per-project reply path (readonly return half, crates/runtime/src/hub.rs) — one
//          test per claim of the reply contract:
//            - head_role_map reads <hub_dir>/resources/*.md: type: role + rank: head
//              + project: <slug> maps slug → file stem; cards not ranked head, malformed and
//              non-role cards are excluded; missing resources/ yields an empty map;
//            - an operator message in !hub-<project>:hubd reaches the project head
//              role exactly once (`<cmd> <role> <body> --from <localpart>`), cursor
//              recorded before the command runs, repeats deliver nothing;
//            - a non-operator's message is never delivered;
//            - a message carrying a hub content key (eco-loop guard) is never
//              delivered, even from an operator;
//            - a project room without a head card delivers nothing;
//            - no SEND_CMD configured delivers nothing.
//          Runs entirely against temp-dir "hub" copies (never a live hub directory).
// DEPENDENCIES: mrgd::{hub_host::HubState, AppState}, runtime::hub::{...}, serde_json, tokio
// END_AI_HEADER

mod tests {
    use runtime::hub::{
        ensure_project_room, head_role_map, project_room_id, send_project_messages,
        HubReplicConfig,
    };
    use mrgd::{hub_host::HubState, AppState};
    use serde_json::json;
    use std::collections::{HashMap, HashSet};
    use std::path::{Path, PathBuf};

    struct Tmp(test_dir::TestDir);
    impl Tmp {
        fn new(tag: &str) -> Self {
            let dir = test_dir::TestDir::new(format!("mhs_reply_test_{}_{tag}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).expect("tmp dir");
            Self(dir)
        }
    }
    impl Drop for Tmp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    // CONTRACT: Write a hubd-style resource card and return its path.
    fn card(dir: &Path, stem: &str, body: &str) -> PathBuf {
        let p = dir.join("resources").join(format!("{stem}.md"));
        std::fs::create_dir_all(p.parent().unwrap()).expect("resources dir");
        std::fs::write(&p, body).expect("write card");
        p
    }

    const HEAD_CARD: &str = "---\nkind: resource\ntype: role\nstatus: live\nrank: head\nproject: mrgd\n---\n# head\n";
    const OTHER_HEAD_CARD: &str = "---\ntype: role\nrank: head\nproject: beta\n---\n# other head\n";
    const WORKER_CARD: &str = "---\ntype: role\nrank: worker\nproject: mrgd\n---\n# worker\n";
    const NO_FM_CARD: &str = "# just a heading\n- slug: x\n";
    const STANDBY_CARD: &str = "---\nkind: resource\ntype: role\nrank: head\nproject: mrgd\n---\n# standby\n";
    const LIVE_TWO_CARD: &str = "---\nkind: resource\ntype: role\nstatus: live\nrank: head\nproject: mrgd\n---\n# second live\n";

    // head_role_map_reads_frontmatter_only:start
    //   purpose: The map keeps exactly the head cards; everything else is excluded.
    // head_role_map_reads_frontmatter_only:end
    #[test]
    fn head_role_map_reads_frontmatter_only() {
        let tmp = Tmp::new("map");
        card(&tmp.0, "acme-lead", HEAD_CARD);
        card(&tmp.0, "beta-lead", OTHER_HEAD_CARD);
        card(&tmp.0, "some-worker", WORKER_CARD);
        card(&tmp.0, "broken", NO_FM_CARD);
        let m = head_role_map(&tmp.0);
        assert_eq!(m.get("mrgd").map(String::as_str), Some("acme-lead"), "{m:?}");
        assert_eq!(
            m.get("beta").map(String::as_str),
            Some("beta-lead"),
            "{m:?}"
        );
        assert_eq!(m.len(), 2, "{m:?}");

        // No resources/ directory at all: empty map, not an error.
        let empty = Tmp::new("map-empty");
        assert!(head_role_map(&empty.0).is_empty());
    }

    // CONTRACT: Config for the reply tests: readonly per-project with a stub SEND_CMD
    //    that appends its four arguments pipe-separated to a log file next to it.
    fn reply_cfg(tmp: &Path, cmd_log: Option<&Path>) -> HubReplicConfig {
        let send_cmd = cmd_log.map(|log| {
            let script = tmp.join("stub-send.sh");
            std::fs::write(
                &script,
                format!(
                    "#!/bin/sh\nprintf '%s|%s|%s|%s\\n' \"$1\" \"$2\" \"$3\" \"$4\" >> {}\n",
                    log.display()
                ),
            )
            .expect("write stub");
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).expect("chmod");
            vec![script.display().to_string()]
        });
        HubReplicConfig {
            hub_dir: tmp.to_path_buf(),
            node: "replytest".to_string(),
            poll_ms: 50,
            state_dir: tmp.join(".mxstate"),
            readonly: true,
            per_project: true,
            send_cmd,
            owner_mxid: None,
            owner_name: None,
            notice_gap_ms: 60_000,
            notice_clock: Default::default(),
            operators: Vec::new(),
            decisions: false,
            keep: Default::default(),
        }
    }

    // CONTRACT: Insert a locally-signed room message the way the CS-API send route does.
    async fn send_as(state: &std::sync::Arc<AppState>, room: &str, sender: &str, content: serde_json::Value) {
        mrgd::routes::send::insert_pdu(
            state,
            room,
            sender.to_string(),
            "m.room.message".to_string(),
            serde_json::to_vec(&content).unwrap(),
            json!({}),
            None,
        )
        .await
        .expect("insert_pdu");
    }

    fn stub_lines(log: &Path) -> Vec<String> {
        std::fs::read_to_string(log)
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    // reply_delivers_operator_once_to_head_role:start
    //   purpose: Operator message → exactly one stub call with the head role and
    //            --from owner; a second pass over the same room delivers nothing
    //            (cursor); a stranger's message and a hub-keyed operator message
    //            deliver nothing.
    // reply_delivers_operator_once_to_head_role:end
    #[tokio::test]
    async fn reply_delivers_operator_once_to_head_role() {
        let tmp = Tmp::new("deliver");
        card(&tmp.0, "acme-lead", HEAD_CARD);
        let log = tmp.0.join("reply.log");
        let cfg = reply_cfg(&tmp.0, Some(&log));
        let state = AppState::with_server_name("replytest".to_string());
        let hub = HubState::new(state.clone());
        let room = ensure_project_room(&hub, "mrgd", &[]);
        assert_eq!(room, project_room_id("mrgd"));

        let heads = head_role_map(&cfg.hub_dir);
        let mut sent: HashMap<String, HashSet<String>> = HashMap::new();
        let ops = ["@owner:replytest".to_string()];

        // Empty room: baseline pass creates the cursor, sends nothing.
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 0);
        assert!(stub_lines(&log).is_empty());

        // Operator message: delivered once, to the head role, as owner.
        send_as(&state, &room, "@owner:replytest", json!({"msgtype": "m.text", "body": "hello from owner"})).await;
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 1);
        assert_eq!(stub_lines(&log), vec!["acme-lead|hello from owner|--from|owner"]);

        // Same event on the next tick: the cursor holds, nothing re-delivered.
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 0);
        assert_eq!(stub_lines(&log).len(), 1);

        // A non-operator is never delivered — even with a body an operator could have.
        send_as(&state, &room, "@mallory:replytest", json!({"msgtype": "m.text", "body": "stranger"})).await;
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 0);
        assert_eq!(stub_lines(&log).len(), 1);

        // Eco-loop guard: an operator message carrying a hub content key is file
        // material, not chat — never back into the hub.
        send_as(
            &state,
            &room,
            "@owner:replytest",
            json!({"msgtype": "m.text", "body": "loop", "net.hubd.queue": {"origin": "somewhere"}}),
        )
        .await;
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 0);
        assert_eq!(stub_lines(&log).len(), 1);

        // The cursor file exists and holds exactly the one delivered event id.
        let cursor = cfg.state_dir.join("sent-mrgd.ids");
        let ids = std::fs::read_to_string(&cursor).expect("cursor").lines().count();
        assert_eq!(ids, 1, "cursor {}", cursor.display());
    }

    // room_without_head_card_delivers_nothing:start
    //   purpose: A project room whose slug is absent from the head map is never
    //            delivered and never synthesises a role.
    // room_without_head_card_delivers_nothing:end
    #[tokio::test]
    async fn room_without_head_card_delivers_nothing() {
        let tmp = Tmp::new("nomap");
        card(&tmp.0, "acme-lead", HEAD_CARD);
        let log = tmp.0.join("reply.log");
        let cfg = reply_cfg(&tmp.0, Some(&log));
        let state = AppState::with_server_name("replytest".to_string());
        let hub = HubState::new(state.clone());
        let orph = ensure_project_room(&hub, "orph", &[]);
        let mrgd = ensure_project_room(&hub, "mrgd", &[]);
        send_as(&state, &orph, "@owner:replytest", json!({"msgtype": "m.text", "body": "anyone?"})).await;
        send_as(&state, &mrgd, "@owner:replytest", json!({"msgtype": "m.text", "body": "first"})).await;

        let heads = head_role_map(&cfg.hub_dir);
        let mut sent: HashMap<String, HashSet<String>> = HashMap::new();
        let ops = ["@owner:replytest".to_string()];

        // First pass: mrgd records its baseline (nothing sent), orph has no map
        // entry at all — neither delivers.
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 0);
        assert!(stub_lines(&log).is_empty());

        // A new operator message in the no-card room still delivers nothing…
        send_as(&state, &orph, "@owner:replytest", json!({"msgtype": "m.text", "body": "again"})).await;
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 0);
        assert!(stub_lines(&log).is_empty());

        // …while the mapped project delivers in the same pass.
        send_as(&state, &mrgd, "@owner:replytest", json!({"msgtype": "m.text", "body": "mapped"})).await;
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 1);
        assert_eq!(stub_lines(&log), vec!["acme-lead|mapped|--from|owner"]);
    }

    // no_send_cmd_delivers_nothing:start
    //   purpose: READONLY per-project without MATRIX_HS_HUBD_SEND_CMD sends nothing
    //            (one warn line) — the return half is off, not defaulted.
    // no_send_cmd_delivers_nothing:end
    #[tokio::test]
    async fn no_send_cmd_delivers_nothing() {
        let tmp = Tmp::new("nocmd");
        card(&tmp.0, "acme-lead", HEAD_CARD);
        let cfg = reply_cfg(&tmp.0, None);
        let state = AppState::with_server_name("replytest".to_string());
        let hub = HubState::new(state.clone());
        let room = ensure_project_room(&hub, "mrgd", &[]);
        send_as(&state, &room, "@owner:replytest", json!({"msgtype": "m.text", "body": "hi"})).await;

        let heads = head_role_map(&cfg.hub_dir);
        let mut sent: HashMap<String, HashSet<String>> = HashMap::new();
        let ops = ["@owner:replytest".to_string()];
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 0);
        // No cursor is written when there is nowhere to deliver.
        assert!(!cfg.state_dir.join("sent-mrgd.ids").exists());
    }

    // head_role_map_prefers_live_over_standby:start
    //   purpose: A project with a live head and a standby head maps to the live one.
    // head_role_map_prefers_live_over_standby:end
    #[test]
    fn head_role_map_prefers_live_over_standby() {
        let tmp = Tmp::new("live-standby");
        card(&tmp.0, "acme-lead", HEAD_CARD);
        card(&tmp.0, "acme-standby", STANDBY_CARD);
        let m = head_role_map(&tmp.0);
        assert_eq!(m.get("mrgd").map(String::as_str), Some("acme-lead"), "{m:?}");
        assert_eq!(m.len(), 1, "{m:?}");
    }

    // head_role_map_omits_two_live:start
    //   purpose: Two live heads for one project is ambiguous: nothing mapped, fail-closed.
    // head_role_map_omits_two_live:end
    #[test]
    fn head_role_map_omits_two_live() {
        let tmp = Tmp::new("two-live");
        card(&tmp.0, "acme-lead", HEAD_CARD);
        card(&tmp.0, "acme-lead-2", LIVE_TWO_CARD);
        let m = head_role_map(&tmp.0);
        assert!(!m.contains_key("mrgd"), "{m:?}");
    }

    // head_role_map_single_card:start
    //   purpose: A single head card for a project maps straight to it.
    // head_role_map_single_card:end
    #[test]
    fn head_role_map_single_card() {
        let tmp = Tmp::new("single");
        card(&tmp.0, "acme-lead", HEAD_CARD);
        let m = head_role_map(&tmp.0);
        assert_eq!(m.get("mrgd").map(String::as_str), Some("acme-lead"), "{m:?}");
    }

    // reply_delivers_to_live_role_among_duplicates:start
    //   purpose: live+standby → operator message delivered to the live head role.
    // reply_delivers_to_live_role_among_duplicates:end
    #[tokio::test]
    async fn reply_delivers_to_live_role_among_duplicates() {
        let tmp = Tmp::new("dup-deliver");
        card(&tmp.0, "acme-lead", HEAD_CARD);
        card(&tmp.0, "acme-standby", STANDBY_CARD);
        let log = tmp.0.join("reply.log");
        let cfg = reply_cfg(&tmp.0, Some(&log));
        let state = AppState::with_server_name("replytest".to_string());
        let hub = HubState::new(state.clone());
        let room = ensure_project_room(&hub, "mrgd", &[]);
        let heads = head_role_map(&cfg.hub_dir);
        assert_eq!(heads.get("mrgd").map(String::as_str), Some("acme-lead"), "{heads:?}");
        let mut sent: HashMap<String, HashSet<String>> = HashMap::new();
        let ops = ["@owner:replytest".to_string()];
        // Baseline pass: nothing sent yet, cursor records the empty room.
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 0);
        assert!(stub_lines(&log).is_empty());
        // New operator message: delivered once to the live head.
        send_as(&state, &room, "@owner:replytest", json!({"msgtype": "m.text", "body": "hi from owner"})).await;
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 1);
        assert_eq!(stub_lines(&log), vec!["acme-lead|hi from owner|--from|owner"]);
    }

    // reply_silence_when_two_live_heads:start
    //   purpose: live+live → silence (nothing delivered, fail-closed).
    // reply_silence_when_two_live_heads:end
    #[tokio::test]
    async fn reply_silence_when_two_live_heads() {
        let tmp = Tmp::new("dup-silent");
        card(&tmp.0, "acme-lead", HEAD_CARD);
        card(&tmp.0, "acme-lead-2", LIVE_TWO_CARD);
        let log = tmp.0.join("reply.log");
        let cfg = reply_cfg(&tmp.0, Some(&log));
        let state = AppState::with_server_name("replytest".to_string());
        let hub = HubState::new(state.clone());
        let _room = ensure_project_room(&hub, "mrgd", &[]);
        let heads = head_role_map(&cfg.hub_dir);
        assert!(!heads.contains_key("mrgd"), "{heads:?}");
        let mut sent: HashMap<String, HashSet<String>> = HashMap::new();
        let ops = ["@owner:replytest".to_string()];
        assert_eq!(send_project_messages(&hub, &cfg, &heads, &ops, &mut sent), 0);
        assert!(stub_lines(&log).is_empty());
    }
}
