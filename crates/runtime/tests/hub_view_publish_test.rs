// START_AI_HEADER
// MODULE: crates/runtime/tests/hub_view_publish_test.rs
// PURPOSE: End to end over the real server host: a hub with a task added and
//          then set done and a journal line -> the view is published into the
//          plugin room -> the pointer resolves to a package showing exactly that.
// DEPENDENCIES: mrgd::AppState, mrgd::hub_host::HubState, runtime::hub,
//          runtime::hub_view, runtime::scripting, serde_json, tokio
// END_AI_HEADER
#![cfg(feature = "scripting")]

use mrgd::AppState;
use runtime::hub::{hub_room_id, spawn_with, HubHost, HubReplicConfig};
use runtime::hub_view::{publish_view, VIEW_EVENT_TYPE};
use serde_json::Value;
use std::sync::Arc;

// CONTRACT: The content of the view pointer state, if any.
fn pointer(host: &dyn HubHost) -> Option<Value> {
    host.room_state(&hub_room_id())
        .into_iter()
        .find(|e| e.event_type == VIEW_EVENT_TYPE && e.state_key.is_empty())
        .map(|e| serde_json::from_slice(&e.content).unwrap())
}

#[tokio::test]
async fn the_published_view_matches_the_hub() {
    let dir = std::env::temp_dir().join(format!("mhs_viewpublish_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join(".mxstate")).unwrap();
    std::fs::create_dir_all(dir.join("projects")).unwrap();
    std::fs::write(dir.join("projects/demo.md"), "# Demo\n").unwrap();
    std::fs::write(
        dir.join("tasks.me.events.jsonl"),
        concat!(
            r#"{"ev":"add","id":"d1","ts":"2026-01-01 10:00","t":{"id":"d1","project":"demo","text":"ship it","status":"open"}}"#,
            "\n",
            r#"{"ev":"set","id":"d1","ts":"2026-01-01 11:00","patch":{"status":"done"}}"#,
            "\n",
        ),
    )
    .unwrap();
    std::fs::write(
        dir.join("journal.me.jsonl"),
        concat!(r#"{"ts":"2026-01-01 11:30","project":"demo","agent":"dev","kind":"fact","text":"shipped"}"#, "\n"),
    )
    .unwrap();
    let vocab = dir.join("VOCAB.md");
    std::fs::write(&vocab, "Board: `TaskCard` — kanban\nRow: `JournalRow` — journal\n").unwrap();

    let state = AppState::with_server_name("test.local".to_string());
    let package = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../plugins/hub");
    state.scripting.load_dir(package.to_str().unwrap()).unwrap();
    state.scripting.set_hub_dir(&dir);
    state.scripting.set_widgets_vocab(&vocab);

    let host = mrgd::hub_host::HubState::new(state.clone());
    let cfg = HubReplicConfig {
        hub_dir: dir.clone(),
        node: "me".to_string(),
        poll_ms: 50,
        state_dir: dir.join(".mxstate"),
        readonly: true,
        per_project: true,
        send_cmd: None,
        keep: Default::default(),
        owner_mxid: None,
        owner_name: None,
        notice_gap_ms: 60_000,
        operators: Vec::new(),
        decisions: false,
    };
    assert!(spawn_with(Arc::new(mrgd::hub_host::HubState::new(state.clone())), cfg));
    for _ in 0..100 {
        if !host.room_state(&hub_room_id()).is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    let mut previous = None;
    let publish = |previous: &mut Option<String>| {
        let (bytes, version) = state.scripting.hub_view_publication().expect("a package");
        publish_view(&host, bytes, &version, previous)
    };
    assert!(publish(&mut previous), "first publication");
    let p = pointer(&host).expect("the pointer state");
    assert_eq!(p["widgetSetVersion"], "1.0.1");
    assert_eq!(p["fallbackText"], "HubFallback");
    let first = p["mxc_uris"][0].as_str().unwrap().to_string();
    let (_, bytes) = host.get_media(&first).expect("the package");
    assert_eq!(p["sha256"], runtime::hub::sha256_hex(&bytes).as_str());
    let view: Value = serde_json::from_slice(&bytes).unwrap();
    let data = |role: &str| {
        view["widgets"].as_array().unwrap().iter().find(|w| w["role"] == role).unwrap()["data"].clone()
    };
    let kanban = data("kanban");
    assert_eq!(kanban["columns"]["closed"][0]["title"], "ship it");
    assert!(kanban["columns"]["open"].as_array().unwrap().is_empty());
    assert_eq!(data("journal")["entries"][0]["text"], "shipped");

    assert!(!publish(&mut previous), "an unchanged hub publishes nothing");

    let mut log = std::fs::read_to_string(dir.join("journal.me.jsonl")).unwrap();
    for n in 0..2 {
        log.push_str(&format!(
            "{{\"ts\":\"2026-01-01 12:0{n}\",\"project\":\"demo\",\"kind\":\"note\",\"text\":\"more {n}\"}}\n"
        ));
        std::fs::write(dir.join("journal.me.jsonl"), &log).unwrap();
        assert!(publish(&mut previous), "a changed hub publishes again");
    }
    assert!(host.get_media(&first).is_none(), "only two packages are kept");
    let _ = std::fs::remove_dir_all(&dir);
}
