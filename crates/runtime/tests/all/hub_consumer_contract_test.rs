// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_consumer_contract_test.rs
// PURPOSE: Contract test of the compatibility half of the typed task and
//          journal events: beside each typed event the replicator still
//          publishes the legacy append event a consumer folding hub files
//          reads (m.room.message with net.hubd.hub {path, kind append,
//          payload in body}) for the task log and the journal log.
// DEPENDENCIES: mrgd::AppState, mrgd::hub_host::HubState, runtime::hub,
//          serde_json, tokio
// END_AI_HEADER

use mrgd::AppState;
use runtime::hub::{hub_room_id, spawn_with, HubReplicConfig, HUB_CONTENT_KEY};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::Arc;

// CONTRACT: Fresh per-test temp dir with an empty .mxstate sub-directory.
fn tmp(tag: &str) -> test_dir::TestDir {
    let d = test_dir::TestDir::new(format!("mhs_consumer_contract_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(d.join(".mxstate")).unwrap();
    d
}

// CONTRACT: Per-project config (the mode that ships both typed halves);
// this node is "me".
fn cfg(dir: &Path) -> HubReplicConfig {
    HubReplicConfig {
        hub_dir: dir.to_path_buf(),
        node: "me".to_string(),
        poll_ms: 50,
        state_dir: dir.join(".mxstate"),
        readonly: false,
        per_project: true,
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

// CONTRACT: (kind, content) of every PDU in the hub room, DAG order.
fn hub_pdus(state: &Arc<AppState>) -> Vec<(String, Value)> {
    let room = hub_room_id();
    let rooms = state.rooms.lock().unwrap();
    let Some(log) = rooms.get(&room) else {
        return Vec::new();
    };
    log.ordered()
        .iter()
        .filter_map(|p| {
            let v: Value = serde_json::from_slice(&p.content).ok()?;
            Some((p.kind.clone(), v))
        })
        .collect()
}

// CONTRACT: Poll until true or ~8 s (the driver's first tick runs
// immediately, the rest at poll_ms).
async fn wait_for(mut pred: impl FnMut() -> bool) -> bool {
    for _ in 0..160 {
        if pred() {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    pred()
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

// test:hub_consumer_contract_fold:start
//   purpose: A task-log line and a journal line each ship BOTH halves: the
//            typed event (task edit / journal entry, with net.hubd.raw) and
//            the legacy append event a consumer folds files from
//            (m.room.message, net.hubd.hub {path, kind append, hash}, the
//            payload in body). Red before the compatibility half exists.
//   input:  one task line and one journal line seeded before spawn
//   output: assertions (see inline reasons)
//   sideEffects: temp dir; spawned driver task
// test:hub_consumer_contract_fold:end
#[test]
fn hub_consumer_contract_fold() {
    let dir = tmp("fold");
    runtime(2).block_on(hub_consumer_contract_fold_run(&dir));
}

async fn hub_consumer_contract_fold_run(dir: &test_dir::TestDir) {
    let state = AppState::with_server_name("hubtest".to_string());
    let task_line = r#"{"ev":"add","id":"demo-1","project":"demo","text":"consumer contract"}"#;
    let journal_line = r#"{"ts":1742000000000,"project":"demo","agent":"agent-lead","kind":"note","text":"consumer contract"}"#;
    std::fs::write(dir.join("tasks.me.events.jsonl"), format!("{task_line}\n")).unwrap();
    std::fs::write(dir.join("journal.me.jsonl"), format!("{journal_line}\n")).unwrap();

    assert!(spawn_with(
        Arc::new(mrgd::hub_host::HubState::new(state.clone())),
        cfg(&dir)
    ));

    let legacy = |rel: &str| -> Option<Value> {
        hub_pdus(&state)
            .into_iter()
            .map(|(_, v)| v)
            .find(|v| v[HUB_CONTENT_KEY]["path"] == rel && v[HUB_CONTENT_KEY]["kind"] == "append")
    };
    assert!(
        wait_for(|| legacy("tasks.me.events.jsonl").is_some()
            && legacy("journal.me.jsonl").is_some())
            .await,
        "no foldable append event: tasks={:?} journal={:?}",
        legacy("tasks.me.events.jsonl"),
        legacy("journal.me.jsonl"),
    );

    // The typed half stays beside it.
    let pdus = hub_pdus(&state);
    for kind in ["task-edit", "journal"] {
        assert!(
            pdus.iter().any(|(_, v)| v[HUB_CONTENT_KEY]["kind"] == kind
                && v.get("net.hubd.raw").is_some()),
            "typed {kind} event with its raw carrier"
        );
    }

    // The compatibility half: one event per file a legacy folder rebuilds.
    for (rel, line) in [
        ("tasks.me.events.jsonl", task_line),
        ("journal.me.jsonl", journal_line),
    ] {
        let ev = legacy(rel).unwrap_or_else(|| panic!("no foldable append event for {rel}"));
        assert_eq!(ev["msgtype"], "m.room.message", "the consumer's message type");
        let kind = ev[HUB_CONTENT_KEY]["kind"].as_str().unwrap();
        assert!(matches!(kind, "append" | "full" | "section"), "foldable kind: {kind}");
        let payload = ev["body"].as_str().unwrap();
        assert_eq!(payload, format!("{line}\n"), "the payload is the file line");
        assert!(!ev[HUB_CONTENT_KEY]["hash"].as_str().unwrap().is_empty(), "hash rides the meta");
        assert_eq!(ev[HUB_CONTENT_KEY]["node"], "me", "the file's node origin");
    }
}
