// START_AI_HEADER
// MODULE: tests/all/catchup_keeps_history_test.rs
// PURPOSE: A room journal rewritten on disk must not lose events because the
//          in-memory views of the room (timeline, RoomLog) are capped.
// INTENT: One test per rewrite path: N lines before, at least N events after.
// DEPENDENCIES: mrgd::{state::AppState, persist, catchup}
// PUBLIC_API: none (tests)
// END_AI_HEADER

#![cfg(feature = "cluster")]

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use mrgd::persist::{compact_all, replay_from_dir, sanitize_filename};
use mrgd::state::AppState;
use mrgd::substrate::matrix_events::{Pdu, RoomLogDelta};
use mrgd::substrate::node_auth::NodeSigner;
use serde_json::{json, Value};

const ROOM: &str = "!cap:localhost";

// CONTRACT: A state over a fresh data dir with the given timeline, RoomLog and RAM-window caps.
fn capped(tag: &str, timeline: usize, roomlog: usize, window: usize) -> (Arc<AppState>, test_dir::TestDir) {
    let dir = test_dir::TestDir::new(format!("keeps-history-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("rooms")).unwrap();
    let mut state = AppState::with_data_dir(dir.clone());
    let s = Arc::get_mut(&mut state).expect("fresh state");
    s.timeline_max_events = timeline;
    s.roomlog_max_events = roomlog;
    s.roomlog_ram_window = window;
    (state, dir)
}

// CONTRACT: Path of the room's journal ("jsonl") or sidecar ("pdumeta.jsonl").
fn file(dir: &Path, ext: &str) -> PathBuf {
    dir.join("rooms")
        .join(format!("{}.{ext}", sanitize_filename(ROOM)))
}

// CONTRACT: Event ids of the file's lines, in file order.
fn ids(path: &Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|v| v["event_id"].as_str().map(str::to_string))
        .collect()
}

// CONTRACT: A client event of the test room.
fn msg(i: u64) -> Value {
    json!({"event_id": format!("$old{i}"), "type": "m.room.message", "sender": "@u:localhost",
           "room_id": ROOM, "origin_server_ts": i, "content": {"body": "x"}})
}

// CONTRACT: Append to timeline and journal, meta first, as the send path does.
fn store(state: &Arc<AppState>, i: u64) {
    state.append_room_timeline(ROOM, msg(i));
    state.persist_room_pdu_meta(
        ROOM,
        &format!("$old{i}"),
        &[7u8; 64],
        "node-a",
        &[],
        i,
        b"{}",
    );
    state.persist_room_event(ROOM, &msg(i));
}

// CONTRACT: Insert PDUs of depths `range` into the room's RoomLog under the ids store() uses.
fn hold(state: &Arc<AppState>, range: std::ops::RangeInclusive<u64>) {
    let mut rooms = state.lock_rooms();
    let log = rooms.entry(ROOM.to_string()).or_default();
    log.set_ram_window(state.roomlog_ram_window);
    for i in range {
        log.add(Pdu {
            event_id: format!("$old{i}"),
            room_id: ROOM.into(),
            sender: "@u:localhost".into(),
            kind: "m.room.message".into(),
            content: b"{}".to_vec(),
            prev_events: vec![],
            depth: i,
            ts: i,
            sig: vec![],
            signer_node: String::new(),
        });
    }
}

// CONTRACT: Every $old{i} of `range` is in the file.
fn assert_holds(path: &Path, range: std::ops::RangeInclusive<u64>) {
    let have: HashSet<String> = ids(path).into_iter().collect();
    let lost: Vec<u64> = range
        .filter(|i| !have.contains(&format!("$old{i}")))
        .collect();
    assert!(lost.is_empty(), "{}: lost events {lost:?}", path.display());
}

#[test]
fn catchup_merge_under_cap_keeps_journal() {
    let (state, dir) = capped("catchup", 5, 0, 0);
    for i in 1..=50 {
        store(&state, i);
    }
    let signer = NodeSigner::generate("peer.test".to_string());
    state
        .key_store
        .insert("peer.test", signer.verifying_key_bytes());
    let pdu = Pdu::signed(
        ROOM.into(),
        "@u:peer.test".into(),
        "m.room.message".into(),
        br#"{"body":"new"}"#.to_vec(),
        vec![],
        100,
        100,
        &signer,
    );
    let new_id = pdu.event_id.clone();
    let delta = RoomLogDelta {
        pdus: vec![pdu],
        collected_depth: 0,
    };
    let mut stats = mrgd::requery_backoff::CatchupStats::default();
    mrgd::catchup::merge_catchup_delta(&state, ROOM, &delta, Some(&dir), &mut stats);

    for ext in ["jsonl", "pdumeta.jsonl"] {
        assert_holds(&file(&dir, ext), 1..=50);
        assert!(
            ids(&file(&dir, ext)).contains(&new_id),
            "merged event missing from {ext}"
        );
    }
}

#[test]
fn boot_compaction_under_cap_keeps_journal_and_order() {
    let (state, dir) = capped("boot", 5, 0, 0);
    for i in 1..=50 {
        store(&state, i);
    }
    // Two versions of one state slot: compaction must not move the newer one in
    // front of the older one.
    for (id, ts) in [("$name1", 60), ("$name2", 61)] {
        let ev = json!({"event_id": id, "type": "m.room.name", "state_key": "", "room_id": ROOM,
                        "sender": "@u:localhost", "origin_server_ts": ts, "content": {"name": id}});
        state.persist_room_event(ROOM, &ev);
    }
    let want = ids(&file(&dir, "jsonl"));
    // A re-appended run, as earlier starts left behind.
    for i in 1..=50 {
        store(&state, i);
    }
    compact_all(&dir);
    assert_eq!(ids(&file(&dir, "jsonl")), want);
    assert_holds(&file(&dir, "pdumeta.jsonl"), 1..=50);
}

#[test]
fn timeline_cap_and_replay_leave_journal_whole() {
    let (state, dir) = capped("append", 5, 0, 0);
    for i in 1..=50 {
        store(&state, i);
    }
    let (restarted, other) = capped("append-restart", 5, 0, 0);
    let _ = std::fs::remove_dir_all(&other);
    replay_from_dir(&restarted, &dir).unwrap();
    compact_all(&dir);
    assert_holds(&file(&dir, "jsonl"), 1..=50);
}

#[test]
fn gc_under_ram_window_smaller_than_cap_keeps_journal() {
    let (state, dir) = capped("window-small", 0, 10, 5);
    for i in 1..=50 {
        store(&state, i);
        hold(&state, i..=i);
        state.collect_room_log(ROOM);
    }
    assert_holds(&file(&dir, "jsonl"), 1..=50);
    assert_holds(&file(&dir, "pdumeta.jsonl"), 1..=50);
}

#[test]
fn gc_under_ram_window_larger_than_cap_keeps_the_cap() {
    let (state, dir) = capped("window-large", 0, 10, 20);
    for i in 1..=50 {
        store(&state, i);
        hold(&state, i..=i);
        state.collect_room_log(ROOM);
    }
    assert_holds(&file(&dir, "jsonl"), 41..=50);
    assert_holds(&file(&dir, "pdumeta.jsonl"), 41..=50);
}

#[test]
fn gc_keeps_events_above_the_cut_that_the_room_log_does_not_hold() {
    // A room still being replayed, or a send between the survivor snapshot and
    // the rewrite: the journal is ahead of the RoomLog.
    let (state, dir) = capped("behind", 0, 10, 0);
    for i in 1..=30 {
        store(&state, i);
    }
    hold(&state, 1..=20);
    // Meta written, journal line not yet.
    state.persist_room_pdu_meta(ROOM, "$flight", &[7u8; 64], "node-a", &[], 31, b"{}");

    assert_eq!(state.collect_room_log_to(ROOM, 10), 10);

    assert_holds(&file(&dir, "jsonl"), 11..=30);
    assert_holds(&file(&dir, "pdumeta.jsonl"), 11..=30);
    assert!(ids(&file(&dir, "pdumeta.jsonl")).contains(&"$flight".to_string()));
    assert!(
        !ids(&file(&dir, "jsonl")).contains(&"$old5".to_string()),
        "collected line stayed"
    );
}
