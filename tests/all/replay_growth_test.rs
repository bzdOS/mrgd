// START_AI_HEADER
// MODULE: tests/all/replay_growth_test.rs
// PURPOSE: Loading a room journal grows with its length, not with the square of
//          it: the time for eight times the lines stays near eight times,
//          messages and member events alike, with and without a timeline cap.
//          Only the ratio of the two loads is compared, so a slow machine does
//          not fail it.
// DEPENDENCIES: mrgd (AppState, persist::replay_from_dir)
// END_AI_HEADER

use mrgd::persist::replay_from_dir;
use mrgd::state::AppState;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const ROOM: &str = "!growth:localhost";

// A journal of `events` lines, every fourth a new member of the room.
fn journal(events: usize, tag: &str) -> test_dir::TestDir {
    let dir = test_dir::TestDir::new(format!("mrgd_growth_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("rooms")).expect("temp dir");
    let mut lines = String::new();
    let mut meta = String::new();
    for i in 0..events {
        let event = if i % 4 == 0 {
            serde_json::json!({
                "event_id": format!("$m{i}"), "room_id": ROOM, "type": "m.room.member",
                "state_key": format!("@u{i}:localhost"), "sender": format!("@u{i}:localhost"),
                "origin_server_ts": i, "content": {"membership": "join"}
            })
        } else {
            serde_json::json!({
                "event_id": format!("$e{i}"), "room_id": ROOM, "type": "m.room.message",
                "sender": "@alice:localhost", "origin_server_ts": i,
                "content": {"msgtype": "m.text", "body": "x"}
            })
        };
        // Signing data beside the messages, missing for a few of them.
        if i % 4 != 0 && i % 97 != 1 {
            let record = serde_json::json!({
                "event_id": format!("$e{i}"), "sig": "", "signer_node": "",
                "prev_events": [], "depth": i, "content": ""
            });
            meta.push_str(&record.to_string());
            meta.push('\n');
        }
        lines.push_str(&event.to_string());
        lines.push('\n');
    }
    std::fs::write(dir.join("rooms").join("growth.jsonl"), lines).expect("journal");
    std::fs::write(dir.join("rooms").join("growth.pdumeta.jsonl"), meta).expect("metadata");
    dir
}

fn load(dir: &Path, events: usize, cap: usize) -> Duration {
    let state = AppState::with_server_name_and_caps("localhost".to_string(), cap, 0, 0, 0);
    let started = Instant::now();
    replay_from_dir(&state, dir).expect("replay");
    let took = started.elapsed();
    let kept = state.room_timeline.lock().unwrap()[ROOM].len();
    assert_eq!(kept, if cap == 0 { events } else { cap.min(events) });
    assert_eq!(state.room_state.lock().unwrap()[ROOM].len(), events.div_ceil(4));
    took
}

#[test]
fn loading_time_grows_with_the_journal_not_its_square() {
    let (small, large) = (4_000, 32_000);
    let (a, b) = (journal(small, "small"), journal(large, "large"));
    for cap in [0, 10_000] {
        // The best of three: a neighbour on the machine only ever adds time.
        let best = |dir: &Path, n| (0..3).map(|_| load(dir, n, cap)).min().unwrap();
        let (t_small, t_large) = (best(&a, small), best(&b, large));
        // Linear is 8, quadratic 64.
        let ratio = t_large.as_secs_f64() / t_small.as_secs_f64();
        assert!(ratio < 24.0, "cap {cap}: {t_small:?} then {t_large:?}, ratio {ratio:.1}");
    }
    let _ = std::fs::remove_dir_all(a);
    let _ = std::fs::remove_dir_all(b);
}
