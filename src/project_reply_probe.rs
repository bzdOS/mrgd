// START_AI_HEADER
// MODULE: src/project_reply_probe.rs
// PURPOSE: Acceptance probe for the per-project reply path (readonly return half):
//          seeds a throwaway hub dir with head-role cards and journals, runs the
//          hub_replic driver over it, and proves the contract:
//            - a pre-existing operator message is baseline only (never replayed);
//            - an operator message typed mid-run reaches the project head role
//              exactly once (`<cmd> <role> <body> --from <localpart>`);
//            - repeated passes over the same event deliver nothing more (cursor);
//            - a non-operator's message is never delivered;
//            - a project with no head card delivers nothing.
//          Runs entirely against a temp-dir hub (never a live hub directory).
// DEPENDENCIES: mrgd (hub_replic, AppState), tokio
// PUBLIC_API: run() subcommand of matrix-hs (probe project_reply_probe)
// END_AI_HEADER

//! ```sh
//! # Acceptance: prints PROJECT REPLY PASS and exits 0 on success.
//! # Run from the project tree with CARGO_TARGET_DIR set to the permanent
//! # scenario target dir recorded in the project's build card:
//! CARGO_TARGET_DIR=<scenario-target-dir> cargo run --release --bin matrix-hs probe project_reply_probe
//! ```

use mrgd::hub_host::HubState;
use mrgd::AppState;
use runtime::hub::{
    ensure_project_room_with_hub, project_room_id, spawn_with, HubReplicConfig,
};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn journal_line(dir: &Path, file: &str, project: &str, agent: &str, text: &str) {
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join(file))
        .expect("open journal file");
    writeln!(
        f,
        "{}",
        json!({"ts": 1_742_000_000_000u64, "project": project, "agent": agent, "kind": "FACT", "text": text})
    )
    .expect("append journal line");
}

fn write_card(dir: &Path, stem: &str, project: &str) {
    let p = dir.join("resources").join(format!("{stem}.md"));
    std::fs::create_dir_all(p.parent().unwrap()).expect("resources dir");
    std::fs::write(
        &p,
        format!("---\ntype: role\nrank: head\nproject: {project}\n---\n# {stem}\n"),
    )
    .expect("write card");
}

fn stub_send(dir: &Path, log: &Path) -> String {
    let script = dir.join("stub-send.sh");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\nprintf '%s|%s|%s|%s\\n' \"$1\" \"$2\" \"$3\" \"$4\" >> {}\n",
            log.display()
        ),
    )
    .expect("write stub");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    }
    script.display().to_string()
}

async fn send_as(state: &Arc<AppState>, room: &str, sender: &str, body: &str) {
    mrgd::routes::send::insert_pdu(
        state,
        room,
        sender.to_string(),
        "m.room.message".to_string(),
        serde_json::to_vec(&json!({"msgtype": "m.text", "body": body})).unwrap(),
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

fn room_exists(state: &Arc<AppState>, room: &str) -> bool {
    state
        .rooms
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains_key(room)
}

async fn wait_for(mut pred: impl FnMut() -> bool) -> bool {
    for _ in 0..300 {
        if pred() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    pred()
}

fn fail(msg: &str) -> ! {
    eprintln!("project-reply-probe: {msg}");
    std::process::exit(1);
}

pub async fn run() {
    let dir = std::env::temp_dir().join(format!("mhs_project_reply_probe_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join(".mxstate")).expect("temp hub dir");

    write_card(&dir, "example-owner", "mrgd");
    write_card(&dir, "sample-admin", "beta");
    // "orph" gets a journal but deliberately no head card.
    journal_line(&dir, "journal.mrgd.jsonl", "mrgd", "example-owner", "journal history line");
    journal_line(&dir, "journal.orph.jsonl", "orph", "orchestrator", "orphan project line");

    let log = dir.join("reply.log");
    let stub = stub_send(&dir, &log);
    // The operator list goes through the config, not the process env: the env
    // is shared by every test in this binary and a flip mid-run would change
    // a concurrently running driver.
    let operators = vec!["@owner:probe".to_string()];

    let state = AppState::with_server_name("probe".to_string());
    let initial = HubState::new(state.clone());
    let mrgd_room = ensure_project_room_with_hub(&initial, "mrgd", None, &operators);
    assert_eq!(mrgd_room, project_room_id("mrgd"));

    // Baseline: an operator message that predates the driver must never be
    // replayed into the hub (history is not chat).
    send_as(&state, &mrgd_room, "@owner:probe", "pre-start history").await;

    let poll_ms = 100u64;
    let cfg = HubReplicConfig {
        hub_dir: dir.clone(),
        node: "probe".to_string(),
        poll_ms,
        state_dir: dir.join(".mxstate"),
        readonly: true,
        per_project: true,
        send_cmd: Some(vec![stub]),
        owner_mxid: None,
        owner_name: None,
        notice_gap_ms: 60_000,
        notice_clock: Default::default(),
        keep: Default::default(),
        operators,
        decisions: false,
    };
    let adapter = std::sync::Arc::new(HubState::new(state.clone()));
    if !spawn_with(adapter, cfg) {
        fail("driver did not start");
    }

    // Wait past the baseline pass and several polls: still nothing delivered.
    tokio::time::sleep(Duration::from_millis(5 * poll_ms + 200)).await;
    let baseline = stub_lines(&log);
    if !baseline.is_empty() {
        fail("history was replayed into the hub");
    }
    println!("baseline: no delivery ({} polls)", 5);

    // Mid-run operator message: exactly one call, right role, right --from.
    let started = Instant::now();
    send_as(&state, &mrgd_room, "@owner:probe", "reply please").await;
    let ok = wait_for(|| {
        stub_lines(&log)
            .iter()
            .any(|l| l == "example-owner|reply please|--from|owner")
    })
    .await;
    if !ok {
        fail("operator message was not delivered to the head role");
    }
    println!(
        "delivered: {} after {} ms (budget {} ms)",
        stub_lines(&log).join(" ; "),
        started.elapsed().as_millis(),
        5 * poll_ms
    );

    // Cursor: several more polls, no second delivery of the same event.
    tokio::time::sleep(Duration::from_millis(3 * poll_ms)).await;
    let after = stub_lines(&log);
    if after.len() != 1 {
        fail("same event_id delivered more than once");
    }
    let cursor = dir.join(".mxstate").join("sent-mrgd.ids");
    let ids = std::fs::read_to_string(&cursor).unwrap_or_default().lines().count();
    // 2 = the baseline id (never replayed) + the one delivered event.
    if ids != 2 {
        fail("cursor does not hold baseline + delivered event");
    }
    println!("cursor: sent-mrgd.ids holds baseline + 1 delivered id ({ids})");

    // A non-operator (a journal agent speaking in the room) is never delivered.
    // The seeded journal line surfaces as @example-owner:probe with a hub content key;
    // additionally insert a plain stranger message.
    send_as(&state, &mrgd_room, "@mallory:probe", "stranger noise").await;
    tokio::time::sleep(Duration::from_millis(3 * poll_ms)).await;
    if stub_lines(&log).len() != 1 {
        fail("a non-operator message was delivered");
    }
    println!("stranger: not delivered");

    // A project without a head card delivers nothing, even from the operator.
    let orph = project_room_id("orph");
    let orph_ready = wait_for(|| room_exists(&state, &orph)).await;
    if !orph_ready {
        fail("orphan project room never appeared from the journal");
    }
    send_as(&state, &orph, "@owner:probe", "orphan speak").await;
    tokio::time::sleep(Duration::from_millis(3 * poll_ms)).await;
    if stub_lines(&log).len() != 1 {
        fail("a project without a head card was delivered");
    }
    println!("no-card project: not delivered");

    let _ = std::fs::remove_dir_all(&dir);
    println!("PROJECT REPLY PASS");
}
