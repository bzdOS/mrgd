// START_AI_HEADER
// MODULE: src/project_rooms_probe.rs
// PURPOSE: Acceptance probe for the per-project journal rooms mode
//          (MATRIX_HS_HUBD_HUB_ROOMS=per-project): seeds a throwaway hub dir
//          with two projects' journals, runs the hub_replic driver over it,
//          and proves the routing contract from the 377 slice:
//            - journal lines land in !hub-<project>:hubd (two projects)
//            - sender of each line is @<agent>:<server_name>
//            - a line appended mid-run is visible within POLL_MS*5
//          Runs entirely against a temp-dir hub (never a live hub directory).
// DEPENDENCIES: mrgd (hub_replic, AppState), tokio
// PUBLIC_API: run() subcommand of matrix-hs (probe project_rooms_probe)
// END_AI_HEADER

//! ```sh
//! # Acceptance: prints PROJECT ROOMS PASS and exits 0 on success.
//! # Run from the project tree with CARGO_TARGET_DIR set to the permanent
//! # scenario target dir recorded in the project's build card:
//! CARGO_TARGET_DIR=<scenario-target-dir> cargo run --release \
//!   --bin project-rooms-probe
//! ```

use mrgd::hub_host::HubState;
use mrgd::AppState;
use runtime::hub::{project_room_id, spawn_with, HubReplicConfig};
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn journal_line(dir: &PathBuf, file: &str, project: &str, agent: &str, kind: &str, text: &str) {
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join(file))
        .expect("open journal file");
    writeln!(
        f,
        "{}",
        json!({"ts": 1_742_000_000_000u64, "project": project, "agent": agent, "kind": kind, "text": text})
    )
    .expect("append journal line");
}

fn room_bodies(state: &Arc<AppState>, room_id: &str) -> Vec<(String, String)> {
    let rooms = state.rooms.lock().unwrap();
    let Some(log) = rooms.get(room_id) else {
        return Vec::new();
    };
    log.ordered()
        .iter()
        .filter_map(|p| {
            let v: serde_json::Value = serde_json::from_slice(&p.content).ok()?;
            Some((p.sender.clone(), v.get("body")?.as_str()?.to_string()))
        })
        .collect()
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

pub async fn run() {
    let dir = std::env::temp_dir().join(format!("mhs_project_rooms_probe_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join(".mxstate")).expect("temp hub dir");

    let state = AppState::with_server_name("probe".to_string());
    journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-one", "FACT", "first fact");
    journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-two", "DECIDE", "close it | why");
    journal_line(&dir, "journal.beta.jsonl", "beta", "agent-three", "DONE", "shipped");

    let poll_ms = 100;
    let cfg = HubReplicConfig {
        hub_dir: dir.clone(),
        node: "probe".to_string(),
        poll_ms,
        state_dir: dir.join(".mxstate"),
        readonly: true, // probe never writes the hub dir, same as the prod instance
        per_project: true,
        send_cmd: None,
        owner_mxid: None,
        owner_name: None,
        notice_gap_ms: 60_000,
        notice_clock: Default::default(),
        operators: Vec::new(),
        decisions: false,
        keep: Default::default(),
    };
    let adapter = std::sync::Arc::new(HubState::new(state.clone()));
    if !spawn_with(adapter, cfg) {
        eprintln!("project-rooms-probe: driver did not start");
        std::process::exit(1);
    }

    let alpha = project_room_id("alpha");
    let beta = project_room_id("beta");

    let ok_seed = wait_for(|| {
        room_bodies(&state, &alpha).len() == 2 && room_bodies(&state, &beta).len() == 1
    })
    .await;
    let alpha_msgs = room_bodies(&state, &alpha);
    let beta_msgs = room_bodies(&state, &beta);
    let senders_ok = alpha_msgs.len() == 2
        && alpha_msgs[0].0 == "@agent-one:probe"
        && alpha_msgs[1].0 == "@agent-two:probe"
        && beta_msgs.first().map(|m| m.0.as_str()) == Some("@agent-three:probe");
    println!(
        "seed rooms: alpha={} ({:?}) beta={} ({:?}) senders_ok={senders_ok}",
        alpha_msgs.len(),
        alpha_msgs.iter().map(|m| m.1.clone()).collect::<Vec<_>>(),
        beta_msgs.len(),
        beta_msgs.iter().map(|m| m.1.clone()).collect::<Vec<_>>(),
    );
    if !ok_seed || !senders_ok {
        eprintln!("project-rooms-probe: seed routing failed");
        std::process::exit(1);
    }

    let started = Instant::now();
    journal_line(&dir, "journal.alpha.jsonl", "alpha", "agent-one", "FACT", "appended line");
    let ok_append = wait_for(|| {
        room_bodies(&state, &alpha).iter().any(|(_, b)| b == "FACT: appended line")
    })
    .await;
    let elapsed = started.elapsed();
    println!(
        "append visible: {ok_append} after {} ms (budget {} ms = POLL_MS*5)",
        elapsed.as_millis(),
        5 * poll_ms
    );
    if !ok_append || elapsed > Duration::from_millis(5 * poll_ms) {
        eprintln!("project-rooms-probe: append visibility failed");
        std::process::exit(1);
    }

    let aliases = state.aliases.lock().unwrap();
    let alias_ok = aliases.get("#hub-alpha:probe").map(String::as_str) == Some(alpha.as_str());
    println!("alias #hub-alpha:probe -> {} ok={alias_ok}", aliases.get("#hub-alpha:probe").cloned().unwrap_or_default());
    if !alias_ok {
        eprintln!("project-rooms-probe: alias registration failed");
        std::process::exit(1);
    }

    let _ = std::fs::remove_dir_all(&dir);
    println!("PROJECT ROOMS PASS");
}
