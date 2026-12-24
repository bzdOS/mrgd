// START_AI_HEADER
// MODULE: crates/runtime/tests/embed_scale_test.rs
// PURPOSE: Measurement of the embedded hub over a hub of working size: for the
//          open, the first view, the arrival of one edit and the whole tour of
//          rooms, the time, processor time, peak and resident memory and bytes
//          read; open tasks per project. Run by hand, twice over one directory
//          (the second run is the repeated open):
//          HUB_MEASURE_DIR=<a hub directory that may be written to>
//          [HUB_MEASURE_RECORD=<record of the repository the hub is joined from>
//          HUB_MEASURE_WRITER=<that repository's work tree, to send one edit>]
//          cargo test --release -p runtime --features hub-git
//          --test embed_scale_test -- --ignored --nocapture
// DEPENDENCIES: runtime::embed
// PUBLIC_API: (test) measure
// END_AI_HEADER
#![cfg(feature = "scripting")]

#[path = "fixtures/hub_plugin/package.rs"]
mod fixture;

use runtime::embed::HubNode;
use serde_json::Value;
use std::io::Write;
use std::time::Instant;

fn proc_value(file: &str, key: &str) -> u64 {
    std::fs::read_to_string(file)
        .ok()
        .and_then(|s| {
            let line = s.lines().find(|l| l.starts_with(key))?;
            line.split_whitespace().nth(1)?.parse::<u64>().ok()
        })
        .unwrap_or(0)
}

// CONTRACT: Processor time of the whole process so far, ms.
fn process_cpu_ms() -> u64 {
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let fields: Vec<&str> = stat.rsplit(')').next().unwrap_or("").split(' ').collect();
    // utime and stime, in ticks of 10 ms.
    let tick = |i: usize| {
        fields
            .get(i)
            .and_then(|f| f.parse::<u64>().ok())
            .unwrap_or(0)
    };
    (tick(12) + tick(13)) * 10
}

// CONTRACT: Run one step and print what it cost; the peak is its own.
fn step<T>(name: &str, f: impl FnOnce() -> T) -> T {
    // Resets VmHWM to what is resident now.
    let _ = std::fs::write("/proc/self/clear_refs", "5");
    let read = |key| proc_value("/proc/self/io", key);
    let (rchar, disk, cpu) = (read("rchar:"), read("read_bytes:"), process_cpu_ms());
    let at = Instant::now();
    let out = f();
    println!(
        "{name}: {} ms, cpu {} ms, peak {} MB, resident {} MB, read {} KB, from disk {} KB",
        at.elapsed().as_millis(),
        process_cpu_ms() - cpu,
        proc_value("/proc/self/status", "VmHWM:") / 1024,
        proc_value("/proc/self/status", "VmRSS:") / 1024,
        (read("rchar:") - rchar) / 1024,
        (read("read_bytes:") - disk) / 1024,
    );
    out
}

// CONTRACT: Append a line to a log of the hub, as an exchange brings it.
fn arrive(dir: &std::path::Path, file: &str, line: &Value) {
    let mut log = std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(dir.join(file))
        .expect("log");
    writeln!(log, "{line}").expect("append");
}

// CONTRACT: One journal line committed in the repository the hub is taken from.
fn send(writer: &str) {
    let git = |args: &[&str]| {
        let done = std::process::Command::new("git")
            .args(["-C", writer, "-c", "user.name=w", "-c", "user.email=w@w"])
            .args(args)
            .status()
            .expect("git");
        assert!(done.success(), "git {args:?}");
    };
    let line = serde_json::json!({"ts": "2030-01-02T00:00:00.000Z", "agent": "w", "text": "sent"});
    arrive(std::path::Path::new(writer), "journal.writer.jsonl", &line);
    git(&["add", "journal.writer.jsonl"]);
    git(&["commit", "-qm", "edit"]);
}

// test:measure:start
//   purpose: open, rooms, the first view, one edit arriving, every room's view.
//   input:  HUB_MEASURE_DIR
//   output: printed costs and "slug open" lines
//   sideEffects: opens the hub in that directory; appends to two of its logs
// test:measure:end
#[test]
#[ignore = "needs HUB_MEASURE_DIR"]
fn measure() {
    let dir = std::env::var("HUB_MEASURE_DIR").expect("HUB_MEASURE_DIR");
    let dir = std::path::Path::new(&dir);
    let node = step("open", || HubNode::open(dir, "measure", fixture::package()).expect("open"));
    let record = std::env::var("HUB_MEASURE_RECORD").ok();
    let joined = node.status().contains("\"joined\":true") || dir.join("measured").is_file();
    if let Some(record) = record.as_ref().filter(|_| !joined) {
        let status = step("join", || node.join(record).expect("join"));
        println!("status {status}");
        std::fs::write(dir.join("measured"), "").expect("mark");
    }
    let rooms = step("rooms", || node.rooms().expect("rooms"));
    let rooms: Vec<Value> = serde_json::from_str(&rooms).expect("rooms json");
    let whole = step("first view", || node.view("!hubd-hub:hubd").expect("view"));
    println!("rooms {}, view {} bytes", rooms.len(), whole.len());
    let slug = rooms[0]["slug"].as_str().expect("slug");
    let ts = "2030-01-01T00:00:00.000Z";
    arrive(
        dir,
        "tasks.other.events.jsonl",
        &serde_json::json!({"ts": ts, "ev": "add", "id": "900001",
            "t": {"id": "900001", "text": "arrived", "project": slug, "status": "open"}}),
    );
    arrive(
        dir,
        "journal.other.jsonl",
        &serde_json::json!({"ts": ts, "agent": "other", "project": slug, "text": "arrived"}),
    );
    step("edit: rooms", || node.rooms().expect("rooms"));
    step("edit: view", || node.view("!hubd-hub:hubd").expect("view"));
    step("edit: own task_add", || {
        node.call("task_add", r#"{"title":"measure"}"#)
            .expect("add")
    });
    step("edit: view after own", || {
        node.view("!hubd-hub:hubd").expect("view")
    });
    if record.is_some() {
        step("sync, nothing new", || node.sync().expect("sync"));
        send(&std::env::var("HUB_MEASURE_WRITER").expect("HUB_MEASURE_WRITER"));
        step("sync, one edit", || node.sync().expect("sync"));
        step("view after sync", || {
            node.view("!hubd-hub:hubd").expect("view")
        });
    }
    let counts = step("every room", || {
        rooms
            .iter()
            .map(|room| {
                let slug = room["slug"].as_str().expect("slug");
                node.view(room["id"].as_str().expect("id")).expect("view");
                let args = serde_json::json!({ "project": slug, "status": "open" });
                let list = node
                    .call("task_list", &args.to_string())
                    .expect("task_list");
                let list: Value = serde_json::from_str(&list).expect("list json");
                (slug.to_string(), list["open"].as_u64().unwrap_or(0))
            })
            .collect::<Vec<_>>()
    });
    for (slug, open) in counts {
        println!("open {slug} {open}");
    }
}
