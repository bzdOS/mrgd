// START_AI_HEADER
// MODULE: crates/runtime/tests/embed_scale_test.rs
// PURPOSE: Measurement of the embedded hub over a hub of working size: time of
//          the first and the following reads, peak memory, open tasks per
//          project. Run by hand: HUB_MEASURE_DIR=<a hub directory that may be
//          written to> cargo test --release -p runtime --test embed_scale_test
//          -- --ignored --nocapture
// DEPENDENCIES: runtime::embed
// PUBLIC_API: (test) measure
// END_AI_HEADER
#![cfg(feature = "scripting")]

use runtime::embed::HubNode;
use serde_json::Value;
use std::time::Instant;

fn peak_mb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            let line = s.lines().find(|l| l.starts_with("VmHWM:"))?;
            line.split_whitespace().nth(1)?.parse::<u64>().ok()
        })
        .map_or(0, |kb| kb / 1024)
}

fn timed<T>(f: impl FnOnce() -> T) -> (T, u128) {
    let at = Instant::now();
    let out = f();
    (out, at.elapsed().as_millis())
}

// test:measure:start
//   purpose: rooms, the first view, then every room's view and task_list.
//   input:  HUB_MEASURE_DIR
//   output: printed times, peak memory and "slug open" lines
//   sideEffects: opens the hub in that directory (may create a project card)
// test:measure:end
#[test]
#[ignore = "needs HUB_MEASURE_DIR"]
fn measure() {
    let dir = std::env::var("HUB_MEASURE_DIR").expect("HUB_MEASURE_DIR");
    let node = HubNode::open(std::path::Path::new(&dir), "measure").expect("open");
    let (rooms, rooms_ms) = timed(|| node.rooms().expect("rooms"));
    let rooms: Vec<Value> = serde_json::from_str(&rooms).expect("rooms json");
    let (whole, cold_ms) = timed(|| node.view("!hubd-hub:hubd").expect("view"));
    println!("rooms: {} in {rooms_ms} ms", rooms.len());
    println!("first view: {cold_ms} ms, {} bytes", whole.len());
    let (mut worst_view, mut worst_list, mut biggest) = (0, 0, 0);
    let mut counts = Vec::new();
    for room in &rooms {
        let slug = room["slug"].as_str().expect("slug");
        let (view, ms) = timed(|| node.view(room["id"].as_str().expect("id")).expect("view"));
        worst_view = worst_view.max(ms);
        biggest = biggest.max(view.len());
        let args = serde_json::json!({ "project": slug, "status": "open" }).to_string();
        let (list, ms) = timed(|| node.call("task_list", &args).expect("task_list"));
        worst_list = worst_list.max(ms);
        let list: Value = serde_json::from_str(&list).expect("list json");
        counts.push((slug.to_string(), list["open"].as_u64().unwrap_or(0)));
    }
    println!("worst room view: {worst_view} ms, biggest {biggest} bytes; worst task_list: {worst_list} ms");
    let (_, ms) = timed(|| {
        node.call("task_add", r#"{"title":"measure"}"#)
            .expect("add")
    });
    let (_, after) = timed(|| node.view("!hubd-hub:hubd").expect("view"));
    println!("task_add: {ms} ms, view after it: {after} ms");
    println!("peak resident memory: {} MB", peak_mb());
    for (slug, open) in counts {
        println!("open {slug} {open}");
    }
}
