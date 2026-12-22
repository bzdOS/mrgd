// START_AI_HEADER
// MODULE: crates/runtime/tests/hub_view_content_test.rs
// PURPOSE: What the hub view package carries, against task, journal and
//          presence lines in the shapes a hub writes them: the added task under
//          "t", later changes under "patch", one file per node.
// DEPENDENCIES: runtime::scripting, serde_json
// END_AI_HEADER
#![cfg(feature = "scripting")]

use runtime::scripting::Scripting;
use serde_json::{json, Value};
use std::path::Path;

// CONTRACT: Build the view of `room` over a fresh synthetic hub.
fn view(tag: &str, room: &str) -> Value {
    let dir = std::env::temp_dir().join(format!("mhs_viewcontent_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let hub = dir.join("hub");
    std::fs::create_dir_all(hub.join("projects")).unwrap();
    std::fs::write(
        hub.join("projects/alpha.md"),
        "# Alpha\n\n## Laws\n- keep it small\n",
    )
    .unwrap();
    let lines = |name: &str, rows: &[&str]| {
        std::fs::write(hub.join(name), rows.join("\n") + "\n").unwrap();
    };
    lines(
        "tasks.one.events.jsonl",
        &[
            r#"{"ev":"add","id":"a1","node":"one","ts":"2026-01-01 10:00","t":{"id":"a1","project":"alpha","text":"first task\ndetails","importance":"high","assignee":"dev","status":"open","depends_on":[]}}"#,
            r#"{"ev":"add","id":"a2","node":"one","ts":"2026-01-01 10:01","t":{"id":"a2","project":"alpha","text":"second task","importance":"normal","status":"open","depends_on":["a1"]}}"#,
        ],
    );
    lines(
        "tasks.two.events.jsonl",
        &[
            r#"{"ev":"set","id":"a1","node":"two","ts":"2026-01-01 11:00","patch":{"status":"done","done":"shipped"}}"#,
            r#"{"ev":"set","id":"a2","node":"two","ts":"2026-01-01 11:01","patch":{"text":"second task renamed","importance":"low","assignee":"ops"}}"#,
            r#"{"ev":"review","id":"a1","node":"two","ts":"2026-01-01 11:02","status":"passed","text":"looks right"}"#,
        ],
    );
    lines(
        "journal.one.jsonl",
        &[
            r#"{"ts":"2026-01-01 12:00","project":"alpha","agent":"dev","kind":"fact","text":"later line"}"#,
        ],
    );
    lines(
        "journal.two.jsonl",
        &[
            r#"{"ts":"2026-01-01 09:00","project":"alpha","agent":"ops","kind":"note","text":"earlier line"}"#,
        ],
    );
    std::fs::write(
        hub.join("presence.two.json"),
        r#"{"node":"two","agents":[{"agent":"ops","status":"on call","state":"turn","last_seen":"2026-01-01T12:00:00Z"}]}"#,
    )
    .unwrap();
    let vocab = dir.join("VOCAB.md");
    std::fs::write(
        &vocab,
        "Board: `TaskCard` — kanban\nRow: `JournalRow` — journal\nStrip: `PresenceStrip` — presence\nLaws: `LawsCard` — laws\n",
    )
    .unwrap();
    let s = Scripting::default();
    let pkg = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../plugins/hub");
    s.load_dir(pkg.to_str().unwrap())
        .expect("hub package loads");
    s.set_hub_dir(&hub);
    s.set_widgets_vocab(&vocab);
    let (bytes, _) = s
        .hub_view_package(room, "1.0.1", "HubFallback")
        .expect("hook")
        .expect("package builds");
    let _ = std::fs::remove_dir_all(&dir);
    serde_json::from_slice(&bytes).unwrap()
}

// CONTRACT: The data of the part with this role.
fn part<'a>(v: &'a Value, role: &str) -> &'a Value {
    v["widgets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["role"] == role)
        .map(|w| &w["data"])
        .unwrap_or_else(|| panic!("no part {role}"))
}

#[test]
fn kanban_cards_carry_what_the_client_draws() {
    let v = view("cards", "!hub-alpha:hubd");
    assert_eq!(
        part(&v, "kanban")["columns"]["open"],
        json!([{"id":"a2","title":"second task renamed","priority":"low","assignee":"ops","dep":"a1"}])
    );
}

#[test]
fn a_task_set_done_leaves_the_open_column() {
    let v = view("done", "!hub-alpha:hubd");
    let closed = &part(&v, "kanban")["columns"]["closed"];
    assert_eq!(closed[0]["id"], "a1", "closed column: {closed}");
    assert_eq!(closed[0]["title"], "first task");
    assert_eq!(
        part(&v, "kanban")["columns"]["open"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn journal_rows_and_people_are_in_the_client_shape() {
    let v = view("rows", "!hub-alpha:hubd");
    assert_eq!(
        part(&v, "journal")["entries"],
        json!([
            {"kind":"note","text":"earlier line","agent":"ops","time":"2026-01-01 09:00"},
            {"kind":"fact","text":"later line","agent":"dev","time":"2026-01-01 12:00"}
        ])
    );
    assert_eq!(
        part(&v, "presence")["people"],
        json!([{"name":"ops","note":"on call","state":"turn"}])
    );
}

#[test]
fn the_plugin_room_shows_the_whole_hub() {
    let v = view("whole", "!hubd-hub:hubd");
    assert_eq!(part(&v, "kanban")["tasks"], 2);
    assert_eq!(part(&v, "journal")["entries"].as_array().unwrap().len(), 2);
    assert_eq!(part(&v, "laws")["laws"], json!(["alpha: keep it small"]));
    assert!(!v.to_string().contains("null"), "the renderer rejects null");
}

// test:two_nodes_one_id_and_an_alias:start
//   purpose: Two nodes add a task under one id, one of them is closed by its
//            origin; an old project name counts for the new one; a line added
//            after the first reading is read.
//   input:  a hub written here
//   output: open counts through the embedded hub
//   sideEffects: writes under the test's own directory
// test:two_nodes_one_id_and_an_alias:end
#[test]
fn two_nodes_one_id_and_an_alias() {
    use std::io::Write;
    let dir = std::env::temp_dir().join(format!("hub-two-nodes-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("projects")).unwrap();
    std::fs::write(dir.join("projects/alpha.md"), "# Alpha\n").unwrap();
    std::fs::write(dir.join("project-aliases.json"), r#"{"old":"alpha"}"#).unwrap();
    let add = |node: &str, project: &str| {
        format!(
            "{{\"ev\":\"add\",\"id\":\"7\",\"node\":\"{node}\",\"ts\":\"2026-01-01 10:00\",\"t\":{{\"id\":\"7\",\"project\":\"{project}\",\"text\":\"t\",\"status\":\"open\"}}}}\n"
        )
    };
    std::fs::write(dir.join("tasks.a.events.jsonl"), add("a", "alpha")).unwrap();
    std::fs::write(dir.join("tasks.b.events.jsonl"), add("b", "old")).unwrap();
    let node = runtime::embed::HubNode::open(&dir, "view").unwrap();
    let open = || {
        let list = node
            .call("task_list", r#"{"project":"alpha","status":"open"}"#)
            .unwrap();
        serde_json::from_str::<serde_json::Value>(&list).unwrap()["open"]
            .as_u64()
            .unwrap()
    };
    assert_eq!(open(), 2, "the second add keeps its own task");
    let close = "{\"ev\":\"set\",\"id\":\"7\",\"node\":\"b\",\"keyed\":\"origin\",\"ts\":\"2026-01-01 11:00\",\"patch\":{\"status\":\"done\"}}\n";
    std::fs::OpenOptions::new()
        .append(true)
        .open(dir.join("tasks.a.events.jsonl"))
        .unwrap()
        .write_all(close.as_bytes())
        .unwrap();
    assert_eq!(open(), 1);
    std::fs::remove_dir_all(&dir).unwrap();
}
