// START_AI_HEADER
// MODULE: crates/runtime/tests/hub_view_content_test.rs
// PURPOSE: What the hub view package carries, against task, journal and
//          presence lines in the shapes a hub writes them: the added task under
//          "t", later changes under "patch", one file per node.
// DEPENDENCIES: runtime::scripting, serde_json
// END_AI_HEADER
#![cfg(feature = "scripting")]

#[path = "fixtures/hub_plugin/package.rs"]
mod fixture;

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
        // One checked in within the day (never goes stale), one long ago.
        r#"{"node":"two","agents":[{"agent":"ops","status":"on call","state":"turn","task_id":"a2","last_seen":"2999-01-01T12:00:00Z"},{"agent":"gone","state":"turn","last_seen":"2026-01-01T12:00:00Z"}]}"#,
    )
    .unwrap();
    let vocab = dir.join("VOCAB.md");
    std::fs::write(
        &vocab,
        "Board: `TaskCard` — kanban\nRow: `JournalRow` — journal\nStrip: `PresenceStrip` — presence\nLaws: `LawsCard` — laws\n",
    )
    .unwrap();
    let s = Scripting::default();
    let pkg = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/hub_plugin");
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

// CONTRACT: The cards of one kanban column; each column is its own part.
fn column<'a>(v: &'a Value, name: &str) -> &'a Value {
    v["widgets"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|w| w["role"] == "kanban")
        .find_map(|w| w["data"]["columns"].get(name))
        .unwrap_or_else(|| panic!("no column {name}"))
}

#[test]
fn open_tasks_and_the_journal_stand_above_the_reference_parts() {
    let v = view("order", "!hub-alpha:hubd");
    // The graph and the thread have no widget of their own: they stay fallbacks.
    let drawn: Vec<(&str, bool, bool)> = v["widgets"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|w| w["type"] != "HubFallback")
        .map(|w| {
            (
                w["role"].as_str().unwrap(),
                w["data"]["columns"].get("open").is_some(),
                w["data"]["columns"].get("closed").is_some(),
            )
        })
        .collect();
    assert_eq!(
        drawn,
        [
            ("kanban", true, false),
            ("journal", false, false),
            ("kanban", false, true),
            ("presence", false, false),
            ("laws", false, false),
        ]
    );
}

#[test]
fn kanban_cards_carry_what_the_client_draws() {
    let v = view("cards", "!hub-alpha:hubd");
    assert_eq!(
        column(&v, "open"),
        &json!([{"id":"a2","title":"second task renamed","priority":"low","assignee":"ops","dep":"a1",
                 "status":"open","updated":1767265260,"live":true}])
    );
}

#[test]
fn an_old_high_task_is_not_cut_off_by_newer_ones() {
    let dir = std::env::temp_dir().join(format!("hub-high-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("projects")).unwrap();
    std::fs::write(dir.join("projects/alpha.md"), "# Alpha\n").unwrap();
    let add = |id: &str, ts: &str, status: &str, importance: &str| {
        let t = json!({"text": id, "project": "alpha", "status": status, "importance": importance});
        format!(
            "{}\n",
            json!({"ev": "add", "id": id, "node": "a", "ts": ts, "t": t})
        )
    };
    let mut log = add("old-high", "2025-01-01 09:00", "open", "high");
    log += &add("old-runs", "2025-01-01 08:00", "in_progress", "low");
    // More newer tasks than the view holds.
    for n in 0..120 {
        log += &add(&format!("new-{n}"), "2026-01-01 10:00", "open", "med");
    }
    std::fs::write(dir.join("tasks.a.events.jsonl"), log).unwrap();
    let node = runtime::embed::HubNode::open(&dir, "view", fixture::package()).unwrap();
    let list: Value = serde_json::from_str(&node.call("task_list", "{}").unwrap()).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    let items = list["items"].as_array().unwrap();
    assert_eq!(items.len(), 100);
    assert_eq!(items[0]["id"], "old-runs");
    assert_eq!(items[1]["id"], "old-high");
}

#[test]
fn blocked_and_running_tasks_stand_first_the_freshest_on_top() {
    // All of one priority, so only status and time decide.
    let dir = std::env::temp_dir().join(format!("hub-order-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("projects")).unwrap();
    std::fs::write(dir.join("projects/alpha.md"), "# Alpha\n").unwrap();
    let add = |id: &str, ts: &str, status: &str| {
        let t = json!({"text": id, "project": "alpha", "status": status, "importance": "high"});
        format!(
            "{}\n",
            json!({"ev": "add", "id": id, "node": "a", "ts": ts, "t": t})
        )
    };
    let log = [
        add("waits", "2026-01-01 12:00", "open"),
        add("runs", "2026-01-01 10:00", "in_progress"),
        add("stuck", "2026-01-01 11:00", "blocked"),
        add("older", "2026-01-01 09:00", "open"),
    ]
    .concat();
    std::fs::write(dir.join("tasks.a.events.jsonl"), log).unwrap();
    let node = runtime::embed::HubNode::open(&dir, "view", fixture::package()).unwrap();
    let list: Value = serde_json::from_str(&node.call("task_list", "{}").unwrap()).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    let order: Vec<(&str, &str)> = list["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c["id"].as_str().unwrap(), c["status"].as_str().unwrap()))
        .collect();
    assert_eq!(
        order,
        [
            ("stuck", "blocked"),
            ("runs", "in_progress"),
            ("waits", "open"),
            ("older", "open")
        ]
    );
    // A whole number, not 1767268800.0.
    assert_eq!(list["items"][2]["updated"], json!(1767268800));
}

#[test]
fn a_task_set_done_leaves_the_open_column() {
    let v = view("done", "!hub-alpha:hubd");
    let closed = column(&v, "closed");
    assert_eq!(closed[0]["id"], "a1", "closed column: {closed}");
    assert_eq!(closed[0]["title"], "first task");
    assert_eq!(column(&v, "open").as_array().unwrap().len(), 1);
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
    let node = runtime::embed::HubNode::open(&dir, "view", fixture::package()).unwrap();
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

// CONTRACT: The roles of the parts in the view.
fn roles(v: &Value) -> Vec<&str> {
    v["widgets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|w| w["role"].as_str().unwrap())
        .collect()
}

#[test]
fn a_part_with_nothing_to_show_is_not_in_the_view() {
    let dir = std::env::temp_dir().join(format!("hub-empty-parts-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("projects")).unwrap();
    std::fs::write(dir.join("projects/alpha.md"), "# Alpha\n").unwrap();
    let node = runtime::embed::HubNode::open(&dir, "view", fixture::package()).unwrap();
    let view = || serde_json::from_str::<Value>(&node.view("!hub-alpha:hubd").unwrap()).unwrap();
    let empty = view();
    assert_eq!(roles(&empty), Vec::<&str>::new(), "{empty}");
    assert!(!empty.to_string().contains("null"), "{empty}");
    node.call("task_add", r#"{"title":"one","project":"alpha"}"#)
        .unwrap();
    // The graph and the thread have no widget of their own: they stay fallbacks.
    assert_eq!(roles(&view()), ["kanban", "graph", "thread"]);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn projects_come_freshest_first_with_open_tasks_and_the_last_write() {
    let dir = std::env::temp_dir().join(format!("hub-rooms-order-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("projects")).unwrap();
    for name in ["alpha", "beta", "gamma", "silent"] {
        std::fs::write(dir.join(format!("projects/{name}.md")), "").unwrap();
    }
    std::fs::write(dir.join("project-aliases.json"), r#"{"old":"gamma"}"#).unwrap();
    let add = |id: &str, project: &str, ts: &str| {
        format!(
            r#"{{"ev":"add","id":"{id}","node":"a","ts":"{ts}","t":{{"id":"{id}","project":"{project}","text":"t","status":"open"}}}}"#
        )
    };
    let tasks = [
        add("1", "alpha", "2026-01-01 10:00"),
        add("2", "alpha", "2026-01-01 10:01"),
        add("3", "beta", "2026-01-01 10:02"),
        // A change names no project of its own: it counts for the task's.
        r#"{"ev":"set","id":"2","node":"a","ts":"2026-01-03T00:00:00Z","patch":{"status":"done"}}"#
            .to_string(),
    ];
    std::fs::write(dir.join("tasks.a.events.jsonl"), tasks.join("\n") + "\n").unwrap();
    std::fs::write(
        dir.join("journal.a.jsonl"),
        "{\"ts\":\"2026-01-02 00:00\",\"project\":\"old\",\"text\":\"x\"}\n",
    )
    .unwrap();
    let node = runtime::embed::HubNode::open(&dir, "view", fixture::package()).unwrap();
    let rooms: Value = serde_json::from_str(&node.rooms().unwrap()).unwrap();
    let got: Vec<(&str, u64, Option<u64>)> = rooms
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["slug"].as_str().unwrap(),
                r["open"].as_u64().unwrap(),
                r["at"].as_u64(),
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            ("alpha", 1, Some(1_767_398_400)),
            ("gamma", 0, Some(1_767_312_000)),
            ("beta", 1, Some(1_767_261_720)),
            ("silent", 0, None),
        ]
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_task_text_reaches_the_plugin_whole_and_without_its_secret() {
    let dir = std::env::temp_dir().join(format!("hub-long-text-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("projects")).unwrap();
    std::fs::write(dir.join("projects/alpha.md"), "# Alpha\n").unwrap();
    let secret = format!("Bearer {}", "Zx9".repeat(12));
    let long = format!("{} {secret} {} end", "word ".repeat(120), "tail ".repeat(120));
    let huge = "y".repeat(20_001);
    let add = |id: &str, text: &str| {
        let t = json!({"text": text, "project": "alpha", "status": "open"});
        format!(
            "{}\n",
            json!({"ev": "add", "id": id, "node": "a", "ts": "2026-01-01 10:00", "t": t})
        )
    };
    std::fs::write(
        dir.join("tasks.a.events.jsonl"),
        add("long", &long) + &add("huge", &huge),
    )
    .unwrap();
    let node =
        runtime::embed::HubNode::open(&dir, "view", fixture::package()).unwrap();
    let get = |id: &str| -> Value {
        let args = json!({"id": id}).to_string();
        let got: Value = serde_json::from_str(&node.call("task_get", &args).unwrap()).unwrap();
        got["events"][0].clone()
    };
    let event = get("long");
    let text = event["t"]["text"].as_str().unwrap();
    assert!(text.len() > 1000 && text.ends_with(" end"), "{text}");
    assert!(!text.contains("Zx9Zx9"), "the secret stayed");
    assert!(event.get("cut").is_none());
    let event = get("huge");
    assert_eq!(event["t"]["text"].as_str().unwrap().len(), 20_000);
    assert_eq!(event["cut"], json!(true));
    std::fs::remove_dir_all(&dir).unwrap();
}
