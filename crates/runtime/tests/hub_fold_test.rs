// START_AI_HEADER
// MODULE: crates/runtime/tests/hub_fold_test.rs
// PURPOSE: The task logs of fixtures/hub_fold.json fold into what that file
//          expects (hubd checks the same file), and an application writes a
//          change that every fold puts after what the application has read.
// DEPENDENCIES: runtime::embed, serde_json
// END_AI_HEADER
#![cfg(feature = "scripting")]

#[path = "fixtures/hub_plugin/package.rs"]
mod fixture;

use runtime::embed::HubNode;
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};

fn hub_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("mhs_fold_{tag}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("projects")).unwrap();
    std::fs::write(dir.join("projects/home.md"), "# Home\n").unwrap();
    dir
}

fn write_logs(dir: &Path, logs: &Value) {
    for (node, rows) in logs.as_object().unwrap() {
        let text: String = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|r| format!("{r}\n"))
            .collect();
        std::fs::write(dir.join(format!("tasks.{node}.events.jsonl")), text).unwrap();
    }
}

// CONTRACT: The tasks a node opening `dir` sees, in the fixture's form.
fn tasks(dir: &Path) -> Value {
    let hub = HubNode::open(dir, "reader", fixture::package()).expect("open");
    let answer: Value = serde_json::from_str(&hub.call("task_list", "{}").expect("list")).unwrap();
    let mut out = Map::new();
    // An empty Lua list may come as an object.
    for card in answer["items"].as_array().into_iter().flatten() {
        let status = if card["closed"] == true {
            "done"
        } else {
            "open"
        };
        let id = card["id"].as_str().unwrap().to_string();
        out.insert(id, json!({"text": card["title"], "status": status}));
    }
    Value::Object(out)
}

#[test]
fn the_logs_of_the_fixture_fold_into_its_tasks() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/hub_fold.json")).unwrap();
    let mut wrong = Vec::new();
    let all = ["cases", "mrgd_only"]
        .iter()
        .flat_map(|k| fixture[*k].as_array().unwrap());
    for (n, case) in all.enumerate() {
        let dir = hub_dir(&format!("case{n}"));
        write_logs(&dir, &case["logs"]);
        let got = tasks(&dir);
        if got != case["tasks"] {
            wrong.push(format!("{}: {got}", case["name"]));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_change_made_after_reading_another_wins_whatever_the_names_and_clocks() {
    // "zz" is ahead of the device in name order and years ahead in time.
    let dir = hub_dir("after");
    let far = "2099-01-01 00:00";
    write_logs(
        &dir,
        &json!({"zz": [
            {"ts": far, "node": "zz", "ev": "add", "id": "zz-1",
             "t": {"text": "made by zz", "project": "home", "status": "open"}},
            {"ts": far, "node": "zz", "ev": "set", "id": "zz-1", "patch": {"status": "done"}},
        ]}),
    );
    let hub = HubNode::open(&dir, "bc", fixture::package()).expect("open");
    hub.call("task_set", r#"{"id":"zz-1","status":"open"}"#)
        .expect("task_set");
    assert_eq!(tasks(&dir)["zz-1"]["status"], "open");
    let written = std::fs::read_to_string(dir.join("tasks.bc.events.jsonl")).unwrap();
    assert!(written.contains(r#""ts":"2099-01-01 00:01""#), "{written}");
}
