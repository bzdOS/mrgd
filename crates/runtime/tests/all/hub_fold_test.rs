// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_fold_test.rs
// PURPOSE: The task logs of fixtures/hub_fold.json fold into what that file
//          expects (hubd checks the same file), and an application writes a
//          change that every fold puts after what the application has read.
// DEPENDENCIES: runtime::embed, serde_json
// END_AI_HEADER
#![cfg(feature = "scripting")]

use crate::fixture;

use runtime::embed::HubNode;
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};

fn hub_dir(tag: &str) -> test_dir::TestDir {
    let dir = test_dir::TestDir::new(format!("mhs_fold_{tag}_{}", std::process::id()));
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
    let fixture: Value = serde_json::from_str(include_str!("../fixtures/hub_fold.json")).unwrap();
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

// CONTRACT: The card of task `id` as the plugin reads it.
fn card(dir: &Path, id: &str) -> Value {
    let hub = HubNode::open(dir, "reader", fixture::package()).expect("open");
    let answer: Value = serde_json::from_str(&hub.call("task_list", "{}").expect("list")).unwrap();
    let items = answer["items"].as_array().expect("items");
    items.iter().find(|c| c["id"] == id).expect("card").clone()
}

fn add(id: &str, task: Value) -> Value {
    json!({"ts": "2026-01-01 00:00", "node": "n", "ev": "add", "id": id, "t": task})
}

fn set(minute: u32, id: &str, patch: Value) -> Value {
    let ts = format!("2026-01-01 {:02}:{:02}", minute / 60, minute % 60);
    json!({"ts": ts, "node": "n", "ev": "set", "id": id, "patch": patch})
}

#[test]
fn a_field_the_core_does_not_know_stays_on_the_card_past_the_event_tail() {
    let dir = hub_dir("extra");
    let mut rows = vec![
        add("n-1", json!({"text": "kept", "project": "home"})),
        add("n-2", json!({"text": "busy", "project": "home"})),
        set(
            1,
            "n-1",
            json!({"stage": {"at": "review", "sha": null}, "branch": "task/x"}),
        ),
    ];
    // far more events than a view hands the plugin
    rows.extend((0..300).map(|i| set(2 + i, "n-2", json!({"text": "busy"}))));
    write_logs(&dir, &json!({ "n": rows }));
    let card_of = card(&dir, "n-1");
    assert_eq!(
        card_of["extra"]["stage"],
        json!({"at": "review"}),
        "{card_of}"
    );
    assert_eq!(card_of["extra"]["branch"], "task/x", "{card_of}");

    rows.push(set(400, "n-1", json!({"stage": null})));
    write_logs(&dir, &json!({ "n": rows }));
    let card_of = card(&dir, "n-1");
    assert!(card_of["extra"].get("stage").is_none(), "{card_of}");
    assert_eq!(card_of["extra"]["branch"], "task/x", "{card_of}");

    rows.push(set(401, "n-1", json!({"status": "done"})));
    write_logs(&dir, &json!({ "n": rows }));
    let card_of = card(&dir, "n-1");
    assert!(card_of.get("extra").is_none(), "{card_of}");
}

#[test]
fn the_unknown_fields_of_a_task_are_bounded() {
    let dir = hub_dir("bounds");
    let many: Map<String, Value> = (0..100).map(|i| (format!("k{i:03}"), json!(i))).collect();
    let big: Map<String, Value> = (0..10)
        .map(|i| (format!("big{i}"), json!("x".repeat(900))))
        .collect();
    let rows = json!([
        add("n-1", json!({"text": "many", "project": "home"})),
        set(1, "n-1", Value::Object(many)),
        add("n-2", json!({"text": "big", "project": "home"})),
        set(2, "n-2", Value::Object(big)),
        set(
            3,
            "n-2",
            json!({"huge": "y".repeat(5000), "big0": "z".repeat(5000)})
        ),
    ]);
    write_logs(&dir, &json!({ "n": rows }));
    let many = card(&dir, "n-1")["extra"].as_object().unwrap().len();
    assert_eq!(many, 32);
    let big = card(&dir, "n-2");
    let extra = big["extra"].as_object().unwrap();
    assert!(
        extra.get("huge").is_none() && extra.get("big0").is_none(),
        "{big}"
    );
    assert!(big["extra"].to_string().len() < 4096 + 512, "{big}");
}

#[test]
fn the_open_review_of_a_task_stands_on_its_card() {
    let dir = hub_dir("review");
    let review = |minute: u32, r: Value| {
        let ts = format!("2026-01-01 00:{minute:02}");
        json!({"ts": ts, "node": "n", "ev": "review", "id": "n-1", "r": r})
    };
    let mut rows = vec![
        add(
            "n-1",
            json!({"text": "held", "project": "home", "review": {"need": ["home", "other"]}}),
        ),
        review(
            1,
            json!({"kind": "verdict", "project": "home", "verdict": "agree"}),
        ),
    ];
    write_logs(&dir, &json!({ "n": rows }));
    assert_eq!(
        card(&dir, "n-1")["review"],
        json!([{"project": "home", "said": "agree"}, {"project": "other", "said": "pending"}])
    );
    rows.push(review(
        2,
        json!({"kind": "verdict", "project": "other", "verdict": "agree"}),
    ));
    write_logs(&dir, &json!({ "n": rows }));
    assert!(card(&dir, "n-1").get("review").is_none());
}
