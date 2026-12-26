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
    card_with(&hub, id, &["stage", "branch", "huge", "big0", "big9", "z"])
}

fn card_with(hub: &HubNode, id: &str, keys: &[&str]) -> Value {
    let args = match keys {
        [] => json!({}),
        keys => json!({ "extra": keys }),
    };
    let listed = hub.call("task_list", &args.to_string()).expect("list");
    let answer: Value = serde_json::from_str(&listed).unwrap();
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
    let hub = HubNode::open(&dir, "reader", fixture::package()).expect("open");
    let mut keys: Vec<String> = (0..100).map(|i| format!("k{i:03}")).collect();
    keys.extend((0..10).map(|i| format!("big{i}")));
    keys.push("huge".into());
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let many = card_with(&hub, "n-1", &keys);
    assert_eq!(many["extra"].as_object().unwrap().len(), 32);
    let big = card_with(&hub, "n-2", &keys);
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

#[test]
fn a_card_carries_only_the_keys_asked_for() {
    let dir = hub_dir("asked");
    let rows = json!([add("n-1", json!({"text": "t", "project": "home", "stage": 1, "tags": ["a"]}))]);
    write_logs(&dir, &json!({ "n": rows }));
    let hub = HubNode::open(&dir, "reader", fixture::package()).expect("open");
    assert!(card_with(&hub, "n-1", &[]).get("extra").is_none());
    assert_eq!(card_with(&hub, "n-1", &["stage", "absent"])["extra"], json!({"stage": 1}));
}

#[test]
fn a_field_written_last_stays_when_the_older_ones_fill_the_task() {
    // Every place and byte taken by older fields, in one line and in many.
    let full: Map<String, Value> = (0..32).map(|i| (format!("old{i:02}"), json!("x".repeat(900)))).collect();
    let many: Map<String, Value> = (0..32).map(|i| (format!("old{i:02}"), json!(i))).collect();
    for (tag, old) in [("bytes", full), ("keys", many)] {
        let dir = hub_dir(&format!("last-{tag}"));
        let rows = json!([
            add("n-1", json!({"text": "t", "project": "home"})),
            set(1, "n-1", Value::Object(old)),
            set(2, "n-1", json!({"stage": {"at": "review"}})),
        ]);
        write_logs(&dir, &json!({ "n": rows }));
        assert_eq!(card(&dir, "n-1")["extra"]["stage"], json!({"at": "review"}), "{tag}");
    }
    // And beside large ones in the very line that sets it.
    let dir = hub_dir("last-line");
    let mut line: Map<String, Value> = (0..20).map(|i| (format!("a{i:02}"), json!("x".repeat(900)))).collect();
    line.insert("stage".into(), json!("review"));
    line.insert("text".into(), json!("t"));
    line.insert("project".into(), json!("home"));
    write_logs(&dir, &json!({ "n": [add("n-1", Value::Object(line))] }));
    assert_eq!(card(&dir, "n-1")["extra"]["stage"], "review");
}

#[test]
fn what_stays_follows_the_times_of_the_events_not_the_names_of_the_logs() {
    let keys: Vec<String> = (0..8).map(|i| format!("w{i}")).collect();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    // Eight values of 900 bytes, written in turn by two nodes; four fit.
    let write = |minute: u32, i: usize, node: &str| {
        let ts = format!("2026-01-01 00:{minute:02}");
        let patch = Map::from_iter([(format!("w{i}"), json!("x".repeat(900)))]);
        json!({"ts": ts, "node": node, "ev": "set", "id": "n-1", "patch": patch})
    };
    let mut seen = Vec::new();
    for (tag, first, second) in [("ab", "a", "b"), ("ba", "b", "a")] {
        let dir = hub_dir(&format!("order-{tag}"));
        let mut one = vec![add("n-1", json!({"text": "t", "project": "home"}))];
        one[0]["node"] = json!(first);
        let mut two = Vec::new();
        for i in 0..8 {
            let minute = 1 + i as u32;
            match i % 2 {
                0 => one.push(write(minute, i, first)),
                _ => two.push(write(minute, i, second)),
            }
        }
        write_logs(&dir, &json!({ first: one, second: two }));
        let hub = HubNode::open(&dir, "reader", fixture::package()).expect("open");
        let card = card_with(&hub, "n-1", &keys);
        let kept: Vec<String> = card["extra"].as_object().unwrap().keys().cloned().collect();
        seen.push(kept);
    }
    assert_eq!(seen[0], ["w4", "w5", "w6", "w7"]);
    assert_eq!(seen[1], seen[0]);
}
