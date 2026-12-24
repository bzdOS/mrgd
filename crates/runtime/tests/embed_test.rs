// START_AI_HEADER
// MODULE: crates/runtime/tests/embed_test.rs
// PURPOSE: The hub inside an application, from an empty directory: one room,
//          a task added and closed through the plugin's actions shows in the
//          view's columns, and a second open sees the same. Needs no external
//          program, so it passes with an empty PATH.
// DEPENDENCIES: runtime::embed, serde_json
// END_AI_HEADER
#![cfg(feature = "scripting")]

#[path = "fixtures/hub_plugin/package.rs"]
mod fixture;

use runtime::embed::HubNode;
use serde_json::{json, Value};

fn parsed(s: Result<String, String>) -> Value {
    serde_json::from_str(&s.expect("hub call")).expect("json")
}

// CONTRACT: The data of one role of a room's view.
fn part(hub: &HubNode, room: &str, role: &str) -> Value {
    parsed(hub.view(room))["widgets"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["role"] == role)
        .map(|w| w["data"].clone())
        .unwrap_or_else(|| panic!("no part {role}"))
}

// Each kanban column is its own part; an empty one is not in the view.
fn column(hub: &HubNode, room: &str, name: &str) -> Value {
    parsed(hub.view(room))["widgets"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|w| w["role"] == "kanban")
        .find_map(|w| w["data"]["columns"].get(name).cloned())
        .unwrap_or_else(|| json!([]))
}

fn titles(column: &Value) -> Vec<&str> {
    column
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["title"].as_str().unwrap())
        .collect()
}

#[test]
fn an_empty_directory_becomes_a_working_hub() {
    let dir = std::env::temp_dir().join(format!("mhs_embed_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let hub = HubNode::open(&dir, "phone", fixture::package()).expect("open");
    let rooms = parsed(hub.rooms());
    assert_eq!(
        rooms,
        json!([{"id":"!hub-home:hubd","slug":"home","name":"Home","open":0,"at":null}])
    );
    let room = rooms[0]["id"].as_str().unwrap();

    let id = parsed(hub.call("task_add", r#"{"title":"write the letter"}"#))["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(titles(&column(&hub, room, "open")), ["write the letter"]);
    assert!(titles(&column(&hub, room, "closed")).is_empty());

    let done = json!({"id": id, "status": "done"}).to_string();
    hub.call("task_set", &done).expect("task_set");
    assert!(titles(&column(&hub, room, "open")).is_empty());
    assert_eq!(titles(&column(&hub, room, "closed")), ["write the letter"]);

    hub.call("report", r#"{"text":"sent it"}"#).expect("report");
    hub.call("presence", r#"{"status":"here","state":"working"}"#)
        .expect("presence");
    assert_eq!(part(&hub, room, "journal")["entries"][0]["text"], "sent it");
    assert_eq!(part(&hub, room, "presence")["people"][0]["name"], "phone");
    assert_eq!(
        parsed(hub.call("whatsnew", "{}"))["journal"][0]["text"],
        "sent it"
    );
    assert!(hub
        .call("task_set", r#"{"id":"nobody-1","status":"done"}"#)
        .is_err());
    assert!(hub.call("no_such_tool", "{}").is_err());
    assert_eq!(
        parsed(Ok(hub.status())),
        json!({"state":"offline","at":null,"joined":false,
            "plugin":{"version":"1","from":"app"}})
    );

    let view = hub.view(room).unwrap();
    drop(hub);
    let again = HubNode::open(&dir, "phone", fixture::package()).expect("reopen");
    assert_eq!(again.view(room).unwrap(), view);
    let listed = parsed(again.call("task_list", r#"{"status":"closed"}"#));
    assert_eq!(listed["items"][0]["id"], id.as_str());
    let _ = std::fs::remove_dir_all(&dir);
}
