// START_AI_HEADER
// MODULE: tests/all/disk_full_test.rs
// PURPOSE: A journal that takes no more: nothing is confirmed that a restart
//          would lose, and the same requests succeed once there is room. The
//          full disk is the journal replaced by a link to /dev/full.
// DEPENDENCIES: tests/all/real_server.rs
// PUBLIC_API: none (tests)
// END_AI_HEADER

use crate::real_server::{http, Server, User, C};
use serde_json::{json, Value};
use std::path::PathBuf;

// CONTRACT: From here the journal takes nothing, until `room`. Call right after
// a restart: a journal already written to stays open.
fn full(server: &Server, journal: &str) -> PathBuf {
    let path = server.dir.join(journal);
    if path.exists() {
        std::fs::rename(&path, path.with_extension("aside")).expect("aside");
    }
    std::os::unix::fs::symlink("/dev/full", &path).expect("link");
    path
}

fn room(path: &PathBuf) {
    std::fs::remove_file(path).expect("unlink");
    let aside = path.with_extension("aside");
    if aside.exists() {
        std::fs::rename(aside, path).expect("back");
    }
}

fn ask(server: &Server, method: &str, path: &str, user: &User, body: Option<&Value>) -> (u16, Value) {
    http(server.port, method, path, Some(&user.token), body).expect("answer")
}

fn bodies(server: &Server, user: &User, room_id: &str) -> Vec<String> {
    let got = server.ok("GET", &format!("{C}/rooms/{room_id}/messages?dir=b&limit=200"), Some(&user.token), None);
    got["chunk"].as_array().expect("chunk").iter().filter_map(|e| e["content"]["body"].as_str()).map(str::to_string).collect()
}

#[test]
fn messages_around_a_full_disk_are_each_there_once_after_a_kill() {
    let mut server = Server::new("disk-full-room");
    let a = server.register("a");
    let b = server.register("b");
    let made = server.ok("POST", &format!("{C}/createRoom"), Some(&a.token), Some(&json!({"preset": "public_chat"})));
    let room_id = made["room_id"].as_str().expect("room").to_string();
    server.ok("POST", &format!("{C}/join/{room_id}"), Some(&b.token), Some(&json!({})));
    let send = |server: &Server, user: &User, txn: &str| {
        let path = format!("{C}/rooms/{room_id}/send/m.room.message/{txn}");
        ask(server, "PUT", &path, user, Some(&json!({"msgtype": "m.text", "body": txn})))
    };
    assert_eq!(send(&server, &a, "a1").0, 200);
    assert_eq!(send(&server, &b, "b1").0, 200);
    server.restart(false);

    let file = std::fs::read_dir(server.dir.join("rooms")).expect("rooms").flatten().map(|e| e.file_name().into_string().expect("name"))
        .find(|n| n.ends_with(".jsonl") && !n.ends_with(".pdumeta.jsonl")).expect("journal");
    let link = full(&server, &format!("rooms/{file}"));
    let (status, got) = send(&server, &a, "a2");
    assert_eq!(status, 507, "{got}");
    assert_eq!(got["errcode"], "M_UNKNOWN");
    assert_eq!(send(&server, &a, "a2").0, 507, "the repeat of an unsaved message");
    assert_eq!(send(&server, &b, "b2").0, 507, "nothing new is taken");
    let topic = ask(&server, "PUT", &format!("{C}/rooms/{room_id}/state/m.room.topic"), &a, Some(&json!({"topic": "no"})));
    assert_eq!(topic.0, 507, "{}", topic.1);
    assert_eq!(bodies(&server, &b, &room_id), ["a2", "b1", "a1"], "reads go on, and only what was in flight is held");

    room(&link);
    let (status, first) = send(&server, &a, "a2");
    assert_eq!(status, 200, "{first}");
    assert_eq!(send(&server, &a, "a2").1["event_id"], first["event_id"], "one event for one transaction");
    assert_eq!(send(&server, &b, "b2").0, 200);
    server.restart(true);
    assert_eq!(bodies(&server, &a, &room_id), ["b2", "a2", "b1", "a1"]);
}

#[test]
fn a_logout_on_a_full_disk_holds_at_once_and_after_the_restart() {
    let mut server = Server::new("disk-full-logout");
    let a = server.register("a");
    let other = server.register("b");
    server.restart(false);
    let link = full(&server, "revoked_devices.jsonl");
    let (status, got) = ask(&server, "POST", &format!("{C}/logout"), &a, Some(&json!({})));
    assert_eq!(status, 507, "{got}");
    let whoami = format!("{C}/account/whoami");
    assert_eq!(ask(&server, "GET", &whoami, &a, None).0, 401, "signed out in memory");
    room(&link);
    server.ok("PUT", &format!("{C}/user/{}/account_data/m.one", other.id), Some(&other.token), Some(&json!({})));
    server.restart(true);
    assert_eq!(ask(&server, "GET", &whoami, &a, None).0, 401, "and on disk once there was room");
}

#[test]
fn a_change_the_disk_did_not_take_is_refused_and_not_applied() {
    let mut server = Server::new("disk-full-rest");
    let a = server.register("a");
    let version = server.ok("POST", &format!("{C}/room_keys/version"), Some(&a.token),
        Some(&json!({"algorithm": "x", "auth_data": {}})))["version"].as_str().expect("version").to_string();
    let keys = json!({"device_keys": {"user_id": a.id, "device_id": a.device, "algorithms": [], "keys": {}, "signatures": {}}});
    let otk = json!({"one_time_keys": {"signed_curve25519:AAAA": {"key": "k"}}});
    let session = format!("{C}/room_keys/keys/!r:x/s1?version={version}");
    let message = json!({"messages": {a.id.clone(): {a.device.clone(): {"body": "key"}}}});
    let data = format!("{C}/user/{}/account_data/m.one", a.id);
    let cases: [(&str, &str, String, Value); 7] = [
        ("account_state.jsonl", "PUT", data.clone(), json!({"n": 1})),
        ("room_key_versions.jsonl", "PUT", format!("{C}/room_keys/version/{version}"), json!({"algorithm": "y", "auth_data": {}})),
        ("room_key_data.jsonl", "PUT", session.clone(), json!({"session_data": {}})),
        ("e2ee_device_keys.jsonl", "POST", format!("{C}/keys/upload"), keys),
        ("e2ee_device_otks.jsonl", "POST", format!("{C}/keys/upload"), otk),
        ("to_device.jsonl", "PUT", format!("{C}/sendToDevice/m.test/1"), message),
        ("aliases.jsonl", "POST", format!("{C}/createRoom"), json!({"room_alias_name": "full"})),
    ];
    for (journal, method, path, body) in &cases {
        server.restart(false);
        let link = full(&server, journal);
        let (status, got) = ask(&server, method, path, &a, Some(body));
        assert!(status >= 500 && got["errcode"] == "M_UNKNOWN", "{journal}: {status} {got}");
        room(&link);
        let (status, got) = ask(&server, method, path, &a, Some(body));
        assert_eq!(status, 200, "{journal}, with room again: {got}");
    }
    server.restart(false);
    let link = full(&server, "accounts.jsonl");
    let mut register = json!({"username": "late", "password": "sync-exact", "auth": {"type": "m.login.dummy"}});
    let path = format!("{C}/register");
    let (_, challenge) = http(server.port, "POST", &path, None, Some(&register)).expect("answer");
    register["auth"]["session"] = challenge["session"].clone();
    let (status, got) = http(server.port, "POST", &path, None, Some(&register)).expect("answer");
    assert_eq!(status, 507, "{got}");
    room(&link);
    server.register("late");

    // A one-time key is handed out only once it is off the disk.
    server.restart(false);
    let link = full(&server, "e2ee_device_otks.jsonl");
    let claim = json!({"one_time_keys": {a.id.clone(): {a.device.clone(): "signed_curve25519"}}});
    let claimed = |server: &Server| ask(server, "POST", &format!("{C}/keys/claim"), &a, Some(&claim)).1["one_time_keys"][&a.id][&a.device].clone();
    assert_eq!(claimed(&server), Value::Null);
    room(&link);
    assert!(claimed(&server)["signed_curve25519:AAAA"].is_object());

    server.restart(true);
    assert_eq!(claimed(&server), Value::Null, "handed out once");
    assert_eq!(server.ok("GET", &data, Some(&a.token), None)["n"], 1);
    assert_eq!(server.ok("GET", &session, Some(&a.token), None)["session_data"], json!({}));
    server.ok("GET", &format!("{C}/directory/room/%23full:localhost"), Some(&a.token), None);
}

#[test]
fn compaction_leaves_what_still_waits_for_the_disk() {
    let dir = test_dir::TestDir::new("disk-full-compact");
    let state = mrgd::state::AppState::with_data_dir(dir.to_path_buf());
    let event = |id: &str| json!({"event_id": id, "type": "m.room.message", "room_id": "!r:x", "content": {}});
    // A line twice, so that compaction has something to rewrite.
    state.persist_room_event("!r:x", &event("$1")).expect("written");
    state.persist_room_event("!r:x", &event("$1")).expect("written");
    let journal = dir.join("rooms").join(format!("{}.jsonl", mrgd::persist::sanitize_filename("!r:x")));
    let other = dir.join("rooms").join(format!("{}.jsonl", mrgd::persist::sanitize_filename("!other:x")));
    std::os::unix::fs::symlink("/dev/full", &other).expect("link");
    state.persist_room_event("!other:x", &event("$o")).expect_err("no room");
    // Behind: a line of the first room waits behind the other's.
    state.persist_room_event("!r:x", &event("$2")).expect_err("queued");
    // Unlinked first: compaction reads every journal, and /dev/full never ends.
    std::fs::remove_file(&other).expect("unlink");
    mrgd::persist::compact_all(&dir);
    state.flush_unwritten().expect("room again");
    let ids: Vec<String> = std::fs::read_to_string(&journal).expect("journal").lines()
        .map(|l| serde_json::from_str::<Value>(l).expect("line")["event_id"].as_str().expect("id").to_string()).collect();
    assert_eq!(ids, ["$1", "$2"]);
}
