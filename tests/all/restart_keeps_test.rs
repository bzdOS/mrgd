// START_AI_HEADER
// MODULE: tests/all/restart_keeps_test.rs
// PURPOSE: Whatever the server confirmed to a client reads the same after it was
//          killed and started again. Every client-API route that writes has a row
//          here: a write and the reads that show it. A new writing route without
//          a row fails the test, so it cannot be added without saying what a
//          restart keeps of it.
// DEPENDENCIES: tests/all/real_server.rs, the route table's source
// END_AI_HEADER

use crate::common;
use crate::real_server::{http, Server, User, C};
use serde_json::{json, Value};
use std::collections::BTreeSet;

// Routes that write nothing a restart could lose.
const KEEPS_NOTHING: [(&str, &str); 7] = [
    ("/_mrgd/hub_sync", "asks for a hub exchange, which keeps its own state"),
    ("/_matrix/client/v1/sync", "reads (sliding sync)"),
    ("/user_directory/search", "reads"),
    ("/keys/query", "reads"),
    ("/user/{user_id}/filter", "filters are not stored: every one has the id 0 and filters nothing"),
    ("/rooms/{room_id}/typing/{user_id}", "typing lasts seconds"),
    ("/rooms/{room_id}/forget", "forgetting changes nothing"),
];

// CONTRACT: The paths of the routes that take PUT, POST or DELETE, as the source
// of the route table names them.
fn writing_routes() -> BTreeSet<String> {
    let source: String = include_str!("../../crates/mrgd-server/src/lib.rs")
        .lines()
        .filter(|l| !l.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    let mut found = BTreeSet::new();
    for call in source.split(".route(").skip(1) {
        let mut depth = 1;
        let end = call.find(|c| {
            depth += match c {
                '(' => 1,
                ')' => -1,
                _ => 0,
            };
            depth == 0
        });
        let call = &call[..end.expect("route call")];
        if ["put(", "post(", "delete(", "patch("].iter().any(|verb| call.contains(verb)) {
            let path = call.split('"').nth(1).expect("route path");
            let path = if path.ends_with("/sync") { "/_matrix/client/v1/sync" } else { path };
            found.insert(path.to_string());
        }
    }
    found
}

struct Read {
    method: &'static str,
    path: String,
    token: String,
    body: Option<Value>,
    // Which part of the answer is compared: a JSON pointer, "" for all of it.
    part: String,
}

struct Writes<'a> {
    server: &'a Server,
    rows: BTreeSet<&'static str>,
    reads: Vec<(&'static str, Read)>,
}

impl Writes<'_> {
    fn call(&mut self, row: &'static str, method: &str, path: &str, token: &str, body: Value) -> Value {
        self.rows.insert(row);
        self.server.ok(method, &format!("{C}{path}"), Some(token), Some(&body))
    }

    // CONTRACT: A call behind the password prompt.
    fn confirmed(&mut self, row: &'static str, method: &str, path: &str, user: &User, mut body: Value) {
        let path = format!("{C}{path}");
        let (status, asked) = http(self.server.port, method, &path, Some(&user.token), Some(&body)).expect("answer");
        assert_eq!(status, 401, "{method} {path}: {asked}");
        body["auth"] = json!({"type": "m.login.password", "session": asked["session"],
                              "identifier": {"type": "m.id.user", "user": user.id}, "password": "sync-exact"});
        self.rows.insert(row);
        self.server.ok(method, &path, Some(&user.token), Some(&body));
    }

    fn shows(&mut self, row: &'static str, token: &str, path: &str, part: &str) {
        let read = Read { method: "GET", path: format!("{C}{path}"), token: token.into(), body: None, part: part.into() };
        self.reads.push((row, read));
    }

    fn asks(&mut self, row: &'static str, token: &str, path: &str, body: Value, part: &str) {
        let path = format!("{C}{path}");
        let read = Read { method: "POST", path, token: token.into(), body: Some(body), part: part.into() };
        self.reads.push((row, read));
    }

    fn answers(&self) -> Vec<(&'static str, String, u16, Value)> {
        self.reads
            .iter()
            .map(|(row, r)| {
                let (status, mut got) = http(self.server.port, r.method, &r.path, Some(&r.token), r.body.as_ref())
                    .unwrap_or_else(|| panic!("{}: no answer", r.path));
                if let Some(devices) = got.get_mut("devices").and_then(Value::as_array_mut) {
                    devices.iter_mut().for_each(|d| d["last_seen_ts"] = Value::Null);
                }
                let part = got.pointer(&r.part).cloned().unwrap_or(Value::Null);
                (*row, format!("{} {}", r.path, r.part), status, part)
            })
            .collect()
    }
}

fn login(server: &Server, name: &str, device: &str) -> (u16, Value) {
    let body = json!({"type": "m.login.password", "identifier": {"type": "m.id.user", "user": name},
                      "password": "sync-exact", "device_id": device});
    http(server.port, "POST", &format!("{C}/login"), None, Some(&body)).expect("login")
}

fn write_everything(w: &mut Writes) {
    let [a, b, moderator] = ["a", "b", "moderator"].map(|n| w.server.register(n));
    w.rows.insert("/register");
    w.shows("/register", &a.token, "/account/whoami", "");
    let t = a.token.as_str();

    // Rooms.
    let made = w.call("/createRoom", "POST", "/createRoom", t, json!({"room_alias_name": "kept", "name": "Kept"}));
    let room = made["room_id"].as_str().expect("room_id").to_string();
    w.shows("/createRoom", t, "/directory/room/%23kept:localhost", "/room_id");
    let r = format!("/rooms/{room}");
    for user in [&b, &moderator] {
        w.call("/rooms/{room_id}/invite", "POST", &format!("{r}/invite"), t, json!({"user_id": user.id}));
    }
    w.call("/join/{room_id_or_alias}", "POST", "/join/%23kept:localhost", &moderator.token, json!({}));
    w.call("/rooms/{room_id}/join", "POST", &format!("{r}/join"), &b.token, json!({}));
    w.shows("/rooms/{room_id}/join", t, &format!("{r}/state/m.room.member/{}", b.id), "");
    let send = "/rooms/{room_id}/send/{event_type}/{txn_id}";
    let msg = json!({"msgtype": "m.text", "body": "one"});
    let first = w.call(send, "PUT", &format!("{r}/send/m.room.message/x1"), t, msg.clone());
    let second = w.call(send, "PUT", &format!("{r}/send/m.room.message/x2"), t, msg);
    let (first, second) = (first["event_id"].as_str().expect("id"), second["event_id"].as_str().expect("id"));
    w.shows(send, t, &format!("{r}/messages?dir=b&limit=50"), "/chunk");
    w.call("/rooms/{room_id}/redact/{event_id}/{txn_id}", "PUT", &format!("{r}/redact/{second}/x3"), t, json!({}));
    w.shows("/rooms/{room_id}/redact/{event_id}/{txn_id}", t, &format!("{r}/messages?dir=b&limit=50"), "/chunk");
    w.call("/rooms/{room_id}/state/{event_type}", "PUT", &format!("{r}/state/m.room.topic"), t, json!({"topic": "t"}));
    w.shows("/rooms/{room_id}/state/{event_type}", t, &format!("{r}/state/m.room.topic"), "");
    w.call("/rooms/{room_id}/state/{event_type}/", "PUT", &format!("{r}/state/m.room.avatar/"), t, json!({"url": "mxc://a/b"}));
    w.shows("/rooms/{room_id}/state/{event_type}/", t, &format!("{r}/state/m.room.avatar"), "");
    w.call("/rooms/{room_id}/state/{event_type}/{state_key}", "PUT", &format!("{r}/state/m.test/k"), t, json!({"v": 1}));
    w.shows("/rooms/{room_id}/state/{event_type}/{state_key}", t, &format!("{r}/state/m.test/k"), "");
    w.call("/rooms/{room_id}/kick", "POST", &format!("{r}/kick"), t, json!({"user_id": b.id}));
    w.shows("/rooms/{room_id}/kick", t, &format!("{r}/state/m.room.member/{}", b.id), "/membership");
    w.call("/rooms/{room_id}/ban", "POST", &format!("{r}/ban"), t, json!({"user_id": b.id}));
    w.call("/rooms/{room_id}/unban", "POST", &format!("{r}/unban"), t, json!({"user_id": b.id}));
    w.shows("/rooms/{room_id}/unban", t, &format!("{r}/state/m.room.member/{}", b.id), "/membership");
    w.call("/rooms/{room_id}/leave", "POST", &format!("{r}/leave"), &moderator.token, json!({}));
    w.shows("/rooms/{room_id}/leave", t, &format!("{r}/state/m.room.member/{}", moderator.id), "/membership");

    // Read state and reports.
    let marks = "/rooms/{room_id}/read_markers";
    w.call(marks, "POST", &format!("{r}/read_markers"), t, json!({"m.fully_read": first, "m.read.private": first}));
    w.shows(marks, t, "/sync", &format!("/rooms/join/{room}/account_data"));
    let receipt = "/rooms/{room_id}/receipt/{receipt_type}/{event_id}";
    w.call(receipt, "POST", &format!("{r}/receipt/m.read/{first}"), t, json!({}));
    w.shows(receipt, t, "/sync", &format!("/rooms/join/{room}/ephemeral"));
    let report = "/rooms/{room_id}/report/{event_id}";
    w.call(report, "POST", &format!("{r}/report/{first}"), t, json!({"reason": "r"}));
    let inbox = format!("/user/{}/account_data/m.room_reports", moderator.id);
    w.shows(report, &moderator.token, &inbox, "");

    // Account data and tags, set, changed and removed.
    let user = format!("/user/{}", a.id);
    let global = "/user/{user_id}/account_data/{event_type}";
    for (kind, content) in [("m.direct", json!({"x": [room]})), ("m.secret_storage.default_key", json!({"key": "k"}))] {
        w.call(global, "PUT", &format!("{user}/account_data/{kind}"), t, json!({"old": true}));
        w.call(global, "PUT", &format!("{user}/account_data/{kind}"), t, content);
        w.shows(global, t, &format!("{user}/account_data/{kind}"), "");
    }
    let per_room = "/user/{user_id}/rooms/{room_id}/account_data/{event_type}";
    w.call(per_room, "PUT", &format!("{user}/rooms/{room}/account_data/m.test"), t, json!({"n": 1}));
    w.shows(per_room, t, &format!("{user}/rooms/{room}/account_data/m.test"), "");
    let tag = "/user/{user_id}/rooms/{room_id}/tags/{tag}";
    w.call(tag, "PUT", &format!("{user}/rooms/{room}/tags/m.favourite"), t, json!({"order": 0.5}));
    w.call(tag, "PUT", &format!("{user}/rooms/{room}/tags/u.gone"), t, json!({}));
    w.call(tag, "DELETE", &format!("{user}/rooms/{room}/tags/u.gone"), t, json!({}));
    w.shows(tag, t, &format!("{user}/rooms/{room}/tags"), "");

    // Keys.
    let query = json!({"device_keys": {a.id.clone(): [], b.id.clone(): []}});
    let device_keys = json!({"user_id": a.id, "device_id": a.device, "algorithms": [],
                             "keys": {format!("ed25519:{}", a.device): "dev"}, "signatures": {}});
    let upload = json!({"device_keys": device_keys, "one_time_keys": {"signed_curve25519:AAAA": {"key": "o"}}});
    w.call("/keys/upload", "POST", "/keys/upload", t, upload);
    w.asks("/keys/upload", t, "/keys/query", query.clone(), "/device_keys");
    let claim = json!({"one_time_keys": {a.id.clone(): {a.device.clone(): "signed_curve25519"}}});
    w.call("/keys/claim", "POST", "/keys/claim", &b.token, claim.clone());
    w.asks("/keys/claim", &b.token, "/keys/claim", claim, "/one_time_keys");
    let key = |usage: &str, name: &str| json!({"user_id": a.id, "usage": [usage], "keys": {format!("ed25519:{name}"): name}});
    let signing = "/keys/device_signing/upload";
    let three = json!({"master_key": key("master", "MASTER"), "self_signing_key": key("self_signing", "SELF"),
                       "user_signing_key": key("user_signing", "USER")});
    w.confirmed(signing, "POST", signing, &a, three);
    for part in ["/master_keys", "/self_signing_keys", "/user_signing_keys"] {
        w.asks(signing, t, "/keys/query", query.clone(), part);
    }
    let signatures = "/keys/signatures/upload";
    let mut signed_master = key("master", "MASTER");
    signed_master["signatures"] = json!({a.id.clone(): {format!("ed25519:{}", a.device): "by-device"}});
    let mut signed_device = device_keys.clone();
    signed_device["signatures"] = json!({a.id.clone(): {"ed25519:SELF": "by-self"}});
    let upload = json!({a.id.clone(): {"MASTER": signed_master, a.device.clone(): signed_device}});
    w.call(signatures, "POST", signatures, t, upload);
    w.asks(signatures, t, "/keys/query", query.clone(), "/master_keys");
    w.asks(signatures, t, "/keys/query", query.clone(), "/device_keys");

    // Key backup.
    let version = "/room_keys/version";
    let made = w.call(version, "POST", version, t, json!({"algorithm": "m.test", "auth_data": {"v": 1}}));
    let v = made["version"].as_str().expect("version").to_string();
    let session = json!({"first_message_index": 0, "forwarded_count": 0, "is_verified": true, "session_data": {}});
    w.call("/room_keys/version/{version}", "PUT", &format!("{version}/{v}"), t,
           json!({"algorithm": "m.test", "auth_data": {"v": 2}, "version": v}));
    w.shows("/room_keys/version/{version}", t, &format!("{version}/{v}"), "/auth_data");
    let q = format!("?version={v}");
    let all = json!({"rooms": {"!one:x": {"sessions": {"s1": session}}, "!two:x": {"sessions": {"s": session}}}});
    w.call("/room_keys/keys", "PUT", &format!("/room_keys/keys{q}"), t, all);
    w.call("/room_keys/keys/{room_id}", "PUT", &format!("/room_keys/keys/!three:x{q}"), t, json!({"sessions": {"s": session}}));
    let one = "/room_keys/keys/{room_id}/{session_id}";
    w.call(one, "PUT", &format!("/room_keys/keys/!one:x/s2{q}"), t, session.clone());
    w.call(one, "DELETE", &format!("/room_keys/keys/!one:x/s1{q}"), t, json!({}));
    w.call("/room_keys/keys/{room_id}", "DELETE", &format!("/room_keys/keys/!two:x{q}"), t, json!({}));
    w.shows(one, t, &format!("/room_keys/keys{q}"), "");
    let other = w.call(version, "POST", version, &b.token, json!({"algorithm": "m.test", "auth_data": {}}));
    let other = other["version"].as_str().expect("version").to_string();
    w.call("/room_keys/keys", "DELETE", &format!("/room_keys/keys?version={other}"), &b.token, json!({}));
    w.call("/room_keys/version/{version}", "DELETE", &format!("{version}/{other}"), &b.token, json!({}));
    w.shows("/room_keys/version/{version}", &b.token, version, "");

    // Pushers, to-device, media.
    let pusher = json!({"pushkey": "k", "app_id": "a", "kind": "http", "app_display_name": "A",
                        "device_display_name": "D", "lang": "en", "data": {"url": "http://127.0.0.1:1/_matrix/push/v1/notify"}});
    w.call("/pushers/set", "POST", "/pushers/set", t, pusher);
    w.shows("/pushers/set", t, "/pushers", "");
    let to_device = "/sendToDevice/{event_type}/{txn_id}";
    let message = json!({"messages": {b.id.clone(): {b.device.clone(): {"body": "key"}}}});
    w.call(to_device, "PUT", "/sendToDevice/m.test/d1", t, message);
    w.shows(to_device, &b.token, "/sync", "/to_device");
    for upload in ["/_matrix/client/v1/media/upload", "/_matrix/media/v3/upload"] {
        let (status, got) = http(w.server.port, "POST", upload, Some(t), Some(&json!({"file": upload}))).expect("upload");
        assert_eq!(status, 200, "{got}");
        w.rows.insert(upload);
        let media = got["content_uri"].as_str().expect("uri").trim_start_matches("mxc://");
        let path = format!("/_matrix/client/v1/media/download/{media}");
        w.reads.push((upload, Read { method: "GET", path, token: a.token.clone(), body: None, part: String::new() }));
    }

    // Devices: a login that uploads no keys, and each way of ending one.
    let sessions: Vec<Value> = ["KEYLESS", "OUT", "DELETED", "LISTED"].iter().map(|d| login(w.server, "a", d).1).collect();
    w.rows.insert("/login");
    let token = |i: usize| sessions[i]["access_token"].as_str().expect("token").to_string();
    w.call("/logout", "POST", "/logout", &token(1), json!({}));
    w.confirmed("/devices/{device_id}", "DELETE", "/devices/DELETED", &a, json!({}));
    w.confirmed("/delete_devices", "POST", "/delete_devices", &a, json!({"devices": ["LISTED"]}));
    w.shows("/login", &token(0), "/devices", "");
    for (row, i) in [("/logout", 1), ("/devices/{device_id}", 2), ("/delete_devices", 3)] {
        w.shows(row, &token(i), "/account/whoami", "/errcode");
    }

    // Ending sessions and accounts.
    let [c, d, e] = ["c", "d", "e"].map(|n| w.server.register(n));
    w.call("/logout/all", "POST", "/logout/all", &c.token, json!({}));
    w.shows("/logout/all", &c.token, "/account/whoami", "/errcode");
    let other = login(w.server, "d", "OTHER").1["access_token"].as_str().expect("token").to_string();
    w.confirmed("/account/password", "POST", "/account/password", &d, json!({"new_password": "changed-password"}));
    w.shows("/account/password", &other, "/account/whoami", "/errcode");
    w.shows("/account/password", &d.token, "/account/whoami", "");
    w.confirmed("/account/deactivate", "POST", "/account/deactivate", &e, json!({}));
    w.shows("/account/deactivate", &e.token, "/account/whoami", "/errcode");
}

#[test]
fn what_was_confirmed_is_there_after_a_kill() {
    let mut server = Server::new("restart-keeps");
    let (before, rows) = {
        let mut writes = Writes { server: &server, rows: BTreeSet::new(), reads: Vec::new() };
        write_everything(&mut writes);
        let before = writes.answers();
        (before, (writes.rows, writes.reads))
    };
    let (rows, reads) = rows;

    let mut covered: BTreeSet<String> = rows.iter().map(|r| r.to_string()).collect();
    covered.extend(KEEPS_NOTHING.iter().map(|(route, _)| route.to_string()));
    let routes = writing_routes();
    assert!(routes.len() > 40, "the route table was not read: {routes:?}");
    let without: Vec<&String> = routes.difference(&covered).collect();
    assert!(without.is_empty(), "writing routes without a row in this test: {without:?}");
    let gone: Vec<&String> = covered.difference(&routes).collect();
    assert!(gone.is_empty(), "rows for routes that do not exist: {gone:?}");

    // A read that shows nothing before the restart would prove nothing after it.
    for (row, path, status, part) in &before {
        let empty = part.is_null() || part.as_object().is_some_and(serde_json::Map::is_empty);
        assert!(!empty || path.contains("/keys/claim") || path.contains("errcode"), "{row}: {path} shows nothing: {status} {part}");
    }

    server.restart(true);
    let after = Writes { server: &server, rows, reads }.answers();
    let lost: Vec<String> = before
        .iter()
        .zip(&after)
        .filter(|(b, a)| b != a)
        .map(|(b, a)| format!("{} {}\n  before {} {}\n  after  {} {}", b.0, b.1, b.2, b.3, a.2, a.3))
        .collect();
    assert!(lost.is_empty(), "a restart changed {} of {} reads:\n{}", lost.len(), before.len(), lost.join("\n"));
}

// The journal itself: private, a half-written last line costs no later record,
// and a login from before devices were recorded is listed once it is used.
#[test]
fn the_account_journal_survives_a_torn_line_and_lists_older_logins() {
    let mut server = Server::new("restart-journal");
    let a = server.register("a");
    let keyless = login(&server, "a", "OLD").1["access_token"].as_str().expect("token").to_string();
    let data = |kind: &str| format!("{C}/user/{}/account_data/{kind}", a.id);
    server.ok("PUT", &data("m.one"), Some(&a.token), Some(&json!({"n": 1})));
    server.stop(true);

    let path = server.dir.join("account_state.jsonl");
    #[cfg(unix)]
    {
        let mode = std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(&path).expect("journal").permissions());
        assert_eq!(mode & 0o777, 0o600);
    }
    // As a version that kept no devices left it, and with a cut-off line.
    let older: String = std::fs::read_to_string(&path)
        .expect("journal")
        .lines()
        .filter(|l| !l.contains("\"device\""))
        .map(|l| format!("{l}\n"))
        .collect();
    std::fs::write(&path, older + "{\"set\":\"account_da").expect("journal");

    server.start();
    server.ok("GET", &format!("{C}/account/whoami"), Some(&keyless), None);
    server.ok("PUT", &data("m.two"), Some(&a.token), Some(&json!({"n": 2})));
    server.restart(true);
    let devices = server.ok("GET", &format!("{C}/devices"), Some(&a.token), None);
    assert!(devices["devices"].as_array().expect("list").iter().any(|d| d["device_id"] == "OLD"), "{devices}");
    assert_eq!(server.ok("GET", &data("m.one"), Some(&a.token), None), json!({"n": 1}));
    assert_eq!(server.ok("GET", &data("m.two"), Some(&a.token), None), json!({"n": 2}));
}

// CONTRACT: Run the server on the data until it ends or 20 s pass (then kill
// it) or it answers: how it ended (None: it was up) and what it said. It cannot read `path` if that has no
// permissions.
fn start_without(server: &Server, path: &std::path::Path) -> (Option<std::process::ExitStatus>, String) {
    use std::os::unix::fs::PermissionsExt;

    // Root reads it all the same: the server is then started without that right.
    let mut command = if std::fs::File::open(path).is_ok() && std::fs::metadata(path).is_ok_and(|m| m.permissions().mode() & 0o777 == 0) {
        let mut c = std::process::Command::new("setpriv");
        c.arg("--bounding-set=-dac_override,-dac_read_search").arg(common::matrix_hs_bin());
        c
    } else {
        std::process::Command::new(common::matrix_hs_bin())
    };
    let mut child = command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{}", server.port))
        .env("MATRIX_HS_DATA_DIR", &*server.dir)
        .env("MATRIX_HS_TOKEN_SECRET", "sync-exact-test-secret-0123456789")
        .env("MATRIX_HS_CATCHUP_PEER_WAIT_MS", "0")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn");
    let end = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait") {
            break Some(status);
        }
        // Answering means it started.
        if std::time::Instant::now() > end || http(server.port, "GET", &format!("{C}/joined_rooms"), None, None).is_some() {
            break None;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    let _ = child.kill();
    let said = std::io::read_to_string(child.stderr.take().expect("stderr")).expect("read");
    (status, said)
}

// A journal that is there and cannot be read stops the start and is left as it
// is: starting without it would open revoked sessions, and rewriting it from
// what was read would erase them for good.
#[cfg(unix)]
#[test]
fn a_journal_that_cannot_be_read_stops_the_start_and_is_not_rewritten() {
    use std::os::unix::fs::PermissionsExt;

    let mut server = Server::new("restart-unreadable");
    let a = server.register("a");
    let b = server.register("b");
    let out = login(&server, "a", "OUT").1["access_token"].as_str().expect("token").to_string();
    server.ok("POST", &format!("{C}/logout"), Some(&out), Some(&json!({})));
    server.ok("PUT", &format!("{C}/user/{}/account_data/m.one", a.id), Some(&a.token), Some(&json!({"n": 1})));
    let message = json!({"messages": {b.id.clone(): {b.device.clone(): {"body": "key"}}}});
    server.ok("PUT", &format!("{C}/sendToDevice/m.test/1"), Some(&a.token), Some(&message));
    let pusher = json!({"pushkey": "k", "app_id": "a", "kind": "http", "app_display_name": "A",
                        "device_display_name": "D", "lang": "en", "data": {"url": "http://127.0.0.1:1/_matrix/push/v1/notify"}});
    server.ok("POST", &format!("{C}/pushers/set"), Some(&a.token), Some(&pusher));
    let keys = json!({"device_keys": {"user_id": a.id, "device_id": a.device, "algorithms": [], "keys": {}, "signatures": {}},
                      "one_time_keys": {"signed_curve25519:AAAA": {"key": "k", "signatures": {}}}});
    server.ok("POST", &format!("{C}/keys/upload"), Some(&a.token), Some(&keys));
    let backup = json!({"algorithm": "m.megolm_backup.v1.curve25519-aes-sha2", "auth_data": {}});
    let version = server.ok("POST", &format!("{C}/room_keys/version"), Some(&a.token), Some(&backup))["version"]
        .as_str().expect("version").to_string();
    let session = json!({"first_message_index": 0, "forwarded_count": 0, "is_verified": false, "session_data": {}});
    server.ok("PUT", &format!("{C}/room_keys/keys/!r:x/s1?version={version}"), Some(&a.token), Some(&session));
    server.ok("POST", &format!("{C}/createRoom"), Some(&a.token), Some(&json!({"room_alias_name": "kept"})));
    server.stop(false);
    // Invites come from another node: an empty set of them is written here.
    std::fs::write(server.dir.join("pending_invites.json"), "{}").expect("invites");

    for name in ["account_state.jsonl", "accounts.jsonl", "revoked_devices.jsonl", "to_device.jsonl", "stream.jsonl",
                 "pushers.json", "e2ee_device_keys.jsonl", "e2ee_device_otks.jsonl", "room_key_versions.jsonl",
                 "room_key_data.jsonl", "aliases.jsonl", "pending_invites.json"] {
        let path = server.dir.join(name);
        let before = std::fs::read(&path).expect(name);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).expect("chmod");
        let (status, said) = start_without(&server, &path);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
        assert!(status.is_some_and(|s| !s.success()), "{name}: the server started without it: {said}");
        assert!(said.contains(name), "{name} is not named: {said}");
        assert_eq!(std::fs::read(&path).expect(name), before, "{name} was changed");
    }
    // Half a set of invites, as a crash of 0.1.0 left it, is set aside.
    let path = server.dir.join("pending_invites.json");
    std::fs::write(&path, "{\"!r:x\":").expect("invites");
    let (status, said) = start_without(&server, &path);
    assert!(status.is_none(), "half a set of invites stopped the server: {said}");
    assert!(said.contains("pending_invites.json.damaged"), "not named: {said}");
    assert!(!said.contains("!r:x"), "the file is repeated in the log: {said}");
    assert!(!path.exists(), "left in place");
    assert_eq!(std::fs::read(server.dir.join("pending_invites.json.damaged")).expect("kept"), b"{\"!r:x\":");

    // An unfinished line is what a killed server leaves: it starts, and says
    // which line of which file without repeating what was in it.
    let path = server.dir.join("aliases.jsonl");
    let mut journal = std::fs::read(&path).expect("aliases");
    let lines = journal.iter().filter(|b| **b == b'\n').count();
    journal.extend_from_slice(b"{\"alias\":\"#private-name");
    std::fs::write(&path, &journal).expect("torn");
    let (status, said) = start_without(&server, &path);
    assert!(status.is_none(), "a torn line stopped the server: {said}");
    assert!(said.contains(&format!("aliases.jsonl: cut unfinished line {}", lines + 1)), "{said}");
    assert!(!said.contains("private-name"), "the line is repeated in the log: {said}");

    server.start();
    let (status, got) = http(server.port, "GET", &format!("{C}/account/whoami"), Some(&out), None).expect("answer");
    assert_eq!(status, 401, "the signed-out session stays out: {got}");
}

// A closed account's settings leave the journal at the next start; its keys stay.
#[test]
fn a_closed_account_takes_its_settings_with_it() {
    let mut server = Server::new("restart-closed");
    let a = server.register("a");
    server.ok("PUT", &format!("{C}/user/{}/account_data/m.private", a.id), Some(&a.token), Some(&json!({"n": "secret"})));
    server.ok("PUT", &format!("{C}/user/{}/rooms/!r:x/tags/u.private", a.id), Some(&a.token), Some(&json!({})));
    let path = format!("{C}/account/deactivate");
    let (_, asked) = http(server.port, "POST", &path, Some(&a.token), Some(&json!({}))).expect("answer");
    let auth = json!({"type": "m.login.password", "session": asked["session"],
                      "identifier": {"type": "m.id.user", "user": a.id}, "password": "sync-exact"});
    server.ok("POST", &path, Some(&a.token), Some(&json!({"auth": auth})));
    server.restart(false);
    let journal = std::fs::read_to_string(server.dir.join("account_state.jsonl")).expect("journal");
    assert!(!journal.contains("m.private") && !journal.contains("u.private"), "{journal}");
    assert!(journal.contains("deactivated"), "{journal}");
}
