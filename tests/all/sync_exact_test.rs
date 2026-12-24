// START_AI_HEADER
// MODULE: tests/all/sync_exact_test.rs
// PURPOSE: A client that follows its sync token gets every message and every
//          to-device message exactly once, whatever happens to the server or to
//          the answers on the way: random scenarios over a real server, stopped
//          and killed, with answers thrown away, the client moving between two
//          nodes that do not hear each other. The seed is printed;
//          MRGD_SYNC_SEED repeats a run, MRGD_SYNC_SCENARIOS sets their number,
//          MATRIX_HS_BIN names another server. Also: what a token from before
//          positions were stored gets, and the sliding sync of the same.
// DEPENDENCIES: the matrix-hs binary (tests/common)
// END_AI_HEADER

use crate::common;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const C: &str = "/_matrix/client/v3";

struct Server {
    child: Option<Child>,
    port: u16,
    dir: test_dir::TestDir,
}

impl Server {
    fn new(tag: &str) -> Self {
        let dir = test_dir::TestDir::new(tag);
        std::fs::create_dir_all(&dir).expect("data dir");
        let mut server = Server { child: None, port: mrgd::test_port::free_loopback_port(), dir };
        server.start();
        server
    }

    fn start(&mut self) {
        let child = Command::new(common::matrix_hs_bin())
            .env_clear()
            .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{}", self.port))
            .env("MATRIX_HS_DATA_DIR", &*self.dir)
            .env("MATRIX_HS_TOKEN_SECRET", "sync-exact-test-secret-0123456789")
            .env("MATRIX_HS_REGISTRATION", "open")
            // A cluster build otherwise waits for peers at every start.
            .env("MATRIX_HS_CATCHUP_PEER_WAIT_MS", "0")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn server");
        self.child = Some(child);
        let end = Instant::now() + Duration::from_secs(90);
        // A room route: held until the journals are loaded.
        while http(self.port, "GET", &format!("{C}/joined_rooms"), None, None).is_none() {
            assert!(Instant::now() < end, "server did not come up");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    // CONTRACT: Stop the server (kill -9 when `hard`) and start it on the same data.
    fn restart(&mut self, hard: bool) {
        self.stop(hard);
        self.start();
    }

    fn stop(&mut self, hard: bool) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        if hard {
            let _ = child.kill();
        } else {
            let _ = Command::new("kill").arg(child.id().to_string()).status();
        }
        let _ = child.wait();
    }

    fn ok(&self, method: &str, path: &str, token: Option<&str>, body: Option<&Value>) -> Value {
        let (status, got) = http(self.port, method, path, token, body)
            .unwrap_or_else(|| panic!("{method} {path}: no answer"));
        assert_eq!(status, 200, "{method} {path}: {got}");
        got
    }

    fn register(&self, name: &str) -> User {
        let mut body = json!({"username": name, "password": "sync-exact", "auth": {"type": "m.login.dummy"}});
        let path = format!("{C}/register");
        let (status, got) = http(self.port, "POST", &path, None, Some(&body)).expect("register");
        let got = if status == 401 {
            body["auth"]["session"] = got["session"].clone();
            self.ok("POST", &path, None, Some(&body))
        } else {
            got
        };
        let field = |k: &str| got[k].as_str().expect("register answer").to_string();
        User { token: field("access_token"), id: field("user_id"), device: field("device_id") }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop(true);
    }
}

struct User {
    token: String,
    id: String,
    device: String,
}

// CONTRACT: One request on its own connection; None when nothing answers.
fn http(port: u16, method: &str, path: &str, token: Option<&str>, body: Option<&Value>) -> Option<(u16, Value)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(Duration::from_secs(60))).ok()?;
    let body = body.map(Value::to_string).unwrap_or_default();
    let auth = token.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default();
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{auth}\r\n{body}",
        body.len()
    );
    stream.write_all(request.as_bytes()).ok()?;
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).ok()?;
    let answer = String::from_utf8_lossy(&answer);
    let status = answer.split(' ').nth(1)?.parse().ok()?;
    let body = answer.split_once("\r\n\r\n")?.1;
    let start = body.find(['{', '['])?;
    let value = serde_json::Deserializer::from_str(&body[start..]).into_iter::<Value>().next()?.ok()?;
    Some((status, value))
}

struct Random(u64);

impl Random {
    fn below(&mut self, n: u64) -> u64 {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
}

fn texts(events: &Value) -> Vec<String> {
    let all = events.as_array().map(Vec::as_slice).unwrap_or(&[]);
    all.iter().filter_map(|e| e["content"]["body"].as_str().map(str::to_string)).collect()
}

#[derive(Default)]
struct Client {
    since: Option<String>,
    got: BTreeMap<String, u32>,
}

impl Client {
    // CONTRACT: One sync; `lost` throws the answer away. Returns how many
    // messages of both kinds the answer carried.
    fn sync(&mut self, server: &Server, user: &User, room: &str, lost: bool) -> usize {
        let since = self.since.as_ref().map(|s| format!("&since={s}")).unwrap_or_default();
        let answer = server.ok("GET", &format!("{C}/sync?timeout=0{since}"), Some(&user.token), None);
        if lost {
            return 0;
        }
        let mut seen = texts(&answer["rooms"]["join"][room]["timeline"]["events"]);
        seen.extend(texts(&answer["to_device"]["events"]));
        for text in &seen {
            *self.got.entry(text.clone()).or_default() += 1;
        }
        self.since = Some(answer["next_batch"].as_str().expect("next_batch").to_string());
        seen.len()
    }
}

fn room_of(server: &Server, owner: &User, guest: &User) -> String {
    let made = server.ok("POST", &format!("{C}/createRoom"), Some(&owner.token), Some(&json!({"invite": [guest.id]})));
    let room = made["room_id"].as_str().expect("room_id").to_string();
    server.ok("POST", &format!("{C}/join/{room}"), Some(&guest.token), Some(&json!({})));
    room
}

fn say(server: &Server, user: &User, room: &str, text: &str) {
    let path = format!("{C}/rooms/{room}/send/m.room.message/{text}");
    server.ok("PUT", &path, Some(&user.token), Some(&json!({"msgtype": "m.text", "body": text})));
}

// CONTRACT: One scenario on two nodes with no link between them: each has its
// own room, and a client takes its one sync token from node to node. Returns
// what was not delivered exactly once.
fn scenario(nodes: &mut [Server; 2], number: u64, seed: u64) -> Vec<String> {
    let mut random = Random(seed);
    let names = [format!("a{number}"), format!("b{number}")];
    let users: Vec<[User; 2]> = nodes.iter().map(|n| [n.register(&names[0]), n.register(&names[1])]).collect();
    let rooms: Vec<String> = (0..2).map(|n| room_of(&nodes[n], &users[n][0], &users[n][1])).collect();
    let mut clients = [Client::default(), Client::default()];
    let mut on = [0usize, 0];
    for i in 0..2 {
        clients[i].sync(&nodes[0], &users[0][i], &rooms[0], false);
        clients[i].got.clear();
    }
    let mut sent: [Vec<String>; 2] = [Vec::new(), Vec::new()];
    let mut story = String::new();
    for step in 0..8 + random.below(12) {
        let who = random.below(2) as usize;
        let node = random.below(2) as usize;
        let at = ['1', '2'][node];
        match random.below(12) {
            0..=2 => {
                let text = format!("s{number}x{step}");
                say(&nodes[node], &users[node][who], &rooms[node], &text);
                sent[0].push(text.clone());
                sent[1].push(text);
                story.push_str(&format!(" say{at}"));
            }
            3 => {
                let text = format!("t{number}x{step}");
                let to = &users[node][1];
                let message = json!({"messages": {to.id.clone(): {to.device.clone(): {"body": text}}}});
                let path = format!("{C}/sendToDevice/m.test/{text}");
                nodes[node].ok("PUT", &path, Some(&users[node][0].token), Some(&message));
                sent[1].push(text);
                story.push_str(&format!(" to-device{at}"));
            }
            4..=7 => {
                let lost = random.below(3) == 0;
                let n = on[who];
                clients[who].sync(&nodes[n], &users[n][who], &rooms[n], lost);
                story.push_str(if lost { " lost-sync" } else { " sync" });
                story.push(['A', 'B'][who]);
            }
            8..=9 => {
                on[who] = 1 - on[who];
                story.push_str(&format!(" move{}", ['A', 'B'][who]));
            }
            _ => {
                let hard = random.below(2) == 0;
                nodes[node].restart(hard);
                story.push_str(&format!(" {}{at}", if hard { "kill" } else { "restart" }));
            }
        }
    }
    if random.below(2) == 0 {
        nodes[random.below(2) as usize].restart(random.below(2) == 0);
        story.push_str(" restart-at-end");
    }
    let mut wrong = Vec::new();
    for i in 0..2 {
        // Where the client is, the other node, and back.
        for n in [on[i], 1 - on[i], on[i]] {
            while clients[i].sync(&nodes[n], &users[n][i], &rooms[n], false) > 0 && clients[i].got.values().all(|&n| n < 3) {}
        }
        let never: Vec<&String> = sent[i].iter().filter(|t| !clients[i].got.contains_key(*t)).collect();
        let twice: Vec<&String> = clients[i].got.iter().filter(|(_, &n)| n > 1).map(|(t, _)| t).collect();
        if !never.is_empty() || !twice.is_empty() {
            wrong.push(format!("scenario {number} client {i}: never {never:?} twice {twice:?}:{story}"));
        }
    }
    wrong
}

#[test]
fn every_client_gets_everything_exactly_once() {
    let number_of = |name: &str| std::env::var(name).ok().and_then(|v| v.parse::<u64>().ok());
    let seed = number_of("MRGD_SYNC_SEED").unwrap_or_else(|| {
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).expect("clock").as_nanos() as u64
    });
    let scenarios = number_of("MRGD_SYNC_SCENARIOS").unwrap_or(200);
    const WORKERS: u64 = 4;
    println!("MRGD_SYNC_SEED={seed} MRGD_SYNC_SCENARIOS={scenarios}");
    let wrong: Vec<String> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..WORKERS)
            .map(|w| {
                scope.spawn(move || {
                    let mut wrong = Vec::new();
                    let numbers: Vec<u64> = (w..scenarios).step_by(WORKERS as usize).collect();
                    // A new server now and then keeps the journals short.
                    for batch in numbers.chunks(10) {
                        let mut nodes = [0, 1].map(|n| Server::new(&format!("sync-exact-{w}-{n}")));
                        for &n in batch {
                            wrong.extend(scenario(&mut nodes, n, seed.wrapping_add(n.wrapping_mul(0x1000_0000_01b3))));
                        }
                    }
                    wrong
                })
            })
            .collect();
        workers.into_iter().flat_map(|w| w.join().expect("worker")).collect()
    });
    assert!(
        wrong.is_empty(),
        "seed {seed}: {} of the clients went wrong, first:\n{}",
        wrong.len(),
        wrong.iter().take(8).cloned().collect::<Vec<_>>().join("\n")
    );
}

// What arrives after a sync has read its next_batch belongs to the next answer.
// The timeline lock is held so that the request waits between the two.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_arrives_while_a_sync_is_answered_comes_once() {
    let state = mrgd::AppState::new();
    let server = std::sync::Arc::new(axum_test::TestServer::new(mrgd::router(state.clone())));
    let register = format!("{C}/register");
    let mut body = json!({"username": "a", "password": "pw"});
    let asked: Value = server.post(&register).json(&body).await.json();
    body["auth"] = json!({"type": "m.login.dummy", "session": asked["session"]});
    let user: Value = server.post(&register).json(&body).await.json();
    let auth = format!("Bearer {}", user["access_token"].as_str().expect("token"));
    let auth = axum::http::HeaderValue::from_str(&auth).expect("header");
    let header = axum::http::header::AUTHORIZATION;
    let made: Value = server.post(&format!("{C}/createRoom")).add_header(header.clone(), auth.clone()).json(&json!({})).await.json();
    let room = made["room_id"].as_str().expect("room_id").to_string();
    let sync = |since: Option<String>| {
        let (server, header, auth) = (server.clone(), header.clone(), auth.clone());
        let path = format!("{C}/sync?timeout=0{}", since.map(|s| format!("&since={s}")).unwrap_or_default());
        tokio::spawn(async move { server.get(&path).add_header(header, auth).await.json::<Value>() })
    };
    let first = sync(None).await.expect("sync");
    let since = first["next_batch"].as_str().expect("next_batch").to_string();

    let (held, is_held) = std::sync::mpsc::channel();
    let writer = std::thread::spawn({
        let (state, room) = (state.clone(), room.clone());
        move || {
            let mut timelines = state.room_timeline.lock().expect("timeline");
            held.send(()).expect("tell");
            // Time for the request to get as far as the lock.
            std::thread::sleep(Duration::from_millis(500));
            let event = json!({"event_id": "$late", "type": "m.room.message", "sender": "@a:localhost",
                               "origin_server_ts": 1, "content": {"body": "late"}});
            let mut entry = mrgd::state::TimelineEntry::from_json(event);
            entry.pos = state.event_pos(&room, "$late");
            timelines.entry(room).or_default().push(entry);
        }
    });
    is_held.recv().expect("held");
    let during = sync(Some(since)).await.expect("sync");
    writer.join().expect("writer");
    let next = during["next_batch"].as_str().expect("next_batch").to_string();
    let after = sync(Some(next)).await.expect("sync");
    let seen = |answer: &Value| texts(&answer["rooms"]["join"][&room]["timeline"]["events"]);
    assert_eq!((seen(&during), seen(&after)), (vec![], vec!["late".to_string()]));
}

// Two nodes with the link between them down: what arrived on one comes to a client
// that has been on the other, whose token says nothing about this one.
#[test]
fn a_token_of_another_node_hides_and_acknowledges_nothing() {
    let mut nodes = [Server::new("sync-node-a"), Server::new("sync-node-b")];
    let users: Vec<[User; 2]> = nodes.iter().map(|n| [n.register("a"), n.register("b")]).collect();
    let rooms: Vec<String> = (0..2).map(|i| room_of(&nodes[i], &users[i][0], &users[i][1])).collect();
    let mut client = Client::default();
    client.sync(&nodes[0], &users[0][1], &rooms[0], false);
    client.got.clear();

    say(&nodes[0], &users[0][0], &rooms[0], "message");
    let message = json!({"messages": {users[0][1].id.clone(): {users[0][1].device.clone(): {"body": "key"}}}});
    nodes[0].ok("PUT", &format!("{C}/sendToDevice/m.test/k1"), Some(&users[0][0].token), Some(&message));

    client.sync(&nodes[1], &users[1][1], &rooms[1], false);
    // A restart takes this node's positions past the other's: by numbers alone
    // the other's token now reads as one that has had everything here.
    nodes[0].restart(false);
    client.sync(&nodes[0], &users[0][1], &rooms[0], false);
    let got: Vec<_> = client.got.clone().into_iter().collect();
    assert_eq!(got, [("key".to_string(), 1), ("message".to_string(), 1)]);

    // Back and forth, each node goes on from what the client has had of it.
    client.sync(&nodes[1], &users[1][1], &rooms[1], false);
    let carried = client.sync(&nodes[0], &users[0][1], &rooms[0], false);
    assert_eq!(carried, 0, "{:?}", client.got);

    // The same for the sliding sync: its token from the other node is no
    // acknowledgement here.
    nodes[0].ok("PUT", &format!("{C}/sendToDevice/m.test/k2"), Some(&users[0][0].token), Some(&message));
    let sliding = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync";
    let ask = |node: usize, since: Option<&Value>| {
        let mut body = json!({"extensions": {"to_device": {"enabled": true}}});
        if let Some(since) = since {
            body["extensions"]["to_device"]["since"] = since.clone();
        }
        nodes[node].ok("POST", sliding, Some(&users[node][1].token), Some(&body))
    };
    let other = ask(1, None)["extensions"]["to_device"]["next_batch"].clone();
    let got = ask(0, Some(&other));
    assert_eq!(texts(&got["extensions"]["to_device"]["events"]), ["key"], "{got}");
}

// The stored side of a token, without a server: whose stream it speaks of, and
// that positions are not taken twice.
#[test]
fn a_copied_directory_is_another_stream_and_a_clock_set_back_reuses_nothing() {
    let open = |dir: &std::path::Path| {
        let state = mrgd::AppState::new();
        state.open_stream(dir);
        state
    };
    let dir = test_dir::TestDir::new("stream-own");
    let copy = test_dir::TestDir::new("stream-copy");
    for d in [&dir, &copy] {
        std::fs::create_dir_all(d).expect("dir");
    }
    let first = open(&dir);
    let token = first.next_token(first.take_pos() + 1, None);
    assert!(open(&dir).read_token(&token).is_some(), "the same directory goes on: {token}");
    std::fs::copy(dir.join("stream.jsonl"), copy.join("stream.jsonl")).expect("copy");
    assert_eq!(open(&copy).read_token(&token), None, "a copy is not the node that issued it");

    // Positions of a run whose clock was far ahead, with no event left to
    // show for them.
    let ahead = 1u64 << 60;
    let mut file = std::fs::OpenOptions::new().append(true).open(dir.join("stream.jsonl")).expect("open");
    std::io::Write::write_all(&mut file, format!("{{\"h\":{ahead}}}\n").as_bytes()).expect("write");
    let later = open(&dir);
    assert!(later.take_pos() > ahead, "positions go on above the high water");
    later.finish_stream();
    assert!(open(&dir).take_pos() > ahead, "also after the file was compacted");
}

// A directory written before positions were stored: the token says nothing about
// what its holder has, so the answer says it is partial and where to read on.
#[test]
fn a_token_from_before_positions_were_stored_is_told_to_read_on() {
    let mut server = Server::new("sync-old-token");
    let users = [server.register("a"), server.register("b")];
    let room = room_of(&server, &users[0], &users[1]);
    let mut client = Client::default();
    client.sync(&server, &users[1], &room, false);
    for i in 0..25 {
        say(&server, &users[0], &room, &format!("m{i}"));
    }
    server.stop(false);
    std::fs::remove_file(server.dir.join("stream.jsonl")).expect("positions");
    server.start();
    say(&server, &users[0], &room, "after");

    // The shape of a token written by 0.1.0: a small number, no stream.
    let since = "s73";
    let answer = server.ok("GET", &format!("{C}/sync?timeout=0&since={since}"), Some(&users[1].token), None);
    let timeline = &answer["rooms"]["join"][&room]["timeline"];
    let mut seen = texts(&timeline["events"]);
    assert_eq!(seen.last().map(String::as_str), Some("after"), "{timeline}");
    assert_eq!(timeline["limited"], true, "{timeline}");
    let mut from = timeline["prev_batch"].as_str().expect("prev_batch").to_string();
    loop {
        let page = server.ok("GET", &format!("{C}/rooms/{room}/messages?dir=b&from={from}"), Some(&users[1].token), None);
        seen.extend(texts(&page["chunk"]));
        match page["end"].as_str() {
            Some(end) => from = end.to_string(),
            None => break,
        }
    }
    let mut expected: Vec<String> = (0..25).map(|i| format!("m{i}")).chain(["after".to_string()]).collect();
    seen.sort();
    expected.sort();
    assert_eq!(seen, expected);

    // From here on the token is exact again.
    client.since = Some(answer["next_batch"].as_str().expect("next_batch").to_string());
    client.got.clear();
    say(&server, &users[0], &room, "later");
    server.restart(true);
    client.sync(&server, &users[1], &room, false);
    assert_eq!(client.got.into_iter().collect::<Vec<_>>(), [("later".to_string(), 1)]);
}

// The sliding sync: a position from before a restart still works, the room list
// carries what arrived, and to-device messages stay until their own token.
#[test]
fn sliding_sync_keeps_its_position_and_to_device_over_a_restart() {
    let mut server = Server::new("sync-sliding");
    let users = [server.register("a"), server.register("b")];
    let room = room_of(&server, &users[0], &users[1]);
    let ask = |server: &Server, pos: Option<&str>, to_device: Option<&str>| {
        let pos = pos.map(|p| format!("?pos={p}")).unwrap_or_default();
        let mut body = json!({"lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 20}},
                              "extensions": {"to_device": {"enabled": true}}});
        if let Some(since) = to_device {
            body["extensions"]["to_device"]["since"] = json!(since);
        }
        let path = format!("/_matrix/client/unstable/org.matrix.simplified_msc3575/sync{pos}");
        server.ok("POST", &path, Some(&users[1].token), Some(&body))
    };
    let first = ask(&server, None, None);
    let pos = first["pos"].as_str().expect("pos").to_string();
    say(&server, &users[0], &room, "before");
    let message = json!({"messages": {users[1].id.clone(): {users[1].device.clone(): {"body": "key"}}}});
    server.ok("PUT", &format!("{C}/sendToDevice/m.test/k1"), Some(&users[0].token), Some(&message));
    server.restart(true);
    say(&server, &users[0], &room, "after");

    let got = ask(&server, Some(&pos), None);
    let timeline = texts(&got["rooms"][&room]["timeline"]);
    assert_eq!(timeline, ["before", "after"], "{got}");
    assert_eq!(got["rooms"][&room]["initial"], false, "the connection goes on: {got}");
    assert_eq!(texts(&got["extensions"]["to_device"]["events"]), ["key"]);
    // Its answer lost: asked again with the old token, the message comes again.
    let again = ask(&server, Some(&pos), None);
    assert_eq!(texts(&again["extensions"]["to_device"]["events"]), ["key"]);
    let next = again["extensions"]["to_device"]["next_batch"].as_str().expect("next_batch").to_string();
    server.restart(false);
    let acked = ask(&server, again["pos"].as_str(), Some(&next));
    assert!(texts(&acked["extensions"]["to_device"]["events"]).is_empty(), "{acked}");
}
