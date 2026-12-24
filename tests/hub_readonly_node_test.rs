// START_AI_HEADER
// MODULE: tests/hub_readonly_node_test.rs
// PURPOSE: A whole node with MATRIX_HS_HUBD_READONLY=1 over a hub it COULD
//          write: after its loops ran and clients asked for the view, the sync
//          and sent messages, the hub lists the same files, sizes and times.
//          With the owner switch on, only this node's journal changes.
// DEPENDENCIES: the matrix-hs binary, std, serde_json.
// END_AI_HEADER

use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

// CONTRACT: name -> "size mtime" of every entry under `dir`, directories included.
fn listing(dir: &Path) -> BTreeMap<PathBuf, String> {
    let mut out = BTreeMap::new();
    let mut left = vec![dir.to_path_buf()];
    while let Some(at) = left.pop() {
        for entry in std::fs::read_dir(&at).unwrap().flatten() {
            let path = entry.path();
            let meta = std::fs::symlink_metadata(&path).unwrap();
            if meta.is_dir() {
                left.push(path.clone());
            }
            out.insert(
                path.strip_prefix(dir).unwrap().to_path_buf(),
                format!("{} {} {}", meta.len(), meta.mtime(), meta.mtime_nsec()),
            );
        }
    }
    out
}

// CONTRACT: One HTTP/1.1 request on a fresh loopback connection: status, body.
fn http(port: u16, method: &str, path: &str, token: &str, body: &str) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .ok()?;
    let auth = if token.is_empty() {
        String::new()
    } else {
        format!("Authorization: Bearer {token}\r\n")
    };
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).ok()?;
    let status = answer.split_whitespace().nth(1)?.parse().ok()?;
    let body = answer.split_once("\r\n\r\n").map(|(_, b)| b.to_string())?;
    Some((status, body))
}

// CONTRACT: A node over `root`, answering on a free loopback port.
fn start(root: &Path, envs: &[(&str, &str)]) -> (Node, u16) {
    let hub = root.join("srv/hub");
    let port = mrgd::test_port::free_loopback_port();
    let child = Command::new(env!("CARGO_BIN_EXE_matrix-hs"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
        .env("MATRIX_HS_DATA_DIR", root.join("data"))
        .env("MATRIX_HS_HUBD_HUB_DIR", &hub)
        .env("MATRIX_HS_HUBD_QUEUES_DIR", hub.join("queues"))
        .env("MATRIX_HS_HUBD_NODE", "alpha")
        .env("MATRIX_HS_HUBD_HUB_ROOMS", "per-project")
        .env("MATRIX_HS_HUBD_OPERATORS", "@alice:localhost")
        .env("MATRIX_HS_HUBD_POLL_MS", "50")
        .env("MATRIX_HS_HUB_SYNC_MS", "100")
        .envs(envs.iter().copied())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let node = Node(child);
    let deadline = Instant::now() + Duration::from_secs(60);
    while http(port, "GET", "/_matrix/client/versions", "", "").is_none() {
        assert!(Instant::now() < deadline, "the node did not start");
        std::thread::sleep(Duration::from_millis(100));
    }
    (node, port)
}

// CONTRACT: A call that must answer 200; its JSON body.
fn ok(port: u16, method: &str, path: &str, token: &str, body: Value) -> Value {
    let (status, answer) = http(port, method, path, token, &body.to_string()).unwrap();
    assert_eq!(status, 200, "{method} {path}: {answer}");
    serde_json::from_str(&answer).unwrap()
}

// CONTRACT: Log the operator in. Returns the token.
fn log_in(port: u16) -> String {
    ok(
        port,
        "POST",
        "/_matrix/client/v3/login",
        "",
        json!({"type": "m.login.password", "password": "a-long-test-password",
               "identifier": {"type": "m.id.user", "user": "alice"}}),
    )["access_token"]
        .as_str()
        .unwrap()
        .to_string()
}

// CONTRACT: Log the operator in, ask for the view, and type into the queue room
// and the project room. Returns the token.
fn use_the_node(port: u16, txn: &str) -> String {
    let token = log_in(port);
    ok(port, "GET", "/_mrgd/hub_state", &token, json!({}));
    for (n, room) in ["!hubd-queue-sec:hubd", "!hub-p:hubd"].iter().enumerate() {
        ok(
            port,
            "POST",
            &format!("/_matrix/client/v3/join/{room}"),
            &token,
            json!({}),
        );
        ok(
            port,
            "PUT",
            &format!("/_matrix/client/v3/rooms/{room}/send/m.room.message/{txn}{n}"),
            &token,
            json!({"msgtype": "m.text", "body": format!("answer {txn}")}),
        );
    }
    std::thread::sleep(Duration::from_secs(2));
    token
}

// CONTRACT: Where the node keeps the secret of a hub room.
fn secret(root: &Path, room: &str) -> PathBuf {
    root.join(format!("data/rooms/%21{room}%3ahubd.secret"))
}

// CONTRACT: Returns once the file is there.
fn wait_for(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !path.exists() {
        assert!(Instant::now() < deadline, "no {}", path.display());
        std::thread::sleep(Duration::from_millis(50));
    }
}

// CONTRACT: Returns once the room's journal lets the operator in (invited to a
// queue room, joined to a project room): the last thing a new room needs.
fn wait_for_operator(root: &Path, room: &str) {
    let path = secret(root, room).with_extension("jsonl");
    let let_in = |text: String| {
        text.lines().any(|line| {
            let event: Value = serde_json::from_str(line).unwrap_or_default();
            let membership = &event["content"]["membership"];
            event["state_key"] == "@alice:localhost"
                && (membership == "invite" || membership == "join")
        })
    };
    let deadline = Instant::now() + Duration::from_secs(60);
    while !std::fs::read_to_string(&path).is_ok_and(let_in) {
        assert!(
            Instant::now() < deadline,
            "the operator is not in {}",
            path.display()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

// CONTRACT: A hub with a queue and a project, and a node that has run over it:
// the account and the rooms are in the node's data.
fn a_hub_the_node_has_served(name: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("mrgd-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let hub = root.join("srv/hub");
    for dir in ["srv/hub/queues", "srv/hub/projects", "data"] {
        std::fs::create_dir_all(root.join(dir)).unwrap();
    }
    std::fs::write(
        hub.join("queues/sec.alpha.queue.md"),
        "\n## 2026-08-05 11:30 \u{b7} from someone\nrotate the key\n",
    )
    .unwrap();
    std::fs::write(
        hub.join("journal.alpha.jsonl"),
        "{\"ts\":\"2026-08-05 11:30\",\"kind\":\"note\",\"project\":\"p\",\"text\":\"x\"}\n",
    )
    .unwrap();
    std::fs::write(hub.join("projects/p.md"), "# P\n").unwrap();

    make_the_rooms(&root);
    root
}

// CONTRACT: A writable run makes the account and the rooms.
fn make_the_rooms(root: &Path) {
    {
        let token_file = root.join("registration.tok");
        std::fs::write(&token_file, "readonly-test-token").unwrap();
        let envs = [("MATRIX_HS_REGISTRATION_TOKEN_FILE", token_file.to_str().unwrap())];
        let (_node, port) = start(root, &envs);
        let register = "/_matrix/client/v3/register";
        let account = json!({"username": "alice", "password": "a-long-test-password"});
        let (status, answer) = http(port, "POST", register, "", &account.to_string()).unwrap();
        assert_eq!(status, 401, "{answer}");
        let mut proven = account.clone();
        proven["auth"] = json!({"type": "m.login.registration_token", "token": "readonly-test-token",
            "session": serde_json::from_str::<Value>(&answer).unwrap()["session"]});
        ok(port, "POST", register, "", proven);
        wait_for_operator(root, "hubd-queue-sec");
        wait_for_operator(root, "hub-p");
    }
}

#[test]
fn a_read_only_node_writes_nothing_but_the_owner_records() {
    let root = a_hub_the_node_has_served("ro-node");
    let hub = root.join("srv/hub");
    // What it left of a repository must not hide a sync that runs later.
    let _ = std::fs::remove_dir_all(hub.join(".git"));
    let _ = std::fs::remove_file(hub.join(".gitignore"));
    let before = listing(&hub);

    {
        let (_node, port) = start(&root, &[("MATRIX_HS_HUBD_READONLY", "1")]);
        let token = use_the_node(port, "off");
        assert_eq!(listing(&hub), before, "the read-only hub was written");
        for method in ["GET", "POST"] {
            let (status, body) = http(port, method, "/_mrgd/hub_sync", &token, "").unwrap();
            assert_eq!(status, 403, "{method} hub_sync: {body}");
            assert!(body.contains("read-only"), "{body}");
        }
        assert_eq!(listing(&hub), before, "the read-only hub was written");
    }

    {
        let (_node, port) = start(
            &root,
            &[
                ("MATRIX_HS_HUBD_READONLY", "1"),
                ("MATRIX_HS_HUB_DECISIONS", "1"),
            ],
        );
        use_the_node(port, "on");
        let mut after = listing(&hub);
        let mut expected = before.clone();
        let journal = PathBuf::from("journal.alpha.jsonl");
        assert_ne!(
            after.remove(&journal),
            expected.remove(&journal),
            "no record"
        );
        assert_eq!(after, expected, "more than the journal was written");
        let text = std::fs::read_to_string(hub.join(&journal)).unwrap();
        assert!(text.contains("reply: from=@alice:localhost"), "{text}");
    }
    let _ = std::fs::remove_dir_all(&root);
}

// CONTRACT: A node still reading its rooms says it is up and nothing else: a
// request waits instead of being told a saved room is missing, and nothing
// seeds rooms. A journal that is a pipe holds the reading for as long as needed.
#[test]
fn nothing_touches_the_rooms_before_they_are_read() {
    let root = a_hub_the_node_has_served("replay-gate");
    let kept = secret(&root, "hub-p");
    let before = std::fs::read(&kept).unwrap();
    let pipe = root.join("data/rooms/held.jsonl");
    assert!(Command::new("mkfifo")
        .arg(&pipe)
        .status()
        .unwrap()
        .success());

    let (_node, port) = start(&root, &[]);
    // Opening returns when the node has come to read it.
    let writer = std::fs::OpenOptions::new().write(true).open(&pipe).unwrap();
    std::fs::remove_file(&pipe).unwrap();
    std::fs::write(root.join("srv/hub/queues/late.alpha.queue.md"), "").unwrap();
    let asked = std::thread::spawn(move || {
        let join = "/_matrix/client/v3/join/!hub-p:hubd";
        ok(port, "POST", join, &log_in(port), json!({}));
    });
    std::thread::sleep(Duration::from_secs(1));
    assert!(!asked.is_finished(), "answered before the rooms were read");
    assert!(
        !secret(&root, "hubd-queue-late").exists(),
        "a room was seeded"
    );

    drop(writer);
    asked.join().unwrap();
    wait_for(&secret(&root, "hubd-queue-late"));
    assert_eq!(
        std::fs::read(&kept).unwrap(),
        before,
        "a saved room was seeded again"
    );
    let journal = root.join("data/rooms/%21hub-p%3ahubd.jsonl");
    let creations = std::fs::read_to_string(journal)
        .unwrap()
        .matches("m.room.create")
        .count();
    assert_eq!(creations, 1, "a saved room was seeded again");
    let _ = std::fs::remove_dir_all(&root);
}

// CONTRACT: A journal cut short by a kill loses that line only, and what is
// written next survives. A journal broken in the middle is set aside: its room
// is unavailable and is not seeded again; the node serves the others.
#[test]
fn a_damaged_journal_costs_no_more_than_itself() {
    let root = a_hub_the_node_has_served("damaged");
    let cut = root.join("data/rooms/%21hubd-queue-sec%3ahubd.jsonl");
    let broken = root.join("data/rooms/%21hub-p%3ahubd.jsonl");
    let mut tail = std::fs::OpenOptions::new().append(true).open(&cut).unwrap();
    tail.write_all(b"{\"event_id\":\"$cut").unwrap();
    let mut lines: Vec<_> = std::fs::read(&broken).unwrap();
    let second = lines.iter().position(|b| *b == b'\n').unwrap() + 1;
    lines.splice(second..second, *b"\0\0 not a record\n");
    std::fs::write(&broken, &lines).unwrap();
    let kept = std::fs::read(secret(&root, "hub-p")).unwrap();

    for round in ["first", "again"] {
        let (_node, port) = start(&root, &[]);
        let token = log_in(port);
        let room = "/_matrix/client/v3/join/!hubd-queue-sec:hubd";
        ok(port, "POST", room, &token, json!({}));
        let send =
            format!("/_matrix/client/v3/rooms/!hubd-queue-sec:hubd/send/m.room.message/{round}");
        let message = json!({"msgtype": "m.text", "body": format!("after the cut, {round}")});
        ok(port, "PUT", &send, &token, message);
        let gone = "/_matrix/client/v3/join/!hub-p:hubd";
        let (status, body) = http(port, "POST", gone, &token, "{}").unwrap();
        assert_eq!(status, 404, "{body}");
        std::thread::sleep(Duration::from_secs(1));
    }

    let text = std::fs::read_to_string(&cut).unwrap();
    for line in text.lines() {
        serde_json::from_str::<Value>(line).unwrap_or_else(|e| panic!("{e}: {line}"));
    }
    assert!(text.contains("after the cut, first") && text.contains("after the cut, again"));
    let torn = std::fs::read_to_string(cut.with_extension("jsonl.torn")).unwrap();
    assert_eq!(torn, "{\"event_id\":\"$cut\n");
    assert!(!broken.exists(), "the set-aside room was written anew");
    assert_eq!(
        std::fs::read(broken.with_extension("jsonl.damaged")).unwrap(),
        lines
    );
    assert_eq!(std::fs::read(secret(&root, "hub-p")).unwrap(), kept);
    let _ = std::fs::remove_dir_all(&root);
}
