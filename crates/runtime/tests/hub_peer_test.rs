// START_AI_HEADER
// MODULE: crates/runtime/tests/hub_peer_test.rs
// PURPOSE: The hub between two nodes over loopback, on the carrier and on the
//          "direct" kind: join by invite,
//          only new commits, the merge of diverged histories on a shallow copy,
//          the mailbox and the hub side's verdict, refusal of strangers; what a
//          listener on the wire between them can read; what the port of "direct"
//          gives a stranger.
// DEPENDENCIES: runtime::{embed, hub_invite, hub_sync}, git2
// PUBLIC_API: none (test)
// END_AI_HEADER
#![cfg(feature = "carrier")]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use git2::{IndexAddOption, Oid, Repository, RepositoryInitOptions, Signature};
use runtime::embed::HubNode;
use runtime::hub_invite;
use runtime::hub_sync::{peer, HubSync};

fn write(dir: &Path, name: &str, text: &str) {
    let path = dir.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn read(dir: &Path, name: &str) -> String {
    std::fs::read_to_string(dir.join(name)).unwrap_or_default()
}

fn commit(dir: &Path, files: &[(&str, &str)]) -> Oid {
    for (name, text) in files {
        write(dir, name, text);
    }
    let repo = Repository::open(dir).unwrap();
    let mut index = repo.index().unwrap();
    index.add_all(["*"], IndexAddOption::DEFAULT, None).unwrap();
    index.write().unwrap();
    let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
    let who = Signature::now("fleet", "fleet@local").unwrap();
    let parent = repo.head().ok().map(|h| h.peel_to_commit().unwrap());
    let parents: Vec<_> = parent.iter().collect();
    repo.commit(Some("HEAD"), &who, &who, "fleet", &tree, &parents)
        .unwrap()
}

fn head(dir: &Path) -> Oid {
    Repository::open(dir)
        .unwrap()
        .refname_to_id("HEAD")
        .unwrap()
}

fn mailbox_tip(dir: &Path, name: &str) -> Option<Oid> {
    Repository::open(dir).unwrap().refname_to_id(name).ok()
}

fn leave_verdict(mailbox: &Path, node: &str, tip: Oid, reason: &str) {
    let repo = Repository::open(mailbox).unwrap();
    let body = format!(r#"{{"node":"{node}","head":"{tip}","ok":false,"reason":"{reason}"}}"#);
    let mut builder = repo.treebuilder(None).unwrap();
    builder
        .insert(
            "verdict.json",
            repo.blob(body.as_bytes()).unwrap(),
            0o100644,
        )
        .unwrap();
    let tree = repo.find_tree(builder.write().unwrap()).unwrap();
    let who = Signature::now("hub", "hub@local").unwrap();
    let id = repo
        .commit(None, &who, &who, "verdict", &tree, &[])
        .unwrap();
    repo.reference(&format!("refs/heads/verdict/{node}"), id, true, "verdict")
        .unwrap();
}

// A listener on the wire: forwards one address to another and keeps every byte.
fn tap(to: u16) -> (u16, Arc<Mutex<Vec<u8>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let wire = Arc::new(Mutex::new(Vec::new()));
    let kept = wire.clone();
    std::thread::spawn(move || {
        for near in listener.incoming() {
            let Ok(near) = near else { return };
            let Ok(far) = TcpStream::connect(("127.0.0.1", to)) else {
                continue;
            };
            let ends = [
                (near.try_clone().unwrap(), far.try_clone().unwrap()),
                (far, near),
            ];
            for (mut from, mut into) in ends {
                let kept = kept.clone();
                std::thread::spawn(move || {
                    let mut buffer = [0u8; 65536];
                    while let Ok(n @ 1..) = from.read(&mut buffer) {
                        kept.lock().unwrap().extend_from_slice(&buffer[..n]);
                        if into.write_all(&buffer[..n]).is_err() {
                            break;
                        }
                    }
                });
            }
        }
    });
    (port, wire)
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn holds(wire: &[u8], text: &[u8]) -> bool {
    wire.windows(text.len()).any(|part| part == text)
}

// The invite's code, the hub side's words and the shape of a request and of a
// pack are all in what the two nodes exchange; none may be readable between them.
#[test]
fn a_listener_on_the_wire_reads_neither_the_code_nor_the_hub() {
    wire_is_closed("stub");
}

#[test]
fn a_listener_on_a_direct_wire_reads_neither_the_code_nor_the_hub() {
    wire_is_closed("direct");
}

fn wire_is_closed(kind: &str) {
    let root: PathBuf =
        std::env::temp_dir().join(format!("hub-wire-{kind}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (hub, mailbox, state) = (
        root.join("hub"),
        root.join("mailbox.git"),
        root.join("state"),
    );
    let device = root.join("device");
    Repository::init_opts(&hub, RepositoryInitOptions::new().initial_head("main")).unwrap();
    commit(&hub, &[("projects/home.md", "# Fleet home\n")]);

    let port = free_port();
    let _server = peer::serve(
        &state,
        "node1",
        &hub,
        &mailbox,
        kind,
        &format!("127.0.0.1:{port}"),
    )
    .unwrap();
    let (tapped, wire) = tap(port);
    let addr = format!("127.0.0.1:{tapped}");
    let invite = hub_invite::issue(&state, "node1", kind, &addr, "fleet", 600).unwrap();
    let code = serde_json::from_str::<hub_invite::Invite>(&invite)
        .unwrap()
        .code;

    peer::join(&device, "bc-test0003", &invite).unwrap();
    assert_eq!(read(&device, "projects/home.md"), "# Fleet home\n");
    // A string of the hub's side that travels as it is, not inside a pack.
    let reason = "known-line-of-the-hub-file-5d1c";
    leave_verdict(&mailbox, "bc-test0003", head(&device), reason);
    let sync = HubSync::new(&device);
    sync.sync().unwrap();
    assert_eq!(peer::verdict(&device).unwrap().reason, reason);

    let wire = wire.lock().unwrap();
    assert!(wire.len() > 2_000, "the exchange went past the tap");
    for text in [
        code.as_str(),
        reason,
        "data_sha256",
        "\"boundary\"",
        "bc-test0003",
        "PACK\0\0\0\x02",
    ] {
        assert!(
            !holds(&wire, text.as_bytes()),
            "readable on the wire: {text:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_device_takes_the_hub_from_a_node_and_sends_its_commits_to_the_mailbox() {
    exchange_over("stub");
}

#[test]
fn a_device_does_the_same_over_a_direct_address() {
    exchange_over("direct");
}

// Bytes that do not compress, so that a push of them is many records long.
fn noise(length: usize) -> String {
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            char::from(b'!' + (state % 90) as u8)
        })
        .collect()
}

fn exchange_over(kind: &str) {
    let root: PathBuf =
        std::env::temp_dir().join(format!("hub-peer-{kind}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (hub, mailbox, state) = (
        root.join("hub"),
        root.join("mailbox.git"),
        root.join("state"),
    );
    let device = root.join("device");
    Repository::init_opts(&hub, RepositoryInitOptions::new().initial_head("main")).unwrap();
    commit(&hub, &[("projects/old.md", "# Old\n")]);
    commit(
        &hub,
        &[
            ("log.jsonl", "{\"n\":1}\n"),
            ("projects/home.md", "# Fleet home\n"),
        ],
    );

    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let addr = format!("127.0.0.1:{port}");
    let invite = hub_invite::issue(&state, "node1", kind, &addr, "fleet", 600).unwrap();
    let _server = peer::serve(&state, "node1", &hub, &mailbox, kind, &addr).unwrap();

    // Opening the hub before joining leaves nothing that reaches the fleet.
    let app = HubNode::open(&device, "bc-test0001").unwrap();
    app.sync().unwrap();
    let joined = app.join(&invite).unwrap();
    assert!(joined.contains(r#""state":"synced""#), "{joined}");
    assert_eq!(head(&device), head(&hub));
    assert_eq!(read(&device, "projects/home.md"), "# Fleet home\n");
    let repo = Repository::open(&device).unwrap();
    assert!(repo.is_shallow());
    assert_eq!(
        repo.find_commit(head(&device))
            .unwrap()
            .parent_ids()
            .count(),
        0
    );
    assert!(!read(&device, ".git/mrgd-peer/invite.json").is_empty());
    assert!(read(&device, ".git/mrgd-peer/invite.json").contains(r#""code":"""#));

    // Both sides change different files, both append to one log.
    commit(
        &hub,
        &[
            ("fleet.txt", "from the fleet\n"),
            ("log.jsonl", "{\"n\":1}\n{\"n\":2}\n"),
        ],
    );
    write(&device, "journal.bc-test0001.jsonl", "{\"mine\":true}\n");
    write(&device, "log.jsonl", "{\"n\":1}\n{\"n\":3}\n");
    assert!(app.status().contains(r#""unsent":true"#));
    let hub_head = head(&hub);
    let sync = HubSync::new(&device);
    sync.sync().unwrap();
    assert_eq!(read(&device, "fleet.txt"), "from the fleet\n");
    assert_eq!(
        read(&device, "journal.bc-test0001.jsonl"),
        "{\"mine\":true}\n"
    );
    assert_eq!(
        read(&device, "log.jsonl"),
        "{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n"
    );
    assert_eq!(
        mailbox_tip(&mailbox, "refs/heads/device/bc-test0001"),
        Some(head(&device))
    );
    assert_eq!(
        head(&hub),
        hub_head,
        "the serving side never writes the hub"
    );
    assert!(!app.status().contains("unsent"));

    // A snapshot changed on both sides: the fleet's version wins, and it is said.
    commit(&hub, &[("projects/old.md", "# Fleet\n")]);
    write(&device, "projects/old.md", "# Mine\n");
    let error = sync.sync().unwrap_err();
    assert!(error.message.contains("projects/old.md"), "{error}");
    assert_eq!(error.kind, "conflict", "{error}");
    assert_eq!(read(&device, "projects/old.md"), "# Fleet\n");
    sync.sync().unwrap();

    // The hub side's refusal reaches the status.
    leave_verdict(&mailbox, "bc-test0001", head(&device), "not yours");
    sync.sync().unwrap();
    let status = app.status();
    assert!(status.contains(r#""reason":"not yours""#), "{status}");
    assert!(status.contains(r#""unsent":true"#), "{status}");

    // A push longer than one record.
    write(&device, "projects/big.md", &noise(600_000));
    let _ = sync.sync();
    assert_eq!(
        mailbox_tip(&mailbox, "refs/heads/device/bc-test0001"),
        Some(head(&device))
    );

    // Strangers: the spent invite with another key, a code never issued.
    let stranger = root.join("stranger");
    let used = peer::join(&stranger, "bc-test0002", &invite).unwrap_err();
    assert!(used.message.contains("already used"), "{used}");
    assert_eq!(used.kind, "refused", "{used}");
    let mut forged: serde_json::Value = serde_json::from_str(&invite).unwrap();
    forged["code"] = "made-up".into();
    let unknown = peer::join(&stranger, "bc-test0002", &forged.to_string()).unwrap_err();
    assert!(unknown.message.contains("not issued"), "{unknown}");
    assert!(!stranger.join("log.jsonl").exists());

    // A revoked device gets nothing more.
    hub_invite::revoke(&state, "node1", "bc-test0001").unwrap();
    let revoked = sync.sync().unwrap_err();
    assert!(revoked.message.contains("revoked"), "{revoked}");
    assert_eq!(revoked.kind, "revoked", "{revoked}");
    // Nor is a long push taken from it.
    let taken = mailbox_tip(&mailbox, "refs/heads/device/bc-test0001");
    write(&device, "projects/bigger.md", &noise(900_000));
    let revoked = sync.sync().unwrap_err();
    assert!(revoked.message.contains("revoked"), "{revoked}");
    assert_eq!(
        mailbox_tip(&mailbox, "refs/heads/device/bc-test0001"),
        taken
    );

    let _ = std::fs::remove_dir_all(&root);
}

// A node serving a small hub on a direct address of loopback.
fn direct_node(name: &str) -> (PathBuf, String, String, peer::Server) {
    let root: PathBuf =
        std::env::temp_dir().join(format!("hub-direct-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let hub = root.join("hub");
    Repository::init_opts(&hub, RepositoryInitOptions::new().initial_head("main")).unwrap();
    commit(&hub, &[("projects/home.md", "# Fleet home\n")]);
    let addr = format!("127.0.0.1:{}", free_port());
    let state = root.join("state");
    let server = peer::serve(
        &state,
        "node1",
        &hub,
        &root.join("mailbox.git"),
        "direct",
        &addr,
    )
    .unwrap();
    let invite = hub_invite::issue(&state, "node1", "direct", &addr, "fleet", 600).unwrap();
    (root, addr, invite, server)
}

fn dial(addr: &str) -> TcpStream {
    let stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(30)))
        .unwrap();
    stream
}

// How long the node takes to close a connection it is told nothing more on.
fn closed_after(stream: &mut TcpStream) -> Duration {
    let from = Instant::now();
    let mut byte = [0u8; 1];
    match stream.read(&mut byte) {
        Ok(0) => {}
        Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {}
        other => panic!("not closed: {other:?}"),
    }
    from.elapsed()
}

// A valid handshake, as anyone can make one: any 32 bytes are an ephemeral key.
fn greet(stream: &mut TcpStream) {
    let header = br#"{"version":1,"step":"hello"}"#;
    let mut message = (header.len() as u32).to_be_bytes().to_vec();
    message.extend_from_slice(header);
    message.extend_from_slice(&[7u8; 32]);
    stream
        .write_all(&(message.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&message).unwrap();
    let mut length = [0u8; 4];
    stream.read_exact(&mut length).unwrap();
    let mut answer = vec![0u8; u32::from_be_bytes(length) as usize];
    stream.read_exact(&mut answer).unwrap();
}

const AT_ONCE: Duration = Duration::from_secs(5);

#[test]
fn a_direct_node_listens_only_on_an_address_it_was_given() {
    let root = std::env::temp_dir().join(format!("hub-direct-addr-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let hub = root.join("hub");
    Repository::init_opts(&hub, RepositoryInitOptions::new().initial_head("main")).unwrap();
    commit(&hub, &[("projects/home.md", "# Fleet home\n")]);
    let serve = |kind: Option<&str>, addr: &str| {
        let mut args = vec![
            "--state".to_string(),
            root.join("state").display().to_string(),
            "--node".into(),
            "node1".into(),
            "--hub".into(),
            hub.display().to_string(),
            "--mailbox".into(),
            root.join("mailbox.git").display().to_string(),
            "--addr".into(),
            addr.to_string(),
        ];
        if let Some(kind) = kind {
            args.extend(["--kind".to_string(), kind.to_string()]);
        }
        peer::serve_command(&args).map(|_| ())
    };
    let port = free_port();
    for wildcard in [format!("0.0.0.0:{port}"), format!("[::]:{port}")] {
        let refused = serve(Some("direct"), &wildcard).unwrap_err();
        assert!(refused.contains("one specific address"), "{refused}");
    }
    // Without --kind direct nothing leaves loopback.
    let refused = serve(None, &format!("192.0.2.1:{port}")).unwrap_err();
    assert!(refused.contains("loopback"), "{refused}");
    assert!(!root.join("state").join("listen.json").exists());
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_direct_port_takes_no_long_message_from_a_stranger() {
    let (root, addr, _, _server) = direct_node("long");
    // A first message longer than a handshake is.
    let mut stream = dial(&addr);
    stream.write_all(&(1u32 << 30).to_be_bytes()).unwrap();
    assert!(closed_after(&mut stream) < AT_ONCE);
    // A request longer than any push.
    let mut stream = dial(&addr);
    greet(&mut stream);
    stream.write_all(&(1u32 << 30).to_be_bytes()).unwrap();
    assert!(closed_after(&mut stream) < AT_ONCE);
    // A long request whose first record is not from this channel.
    let mut stream = dial(&addr);
    greet(&mut stream);
    stream.write_all(&(32u32 << 20).to_be_bytes()).unwrap();
    stream.write_all(&2u32.to_be_bytes()).unwrap();
    stream.write_all(b"{}").unwrap();
    stream.write_all(&vec![0u8; 65535]).unwrap();
    assert!(closed_after(&mut stream) < AT_ONCE);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_direct_port_gives_one_address_few_connections() {
    let (root, addr, invite, _server) = direct_node("many");
    let mut held: Vec<TcpStream> = (0..4)
        .map(|_| {
            let mut stream = dial(&addr);
            greet(&mut stream);
            stream
        })
        .collect();
    let mut fifth = dial(&addr);
    assert!(closed_after(&mut fifth) < AT_ONCE);
    held.clear();
    std::thread::sleep(Duration::from_millis(200));
    peer::join(&root.join("device"), "bc-test0004", &invite).unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn a_slow_stranger_is_dropped_and_holds_up_nobody() {
    let (root, addr, invite, _server) = direct_node("slow");
    let mut slow = dial(&addr);
    let started = Instant::now();
    let mut trickle = slow.try_clone().unwrap();
    // A byte a second never lets a single read wait long.
    let writer = std::thread::spawn(move || {
        let _ = trickle.write_all(&600u32.to_be_bytes());
        while trickle.write_all(&[b'x']).is_ok() && started.elapsed() < Duration::from_secs(25) {
            std::thread::sleep(Duration::from_secs(1));
        }
    });
    peer::join(&root.join("device"), "bc-test0005", &invite).unwrap();
    assert!(started.elapsed() < Duration::from_secs(9), "held up");
    closed_after(&mut slow);
    let lived = started.elapsed();
    assert!(
        lived >= Duration::from_secs(9) && lived < Duration::from_secs(20),
        "{lived:?}"
    );
    writer.join().unwrap();
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn the_hub_is_packed_only_for_an_admitted_device() {
    let (root, _, invite, _server) = direct_node("pack");
    let packs = root.join("state").join("packs");
    let mut forged: serde_json::Value = serde_json::from_str(&invite).unwrap();
    forged["code"] = "made-up".into();
    let refused = peer::join(
        &root.join("stranger"),
        "bc-test0006",
        &forged.to_string(),
    )
    .unwrap_err();
    assert!(refused.message.contains("not issued"), "{refused}");
    assert!(!packs.exists(), "packed for a stranger");
    peer::join(&root.join("device"), "bc-test0007", &invite).unwrap();
    assert!(packs.exists());
    let _ = std::fs::remove_dir_all(&root);
}
