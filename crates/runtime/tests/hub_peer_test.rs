// START_AI_HEADER
// MODULE: crates/runtime/tests/hub_peer_test.rs
// PURPOSE: The hub between two nodes on the loopback carrier: join by invite,
//          only new commits, the merge of diverged histories on a shallow copy,
//          the mailbox and the hub side's verdict, refusal of strangers.
// DEPENDENCIES: runtime::{embed, hub_invite, hub_sync}, git2
// PUBLIC_API: none (test)
// END_AI_HEADER
#![cfg(feature = "carrier")]

use std::path::{Path, PathBuf};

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

#[test]
fn a_device_takes_the_hub_from_a_node_and_sends_its_commits_to_the_mailbox() {
    let root: PathBuf = std::env::temp_dir().join(format!("hub-peer-{}", std::process::id()));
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
    let invite = hub_invite::issue(&state, "node1", "stub", &addr, "fleet", 600).unwrap();
    let _server = peer::serve(&state, "node1", &hub, &mailbox, "stub", &addr).unwrap();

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
    assert!(error.contains("projects/old.md"), "{error}");
    assert_eq!(read(&device, "projects/old.md"), "# Fleet\n");
    sync.sync().unwrap();

    // The hub side's refusal reaches the status.
    leave_verdict(&mailbox, "bc-test0001", head(&device), "not yours");
    sync.sync().unwrap();
    let status = app.status();
    assert!(status.contains(r#""reason":"not yours""#), "{status}");
    assert!(status.contains(r#""unsent":true"#), "{status}");

    // Strangers: the spent invite with another key, a code never issued.
    let stranger = root.join("stranger");
    let used = peer::join(&stranger, "bc-test0002", &invite).unwrap_err();
    assert!(used.contains("already used"), "{used}");
    let mut forged: serde_json::Value = serde_json::from_str(&invite).unwrap();
    forged["code"] = "made-up".into();
    let unknown = peer::join(&stranger, "bc-test0002", &forged.to_string()).unwrap_err();
    assert!(unknown.contains("not issued"), "{unknown}");
    assert!(!stranger.join("log.jsonl").exists());

    // A revoked device gets nothing more.
    hub_invite::revoke(&state, "node1", "bc-test0001").unwrap();
    let revoked = sync.sync().unwrap_err();
    assert!(revoked.contains("revoked"), "{revoked}");

    let _ = std::fs::remove_dir_all(&root);
}
