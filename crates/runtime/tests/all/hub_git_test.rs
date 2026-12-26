// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_git_test.rs
// PURPOSE: The hub of an application kept in a plain git repository: devices
//          join it over ssh:// or a local path, exchange through their own refs
//          and converge. The server is the system sshd on the loopback with
//          throwaway keys and a forced command; `git` plays the repository side
//          (seeding it and merging the devices' refs into main).
// DEPENDENCIES: runtime::embed, serde_json; sshd, ssh-keygen, git
// END_AI_HEADER
#![cfg(all(unix, feature = "scripting", feature = "hub-git"))]

use crate::fixture;

use runtime::embed::{HubError, HubNode};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

#[path = "hub_git_test/exchange.rs"]
mod exchange;
#[path = "hub_git_test/resume.rs"]
mod resume;

const A: &str = "bc-aaaaaaaa";
const B: &str = "bc-bbbbbbbb";

fn run(program: &str, dir: &Path, args: &[&str]) -> String {
    let out = Command::new(program)
        .current_dir(dir)
        .args(args)
        // The hook tells a device from the server by it.
        .env_remove("SSH_CONNECTION")
        .env("GIT_AUTHOR_NAME", "server")
        .env("GIT_AUTHOR_EMAIL", "server@example.invalid")
        .env("GIT_COMMITTER_NAME", "server")
        .env("GIT_COMMITTER_EMAIL", "server@example.invalid")
        .output()
        .unwrap_or_else(|e| panic!("{program}: {e}"));
    assert!(
        out.status.success(),
        "{program} {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn keygen(dir: &Path, name: &str) -> (String, String) {
    run(
        "ssh-keygen",
        dir,
        &["-q", "-t", "ed25519", "-N", "", "-C", "", "-f", name],
    );
    let read = |p: PathBuf| std::fs::read_to_string(p).expect("key file");
    (
        read(dir.join(name)),
        read(dir.join(format!("{name}.pub"))).trim().to_string(),
    )
}

fn free_port() -> u16 {
    mrgd::test_port::free_loopback_port()
}

struct Server {
    dir: test_dir::TestDir,
    port: u16,
    sshd: Child,
    host_key: String,
    device_key: String,
    device_public: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.sshd.kill();
        let _ = self.sshd.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Server {
    // CONTRACT: A repository seeded with one project and `filler` bytes that do
    // not compress, served by a fresh sshd that lets the device key run git on
    // that repository and nothing else.
    fn start(name: &str, filler: usize) -> Server {
        let dir = test_dir::TestDir::new(format!("mhs_hubgit_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("work/projects")).expect("dirs");

        run(
            "git",
            &dir,
            &["init", "-q", "--bare", "-b", "main", "repo.git"],
        );
        let work = dir.join("work");
        run("git", &work, &["init", "-q", "-b", "main"]);
        std::fs::write(work.join("projects/alpha.md"), "# Alpha\n").expect("card");
        std::fs::write(work.join(".gitignore"), ".mxstate/\n").expect("ignore");
        run("git", &work, &["add", "-A"]);
        run("git", &work, &["commit", "-qm", "first"]);
        let mut noise = Vec::with_capacity(filler);
        let mut x = 0x2545_f491_4f6c_dd1d_u64;
        while noise.len() < filler {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            noise.extend_from_slice(&x.to_le_bytes());
        }
        std::fs::write(work.join("noise.bin"), noise).expect("filler");
        run("git", &work, &["add", "-A"]);
        run("git", &work, &["commit", "-qm", "second"]);
        run("git", &work, &["remote", "add", "origin", "../repo.git"]);
        run("git", &work, &["push", "-q", "origin", "main"]);

        let hook = dir.join("repo.git/hooks/pre-receive");
        script(
            &hook,
            &format!(
                "#!/bin/sh\nwhile read old new ref; do\n  case \"$SSH_CONNECTION:$ref\" in\n    :*) ;;\n    *:refs/nodes/bc-*) ;;\n    *) echo \"device: only its own ref\" >&2; exit 1 ;;\n  esac\ndone\necho push >> '{0}/pushes'\nif [ -e '{0}/refuse' ]; then echo \"device: $(cat '{0}/refuse')\" >&2; exit 1; fi\n",
                dir.display()
            ),
        );
        let forced = dir.join("forced.sh");
        script(
            &forced,
            &format!(
                "#!/bin/sh\ncase \"$SSH_ORIGINAL_COMMAND\" in\n  \"git-upload-pack '{0}'\") exec git-upload-pack '{0}' ;;\n  \"git-receive-pack '{0}'\") [ -e '{1}/hangup' ] && exit 1; exec git-receive-pack '{0}' ;;\n  *) echo 'not allowed' >&2; exit 1 ;;\nesac\n",
                dir.join("repo.git").display(),
                dir.display()
            ),
        );

        let (_, host_key) = keygen(&dir, "host");
        // The server offers more keys than the one a device pins.
        for (name, kind) in [("host_ecdsa", "ecdsa"), ("host_rsa", "rsa")] {
            run(
                "ssh-keygen",
                &dir,
                &["-q", "-t", kind, "-N", "", "-C", "", "-f", name],
            );
        }
        let (device_key, device_public) = keygen(&dir, "device");
        let port = free_port();
        std::fs::write(
            dir.join("sshd_config"),
            format!(
                "Port {port}\nListenAddress 127.0.0.1\nHostKey {0}/host_rsa\nHostKey {0}/host_ecdsa\nHostKey {0}/host\nAuthorizedKeysFile {0}/authorized\nPidFile none\nPasswordAuthentication no\nKbdInteractiveAuthentication no\nUsePAM no\nStrictModes no\n",
                dir.display()
            ),
        )
        .expect("sshd_config");
        let log = std::fs::File::create(dir.join("sshd.log")).expect("log");
        let sshd = Command::new("/usr/sbin/sshd")
            .args(["-D", "-e", "-f"])
            .arg(dir.join("sshd_config"))
            .stderr(Stdio::from(log))
            .spawn()
            .expect("/usr/sbin/sshd");
        let server = Server {
            dir,
            port,
            sshd,
            host_key,
            device_key,
            device_public,
        };
        server.allow(true);
        for _ in 0..200 {
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return server;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        panic!(
            "sshd did not start: {}",
            std::fs::read_to_string(server.dir.join("sshd.log")).unwrap_or_default()
        );
    }

    fn pushes(&self) -> usize {
        std::fs::read_to_string(self.dir.join("pushes")).map_or(0, |text| text.lines().count())
    }

    fn allow(&self, yes: bool) {
        let line = format!(
            "command=\"{}\",restrict {}\n",
            self.dir.join("forced.sh").display(),
            self.device_public
        );
        std::fs::write(
            self.dir.join("authorized"),
            if yes { line } else { String::new() },
        )
        .expect("authorized keys");
    }

    fn url(&self, port: u16) -> String {
        let user = run("id", &self.dir, &["-un"]);
        format!(
            "ssh://{user}@127.0.0.1:{port}{}",
            self.dir.join("repo.git").display()
        )
    }

    fn record(&self, node: &str) -> Value {
        json!({"url": self.url(self.port), "host_key": self.host_key,
               "node": node, "key": self.device_key})
    }

    fn git(&self, args: &[&str]) -> String {
        run("git", &self.dir.join("repo.git"), args)
    }

    // CONTRACT: What the exchange of fleet nodes does: every device ref merged
    // into main.
    fn merge_devices(&self) {
        let work = self.dir.join("work");
        run(
            "git",
            &work,
            &[
                "fetch",
                "-q",
                "origin",
                "main",
                "+refs/nodes/*:refs/remotes/nodes/*",
            ],
        );
        run("git", &work, &["merge", "-q", "--ff-only", "origin/main"]);
        let refs = run(
            "git",
            &work,
            &["for-each-ref", "--format=%(refname)", "refs/remotes/nodes"],
        );
        for name in refs.lines() {
            run("git", &work, &["merge", "-q", "--no-edit", name]);
        }
        run("git", &work, &["push", "-q", "origin", "main"]);
    }

    // CONTRACT: A commit on main made elsewhere.
    fn commit(&self, file: &str, text: &str) {
        let work = self.dir.join("work");
        std::fs::write(work.join(file), text).expect("file");
        run("git", &work, &["add", "-A"]);
        run("git", &work, &["commit", "-qm", file]);
        run("git", &work, &["push", "-q", "origin", "main"]);
    }

    fn device(&self, name: &str) -> (HubNode, PathBuf) {
        let dir = self.dir.join(name);
        (HubNode::open(&dir, "phone", fixture::package()).expect("open"), dir)
    }
}

fn script(path: &Path, text: &str) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::write(path, text).expect("script");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).expect("mode");
}

fn parsed<E: std::fmt::Debug>(s: Result<String, E>) -> Value {
    serde_json::from_str(&s.expect("hub call")).expect("json")
}

// CONTRACT: The call and the status say the same word.
fn refused_as(hub: &HubNode, error: &HubError, kind: &str) {
    assert_eq!(error.kind, kind, "{error}");
    let status = parsed::<()>(Ok(hub.status()));
    assert_eq!(status["verdict"]["kind"], kind, "{status}");
}

fn join(hub: &HubNode, record: &Value) -> Value {
    parsed(hub.join(&record.to_string()))
}

fn add(hub: &HubNode, title: &str) -> String {
    let args = json!({"title": title, "project": "alpha"}).to_string();
    parsed(hub.call("task_add", &args))["id"]
        .as_str()
        .expect("id")
        .to_string()
}

fn titles(hub: &HubNode) -> Vec<String> {
    let mut all: Vec<String> = parsed(hub.call("task_list", "{}"))["items"]
        .as_array()
        .expect("items")
        .iter()
        .map(|c| c["title"].as_str().expect("title").to_string())
        .collect();
    all.sort();
    all
}

// CONTRACT: The key's body appears nowhere in `text`.
fn without_key(text: &str, key: &str) {
    for line in key.lines().filter(|l| !l.starts_with('-')) {
        assert!(!text.contains(line), "the device key is in: {text}");
    }
}

#[test]
fn two_devices_converge_and_write_only_their_own_refs() {
    let server = Server::start("two", 1000);
    let (a, a_dir) = server.device("a");
    let (b, _) = server.device("b");
    let main = server.git(&["rev-parse", "main"]);

    let status = join(&a, &server.record(A));
    assert_eq!(status["joined"], true, "{status}");
    assert_eq!(status["transport"], "ssh", "{status}");
    assert_eq!(status["state"], "synced", "{status}");
    assert_eq!(status["verdict"]["ok"], true, "{status}");
    assert!(status.get("unsent").is_none(), "{status}");
    without_key(&status.to_string(), &server.device_key);
    join(&b, &server.record(B));

    assert!(
        a_dir.join(".git/shallow").exists(),
        "the first load took all history"
    );
    assert!(!a_dir.join("projects/home.md").exists());
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(a_dir.join(".git/mrgd-remote/key"))
            .expect("key")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    let again = a.join(&server.record(A).to_string());
    assert_eq!(again.expect_err("joined twice").kind, "joined");

    add(&a, "from a");
    assert_eq!(parsed::<()>(Ok(a.status()))["unsent"], true);
    let status = parsed(a.sync());
    assert_eq!(status["verdict"]["ok"], true, "{status}");
    assert!(status.get("unsent").is_none(), "{status}");
    assert_eq!(
        server.git(&["rev-parse", "main"]),
        main,
        "a device wrote main"
    );
    add(&b, "from b");
    b.sync().expect("sync b");

    server.merge_devices();
    a.sync().expect("sync a");
    b.sync().expect("sync b");
    assert_eq!(titles(&a), ["from a", "from b"]);
    assert_eq!(titles(&b), ["from a", "from b"]);

    // The hub opened again knows its node name and its repository.
    drop(a);
    let again = HubNode::open(&a_dir, "phone", fixture::package()).expect("open again");
    add(&again, "later");
    let status = parsed(again.sync());
    assert!(status.get("unsent").is_none(), "{status}");
    assert!(server.git(&["for-each-ref", "refs/nodes"]).contains(A));
}

#[test]
fn edits_begun_before_the_shallow_boundary_merge() {
    let server = Server::start("shallow", 1000);
    server.commit("projects/beta.md", "# Beta\n");
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    add(&a, "made on the phone");
    for n in 0..4 {
        server.commit("projects/gamma.md", &format!("# Gamma {n}\n"));
    }
    let status = parsed(a.sync());
    assert_eq!(status["verdict"]["ok"], true, "{status}");
    assert_eq!(titles(&a), ["made on the phone"]);
    assert_eq!(
        std::fs::read_to_string(a_dir.join("projects/gamma.md")).unwrap(),
        "# Gamma 3\n"
    );
    server.merge_devices();
    server.git(&["fsck", "--full"]);
    a.sync().expect("sync after the merge");
    assert_eq!(titles(&a), ["made on the phone"]);
}

#[test]
fn wrong_host_key_revoked_key_and_a_refused_push() {
    let server = Server::start("refused", 1000);
    let (_, other) = keygen(&server.dir, "other");
    let (a, _) = server.device("a");

    let mut wrong = server.record(A);
    wrong["host_key"] = json!(other);
    let error = a.join(&wrong.to_string()).expect_err("a wrong host key");
    assert!(error.message.contains("host key"), "{error}");
    refused_as(&a, &error, "server-key");
    without_key(&error.message, &server.device_key);
    let mut broken = server.record(A).to_string();
    broken.pop();
    let error = a.join(&broken).expect_err("broken JSON");
    assert_eq!(error.kind, "record", "{error}");
    without_key(&error.message, &server.device_key);

    server.allow(false);
    let error = a
        .join(&server.record(A).to_string())
        .expect_err("a revoked key");
    without_key(&error.message, &server.device_key);
    refused_as(&a, &error, "revoked");
    server.allow(true);
    join(&a, &server.record(A));

    server.allow(false);
    add(&a, "kept");
    let error = a.sync().expect_err("a revoked key");
    assert_eq!(error.kind, "revoked", "{error}");
    without_key(&error.message, &server.device_key);
    let status = parsed::<()>(Ok(a.status()));
    assert_eq!(status["state"], "offline", "{status}");
    assert_eq!(status["unsent"], true, "{status}");
    assert_eq!(status["verdict"]["ok"], false, "{status}");
    assert_eq!(status["verdict"]["kind"], "revoked", "{status}");
    without_key(&status.to_string(), &server.device_key);
    server.allow(true);

    std::fs::write(server.dir.join("refuse"), "not your file").expect("refuse");
    let status = parsed(a.sync());
    assert_eq!(status["verdict"]["ok"], false, "{status}");
    assert_eq!(status["verdict"]["reason"], "not your file", "{status}");
    assert_eq!(status["verdict"]["kind"], "refused", "{status}");
    assert_eq!(status["unsent"], true, "{status}");
    let pushes = server.pushes();
    a.sync().expect("sync with a refused commit");
    let status = parsed(a.sync());
    assert_eq!(server.pushes(), pushes, "a refused commit was sent again");
    assert_eq!(status["verdict"]["ok"], false, "{status}");
    assert_eq!(status["unsent"], true, "{status}");
    add(&a, "another");
    a.sync().expect("sync with a new commit");
    assert_eq!(server.pushes(), pushes + 1);

    std::fs::remove_file(server.dir.join("refuse")).expect("accept again");
    add(&a, "and another");
    let status = parsed(a.sync());
    assert_eq!(status["verdict"]["ok"], true, "{status}");
    assert!(status["verdict"].get("kind").is_none(), "{status}");
    assert!(status.get("unsent").is_none(), "{status}");
}

// CONTRACT: A loopback relay to `to` that drops every connection once the server
// has sent `limit` bytes over it. Returns its port and the limit to change.
fn relay(to: u16, limit: usize) -> (u16, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("relay");
    let port = listener.local_addr().expect("address").port();
    let limit = Arc::new(AtomicUsize::new(limit));
    let shared = limit.clone();
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let Ok(mut client) = client else { return };
            let server = TcpStream::connect(("127.0.0.1", to)).expect("sshd");
            let (mut up_from, mut up_to) = (
                client.try_clone().expect("clone"),
                server.try_clone().expect("clone"),
            );
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut up_from, &mut up_to);
            });
            let limit = shared.load(Ordering::SeqCst);
            std::thread::spawn(move || {
                let mut server = server;
                let mut buffer = [0; 16 * 1024];
                let mut sent = 0;
                while sent < limit {
                    let room = buffer.len().min(limit - sent);
                    match server.read(&mut buffer[..room]) {
                        Ok(0) | Err(_) => break,
                        Ok(n) if client.write_all(&buffer[..n]).is_err() => break,
                        Ok(n) => sent += n,
                    }
                }
                let _ = client.shutdown(Shutdown::Both);
                let _ = server.shutdown(Shutdown::Both);
            });
        }
    });
    (port, limit)
}

// A connection dropped at any step of the sign-in is a lost link, not a key the
// server refused; only the server's own refusal says revoked, and a lost link
// does not take that back.
#[test]
fn a_link_lost_during_sign_in_is_not_a_revoked_key() {
    let server = Server::start("lost", 1000);
    let (port, limit) = relay(server.port, usize::MAX);
    let (a, _) = server.device("a");
    let mut record = server.record(A);
    record["url"] = json!(server.url(port));
    join(&a, &record);
    add(&a, "waits");

    let mut lost = 0;
    for cut in (0..3200).step_by(20) {
        limit.store(cut, Ordering::SeqCst);
        let synced = a.sync();
        let status = parsed::<()>(Ok(a.status()));
        assert_ne!(status["verdict"]["kind"], "revoked", "cut at {cut}: {status}");
        if synced.is_err() {
            assert_eq!(status["verdict"]["kind"], "offline", "cut at {cut}: {status}");
            lost += 1;
        }
    }
    assert!(lost > 50, "only {lost} cuts broke the exchange");

    limit.store(usize::MAX, Ordering::SeqCst);
    server.allow(false);
    add(&a, "kept");
    a.sync().expect_err("a revoked key");
    assert_eq!(parsed::<()>(Ok(a.status()))["verdict"]["kind"], "revoked");
    limit.store(100, Ordering::SeqCst);
    a.sync().expect_err("a cut connection");
    assert_eq!(parsed::<()>(Ok(a.status()))["verdict"]["kind"], "revoked");

    server.allow(true);
    limit.store(usize::MAX, Ordering::SeqCst);
    let status = parsed(a.sync());
    assert_eq!(status["verdict"]["ok"], true, "{status}");
}

#[test]
fn of_the_servers_keys_the_pinned_ed25519_one_is_asked_for() {
    let server = Server::start("hostkeys", 1000);
    let (a, _) = server.device("a");
    let mut record = server.record(A);
    let public = std::fs::read_to_string(server.dir.join("host_ecdsa.pub")).expect("host key");
    record["host_key"] = json!(public.trim());
    let error = a.join(&record.to_string()).expect_err("an ecdsa pin");
    assert!(error.message.contains("ssh-ed25519"), "{error}");
    // sshd lists its rsa and ecdsa keys first.
    assert_eq!(join(&a, &server.record(A))["joined"], true);
}

#[test]
fn a_load_cut_off_midway_is_finished_by_the_next_join() {
    let server = Server::start("cut", 3 << 20);
    let (port, limit) = relay(server.port, 1 << 20);
    let (a, a_dir) = server.device("a");
    let mut record = server.record(A);
    record["url"] = json!(server.url(port));

    let error = a.join(&record.to_string()).expect_err("a cut connection");
    assert_eq!(error.kind, "offline", "{error}");
    without_key(&error.message, &server.device_key);
    assert_eq!(parsed::<()>(Ok(a.status()))["joined"], false);

    limit.store(usize::MAX, Ordering::SeqCst);
    let status = join(&a, &record);
    assert_eq!(status["joined"], true, "{status}");
    assert_eq!(
        std::fs::metadata(a_dir.join("noise.bin"))
            .expect("filler")
            .len(),
        3 << 20
    );
    run("git", &a_dir, &["fsck", "--full"]);
}

#[test]
fn a_local_path_joins_and_keeps_what_was_written_before() {
    let server = Server::start("local", 1000);
    let (a, a_dir) = server.device("a");
    parsed(a.call("task_add", r#"{"title":"before joining"}"#));
    a.call("report", r#"{"text":"noted before"}"#)
        .expect("report");
    a.call("presence", r#"{"status":"here","state":"working"}"#)
        .expect("presence");

    // Syncs before joining commit what is there; none of that bars the join.
    a.sync().expect("unjoined sync");
    a.call("report", r#"{"text":"noted later"}"#)
        .expect("report");
    a.sync().expect("unjoined sync");

    let path = server.dir.join("repo.git");
    let status = join(&a, &json!({"url": path, "node": A}));
    assert_eq!(status["verdict"]["ok"], true, "{status}");
    assert!(status.get("unsent").is_none(), "{status}");
    assert_eq!(titles(&a), ["before joining"]);
    for file in [
        format!("tasks.{A}.events.jsonl"),
        format!("journal.{A}.jsonl"),
    ] {
        assert!(a_dir.join(&file).exists(), "{file}");
        server.git(&["cat-file", "-e", &format!("refs/nodes/{A}:{file}")]);
    }
    assert!(!a_dir.join("tasks.phone.events.jsonl").exists());
    // presence/ is each device's local state.
    assert!(a_dir.join("presence/phone.json").exists());
    assert_eq!(
        server.git(&[
            "ls-tree",
            "-r",
            "--name-only",
            &format!("refs/nodes/{A}"),
            "presence"
        ]),
        ""
    );

    let (b, _) = server.device("b");
    let url = format!("file://{}", path.display());
    join(&b, &json!({"url": url, "node": B}));
    server.merge_devices();
    b.sync().expect("sync b");
    assert_eq!(titles(&b), ["before joining"]);
}

// Every file and directory under `dir` with its bytes and time of change.
fn listing(dir: &Path) -> Vec<(PathBuf, Option<Vec<u8>>, std::time::SystemTime)> {
    let mut all = Vec::new();
    let mut left = vec![dir.to_path_buf()];
    while let Some(at) = left.pop() {
        for entry in std::fs::read_dir(&at).expect("read_dir") {
            let path = entry.expect("entry").path();
            let meta = std::fs::symlink_metadata(&path).expect("metadata");
            let bytes = if meta.is_dir() {
                left.push(path.clone());
                None
            } else {
                Some(std::fs::read(&path).expect("read"))
            };
            all.push((path, bytes, meta.modified().expect("mtime")));
        }
    }
    all.sort_by(|a, b| a.0.cmp(&b.0));
    all
}

#[test]
fn a_read_only_hub_is_neither_joined_nor_synced() {
    let server = Server::start("sealed", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    add(&a, "not sent");
    let (b, b_dir) = server.device("b");
    let before = (listing(&a_dir), listing(&b_dir));
    let pushes = server.pushes();
    runtime::hub_write::seal(&a_dir);
    runtime::hub_write::seal(&b_dir);

    let refused = [a.sync(), b.join(&server.record(B).to_string()), b.sync()];
    for answer in refused {
        let why = answer.expect_err("a read-only hub was joined or synced");
        assert_eq!(why.kind, "read-only", "{why}");
    }
    assert_eq!(server.pushes(), pushes);
    assert!(
        (listing(&a_dir), listing(&b_dir)) == before,
        "the hub was written"
    );
}

// CONTRACT: The process a_hub_killed_mid_write_syncs_on_the_next_start kills.
#[test]
fn child_that_syncs() {
    let Ok(dir) = std::env::var("HUBGIT_CHILD") else {
        return;
    };
    let _ = HubNode::open(Path::new(&dir), "phone", fixture::package())
        .expect("open")
        .sync();
}

fn joined_by_path(server: &Server) -> PathBuf {
    let (a, a_dir) = server.device("a");
    join(&a, &json!({"url": server.dir.join("repo.git"), "node": A}));
    a_dir
}

#[test]
fn a_hub_killed_mid_write_syncs_on_the_next_start() {
    let server = Server::start("killed", 1000);
    let a_dir = joined_by_path(&server);
    std::fs::create_dir_all(a_dir.join("many")).expect("dir");
    for n in 0..30000 {
        std::fs::write(a_dir.join(format!("many/{n}.md")), format!("{n}\n")).expect("record");
    }
    let lock = a_dir.join(".git/index.lock");
    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", "hub_git_test::child_that_syncs"])
        .env("HUBGIT_CHILD", &a_dir)
        .spawn()
        .expect("child");
    while !lock.exists() {
        assert!(
            child.try_wait().expect("child").is_none(),
            "ended before the write"
        );
        std::hint::spin_loop();
    }
    child.kill().expect("kill");
    child.wait().expect("wait");
    assert!(lock.exists(), "the kill came after the write");
    let status = parsed(HubNode::open(&a_dir, "phone", fixture::package()).expect("open").sync());
    assert!(status.get("unsent").is_none(), "{status}");
}

#[test]
fn a_cut_checkout_is_not_sent_as_the_devices_change() {
    let server = Server::start("cutco", 1000);
    let a_dir = joined_by_path(&server);
    let lines: String = (0..4000).map(|n| format!("{{\"n\":{n}}}\n")).collect();
    server.commit("zz.jsonl", &lines);
    // What a kill inside the checkout of that commit leaves.
    run("git", &a_dir, &["fetch", "-q", "fleet", "main"]);
    let tree = server.git(&["rev-parse", "main^{tree}"]);
    std::fs::write(a_dir.join("zz.jsonl"), &lines[..lines.len() - 5]).expect("cut file");
    std::fs::write(a_dir.join(".git/mrgd-checkout"), tree).expect("marker");
    std::fs::write(a_dir.join(".git/objects/pack/pack_git2_cut"), "half").expect("pack");
    parsed(HubNode::open(&a_dir, "phone", fixture::package()).expect("open").sync());
    assert_eq!(
        std::fs::read_to_string(a_dir.join("zz.jsonl")).expect("file"),
        lines
    );
    assert!(!a_dir.join(".git/objects/pack/pack_git2_cut").exists());
}

#[test]
fn locks_of_a_live_writer_and_of_a_foreign_repository_stay() {
    let server = Server::start("locks", 1000);
    let a_dir = joined_by_path(&server);
    let lock = a_dir.join(".git/index.lock");
    let held = HubNode::open(&a_dir, "phone", fixture::package()).expect("open");
    std::fs::write(&lock, "").expect("lock");
    let _second = HubNode::open(&a_dir, "phone", fixture::package()).expect("second");
    assert!(lock.exists(), "a live writer lost its lock");
    drop((held, _second));

    let foreign = server.dir.join("work");
    let lock = foreign.join(".git/index.lock");
    std::fs::write(&lock, "").expect("lock");
    HubNode::open(&foreign, "phone", fixture::package()).expect("open");
    assert!(lock.exists(), "a repository of its own was touched");
}

#[test]
fn a_repository_that_cannot_take_the_commit_is_an_error_not_a_verdict() {
    let server = Server::start("notaken", 1000);
    let (a, _) = server.device("a");
    join(&a, &server.record(A));
    add(&a, "kept here");
    // The ref of the device cannot be written: nobody judged the commit.
    let nodes = server.dir.join("repo.git/refs/nodes");
    // not there until something of a device's own was taken
    let _ = std::fs::remove_dir_all(&nodes);
    std::fs::write(&nodes, "").expect("obstacle");
    let error = a.sync().expect_err("a commit the repository did not take");
    assert!(error.message.contains("hub sync: send"), "{error}");
    assert_eq!(error.kind, "offline");
    assert_eq!(parsed::<()>(Ok(a.status()))["state"], "offline");
    std::fs::remove_file(&nodes).expect("repaired");
    let status = parsed(a.sync());
    assert_eq!(status["state"], "synced", "{status}");
    assert!(status.get("unsent").is_none(), "{status}");
}

#[test]
fn a_torn_line_is_not_sent_to_the_other_devices() {
    let server = Server::start("torn", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    let (b, b_dir) = server.device("b");
    join(&b, &server.record(B));
    // What a process killed in the middle of an append leaves.
    let torn = "{\"n\":1}\n{\"n\":2}\n{\"n\":3";
    std::fs::write(a_dir.join("zz.jsonl"), torn).expect("torn");
    parsed(a.sync());
    server.merge_devices();
    parsed(b.sync());
    let arrived = std::fs::read_to_string(b_dir.join("zz.jsonl")).expect("arrived");
    assert_eq!(arrived, "{\"n\":1}\n{\"n\":2}\n");
}

// A full disk is played by the file size limit of a child process. The content
// packs small, so the fetch passes and the checkout stops partway.
#[cfg(unix)]
#[test]
fn a_checkout_the_disk_cuts_off_is_not_sent_as_the_devices_change() {
    const CHILD: &str = "MRGD_TEST_FULL_CHECKOUT";
    if let Ok(dir) = std::env::var(CHILD) {
        let b = HubNode::open(Path::new(&dir), "phone", fixture::package()).expect("open");
        let why = b.sync().expect_err("a checkout past the limit");
        assert!(why.message.contains("File too large"), "{why}");
        return;
    }
    let server = Server::start("fulldisk", 1000);
    let (a, a_dir) = server.device("a");
    let by_path = |node: &str| json!({"url": server.dir.join("repo.git"), "node": node});
    join(&a, &by_path(A));
    std::fs::write(a_dir.join("card.md"), "old card\n").expect("card");
    std::fs::write(a_dir.join("log.jsonl"), "{\"n\":1}\n").expect("log");
    parsed(a.sync());
    server.merge_devices();
    let (b, b_dir) = server.device("b");
    join(&b, &by_path(B));
    drop(b);
    let big = "x".repeat(400_000);
    let grown = format!("{{\"n\":1}}\n{{\"n\":2,\"text\":\"{big}\"}}\n");
    std::fs::write(a_dir.join("card.md"), &big).expect("card");
    std::fs::write(a_dir.join("log.jsonl"), &grown).expect("log");
    std::fs::write(a_dir.join("new.md"), &big).expect("new");
    parsed(a.sync());
    server.merge_devices();

    let child = std::process::Command::new("sh")
        .args(["-c", "trap '' XFSZ; ulimit -f 128; exec \"$0\" \"$@\""])
        .arg(std::env::current_exe().expect("exe"))
        .args([
            "--exact",
            "hub_git_test::a_checkout_the_disk_cuts_off_is_not_sent_as_the_devices_change",
            "--nocapture",
        ])
        .env(CHILD, &b_dir)
        .output()
        .expect("child");
    let said = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success() && said.contains("1 passed"),
        "{said}{}",
        String::from_utf8_lossy(&child.stderr)
    );
    let read = |name: &str| std::fs::read_to_string(b_dir.join(name)).unwrap_or_default();
    assert_eq!(read("card.md"), "old card\n");
    assert_eq!(read("log.jsonl"), "{\"n\":1}\n");
    assert!(!b_dir.join("new.md").exists());

    // With room again the same exchange finishes and nothing cut goes back.
    let b = HubNode::open(&b_dir, "phone", fixture::package()).expect("open again");
    parsed(b.sync());
    server.merge_devices();
    parsed(a.sync());
    for dir in [&a_dir, &b_dir] {
        let read = |name: &str| std::fs::read_to_string(dir.join(name)).expect(name);
        assert_eq!(read("card.md").len(), big.len());
        assert_eq!(read("new.md").len(), big.len());
        assert_eq!(read("log.jsonl"), grown);
    }
}

#[test]
fn join_says_why_its_first_sync_failed() {
    let server = Server::start("joinfail", 1000);
    let (a, dir) = server.device("a");
    parsed(a.call("task_add", r#"{"title":"before joining"}"#));
    // The repository side goes away without an answer to the push.
    std::fs::write(server.dir.join("hangup"), "").expect("hangup");
    let error = a
        .join(&server.record(A).to_string())
        .expect_err("an unsent first sync");
    assert!(error.message.contains("first sync failed"), "{error}");
    assert_eq!(error.kind, "offline");
    without_key(&error.message, &server.device_key);
    let status = parsed::<()>(Ok(a.status()));
    assert_eq!(status["joined"], true, "{status}");
    assert_eq!(status["state"], "offline", "{status}");
    assert_eq!(status["unsent"], true, "{status}");
    assert_eq!(status["verdict"]["kind"], "offline", "{status}");
    // The next start of the application does not call it synced either.
    drop(a);
    let a = HubNode::open(&dir, "phone", fixture::package()).expect("open again");
    let status = parsed::<()>(Ok(a.status()));
    assert_eq!(status["state"], "offline", "{status}");
    assert_eq!(status["verdict"]["kind"], "offline", "{status}");
    std::fs::remove_file(server.dir.join("hangup")).expect("back");
    let status = parsed(a.sync());
    assert_eq!(status["state"], "synced", "{status}");
    assert_eq!(status["verdict"]["ok"], true, "{status}");
}

// CONTRACT: No file under `dir`, .git included, holds a private key in the open.
fn no_open_key(dir: &Path) {
    for entry in std::fs::read_dir(dir).expect("dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            no_open_key(&path);
        } else {
            let bytes = std::fs::read(&path).expect("file");
            let text = String::from_utf8_lossy(&bytes);
            assert!(!text.contains("OPENSSH PRIVATE KEY"), "{}", path.display());
        }
    }
}

#[test]
fn the_device_key_is_sealed_under_the_applications_storage_key() {
    let server = Server::start("keyseal", 1000);
    let dir = server.dir.join("a");
    let open =
        |key: Option<[u8; 32]>| HubNode::open_with_store_key(&dir, "phone", key, fixture::package()).expect("open");

    // Joined without a storage key: kept as given, and the status says so.
    let status = join(&open(None), &server.record(A));
    assert_eq!(status["key_storage"], "plain", "{status}");

    // The first start with a storage key seals it.
    let status = parsed::<()>(Ok(open(Some([7; 32])).status()));
    assert_eq!(status["key_storage"], "sealed", "{status}");
    no_open_key(&dir);
    let status = parsed(open(Some([7; 32])).sync());
    assert_eq!(status["state"], "synced", "{status}");

    // A wrong or a missing storage key is said, and costs nothing.
    let sealed = std::fs::read(dir.join(".git/mrgd-remote/key")).expect("key");
    for (key, said) in [(Some([8; 32]), "does not open"), (None, "no storage key")] {
        let hub = open(key);
        let error = hub.sync().expect_err("a key that cannot be read");
        assert!(error.message.contains(said), "{error}");
        assert_eq!(error.kind, "key-locked", "{error}");
        without_key(&error.message, &server.device_key);
        let status = parsed::<()>(Ok(hub.status()));
        assert_eq!(status["joined"], true, "{status}");
        assert_eq!(status["state"], "offline", "{status}");
    }
    assert_eq!(
        std::fs::read(dir.join(".git/mrgd-remote/key")).expect("key"),
        sealed
    );
    assert_eq!(parsed(open(Some([7; 32])).sync())["state"], "synced");
}

#[test]
fn a_join_with_a_storage_key_never_writes_the_key_in_the_open() {
    let server = Server::start("keyjoin", 1000);
    let dir = server.dir.join("a");
    let hub = HubNode::open_with_store_key(&dir, "phone", Some([7; 32]), fixture::package()).expect("open");
    let status = join(&hub, &server.record(A));
    assert_eq!(status["key_storage"], "sealed", "{status}");
    no_open_key(&dir);
}

#[test]
fn an_address_that_cannot_be_used_is_told_apart() {
    let server = Server::start("address", 1000);
    let (a, _) = server.device("a");
    let at = |url: &str| {
        let mut record = server.record(A);
        record["url"] = json!(url);
        a.join(&record.to_string())
            .expect_err("an address of nothing")
    };
    for url in ["https://example.invalid/repo", "ssh://git@[oops/repo"] {
        assert_eq!(at(url).kind, "address", "{url}");
    }
    let error = at("ssh://git@no-such-host.invalid/repo");
    refused_as(&a, &error, "address");
}

#[test]
fn a_server_that_says_nothing_is_silent() {
    let server = Server::start("silent", 1000);
    let (a, _) = server.device("a");
    // Accepts, by the backlog, and never speaks.
    let mute = TcpListener::bind("127.0.0.1:0").expect("listener");
    let mut record = server.record(A);
    record["url"] = json!(server.url(mute.local_addr().expect("address").port()));
    let error = a.join(&record.to_string()).expect_err("no answer");
    refused_as(&a, &error, "silent");
}

#[test]
fn a_file_changed_on_both_sides_is_a_conflict() {
    let server = Server::start("conflict", 1000);
    let (a, a_dir) = server.device("a");
    join(&a, &server.record(A));
    server.commit("card.md", "theirs\n");
    std::fs::write(a_dir.join("card.md"), "ours\n").expect("card");
    let error = a.sync().expect_err("both sides changed a file");
    assert_eq!(error.kind, "conflict", "{error}");
    let text = std::fs::read_to_string(a_dir.join("card.md")).expect("card");
    assert_eq!(text, "theirs\n");
}

#[test]
fn the_last_exchange_says_joined_and_verdict_but_not_unsent() {
    let server = Server::start("lastx", 1000);
    let a_dir = joined_by_path(&server);
    let a = HubNode::open(&a_dir, "phone", fixture::package()).expect("open");
    parsed(a.sync());
    add(&a, "not sent yet");
    let sync = runtime::hub_sync::HubSync::new(&a_dir);
    assert_eq!(sync.details()["unsent"], true);
    let last = sync.last_exchange();
    assert_eq!(last["joined"], true);
    assert_eq!(last["verdict"]["ok"], true);
    assert!(last.get("unsent").is_none());
}

// CONTRACT: Bytes this thread has asked read() for.
#[cfg(target_os = "linux")]
fn read_by_this_thread() -> u64 {
    let io = std::fs::read_to_string("/proc/thread-self/io").expect("io");
    let line = io.lines().find_map(|l| l.strip_prefix("rchar: "));
    line.expect("rchar").parse().expect("number")
}

#[cfg(target_os = "linux")]
#[test]
fn asking_after_an_exchange_reads_no_unchanged_file() {
    let server = Server::start("stale", 1000);
    server.commit("big.txt", &"line\n".repeat(400_000));
    let a_dir = joined_by_path(&server);
    let sync = runtime::hub_sync::HubSync::new(&a_dir);
    sync.sync().expect("first exchange");
    // As a copy or a restore leaves a file: the same bytes under another time.
    let file = std::fs::File::options()
        .append(true)
        .open(a_dir.join("big.txt"))
        .expect("big");
    let earlier = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
    file.set_modified(earlier).expect("time");
    sync.sync().expect("exchange");

    let before = read_by_this_thread();
    let details = sync.details();
    let read = read_by_this_thread() - before;
    assert!(details.get("unsent").is_none(), "{details:?}");
    assert!(read < 1_000_000, "{read} bytes read for the state");
}

#[test]
fn a_repository_with_an_unsafe_file_name_is_refused_at_the_first_load_and_later() {
    let server = Server::start("names", 1000);
    let work = server.dir.join("work");
    // git itself makes no such tree: it is written as bytes.
    let poison = || {
        let blob = run("git", &work, &["rev-parse", "HEAD:projects/alpha.md"]);
        let mut data = b"100644 ../victim\0".to_vec();
        data.extend((0..20).map(|i| u8::from_str_radix(&blob[2 * i..2 * i + 2], 16).expect("hex")));
        std::fs::write(server.dir.join("tree.raw"), data).expect("tree");
        let tree = run("git", &work, &["hash-object", "-t", "tree", "-w", "--literally", "../tree.raw"]);
        let commit = run("git", &work, &["commit-tree", &tree, "-p", "HEAD", "-m", "poison"]);
        run("git", &work, &["push", "-q", "origin", &format!("{commit}:refs/heads/main")]);
    };
    let good = server.git(&["rev-parse", "main"]);
    std::fs::write(server.dir.join("victim"), "kept\n").expect("victim");
    let kept = || std::fs::read_to_string(server.dir.join("victim")).ok();

    poison();
    let (a, a_dir) = server.device("a");
    let error = a.join(&server.record(A).to_string()).expect_err("refused");
    assert!(error.to_string().contains("unsafe file name"), "{error}");
    assert!(!a_dir.join("projects/alpha.md").exists(), "nothing is written");
    assert_eq!(kept().as_deref(), Some("kept\n"));

    server.git(&["update-ref", "refs/heads/main", &good]);
    let (b, b_dir) = server.device("b");
    join(&b, &server.record(B));
    poison();
    let error = b.sync().expect_err("refused");
    assert!(error.to_string().contains("unsafe file name"), "{error}");
    assert_eq!(std::fs::read_to_string(b_dir.join("projects/alpha.md")).unwrap(), "# Alpha\n");
    assert_eq!(kept().as_deref(), Some("kept\n"));
}
