// START_AI_HEADER
// MODULE: crates/runtime/tests/hub_git_test/resume.rs
// PURPOSE: A first load that is cut off (the link, the disk, the process) is
//          taken up by the node itself; a revoked key or a wrong address is
//          said once and not repeated.
// DEPENDENCIES: the helpers of hub_git_test.rs
// END_AI_HEADER

use super::*;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

const CHILD_DIR: &str = "HUBGIT_JOIN_DIR";
const CHILD_RECORD: &str = "HUBGIT_JOIN_RECORD";

fn status(hub: &HubNode) -> Value {
    parsed::<()>(Ok(hub.status()))
}

fn wait_for(hub: &HubNode, what: &str, done: impl Fn(&Value) -> bool) -> Value {
    let started = Instant::now();
    loop {
        let now = status(hub);
        if done(&now) {
            return now;
        }
        assert!(started.elapsed() < Duration::from_secs(40), "{what}: {now}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn through(server: &Server, port: u16) -> Value {
    let mut record = server.record(A);
    record["url"] = json!(server.url(port));
    record
}

fn whole(dir: &Path, filler: u64) {
    let size = std::fs::metadata(dir.join("noise.bin"))
        .expect("filler")
        .len();
    assert_eq!(size, filler);
    run("git", dir, &["fsck", "--full"]);
    let left = run("find", dir, &[".git", "-name", "pack_git2_*"]);
    assert_eq!(left, "", "a cut pack stayed");
}

// The child of the tests that stop a process.
#[test]
fn child_that_joins() {
    let (Ok(dir), Ok(record)) = (std::env::var(CHILD_DIR), std::env::var(CHILD_RECORD)) else {
        return;
    };
    let hub = HubNode::open(Path::new(&dir), "phone", crate::fixture::package()).expect("open");
    match hub.join(&record) {
        Ok(status) => println!("joined {status}"),
        Err(why) => println!("not joined: {why}"),
    }
}

fn child(shell: &str, dir: &Path, record: &Value) -> Command {
    let mut child = Command::new("sh");
    child
        .args(["-c", shell])
        .arg(std::env::current_exe().expect("test binary"))
        .args(["--exact", "hub_git_test::resume::child_that_joins", "--nocapture"])
        .env(CHILD_DIR, dir)
        .env(CHILD_RECORD, record.to_string());
    child
}

#[test]
fn a_load_cut_off_mid_transfer_goes_on_by_itself() {
    let server = Server::start("resume", 3 << 20);
    let (port, _, stall, cut) = stalling_relay(server.port, 1 << 20);
    let (a, a_dir) = server.device("a");

    // The link goes once the node has the bytes: a connection closed under a
    // reader takes what it has not read with it.
    std::thread::scope(|scope| {
        scope.spawn(|| {
            wait_for(&a, "half a megabyte", |s| {
                s["received"].as_u64() > Some(500_000)
            });
            cut.store(true, Ordering::SeqCst);
        });
        a.join(&through(&server, port).to_string())
            .expect_err("a cut connection");
    });
    let waiting = status(&a);
    assert_eq!(waiting["state"], "joining", "{waiting}");
    assert_eq!(waiting["joined"], false, "{waiting}");
    assert_eq!(waiting["phase"], "download", "{waiting}");
    assert!(waiting["received"].as_u64() > Some(500_000), "{waiting}");
    assert_eq!(waiting["attempt"], 1, "{waiting}");
    assert!(waiting["retry_at"].is_u64(), "{waiting}");
    assert_eq!(waiting["verdict"]["kind"], "offline", "{waiting}");
    let early = runtime::hub_sync::HubSync::new(&a_dir)
        .sync()
        .expect_err("a sync before the join is over");
    assert_eq!(early.kind, "busy", "{early}");

    // Still cut: the next attempt is made by the node, after a longer pause.
    let second = wait_for(&a, "a second attempt", |s| {
        s["attempt"] == 2 && s["retry_at"].is_u64()
    });
    let pause = second["retry_at"].as_u64().unwrap() - waiting["retry_at"].as_u64().unwrap();
    assert!(pause >= 8, "{waiting} then {second}");

    stall.store(false, Ordering::SeqCst);
    let done = wait_for(&a, "joined", |s| {
        s["joined"] == true && s["state"] == "synced"
    });
    assert!(done.get("retry_at").is_none(), "{done}");
    assert!(done.get("phase").is_none(), "{done}");
    whole(&a_dir, 3 << 20);
    add(&a, "after");
    assert_eq!(parsed(a.sync())["verdict"]["ok"], true);
}

// A full disk is played by the file size limit of a child process: the content
// packs small, so the download passes and the checkout stops.
#[test]
fn a_cut_checkout_goes_on_without_downloading_again() {
    let server = Server::start("resumeco", 1000);
    server.commit("big.md", &"x".repeat(400_000));
    let (port, limit) = relay(server.port, usize::MAX);
    let dir = server.dir.join("a");
    let out = child(
        "trap '' XFSZ; ulimit -f 128; exec \"$0\" \"$@\"",
        &dir,
        &through(&server, port),
    )
    .output()
    .expect("child");
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(said.contains("File too large"), "{said}");
    assert!(!dir.join("big.md").exists(), "half a file stayed");

    // Nothing more comes from the server.
    limit.store(0, Ordering::SeqCst);
    let a = HubNode::open(&dir, "phone", crate::fixture::package()).expect("open again");
    let joined = wait_for(&a, "unpacked", |s| {
        s["joined"] == true && s["state"] == "offline"
    });
    assert!(joined.get("attempt").is_none(), "{joined}");
    assert_eq!(
        std::fs::metadata(dir.join("big.md")).expect("big").len(),
        400_000
    );
    limit.store(usize::MAX, Ordering::SeqCst);
    assert_eq!(parsed(a.sync())["state"], "synced");
    whole(&dir, 1000);
}

/// A port, the bytes passed, "hold new connections" and "drop the held ones".
type Stalling = (u16, Arc<AtomicUsize>, Arc<AtomicBool>, Arc<AtomicBool>);

// CONTRACT: Like `relay`, but after `limit` server bytes it keeps the
// connection and goes silent, until told to drop it.
fn stalling_relay(to: u16, limit: usize) -> Stalling {
    let listener = TcpListener::bind("127.0.0.1:0").expect("relay");
    let port = listener.local_addr().expect("address").port();
    let passed = Arc::new(AtomicUsize::new(0));
    let stall = Arc::new(AtomicBool::new(true));
    let cut = Arc::new(AtomicBool::new(false));
    let (counted, stalls, cuts) = (passed.clone(), stall.clone(), cut.clone());
    std::thread::spawn(move || {
        for client in listener.incoming() {
            let Ok(mut client) = client else { return };
            let mut server = TcpStream::connect(("127.0.0.1", to)).expect("sshd");
            let (mut up_from, mut up_to) = (
                client.try_clone().expect("clone"),
                server.try_clone().expect("clone"),
            );
            std::thread::spawn(move || {
                let _ = std::io::copy(&mut up_from, &mut up_to);
            });
            let stalled = stalls.load(Ordering::SeqCst);
            let (counted, cuts) = (counted.clone(), cuts.clone());
            std::thread::spawn(move || {
                let mut buffer = [0; 16 * 1024];
                let mut sent = 0;
                while let Ok(n @ 1..) = server.read(&mut buffer) {
                    if stalled && sent >= limit {
                        while !cuts.load(Ordering::SeqCst) {
                            std::thread::sleep(Duration::from_millis(10));
                        }
                        break;
                    }
                    if client.write_all(&buffer[..n]).is_err() {
                        break;
                    }
                    sent += n;
                    counted.fetch_add(n, Ordering::SeqCst);
                }
                let _ = client.shutdown(Shutdown::Both);
                let _ = server.shutdown(Shutdown::Both);
            });
        }
    });
    (port, passed, stall, cut)
}

#[test]
fn a_join_killed_mid_transfer_goes_on_after_a_restart() {
    let server = Server::start("resumekill", 3 << 20);
    let (port, passed, stall, _) = stalling_relay(server.port, 1 << 20);
    let dir = server.dir.join("a");
    let mut joining = child("exec \"$0\" \"$@\"", &dir, &through(&server, port))
        .stdout(Stdio::null())
        .spawn()
        .expect("child");
    let started = Instant::now();
    while passed.load(Ordering::SeqCst) < 1 << 20 {
        assert!(started.elapsed() < Duration::from_secs(30), "no transfer");
        std::thread::sleep(Duration::from_millis(20));
    }
    std::thread::sleep(Duration::from_millis(200));
    joining.kill().expect("kill");
    joining.wait().expect("wait");

    // Closing a node whose load hangs does not wait for the silent server.
    let a = HubNode::open(&dir, "phone", crate::fixture::package()).expect("open again");
    wait_for(&a, "downloading", |s| s["received"].as_u64() > Some(0));
    let closing = Instant::now();
    drop(a);
    assert!(
        closing.elapsed() < Duration::from_secs(10),
        "{:?}",
        closing.elapsed()
    );

    stall.store(false, Ordering::SeqCst);
    let a = HubNode::open(&dir, "phone", crate::fixture::package()).expect("open once more");
    wait_for(&a, "joined", |s| {
        s["joined"] == true && s["state"] == "synced"
    });
    whole(&dir, 3 << 20);
}

#[test]
fn a_key_revoked_between_attempts_stops_them() {
    let server = Server::start("resumerevoked", 3 << 20);
    let (port, limit) = relay(server.port, 1 << 20);
    let (a, dir) = server.device("a");
    a.join(&through(&server, port).to_string())
        .expect_err("a cut connection");
    server.allow(false);
    limit.store(usize::MAX, Ordering::SeqCst);

    let stopped = wait_for(&a, "stopped", |s| {
        s["state"] == "offline" && s["verdict"]["kind"] == "revoked"
    });
    assert!(stopped.get("retry_at").is_none(), "{stopped}");
    assert_eq!(stopped["joined"], false, "{stopped}");
    without_key(&stopped.to_string(), &server.device_key);
    // Nor after a restart.
    drop(a);
    let a = HubNode::open(&dir, "phone", crate::fixture::package()).expect("open again");
    std::thread::sleep(Duration::from_secs(1));
    assert_eq!(status(&a)["state"], "offline");
    assert_eq!(status(&a)["joined"], false);

    server.allow(true);
    let done = parsed(a.sync());
    assert_eq!(done["joined"], true, "{done}");
    whole(&dir, 3 << 20);
}

#[test]
fn a_wrong_address_is_a_reason_not_a_loop() {
    let server = Server::start("resumewrong", 1000);
    let (a, _) = server.device("a");
    let mut no_repository = server.record(A);
    no_repository["url"] = json!(format!("{}-gone", server.url(server.port)));
    for (record, kind) in [
        (no_repository, "refused"),
        (through(&server, free_port()), "offline"),
    ] {
        let error = a.join(&record.to_string()).expect_err("a wrong address");
        assert_eq!(error.kind, kind, "{error}");
        let now = status(&a);
        assert_eq!(now["state"], "offline", "{now}");
        assert_eq!(now["verdict"]["kind"], kind, "{now}");
        assert!(!now["verdict"]["reason"].as_str().unwrap().is_empty());
        assert!(now.get("retry_at").is_none(), "{now}");
        assert!(now.get("attempt").is_none(), "{now}");
    }
    assert_eq!(join(&a, &server.record(A))["joined"], true);
}
