// START_AI_HEADER
// MODULE: tests/retry_shutdown.rs
// PURPOSE: SIGTERM while the bounded startup invite-discovery retry is armed (sleeping
//          between attempts) must shut the node down cleanly: no tokio panic from a
//          timer polled after its runtime began shutting down, and a SIGTERM exit.
// DEPENDENCIES: matrix-hs binary (common::matrix_hs_bin()), zenoh (optional, only the
//          `cluster` feature), libc/unix process signals, std. The unix+zenoh test
//          wrapper is cfg(all(unix, feature = "cluster")): its legs compile only in
//          the cluster profile; the no-cluster test profile builds this file empty.
// PUBLIC_API: sigterm_during_invite_retry_sleep_is_clean
// END_AI_HEADER

//! Retry-shutdown at process level. Loopback only; no data reuse.
#![allow(dead_code)]
mod common;

#[cfg(all(unix, feature = "cluster"))]
mod unix {
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn versions_status(port: u16) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(2))).ok()?;
    s.write_all(b"GET /_matrix/client/versions HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .ok()?;
    let mut b = String::new();
    let _ = s.read_to_string(&mut b);
    b.lines().next().map(|l| l.to_string())
}

fn wait_up(child: &mut crate::common::test_child::ChildGuard, port: u16) {
    let t0 = Instant::now();
    loop {
        if versions_status(port).is_some_and(|l| l.contains(" 200")) {
            return;
        }
        assert!(child.try_wait().unwrap().is_none(), "process exited before serving");
        assert!(t0.elapsed() < Duration::from_secs(30), "server did not start");
        std::thread::sleep(Duration::from_millis(100));
    }
}

// retry_shutdown:start
//   purpose: A node with one peer reaches the bounded startup invite-discovery retry and
//            sleeps 10 s between attempts. SIGTERM landing in that sleep must not panic:
//            the retry task is aborted (and its sleep shutdown-aware) instead of being
//            polled by a worker after the runtime has begun tearing down.
//   input:  none (spawns its own node on a free loopback port, plus a plain zenoh peer)
//   output: asserts the child exited with success and its stderr has no "panicked"
//   sideEffects: spawns and stops a matrix-hs child and a zenoh peer, removes the data dir
// retry_shutdown:end
#[test]
fn sigterm_during_invite_retry_sleep_is_clean() {
    // A plain zenoh listener the node can connect to: an explicit peer makes the node
    // "fresh" (no rooms, no invites) and lets its handshake succeed, which arms the retry.
    let peer_port = free_port();
    let peer_addr = format!("tcp/127.0.0.1:{peer_port}");
    let peer_rt = tokio::runtime::Runtime::new().unwrap();
    let peer = peer_rt.block_on(async {
        let mut cfg = zenoh::Config::default();
        cfg.insert_json5("listen/endpoints", &format!("[\"{peer_addr}\"]")).unwrap();
        cfg.insert_json5("scouting/multicast/enabled", "false").unwrap();
        cfg.insert_json5("scouting/gossip/enabled", "false").unwrap();
        zenoh::open(cfg).await.expect("peer zenoh session")
    });

    let port = free_port();
    let zport = free_port();
    let dir = std::env::temp_dir().join(format!("mrgd-retry-shutdown-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let errfile = std::env::temp_dir().join(format!("mrgd-retry-shutdown-{}.err", std::process::id()));
    let mut c = Command::new(crate::common::matrix_hs_bin());
    c.env_remove("MATRIX_HS_ZENOH_SCOUTING")
        .env_remove("MATRIX_HS_ZENOH_MODE")
        .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
        .env("MATRIX_HS_DATA_DIR", &dir)
        .env("MATRIX_HS_KEYS_PSK", "retry-shutdown-test-psk")
        .env("MATRIX_HS_SERVER_NAME", "retry-shutdown-node")
        .env("MATRIX_HS_ZENOH_LISTEN", format!("tcp/127.0.0.1:{zport}"))
        .env("MATRIX_HS_ZENOH_CONNECT", &peer_addr)
        // Keep the pass that runs before the retry short, so the node is in the
        // retry's 10 s sleep well inside this test.
        .env("MATRIX_HS_CATCHUP_PEER_WAIT_MS", "200")
        .env("MATRIX_HS_CATCHUP_KEY_WAIT_MS", "200")
        .env("MATRIX_HS_CATCHUP_SETTLE_MS", "100")
        .env("MATRIX_HS_SHUTDOWN_DRAIN_SECS", "2")
        .stdout(Stdio::null())
        // A file, not a pipe: the window is entered by reading the retry's own marker
        // while the child still runs (a pipe would block the child once full).
        .stderr(Stdio::from(std::fs::File::create(&errfile).unwrap()));
    let mut child = crate::common::test_child::ChildGuard::spawn(&mut c);
    wait_up(&mut child, port);

    // SIGTERM only once the retry is actually in its 10 s sleep between attempts: its
    // "rescanning in 10s" line is the marker, so a retry that never armed fails the
    // test instead of passing it vacuously. Bounded wait; on timeout the child is
    // killed below and the assertion names what never appeared.
    let t0 = Instant::now();
    let armed = loop {
        let text = std::fs::read_to_string(&errfile).unwrap_or_default();
        if text.contains("rescanning in 10s") {
            break true;
        }
        if child.try_wait().unwrap().is_some() || t0.elapsed() > Duration::from_secs(25) {
            break false;
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    if armed {
        unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    }

    let status = child
        .wait_timeout(Duration::from_secs(20))
        .unwrap_or_else(|| panic!("child neither exited nor reported after SIGKILL"));
    let err = std::fs::read_to_string(&errfile).unwrap_or_default();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&errfile);
    drop(peer);
    drop(peer_rt);

    assert!(
        armed,
        "retry never armed (no 'rescanning in 10s' line): the SIGTERM window was not reached; stderr:\n{err}"
    );
    assert!(status.success(), "SIGTERM exit not clean: {status:?}; stderr:\n{err}");
    assert!(!err.contains("panicked"), "panic on shutdown stderr:\n{err}");
    assert!(
        !err.contains("being shutdown"),
        "tokio shutdown panic text on stderr:\n{err}"
    );
}
}
