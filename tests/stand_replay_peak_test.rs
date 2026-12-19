mod common;

// START_AI_HEADER
// MODULE: matrix-hs/src/stand_replay_peak_test.rs
// PURPOSE: Guard that the startup room replay no longer holds the listener
//          back: a node with a large data dir must answer /versions while the
//          room journals are still being replayed. Reproduces the stand
//          incident class (thousands of room files replayed in one pass held a
//          multi-GiB RSS peak against the rctl cap and the kernel killed the
//          process on restart).
// INTENT: A regression here reintroduces the one-pass replay, which the test
//         catches by observing that files under rooms/ are still unread when
//         the HTTP listener already answers.
// DEPENDENCIES: std, libc, common::matrix_hs_bin
// END_AI_HEADER

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

// free_port:start
//   purpose: An ephemeral loopback port, bound once and released, so the node
//            under test can take it.
//   input:  none
//   output: u16
//   sideEffects: briefly binds and drops a socket
// free_port:end
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

// wait_versions:start
//   purpose: Poll /versions until it answers HTTP 200, or the child exits, or
//            60 s pass. Returns whether it answered.
//   input:  child; port
//   output: bool
//   sideEffects: sleeps between polls
// wait_versions:end
fn wait_versions(child: &mut crate::common::test_child::ChildGuard, port: u16) -> bool {
    use std::io::{Read as _, Write as _};
    let t0 = Instant::now();
    while t0.elapsed() < Duration::from_secs(60) {
        if child.try_wait().unwrap().is_some() {
            return false;
        }
        if let Ok(mut s) = std::net::TcpStream::connect(("127.0.0.1", port)) {
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let req = format!(
                "GET /_matrix/client/versions HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
            );
            if s.write_all(req.as_bytes()).is_ok() {
                let mut buf = String::new();
                if s.read_to_string(&mut buf).is_ok() && buf.starts_with("HTTP/1.1 200") {
                    return true;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    false
}

// replay_log_finished:start
//   purpose: Whether the background room-replay task has logged its completion
//            line, meaning every room journal under rooms/ was read through.
//   input:  path to the node's stderr log
//   output: bool
//   sideEffects: reads the log file
// replay_log_finished:end
fn replay_log_finished(log_path: &std::path::Path) -> bool {
    std::fs::read_to_string(log_path)
        .unwrap_or_default()
        .contains("room replay finished")
}

// room_file_count:start
//   purpose: Number of room journal files in the rooms/ directory: regular
//            files ending in .jsonl except the <sanitized>.pdumeta.jsonl
//            sidecars, which replay creates next to a room journal and which
//            are not room journals themselves (excludes "." and ".." too).
//   input:  path to rooms/
//   output: usize
//   sideEffects: none
// room_file_count:end
fn room_file_count(rooms: &std::path::Path) -> usize {
    std::fs::read_dir(rooms)
        .map(|d| {
            d.filter_map(|e| e.ok())
                .filter(|e| e.file_type().map(|ft| ft.is_file()).unwrap_or(false))
                .filter(|e| {
                    let name = e.file_name();
                    let name = name.to_string_lossy();
                    name.ends_with(".jsonl") && !name.ends_with(".pdumeta.jsonl")
                })
                .count()
        })
        .unwrap_or(0)
}

// START_STAND_REPLAY_PEAK
// stand_replay_listener_serves_before_replay_end:start
//   purpose: With >=1000 room journals in the data dir, the node must serve
//            /versions before it has finished replaying them: the listener is
//            up while the room files are still on disk being worked through.
//            Also checks the replay does complete (the "room replay finished"
//            line) so the test cannot pass by replaying nothing.
//   input:  a temp data dir filled with 1000 room journals (>=1000 files)
//   output: assertions (see inline reasons)
//   sideEffects: creates a temp data dir, spawns and stops one node
// stand_replay_listener_serves_before_replay_end:end
#[test]
fn stand_replay_listener_serves_before_replay_end() {
    let dir = std::env::temp_dir().join(format!("stand-replay-peak-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let rooms = dir.join("rooms");
    std::fs::create_dir_all(&rooms).unwrap();
    const FILES: usize = 1000;
    // 20 events per journal keeps the background replay busy for seconds past
    // listener start-up, so "served while replay was still running" is a
    // margin, not a race.
    const EVENTS: usize = 20;
    for i in 0..FILES {
        // Enough journals that the background replay outlives the listener
        // start-up (debug-mode replay is per-event locked), leaving a window
        // where /versions answers while room files are still being replayed.
        let mut body = String::new();
        for e in 0..EVENTS {
            body.push_str(&format!(
                "{{\"content\":{{\"membership\":\"join\"}},\"event_id\":\"$join_r{i}_{e}\",\"origin_server_ts\":1791135858043,\"room_id\":\"!replay{i}:localhost\",\"sender\":\"@u{i}:localhost\",\"state_key\":\"@u{i}:localhost\",\"type\":\"m.room.member\"}}\n"
            ));
        }
        std::fs::write(rooms.join(format!("%21replay{i}%3alocalhost.jsonl")), body).unwrap();
    }

    let port = free_port();
    // The node binary is a build artifact; this test pins MATRIX_HS_BIN so the
    // harness's source-mtime freshness check (meant for hand runs) does not
    // fail the run after an edit that cargo did not need to relink.
    let bin = std::env::var("MATRIX_HS_BIN")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| {
            let exe = std::env::current_exe().expect("current_exe");
            let deps = exe.parent().expect("test exe parent (deps)");
            let debug = deps.parent().expect("deps parent (debug)");
            debug.join("matrix-hs")
        });
    let log_path = dir.join("node.log");
    let log = std::fs::File::create(&log_path).unwrap();
    // The replay-finished line is printed to stdout, so both streams must land
    // in the log the test polls.
    let log_err = log.try_clone().unwrap();
    let mut c = Command::new(&bin);
    c.env("MATRIX_HS_BIN", &bin)
        .env_remove("MATRIX_HS_KEYS_PSK")
        .env_remove("MATRIX_HS_ZENOH_CONNECT")
        .env_remove("MATRIX_HS_ZENOH_LISTEN")
        .env_remove("MATRIX_HS_ZENOH_SCOUTING")
        .env_remove("MATRIX_HS_ZENOH_MODE")
        .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
        .env("MATRIX_HS_DATA_DIR", &dir)
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log_err));
    let mut child = crate::common::test_child::ChildGuard::spawn(&mut c);

    let t0 = Instant::now();
    let mut served = false;
    // Snapshot whether the background room replay had ALREADY finished at the
    // instant /versions first answered: with the one-pass replay it has, with
    // the split replay it has not.
    let mut finished_before_serve = false;
    while t0.elapsed() < Duration::from_secs(60) && !served {
        if wait_versions(&mut child, port) {
            served = true;
            finished_before_serve = replay_log_finished(&log_path);
        } else if child.try_wait().unwrap().is_some() {
            break;
        } else {
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    // Grow one room file after the listener is already answering: a streaming
    // replay that has not yet reached this file picks the new events up; a
    // one-pass replay already consumed every file before binding the socket.
    let late_room = FILES - 1;
    let late_file = rooms.join(format!("%21replay{late_room}%3alocalhost.jsonl"));
    {
        use std::io::Write as _;
        let mut more = std::fs::OpenOptions::new()
            .append(true)
            .open(&late_file)
            .unwrap();
        for e in EVENTS..EVENTS + 20 {
            writeln!(
                more,
                "{{\"content\":{{\"membership\":\"join\"}},\"event_id\":\"$late_{e}\",\"origin_server_ts\":1791135858044,\"room_id\":\"!late{e}:localhost\",\"sender\":\"@late:localhost\",\"state_key\":\"@late:localhost\",\"type\":\"m.room.member\"}}"
            )
            .unwrap();
        }
        more.flush().unwrap();
    }

    let mut replay_done = replay_log_finished(&log_path);
    let t1 = Instant::now();
    while !replay_done && t1.elapsed() < Duration::from_secs(180) {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        replay_done = replay_log_finished(&log_path);
        std::thread::sleep(Duration::from_millis(200));
    }

    let files_now = room_file_count(&rooms);

    let pid = child.id();
    unsafe { libc::kill(pid as libc::pid_t, libc::SIGTERM) };
    let _ = child.wait_timeout(Duration::from_secs(30));

    let _ = std::fs::remove_dir_all(&dir);

    assert!(served, "listener did not answer /versions with a {FILES}-file data dir");
    assert_eq!(files_now, FILES, "room files vanished while replaying");
    assert!(
        !finished_before_serve,
        "room replay finished before the listener served /versions — \
         the one-pass blocking replay is back"
    );
    assert!(replay_done, "room replay did not finish within 180 s");
}

// END_STAND_REPLAY_PEAK
