// START_AI_HEADER
// MODULE: tests/exit_within_the_cap_test.rs
// PURPOSE: A node asked to stop leaves within the drain cap with code 0 even
//          with a blocking task that never returns, or with a request stuck
//          behind a held rooms lock; an event it had acknowledged is read by
//          the node binary started over the same data afterwards. The node
//          under test is this test binary run again, so that the fault can be
//          put into its process.
// DEPENDENCIES: mrgd::lifecycle, mrgd::router, the matrix-hs binary, libc
// END_AI_HEADER
#![cfg(unix)]

use mrgd::{lifecycle, router, AppState};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const CAP: Duration = Duration::from_secs(3);
const FAULT: &str = "MRGD_EXIT_TEST_FAULT";
const DIR: &str = "MRGD_EXIT_TEST_DIR";

// CONTRACT: The node with the fault: served as main() serves it. Does nothing
// unless the parent test started it.
#[test]
fn faulty_node() {
    let (Ok(fault), Ok(dir)) = (std::env::var(FAULT), std::env::var(DIR)) else {
        return;
    };
    let dir = PathBuf::from(dir);
    lifecycle::run(async move {
        let state = AppState::with_data_dir(dir.join("data"));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        std::fs::write(dir.join("port.tmp"), port.to_string()).unwrap();
        std::fs::rename(dir.join("port.tmp"), dir.join("port")).unwrap();
        if fault == "blocking-task" {
            tokio::task::spawn_blocking(|| loop {
                std::thread::park();
            });
        } else {
            let (held, dir) = (state.clone(), dir.clone());
            std::thread::spawn(move || {
                wait_for(&dir.join("hold"));
                let _rooms = held.rooms.lock().unwrap();
                std::fs::write(dir.join("held"), "").unwrap();
                loop {
                    std::thread::park();
                }
            });
        }
        lifecycle::serve(listener, router(state.clone()), state, CAP)
            .await
            .unwrap();
    });
}

struct Node(Child);

impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn wait_for(path: &Path) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !path.exists() {
        assert!(Instant::now() < deadline, "no {}", path.display());
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn send(port: u16, method: &str, path: &str, token: &str, body: &str) -> Option<TcpStream> {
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
    Some(stream)
}

fn http(port: u16, method: &str, path: &str, token: &str, body: Value) -> Option<(u16, Value)> {
    let mut answer = String::new();
    send(port, method, path, token, &body.to_string())?
        .read_to_string(&mut answer)
        .ok()?;
    let status = answer.split_whitespace().nth(1)?.parse().ok()?;
    let body = answer.split_once("\r\n\r\n").map(|(_, b)| b)?;
    Some((status, serde_json::from_str(body).unwrap_or(Value::Null)))
}

// CONTRACT: A call that must answer 200; its JSON body.
fn ok(port: u16, method: &str, path: &str, token: &str, body: Value) -> Value {
    let (status, answer) = http(port, method, path, token, body).unwrap();
    assert_eq!(status, 200, "{method} {path}: {answer}");
    answer
}

fn text(value: &Value, key: &str) -> String {
    value[key]
        .as_str()
        .unwrap_or_else(|| panic!("no {key} in {value}"))
        .to_string()
}

// CONTRACT: One acknowledged event, the fault, SIGTERM; the node is gone with
// code 0 within CAP + 2 s and the event is there after a restart.
fn stops_in_time(fault: &str) {
    let dir = std::env::temp_dir().join(format!("mrgd-exit-{fault}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("data")).unwrap();
    let mut node = Node(
        Command::new(std::env::current_exe().unwrap())
            .args(["faulty_node", "--exact", "--nocapture"])
            .env(FAULT, fault)
            .env(DIR, &dir)
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    wait_for(&dir.join("port"));
    let port: u16 = std::fs::read_to_string(dir.join("port"))
        .unwrap()
        .parse()
        .unwrap();

    let account = json!({"username": "alice", "password": "a-long-test-password"});
    let register = "/_matrix/client/v3/register";
    let (status, challenge) = http(port, "POST", register, "", account.clone()).unwrap();
    assert_eq!(status, 401, "{challenge}");
    let mut proven = account;
    proven["auth"] = json!({"type": "m.login.dummy", "session": challenge["session"]});
    let token = text(&ok(port, "POST", register, "", proven), "access_token");
    let create = "/_matrix/client/v3/createRoom";
    let room = text(&ok(port, "POST", create, &token, json!({})), "room_id");
    let event = text(
        &ok(
            port,
            "PUT",
            &format!("/_matrix/client/v3/rooms/{room}/send/m.room.message/1"),
            &token,
            json!({"msgtype": "m.text", "body": "kept"}),
        ),
        "event_id",
    );

    // A request that stays behind the lock keeps the drain from ever ending.
    let mut _waiting = None;
    if fault == "held-lock" {
        std::fs::write(dir.join("hold"), "").unwrap();
        wait_for(&dir.join("held"));
        _waiting = send(
            port,
            "PUT",
            &format!("/_matrix/client/v3/rooms/{room}/send/m.room.message/2"),
            &token,
            &json!({"msgtype": "m.text", "body": "never accepted"}).to_string(),
        );
        std::thread::sleep(Duration::from_millis(500));
    }

    let asked = Instant::now();
    // SAFETY: the pid is the child started above, not yet waited for.
    unsafe { libc::kill(node.0.id() as libc::pid_t, libc::SIGTERM) };
    let status = loop {
        if let Some(status) = node.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            asked.elapsed() < CAP + Duration::from_secs(2),
            "{fault}: the node did not leave in time"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(status.code(), Some(0), "{fault}: {status}");

    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let _again = Node(
        Command::new(env!("CARGO_BIN_EXE_matrix-hs"))
            .env_clear()
            .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
            .env("MATRIX_HS_DATA_DIR", dir.join("data"))
            .stdout(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(60);
    let login = json!({"type": "m.login.password", "password": "a-long-test-password",
        "identifier": {"type": "m.id.user", "user": "alice"}});
    let token = loop {
        if let Some((200, answer)) =
            http(port, "POST", "/_matrix/client/v3/login", "", login.clone())
        {
            break text(&answer, "access_token");
        }
        assert!(Instant::now() < deadline, "{fault}: no login after restart");
        std::thread::sleep(Duration::from_millis(200));
    };
    let path = format!("/_matrix/client/v3/rooms/{room}/messages?dir=b&limit=50");
    loop {
        let answer = http(port, "GET", &path, &token, json!({}));
        let found = answer.as_ref().and_then(|(_, page)| {
            let chunk = page["chunk"].as_array()?;
            chunk.iter().find(|e| e["event_id"] == event.as_str())
        });
        if let Some(found) = found {
            assert_eq!(found["content"]["body"], "kept", "{found}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{fault}: the event is gone: {answer:?}"
        );
        std::thread::sleep(Duration::from_millis(200));
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_blocking_task_that_never_returns_does_not_keep_the_process() {
    stops_in_time("blocking-task");
}

#[test]
fn a_request_behind_a_held_rooms_lock_does_not_keep_the_process() {
    stops_in_time("held-lock");
}
