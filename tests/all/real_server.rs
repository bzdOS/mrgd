// START_AI_HEADER
// MODULE: tests/all/real_server.rs
// PURPOSE: A matrix-hs process with its own data directory that a test stops,
//          kills and starts again, and one-request-per-connection calls to it.
//          MATRIX_HS_BIN names another server.
// DEPENDENCIES: the matrix-hs binary (tests/common)
// PUBLIC_API: Server, User, http, C
// END_AI_HEADER

use crate::common;
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub(crate) const C: &str = "/_matrix/client/v3";

pub(crate) struct Server {
    child: Option<Child>,
    pub(crate) port: u16,
    pub(crate) dir: test_dir::TestDir,
}

impl Server {
    pub(crate) fn new(tag: &str) -> Self {
        let dir = test_dir::TestDir::new(tag);
        std::fs::create_dir_all(&dir).expect("data dir");
        let mut server = Server { child: None, port: mrgd::test_port::free_loopback_port(), dir };
        server.start();
        server
    }

    pub(crate) fn start(&mut self) {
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
    pub(crate) fn restart(&mut self, hard: bool) {
        self.stop(hard);
        self.start();
    }

    pub(crate) fn stop(&mut self, hard: bool) {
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

    pub(crate) fn ok(&self, method: &str, path: &str, token: Option<&str>, body: Option<&Value>) -> Value {
        let (status, got) = http(self.port, method, path, token, body)
            .unwrap_or_else(|| panic!("{method} {path}: no answer"));
        assert_eq!(status, 200, "{method} {path}: {got}");
        got
    }

    pub(crate) fn register(&self, name: &str) -> User {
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

pub(crate) struct User {
    pub(crate) token: String,
    pub(crate) id: String,
    pub(crate) device: String,
}

// CONTRACT: One request on its own connection; None when nothing answers.
pub(crate) fn http(port: u16, method: &str, path: &str, token: Option<&str>, body: Option<&Value>) -> Option<(u16, Value)> {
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
