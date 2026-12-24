// START_AI_HEADER
// MODULE: tests/registration_default_test.rs
// PURPOSE: A node started as an operator starts it, with no registration token
//          file, lets nobody register. The real binary of the build under test
//          (with or without the cluster feature) is run with an empty environment
//          apart from its address and data directory.
// DEPENDENCIES: the matrix-hs binary, common::{matrix_hs_bin, test_child, retry}
// END_AI_HEADER

mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::time::Duration;

// CONTRACT: One request on a fresh loopback connection; the raw answer.
fn ask(port: u16, method: &str, path: &str, body: &str) -> Option<String> {
    let mut s = TcpStream::connect(("127.0.0.1", port)).ok()?;
    s.set_read_timeout(Some(Duration::from_secs(20))).ok()?;
    write!(
        s,
        "{method} {path} HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut answer = String::new();
    s.read_to_string(&mut answer).ok()?;
    Some(answer)
}

// test:a_node_without_a_token_file_registers_nobody:start
//   purpose: The default of a serving node is closed registration.
//   input:  the node binary; no MATRIX_HS_REGISTRATION_TOKEN_FILE
//   output: register and register/available answer 403
//   sideEffects: spawns a node over a temp data dir, removes it at the end
// test:a_node_without_a_token_file_registers_nobody:end
#[test]
fn a_node_without_a_token_file_registers_nobody() {
    let dir = std::env::temp_dir().join(format!("mrgd-reg-default-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let port = mrgd::test_port::free_loopback_port();
    let mut c = Command::new(common::matrix_hs_bin());
    c.env_clear()
        .env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
        .env("MATRIX_HS_DATA_DIR", &dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let mut node = common::test_child::ChildGuard::spawn(&mut c);
    common::retry::retry("server did not start", || {
        assert!(node.try_wait().unwrap().is_none(), "process exited before serving");
        ask(port, "GET", "/_matrix/client/versions", "").filter(|a| a.contains(" 200"))
    });

    for body in [
        r#"{"username":"probe","password":"probe-pass"}"#,
        r#"{"username":"probe","password":"probe-pass","auth":{"type":"m.login.dummy"}}"#,
    ] {
        let answer = ask(port, "POST", "/_matrix/client/v3/register", body).expect("an answer");
        assert!(answer.starts_with("HTTP/1.1 403"), "register is not closed: {answer}");
    }
    let answer = ask(port, "GET", "/_matrix/client/v3/register/available?username=probe", "")
        .expect("an answer");
    assert!(answer.starts_with("HTTP/1.1 403"), "availability is not closed: {answer}");

    drop(node);
    let _ = std::fs::remove_dir_all(&dir);
}
