// START_AI_HEADER
// MODULE: tests/all/registration_default_test.rs
// PURPOSE: A node started as an operator starts it, with no registration token
//          file, lets nobody register; MATRIX_HS_REGISTRATION=open opens it on
//          loopback only, and a setting it cannot honour stops it. The real binary of the build under test
//          (with or without the cluster feature) is run with an empty environment
//          apart from its address and data directory.
// DEPENDENCIES: the matrix-hs binary, common::{matrix_hs_bin, test_child, retry}
// END_AI_HEADER

use crate::common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use common::test_child::ChildGuard;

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

// CONTRACT: The node over `dir`, listening on `host`, with `envs` and nothing else.
fn node(dir: &Path, host: &str, port: u16, envs: &[(&str, &str)]) -> ChildGuard {
    std::fs::create_dir_all(dir).unwrap();
    let mut c = Command::new(common::matrix_hs_bin());
    c.env_clear()
        .env("MATRIX_HS_LISTEN", format!("{host}:{port}"))
        .env("MATRIX_HS_DATA_DIR", dir)
        .envs(envs.iter().copied())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    ChildGuard::spawn(&mut c)
}

fn wait_up(node: &mut ChildGuard, port: u16) {
    common::retry::retry("server did not start", || {
        assert!(node.try_wait().unwrap().is_none(), "process exited before serving");
        ask(port, "GET", "/_matrix/client/versions", "").filter(|a| a.contains(" 200"))
    });
}

fn temp(tag: &str) -> test_dir::TestDir {
    test_dir::TestDir::new(format!("mrgd-reg-{tag}-{}", std::process::id()))
}

fn register(port: u16, auth: &str) -> String {
    let body = format!(r#"{{"username":"probe","password":"probe-pass"{auth}}}"#);
    ask(port, "POST", "/_matrix/client/v3/register", &body).expect("an answer")
}

// CONTRACT: The default of a serving node is closed registration.
#[test]
fn a_node_without_a_token_file_registers_nobody() {
    let dir = temp("default");
    let port = mrgd::test_port::free_loopback_port();
    let mut server = node(&dir, "127.0.0.1", port, &[]);
    wait_up(&mut server, port);

    for auth in ["", r#","auth":{"type":"m.login.dummy"}"#] {
        let answer = register(port, auth);
        assert!(answer.starts_with("HTTP/1.1 403"), "register is not closed: {answer}");
    }
    let answer = ask(port, "GET", "/_matrix/client/v3/register/available?username=probe", "")
        .expect("an answer");
    assert!(answer.starts_with("HTTP/1.1 403"), "availability is not closed: {answer}");

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

// CONTRACT: `open` on a loopback listener registers through the dummy stage.
#[test]
fn open_registration_on_loopback_registers() {
    let dir = temp("open");
    let port = mrgd::test_port::free_loopback_port();
    let mut server = node(&dir, "127.0.0.1", port, &[("MATRIX_HS_REGISTRATION", "open")]);
    wait_up(&mut server, port);

    let challenge = register(port, "");
    assert!(challenge.starts_with("HTTP/1.1 401"), "{challenge}");
    let session = challenge
        .split(r#""session":""#)
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .expect("a session");
    let auth = format!(r#","auth":{{"type":"m.login.dummy","session":"{session}"}}"#);
    let answer = register(port, &auth);
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

// CONTRACT: The node must not start on these settings, and must say why.
fn refuses(tag: &str, host: &str, envs: &[(&str, &str)], why: &str) {
    let dir = temp(tag);
    let port = mrgd::test_port::free_loopback_port();
    let mut server = node(&dir, host, port, envs);
    let status = common::retry::retry("server did not exit", || server.try_wait().unwrap());
    assert_eq!(status.code(), Some(2), "{tag}: {status}");
    let mut said = String::new();
    server.child().stderr.take().unwrap().read_to_string(&mut said).unwrap();
    assert!(said.contains(why), "{tag}: {said}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn open_registration_does_not_start_on_a_public_address() {
    let open = [("MATRIX_HS_REGISTRATION", "open")];
    refuses("public", "0.0.0.0", &open, "loopback listeners only");
}

#[test]
fn another_registration_value_does_not_start() {
    let yes = [("MATRIX_HS_REGISTRATION", "yes")];
    refuses("value", "127.0.0.1", &yes, "is not understood");
}

#[test]
fn open_registration_with_a_token_file_does_not_start() {
    let both = [
        ("MATRIX_HS_REGISTRATION", "open"),
        ("MATRIX_HS_REGISTRATION_TOKEN_FILE", "/nonexistent"),
    ];
    refuses("both", "127.0.0.1", &both, "contradicts");
}
