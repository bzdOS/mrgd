use crate::common;

// START_AI_HEADER
// MODULE: tests/all/observer_admin.rs
// PURPOSE: Process-level tests of the admin CLI. `mrgd-admin observer` appends the
//          observer record to accounts.jsonl, writes the token to the given path
//          with mode 600, never prints the token to stdout/stderr, and the minted
//          token verifies against the same secret. Then a real matrix-hs starts on
//          that data dir and the token works for /sync while writes are 403.
//          `mrgd-admin double` creates a WRITABLE record (no observer flag) and
//          with --join-of joins it into the rooms of another user by appending
//          m.room.member joins to their journals: the restarted server then lets
//          the double send in those rooms (200) while an observer is refused (403).
//          The secret is generated per run and is a test value only — nothing here
//          is or carries a production credential.
// DEPENDENCIES: mrgd lib (auth), mrgd-admin + matrix-hs bins (common::matrix_hs_bin()), std, libc
// PUBLIC_API: admin_mints_observer_token_to_600_file_and_server_accepts_it
//             admin_double_is_writable_and_joins_owner_rooms
// END_AI_HEADER

use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use crate::common::retry::{retry, retry_until};

// free_port:start
//   purpose: Ask the kernel for an unused loopback port.
//   input:  none
//   output: u16
//   sideEffects: binds and drops a listener on 127.0.0.1:0
// free_port:end
fn free_port() -> u16 {
    mrgd::test_port::free_loopback_port()
}

// request:start
//   purpose: One raw HTTP/1.1 request over a fresh loopback connection, returning
//            (status line, body). GET carries no body; writes carry "{}".
//   input:  method, port, path, optional bearer token
//   output: (String like "HTTP/1.1 403 Forbidden", String body)
//   sideEffects: opens/closes one socket
// request:end
fn request(method: &str, port: u16, path: &str, bearer: Option<&str>) -> (String, String) {
    let mut s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    s.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
    let auth = bearer.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default();
    let head = if method == "GET" {
        format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{auth}Connection: close\r\n\r\n")
    } else {
        format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{auth}Content-Length: 2\r\nConnection: close\r\n\r\n{{}}")
    };
    s.write_all(head.as_bytes()).unwrap();
    let mut buf = String::new();
    s.read_to_string(&mut buf).unwrap();
    let mut parts = buf.splitn(2, "\r\n\r\n");
    let status = parts.next().unwrap_or("").lines().next().unwrap_or("").to_string();
    let body = parts.next().unwrap_or("").to_string();
    (status, body)
}

fn child_stderr(child: &mut Child) -> String {
    match child.stderr.take() {
        Some(mut se) => {
            let mut err = String::new();
            let _ = se.read_to_string(&mut err);
            err
        }
        None => String::new(),
    }
}

// wait_up:start
//   purpose: Poll /_matrix/client/versions until 200, failing if the child dies or 30s pass;
//            on a panic the child's piped stderr is drained and shown.
//   input:  child — &mut Child; port
//   output: none
//   sideEffects: connects to the loopback port repeatedly
// wait_up:end
fn wait_up(child: &mut crate::common::test_child::ChildGuard, port: u16) {
    retry("server did not start", || {
        // Soft probe: the listener may not exist yet, which is not an error here.
        if let Ok(mut s) = TcpStream::connect(("127.0.0.1", port)) {
            let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
            let _ = s
                .write_all(b"GET /_matrix/client/versions HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
            let mut b = String::new();
            let _ = s.read_to_string(&mut b);
            if b.lines().next().unwrap_or("").contains(" 200") {
                return Some(());
            }
        }
        match child.try_wait() {
            Ok(Some(_)) => panic!("server exited before serving; child stderr:\n{}", child_stderr(child.child())),
            Ok(None) => {}
            Err(e) => panic!("wait_up: try_wait failed: {e}"),
        }
        None
    });
}

// admin_mints_observer_token_to_600_file_and_server_accepts_it:start
//   purpose: Full acceptance of the admin-tool rule: token into the named file at
//            mode 600, never printed; the record replays into a real server which
//            accepts the token for /sync (200) and refuses writes (403 M_FORBIDDEN).
//   input:  none (temp dir, per-run generated secret)
//   output: assertions; kills the server and removes the temp dir
//   sideEffects: spawns mrgd-admin and matrix-hs, writes temp files
// admin_mints_observer_token_to_600_file_and_server_accepts_it:end
#[test]
fn admin_mints_observer_token_to_600_file_and_server_accepts_it() {
    let dir = test_dir::TestDir::new(format!("mrgd-obsadm-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let token_file = dir.join("observer.token");
    let secret = format!(
        "obs-{:x}-{:x}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );

    let out = Command::new(common::matrix_hs_bin())
        .env("MATRIX_HS_TOKEN_SECRET", &secret)
        .env_remove("MATRIX_HS_DATA_DIR")
        .env_remove("MATRIX_HS_SERVER_NAME")
        .args([
            "admin",
            "observer",
            "--data-dir",
            &dir.to_string_lossy(),
            "--user",
            "observer",
            "--server",
            "test.local",
            "--token-file",
            &token_file.to_string_lossy(),
        ])
        .output()
        .expect("spawn mrgd-admin");
    assert!(out.status.success(), "mrgd-admin must exit 0; stderr: {}", String::from_utf8_lossy(&out.stderr));
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(stdout.contains("@observer:test.local"), "stdout must name the account; got {stdout}");

    let token = std::fs::read_to_string(&token_file).unwrap().trim().to_string();
    assert!(token.starts_with("mxt_"), "token must be an mxt_ token");
    assert!(
        !stdout.contains(&token) && !stderr.contains(&token),
        "admin output must not print the token"
    );
    assert!(!stdout.contains(&secret) && !stderr.contains(&secret), "admin output must not print the secret");

    let mode = std::fs::metadata(&token_file).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600, "token file must be mode 600");

    let (uid, did, epoch) =
        mrgd::auth::verify_token(secret.as_bytes(), &token).expect("token must verify against the secret");
    assert_eq!(uid, "@observer:test.local");
    assert_eq!(did, "OBS1");
    assert_eq!(epoch, 0);

    let accounts = std::fs::read_to_string(dir.join("accounts.jsonl")).unwrap();
    let last = accounts.lines().last().unwrap();
    let rec: serde_json::Value = serde_json::from_str(last).unwrap();
    assert_eq!(rec["observer"].as_bool(), Some(true), "accounts line must carry observer:true");
    assert!(rec["password_hash"].as_str().is_some_and(|h| !h.is_empty()), "record must carry a password hash");

    // A server started on this data dir replays the record and honours the token.
    let port = free_port();
    let mut c = Command::new(common::matrix_hs_bin());
    c.env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
        .env("MATRIX_HS_DATA_DIR", &dir)
        .env("MATRIX_HS_TOKEN_SECRET", &secret)
        .env("MATRIX_HS_SERVER_NAME", "test.local")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = crate::common::test_child::ChildGuard::spawn(&mut c);
    wait_up(&mut child, port);

    let (sync_status, sync_body) =
        request("GET", port, "/_matrix/client/v3/sync", Some(&token));
    assert!(sync_status.contains(" 200"), "observer token must pass /sync on a restarted server; got {sync_status} / {sync_body}");
    assert!(sync_body.contains("next_batch"), "sync body must be a sync response");

    let (send_status, send_body) = request(
        "PUT",
        port,
        "/_matrix/client/v3/rooms/!nope:test.local/send/m.room.message/t1",
        Some(&token),
    );
    assert!(send_status.contains(" 403"), "observer write must be refused; got {send_status}");
    assert!(send_body.contains("M_FORBIDDEN"), "refusal must carry M_FORBIDDEN; got {send_body}");

    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    let _ = child.wait_timeout(Duration::from_secs(20));
    let _ = std::fs::remove_dir_all(&dir);
}

// admin_dispatch_usage_exit_code:start
//   purpose: Spawn the matrix-hs bin with the admin subcommand and no further args;
//            the dispatch must surface the admin CLI's usage exit code (2), not 0.
//   input:  none
//   output: exit code 2 for each spawn; stderr carries the admin usage/error line.
//   sideEffects: spawns the matrix-hs bin with ["admin"] and ["admin", "observer"].
// admin_dispatch_usage_exit_code:end
#[test]
fn admin_dispatch_usage_error_exits_2() {
    for args in [&["admin"][..], &["admin", "observer"][..]] {
        let out = Command::new(common::matrix_hs_bin())
            .args(args)
            .output()
            .expect("spawn matrix-hs with the admin subcommand");
        let stderr = String::from_utf8_lossy(&out.stderr).to_string();
        assert_eq!(
            out.status.code(),
            Some(2),
            "exit code must be 2; args {args:?}; stderr: {stderr}"
        );
        assert!(
            !stderr.is_empty(),
            "args {args:?} must print a usage/error line; stderr is empty"
        );
    }
}

// json_request:start
//   purpose: One raw HTTP/1.1 request with a JSON body (register, createRoom,
//            send), returning (status line, body). Same socket discipline as
//            request(): fresh loopback connection, 5 s read timeout.
//   input:  method, port, path, optional bearer token, JSON body
//   output: (String like "HTTP/1.1 200 OK", String body)
//   sideEffects: opens/closes one socket
// json_request:end
fn json_request(method: &str, port: u16, path: &str, bearer: Option<&str>, body: &str) -> (String, String) {
    let mut s = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let auth = bearer.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(head.as_bytes()).unwrap();
    let mut buf = String::new();
    s.read_to_string(&mut buf).unwrap();
    let mut parts = buf.splitn(2, "\r\n\r\n");
    let status = parts.next().unwrap_or("").lines().next().unwrap_or("").to_string();
    let body = parts.next().unwrap_or("").to_string();
    (status, body)
}

// spawn_stand_server:start
//   purpose: Start the matrix-hs bin on a data dir with the given token secret
//            and registration-token gate file, and wait until /versions answers
//            200 (wait_up). The registration gate stays Open only while the
//            token file holds a token: it is truncated by the first successful
//            registration.
//   input:  dir, secret, reg_file, port
//   output: ChildGuard of the running server
//   sideEffects: spawns the server process
// spawn_stand_server:end
fn spawn_stand_server(
    dir: &std::path::Path,
    secret: &str,
    reg_file: &std::path::Path,
    port: u16,
) -> crate::common::test_child::ChildGuard {
    let mut c = Command::new(common::matrix_hs_bin());
    c.env("MATRIX_HS_LISTEN", format!("127.0.0.1:{port}"))
        .env("MATRIX_HS_DATA_DIR", dir)
        .env("MATRIX_HS_TOKEN_SECRET", secret)
        .env("MATRIX_HS_SERVER_NAME", "test.local")
        .env("MATRIX_HS_REGISTRATION_TOKEN_FILE", reg_file)
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = crate::common::test_child::ChildGuard::spawn(&mut c);
    wait_up(&mut child, port);
    child
}

// register_with_token:start
//   purpose: Two-step UIA registration on a server whose gate is
//            RegistrationGate::TokenFile: first POST gets the challenge with
//            its session, second POST carries m.login.registration_token with
//            the token. Returns the access token; the response bodies (which
//            carry tokens) are never put into panic messages.
//   input:  port, user localpart, reg_token
//   output: access token string
//   sideEffects: registers the user; the server truncates the token file
// register_with_token:end
fn register_with_token(port: u16, user: &str, reg_token: &str) -> String {
    let session = retry("register UIA session", || {
        let (st, body) = json_request(
            "POST",
            port,
            "/_matrix/client/v3/register",
            None,
            &format!(r#"{{"username":"{user}","password":"pw"}}"#),
        );
        if !st.contains(" 401") {
            return None;
        }
        serde_json::from_str::<serde_json::Value>(&body).ok()?.get("session")?.as_str().map(str::to_string)
    });
    retry("register access_token", || {
        let (st, body) = json_request(
            "POST",
            port,
            "/_matrix/client/v3/register",
            None,
            &format!(
                r#"{{"username":"{user}","password":"pw","auth":{{"type":"m.login.registration_token","token":"{reg_token}","session":"{session}"}}}}"#
            ),
        );
        if !st.contains(" 200") {
            return None;
        }
        serde_json::from_str::<serde_json::Value>(&body).ok()?.get("access_token")?.as_str().map(str::to_string)
    })
}

// create_room:start
//   purpose: Create a private_chat room as the bearer user and return its id.
//   input:  port, bearer token
//   output: room_id
//   sideEffects: one room journal under the data dir
// create_room:end
fn create_room(port: u16, token: &str) -> String {
    retry("createRoom room_id", || {
        let (st, body) =
            json_request("POST", port, "/_matrix/client/v3/createRoom", Some(token), r#"{"preset":"private_chat"}"#);
        if !st.contains(" 200") {
            return None;
        }
        serde_json::from_str::<serde_json::Value>(&body).ok()?.get("room_id")?.as_str().map(str::to_string)
    })
}

// admin_double_is_writable_and_joins_owner_rooms:start
//   purpose: Acceptance of the `double` verb, end to end: an owner registers on a
//            stand and makes two rooms; `mrgd-admin double --join-of owner`
//            appends a writable account (no observer flag) and one join line per
//            owner room (joined=2), its token file is 0600 and never printed;
//            after a restart the double's /sync lists both rooms, whoami is 200,
//            the double's send is accepted (200) and an observer's send in the
//            same room is refused (403 M_FORBIDDEN).
//   input:  none (temp dir, per-run generated secret and registration token)
//   output: assertions; kills the servers and removes the temp dir
//   sideEffects: spawns mrgd-admin and matrix-hs twice, writes temp files
// admin_double_is_writable_and_joins_owner_rooms:end
#[test]
fn admin_double_is_writable_and_joins_owner_rooms() {
    let dir = test_dir::TestDir::new(format!("mrgd-dbladm-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let reg_file = dir.join("reg.token");
    std::fs::write(&reg_file, "dbl-reg-token\n").unwrap();
    let double_token_file = dir.join("double.token");
    let observer_token_file = dir.join("observer.token");
    let secret = format!(
        "dbl-{:x}-{:x}",
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
    );

    // 1. The owner registers on an empty stand and makes two rooms with one message each.
    let port = free_port();
    let mut child = spawn_stand_server(&dir, &secret, &reg_file, port);
    let owner = register_with_token(port, "owner", "dbl-reg-token");
    let room1 = create_room(port, &owner);
    let room2 = create_room(port, &owner);
    for (i, r) in [&room1, &room2].iter().enumerate() {
        let (st, body) = json_request(
            "PUT",
            port,
            &format!("/_matrix/client/v3/rooms/{r}/send/m.room.message/own-{i}"),
            Some(&owner),
            r#"{"msgtype":"m.text","body":"owner"}"#,
        );
        assert!(st.contains(" 200"), "owner send to {r} must succeed; got {st} / {body}");
    }
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGTERM) };
    let _ = child.wait_timeout(Duration::from_secs(20));

    // 2. The admin tool: a writable double joined into every owner room.
    let admin = |args: &[&str]| {
        Command::new(common::matrix_hs_bin())
            .env("MATRIX_HS_TOKEN_SECRET", &secret)
            .env_remove("MATRIX_HS_DATA_DIR")
            .env_remove("MATRIX_HS_SERVER_NAME")
            .args(args)
            .output()
            .expect("spawn mrgd-admin")
    };
    let out = admin(&[
        "admin", "double",
        "--data-dir", &dir.to_string_lossy(),
        "--user", "double",
        "--server", "test.local",
        "--token-file", &double_token_file.to_string_lossy(),
        "--join-of", "owner",
    ]);
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "admin double must exit 0; stderr: {stderr}");
    assert!(stdout.contains("joined=2 skipped=0"), "double must join the owner's two rooms; got {stdout}");
    assert!(stdout.contains(&room1) && stdout.contains(&room2), "stdout must list both room ids; got {stdout}");

    let double_token = std::fs::read_to_string(&double_token_file).unwrap().trim().to_string();
    assert!(double_token.starts_with("mxt_"), "double token must be an mxt_ token");
    assert!(
        !stdout.contains(&double_token) && !stderr.contains(&double_token),
        "admin output must not print the token"
    );
    let mode = std::fs::metadata(&double_token_file).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600, "double token file must be mode 600");
    let (uid, did, _) = mrgd::auth::verify_token(secret.as_bytes(), &double_token)
        .expect("double token must verify against the secret");
    assert_eq!(uid, "@double:test.local");
    assert_eq!(did, "DBL1");

    let accounts = std::fs::read_to_string(dir.join("accounts.jsonl")).unwrap();
    let rec_line = accounts.lines().find(|l| l.contains("\"localpart\":\"double\"")).expect("double record present");
    let rec: serde_json::Value = serde_json::from_str(rec_line).unwrap();
    assert_ne!(rec["observer"].as_bool(), Some(true), "double record must not carry observer:true");
    assert!(
        rec["password_hash"].as_str().is_some_and(|h| h.starts_with("$argon2id$")),
        "double record must carry an Argon2id hash of discarded random bytes"
    );

    // The observer for the refusal half.
    let obs = admin(&[
        "admin", "observer",
        "--data-dir", &dir.to_string_lossy(),
        "--user", "observer",
        "--server", "test.local",
        "--token-file", &observer_token_file.to_string_lossy(),
    ]);
    assert!(obs.status.success(), "admin observer must exit 0; stderr: {}", String::from_utf8_lossy(&obs.stderr));
    let observer_token = std::fs::read_to_string(&observer_token_file).unwrap().trim().to_string();

    // 3. Restart: the joins replay into the room state, so the double is a member.
    let port2 = free_port();
    let mut child2 = spawn_stand_server(&dir, &secret, &reg_file, port2);
    let mut last = String::new();
    let listed = retry_until(|| {
        let (st, body) = request("GET", port2, "/_matrix/client/v3/sync", Some(&double_token));
        assert!(st.contains(" 200"), "double /sync must pass; got {st}");
        last = body;
        (last.contains(&room1) && last.contains(&room2)).then_some(())
    });
    assert!(listed.is_some(), "double /sync never listed the joined rooms; last: {last}");
    let (st, body) = request("GET", port2, "/_matrix/client/v3/account/whoami", Some(&double_token));
    assert!(st.contains(" 200"), "whoami must answer 200 for the double; got {st}");
    assert!(body.contains("@double:test.local"), "whoami must name the double; got {body}");

    let (st, body) = json_request(
        "PUT",
        port2,
        &format!("/_matrix/client/v3/rooms/{room1}/send/m.room.message/dbl-1"),
        Some(&double_token),
        r#"{"msgtype":"m.text","body":"from double"}"#,
    );
    assert!(st.contains(" 200"), "double send in a joined room must be accepted; got {st} / {body}");

    let (st, body) = json_request(
        "PUT",
        port2,
        &format!("/_matrix/client/v3/rooms/{room1}/send/m.room.message/obs-1"),
        Some(&observer_token),
        r#"{"msgtype":"m.text","body":"from observer"}"#,
    );
    assert!(st.contains(" 403"), "observer write must be refused; got {st} / {body}");
    assert!(body.contains("M_FORBIDDEN"), "refusal must carry M_FORBIDDEN; got {body}");

    unsafe { libc::kill(child2.id() as libc::pid_t, libc::SIGTERM) };
    let _ = child2.wait_timeout(Duration::from_secs(20));
    let _ = std::fs::remove_dir_all(&dir);
}

// admin_refuses_a_deactivated_name:start
//   purpose: The admin CLI does not make an account under a deactivated name: a
//            server would refuse the token it printed.
//   input:  a data dir whose account_state.jsonl deactivates "gone"
//   output: non-zero exit; no accounts.jsonl line
//   sideEffects: creates a temp directory
// admin_refuses_a_deactivated_name:end
#[test]
fn admin_refuses_a_deactivated_name() {
    let dir = test_dir::TestDir::new(format!("mrgd-admin-deact-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("data dir");
    std::fs::write(
        dir.join("account_state.jsonl"),
        "{\"deactivated\":true,\"localpart\":\"gone\"}\n",
    )
    .expect("journal");
    let out = Command::new(common::matrix_hs_bin())
        .env("MATRIX_HS_TOKEN_SECRET", "0123456789abcdef".repeat(4))
        .args(["admin", "observer", "--data-dir"])
        .arg(&dir)
        .args(["--user", "gone", "--server", "test.local", "--token-file"])
        .arg(dir.join("token"))
        .output()
        .expect("run admin");
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && said.contains("is deactivated"), "{said}");
    assert!(!dir.join("accounts.jsonl").exists());
}
