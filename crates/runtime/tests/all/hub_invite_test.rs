// START_AI_HEADER
// MODULE: crates/runtime/tests/all/hub_invite_test.rs
// PURPOSE: Invites of a node: one code admits one device once; expired, foreign,
//          revoked and conflicting ones are refused; neither the command's
//          output nor the log shows a code or a key.
// DEPENDENCIES: runtime::hub_invite
// END_AI_HEADER

#![cfg(feature = "carrier")]

use runtime::hub_invite::{self as invite, Refusal};
use std::path::{Path, PathBuf};

fn dir(name: &str) -> test_dir::TestDir {
    let dir = test_dir::TestDir::new(format!("hub-invite-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn key(byte: u8) -> String {
    // 32 bytes of one value, base64url without padding.
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    URL_SAFE_NO_PAD.encode([byte; 32])
}

fn issued(state: &Path, ttl: u64) -> invite::Invite {
    let text = invite::issue(state, "node", "wifi-scout", "local", "fleet", ttl).unwrap();
    invite::parse(&text).unwrap()
}

// test:one_code_one_device:start
//   purpose: A code admits the first device and no second one; an admitted
//            device needs no code; a revoked one is refused, a new code too.
//   input:  a node dir under the temp dir
//   output: assertions
//   sideEffects: writes under the test's own directory
// test:one_code_one_device:end
#[test]
fn one_code_one_device() {
    let state = dir("one");
    let first = issued(&state, 60);
    assert_eq!(
        invite::admits(&state, "phone", &key(1)),
        Err(Refusal::UnknownDevice)
    );
    invite::redeem(&state, &first.code, "phone", &key(1)).unwrap();
    assert_eq!(invite::admits(&state, "phone", &key(1)), Ok(()));
    assert_eq!(
        invite::redeem(&state, &first.code, "phone", &key(1)),
        Err(Refusal::Used)
    );
    assert_eq!(
        invite::redeem(&state, &first.code, "other", &key(2)),
        Err(Refusal::Used)
    );
    let second = issued(&state, 60);
    assert_eq!(
        invite::redeem(&state, &second.code, "phone", &key(2)),
        Err(Refusal::KeyConflict)
    );
    assert_eq!(
        invite::admits(&state, "other", &key(1)),
        Err(Refusal::KeyConflict)
    );

    invite::revoke(&state, "node", "phone").unwrap();
    assert_eq!(
        invite::admits(&state, "phone", &key(1)),
        Err(Refusal::Revoked)
    );
    assert_eq!(
        invite::redeem(&state, &second.code, "phone", &key(1)),
        Err(Refusal::Revoked)
    );
    assert_eq!(
        invite::revoke(&state, "node", "nobody"),
        Err(Refusal::UnknownDevice)
    );
    let row = &invite::devices(&state).unwrap()[0];
    assert_eq!(row.source, "tofu");
    assert!(row.revoked.as_ref().is_some_and(|r| !r.sig.is_empty()));

    // The files are private and keep no code.
    for name in ["trust.jsonl", "invites.jsonl"] {
        let path = state.join(name);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "{name}");
        }
        let text = std::fs::read_to_string(path).unwrap();
        assert!(!text.contains(&first.code) && !text.contains(&second.code));
    }
    std::fs::remove_dir_all(&state).unwrap();
}

// test:expired_and_foreign:start
//   purpose: An expired invite, another node's code, a broken text and an
//            unreadable trust file are all refused.
//   input:  two node dirs under the temp dir
//   output: assertions
//   sideEffects: writes under the test's own directories
// test:expired_and_foreign:end
#[test]
fn expired_and_foreign() {
    let (state, elsewhere) = (dir("old"), dir("foreign"));
    let text = invite::issue(&state, "node", "wifi-scout", "local", "fleet", 0).unwrap();
    let code = serde_json::from_str::<invite::Invite>(&text).unwrap().code;
    std::thread::sleep(std::time::Duration::from_millis(1100));
    assert_eq!(invite::parse(&text).unwrap_err(), Refusal::Expired);
    assert_eq!(
        invite::redeem(&state, &code, "phone", &key(1)),
        Err(Refusal::Expired)
    );
    let foreign = issued(&elsewhere, 60);
    assert_eq!(
        invite::redeem(&state, &foreign.code, "phone", &key(1)),
        Err(Refusal::UnknownCode)
    );
    assert_eq!(invite::parse("{}").unwrap_err(), Refusal::Malformed);
    assert_eq!(
        Refusal::from_code(&Refusal::Used.to_string()),
        Some(Refusal::Used)
    );
    std::fs::write(state.join("trust.jsonl"), "half a li").unwrap();
    assert!(matches!(
        invite::admits(&state, "phone", &key(1)),
        Err(Refusal::Storage(_))
    ));
    std::fs::remove_dir_all(&state).unwrap();
    std::fs::remove_dir_all(&elsewhere).unwrap();
}

// test:no_secrets_in_output_or_log:start
//   purpose: Every refusal and the device commands run in a child process whose
//            whole output and log are then searched for the code and the keys.
//   input:  this test binary, run again with HUB_INVITE_CHILD set
//   output: assertions
//   sideEffects: writes under the test's own directory
// test:no_secrets_in_output_or_log:end
#[test]
fn no_secrets_in_output_or_log() {
    if let Ok(state) = std::env::var("HUB_INVITE_CHILD") {
        let state = PathBuf::from(state);
        let code = std::env::var("HUB_INVITE_CODE").unwrap();
        let parsed = issued(&state, 60);
        println!("{parsed:?}");
        invite::redeem(&state, &code, "phone", &key(1)).unwrap();
        for refusal in [
            invite::redeem(&state, &code, "phone", &key(1)),
            invite::redeem(&state, &code, "other", &key(2)),
            invite::admits(&state, "phone", &key(2)),
        ] {
            let refusal = refusal.unwrap_err();
            println!("{refusal} {refusal:?} {}", refusal.explain());
        }
        let run = |args: &[&str]| {
            let args: Vec<String> = args.iter().map(|a| a.to_string()).collect();
            println!("{:?}", invite::command(&args));
        };
        let dir = state.to_str().unwrap();
        run(&[
            "revoke", "--state", dir, "--node", "node", "--device", "phone",
        ]);
        run(&["devices", "--state", dir]);
        return;
    }
    let state = dir("log");
    let first = issued(&state, 60);
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["hub_invite_test::no_secrets_in_output_or_log", "--exact", "--nocapture"])
        .env("HUB_INVITE_CHILD", &state)
        .env("HUB_INVITE_CODE", &first.code)
        .output()
        .unwrap();
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
    assert!(child.status.success(), "{said}");
    assert!(said.contains("key conflict"), "the log was not captured");
    assert!(said.contains("revoked phone"));
    for secret in [&first.code, &first.pub_, &key(1), &key(2)] {
        assert!(!said.contains(secret.as_str()));
    }
    std::fs::remove_dir_all(&state).unwrap();
}

// test:invite_names_what_the_node_listens_on:start
//   purpose: Without --kind and --addr the command names the carrier the node
//            served on; before it served, it says so instead of guessing.
//   input:  a node dir under the temp dir
//   output: assertions
//   sideEffects: writes under the test's own directory
// test:invite_names_what_the_node_listens_on:end
#[test]
fn invite_names_what_the_node_listens_on() {
    let state = dir("listen");
    let args: Vec<String> = [
        "issue",
        "--state",
        state.to_str().unwrap(),
        "--node",
        "node",
        "--hub",
        "fleet",
    ]
    .map(String::from)
    .to_vec();
    let early = invite::command(&args).unwrap_err();
    assert!(early.contains("has not served"), "{early}");
    invite::record_listening(&state, "stub", "127.0.0.1:7").unwrap();
    let carrier = invite::parse(&invite::command(&args).unwrap())
        .unwrap()
        .carriers
        .remove(0);
    assert_eq!(
        (carrier.kind, carrier.addr),
        ("stub".into(), "127.0.0.1:7".into())
    );
    std::fs::remove_dir_all(&state).unwrap();
}
