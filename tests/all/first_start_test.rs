// START_AI_HEADER
// MODULE: tests/all/first_start_test.rs
// PURPOSE: A node started for the first time, its data directory not yet there,
//          keeps its signing key: after a restart peers still take its events.
// DEPENDENCIES: mrgd::state, mrgd::substrate::node_auth
// PUBLIC_API: (test binary)
// END_AI_HEADER

use mrgd::state::{ensure_node_key, AppState};
use mrgd::substrate::node_auth::NodeKeyStore;

#[test]
fn the_key_of_the_first_start_is_the_key_after_a_restart() {
    let base = test_dir::TestDir::new(format!("first-start-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let data = base.join("not/yet/there");

    let first = AppState::with_data_dir(data.clone());
    let peer = NodeKeyStore::new();
    peer.insert(&first.server_name, first.signer.verifying_key_bytes());
    assert_eq!(std::fs::read(data.join("node_ed25519.key")).expect("key on disk").len(), 32);
    drop(first);

    let again = AppState::with_data_dir(data);
    let signature = again.signer.sign(b"an event after the restart");
    assert!(peer.verify(&again.server_name, b"an event after the restart", &signature));
}

#[test]
fn a_key_that_cannot_be_kept_is_an_error() {
    let base = test_dir::TestDir::new(format!("first-start-no-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).expect("base");
    // A file where the directory should be.
    let data = base.join("data");
    std::fs::write(&data, b"x").expect("file");
    let error = ensure_node_key(&data, "n").expect_err("refused");
    assert!(error.contains("signing key") && error.contains("data"), "{error}");
    assert!(std::panic::catch_unwind(|| AppState::with_data_dir(data.clone())).is_err());
}
