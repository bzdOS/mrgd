// START_AI_HEADER
// MODULE: tests/all/room_authority_guard_test.rs
// PURPOSE: A change of a room's state has one way in, mrgd_repl::state::authority,
//          which judges it first. A new writer beside it fails here.
// DEPENDENCIES: the sources of crates/*/src
// PUBLIC_API: none (test)
// END_AI_HEADER

use std::path::{Path, PathBuf};

// What writes room state, and the only files that may.
const WRITERS: [(&str, &[&str]); 4] = [
    // the writer itself, reached only through the judged ways in
    (
        "commit_state(",
        &["state/authority.rs", "state/replication.rs"],
    ),
    ("room_vec.push(", &["state/authority.rs"]),
    // a reload of the node's own journal
    ("rs.insert(room_id", &["mrgd-repl/src/persist.rs"]),
    // the server clearing an alias it lost
    ("rs.get_mut(&room_id)", &["mrgd-repl/src/state/mod.rs"]),
];

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("readable sources").flatten() {
        let path = entry.path();
        if path.is_dir() {
            sources(&path, out);
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn room_state_is_written_in_one_place() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("crates");
    let mut files = Vec::new();
    for name in std::fs::read_dir(&crates).expect("crates").flatten() {
        let src = name.path().join("src");
        if src.is_dir() {
            sources(&src, &mut files);
        }
    }
    assert!(files.len() > 50, "the sources were not found");
    let mut found = Vec::new();
    for file in &files {
        let text = std::fs::read_to_string(file).expect("readable source");
        let name = file.to_string_lossy();
        for (mark, allowed) in WRITERS {
            if text.contains(mark) && !allowed.iter().any(|a| name.ends_with(a)) {
                found.push(format!("{name}: {mark}"));
            }
        }
    }
    assert!(
        found.is_empty(),
        "room state written beside the authority: {found:#?}"
    );
}
