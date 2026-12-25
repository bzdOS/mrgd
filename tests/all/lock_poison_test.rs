// START_AI_HEADER
// MODULE: tests/all/lock_poison_test.rs
// PURPOSE: A panic under one of the node's locks does not fail everybody who
//          locks it later, and no lock of the tree can be one that would.
// DEPENDENCIES: mrgd (AppState), the sources of the workspace
// PUBLIC_API: (test binary)
// END_AI_HEADER

use std::path::Path;

use mrgd::AppState;

#[test]
fn a_panic_under_a_lock_leaves_it_usable() {
    let state = AppState::new();
    let held = state.clone();
    std::thread::spawn(move || {
        let _rooms = held.rooms.lock().unwrap();
        let _state = held.room_state.lock().unwrap();
        let _timeline = held.room_timeline.lock().unwrap();
        panic!("under three locks");
    })
    .join()
    .unwrap_err();
    assert!(state.rooms.lock().is_ok());
    assert!(state.room_state.lock().is_ok());
    assert!(state.room_timeline.lock().is_ok());
}

// The std locks named in `source`, imports included.
fn std_locks(source: &str) -> bool {
    let code: String = source
        .lines()
        .filter(|l| !l.trim_start().starts_with("//"))
        .flat_map(|l| l.chars())
        .filter(|c| !c.is_whitespace())
        .collect();
    let named = |rest: &str| {
        ["Mutex", "RwLock"].iter().any(|lock| {
            rest.strip_prefix(lock)
                .is_some_and(|after| !after.starts_with("Guard") && !after.starts_with("Read") && !after.starts_with("Write"))
        })
    };
    let direct = code.match_indices("std::sync::").any(|(i, m)| named(&code[i + m.len()..]));
    let grouped = code.match_indices("sync::{").any(|(i, m)| {
        let ours = ["crate::", "mrgd_core::", "tokio::"].iter().any(|p| code[..i].ends_with(p));
        let group = &code[i + m.len()..];
        !ours && group[..group.find('}').unwrap_or(0)].split(',').any(named)
    });
    direct || grouped
}

// Product sources of the workspace members for which `bad` holds.
pub(crate) fn sources_where(bad: fn(&str) -> bool) -> Vec<String> {
    fn walk(dir: &Path, bad: fn(&str) -> bool, found: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).expect("source directory") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(&path, bad, found);
            } else if path.extension().is_some_and(|e| e == "rs")
                && bad(&std::fs::read_to_string(&path).expect("source"))
            {
                found.push(path.display().to_string());
            }
        }
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut found = Vec::new();
    walk(&root.join("src"), bad, &mut found);
    for member in ["runtime", "mrgd-core", "mrgd-repl", "mrgd-server", "hub-rooms", "bus"] {
        walk(&root.join("crates").join(member).join("src"), bad, &mut found);
    }
    found
}

#[test]
fn the_tree_locks_with_mrgd_core_sync() {
    let mut found = sources_where(std_locks);
    // The one that wraps them, and bus, which stands alone and locks in its own test.
    found.retain(|p| !p.ends_with("crates/mrgd-core/src/sync.rs") && !p.ends_with("crates/bus/src/lib.rs"));
    assert!(found.is_empty(), "std::sync locks in {found:?}");
}
