// START_AI_HEADER
// MODULE: tests/all/data_dir_modes_test.rs
// PURPOSE: What the server keeps on disk is for its own account only, what an
//          earlier version left there included.
// DEPENDENCIES: mrgd::persist
// PUBLIC_API: (test binary)
// END_AI_HEADER

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).expect("metadata").permissions().mode() & 0o777
}

#[test]
fn the_data_directory_is_closed_to_other_accounts() {
    let base = test_dir::TestDir::new(format!("data-modes-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let data = base.join("data");
    let old = data.join("rooms/old.jsonl");
    std::fs::create_dir_all(data.join("rooms")).expect("dirs");
    std::fs::write(&old, "{}\n").expect("old journal");
    let outside = base.join("outside");
    std::fs::write(&outside, "x").expect("outside");
    std::os::unix::fs::symlink(&outside, data.join("link")).expect("link");
    for (path, open) in [(&data, 0o755), (&data.join("rooms"), 0o775), (&old, 0o664), (&outside, 0o644)] {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(open)).expect("mode");
    }

    let state = mrgd::state::AppState::with_data_dir(data.clone());
    state.persist_alias("#a:s", "!r:s").expect("journal");
    state.persist_media_blob("m", "image/png", b"bytes").expect("media");

    for dir in [data.clone(), data.join("rooms"), data.join("media")] {
        assert_eq!(mode(&dir), 0o700, "{}", dir.display());
    }
    for file in [old, data.join("aliases.jsonl"), data.join("media/m"), data.join("media/m.ct")] {
        assert_eq!(mode(&file), 0o600, "{}", file.display());
    }
    assert_eq!(mode(&outside), 0o644, "a link is not followed");
}
