// START_AI_HEADER
// MODULE: tests/all/secret_files_test.rs
// PURPOSE: A file holding a secret is owner-only from its first byte, not
//          narrowed after it was written.
// DEPENDENCIES: the sources of the workspace
// PUBLIC_API: (test binary)
// END_AI_HEADER

use crate::lock_poison_test::sources_where;

// Narrowing to 0600 by a second call means the file was wider before it.
fn narrows_afterwards(source: &str) -> bool {
    source.contains("from_mode(0o600)")
}

#[test]
fn secrets_are_created_owner_only() {
    let mut found = sources_where(narrows_afterwards);
    // mrgd_admin creates with mode 0600 and also narrows a file that was there.
    found.retain(|p| !p.ends_with("src/mrgd_admin.rs"));
    assert!(found.is_empty(), "written first and narrowed after: {found:?}; use durable::replace_file");
}
