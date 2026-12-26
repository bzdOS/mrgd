// START_AI_HEADER
// MODULE: tests/all/hub_reads_test.rs
// PURPOSE: Every read of a hub file, in the runtime and in the server's hub
//          modules, goes through runtime::hub_write, which follows no link.
// DEPENDENCIES: the sources of the workspace
// PUBLIC_API: (test binary)
// END_AI_HEADER

use std::path::Path;

// The calls that read past the layer, with the module paths that make them ours.
fn reads_directly(source: &str) -> Option<&str> {
    // A test module at the end of a file makes its own fixtures.
    let lines: Vec<&str> = source.lines().collect();
    let tests_at = lines.windows(2).position(|pair| {
        pair[0].starts_with("#[cfg(") && pair[0].contains("test") && pair[1].contains("mod ")
    });
    let product = &lines[..tests_at.unwrap_or(lines.len())];
    product.iter().copied().filter(|line| !line.trim_start().starts_with("//")).find(|line| {
        ["read(", "read_to_string(", "read_dir(", "File::open("].iter().any(|call| {
            line.match_indices(call).any(|(at, _)| {
                let before = &line[..at];
                before.ends_with("fs::") || (*call == "File::open(" && !before.ends_with("hub_write::"))
            })
        })
    })
}

fn walk(path: &Path, found: &mut Vec<String>) {
    if path.is_dir() {
        for entry in std::fs::read_dir(path).expect("source directory") {
            walk(&entry.expect("entry").path(), found);
        }
        return;
    }
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or_default();
    // The layer itself, and test files.
    if !name.ends_with(".rs") || name == "hub_write.rs" || name.ends_with("_test.rs") {
        return;
    }
    if let Some(line) = reads_directly(&std::fs::read_to_string(path).expect("source")) {
        found.push(format!("{}: {}", path.display(), line.trim()));
    }
}

#[test]
fn hub_files_are_read_through_the_write_layer() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("crates");
    let mut found = Vec::new();
    for path in ["runtime/src", "mrgd-server/src/hubd_bridge.rs", "mrgd-server/src/routes/hub_state.rs"] {
        walk(&crates.join(path), &mut found);
    }
    assert!(found.is_empty(), "read past runtime::hub_write: {found:#?}");
}
