// START_AI_HEADER
// MODULE: src/seam_bus_guard_test.rs
// PURPOSE: Lock the inward-seam invariants acceptance (а) rests on. The bus
//          crate must keep no dependencies on the runtime or the hub
//          projection, and its source must carry no surface vocabulary. The
//          test reads the repository files themselves, so a future dependency
//          or a stray word in the bus crate fails the gate at the source, not
//          in a prose check that can drift away from the code.
// DEPENDENCIES: std only (CARGO_MANIFEST_DIR, fs, path)
// PUBLIC_API: bus_crate_has_no_upward_dependencies,
//             bus_source_has_no_surface_vocabulary
// END_AI_HEADER

use std::fs;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn collect_sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = fs::read_dir(dir).expect("bus source directory is readable");
    for entry in entries {
        let entry = entry.expect("directory entry is readable");
        let path = entry.path();
        if path.is_dir() {
            collect_sources(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn bus_crate_has_no_upward_dependencies() {
    let manifest = fs::read_to_string(repo_root().join("crates/bus/Cargo.toml"))
        .expect("bus manifest is readable");
    let deps = manifest.split("[dependencies]").nth(1).expect("dependency section exists");
    let deps = deps.split("\n[").next().unwrap_or(deps);
    let entries: Vec<&str> = deps
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .collect();
    assert!(
        entries.is_empty(),
        "bus crate must stay dependency-free, got: {entries:?}"
    );
    for word in ["runtime", "hub-rooms"] {
        assert!(
            !manifest.to_lowercase().contains(word),
            "bus manifest names an upward crate: {word}"
        );
    }
}

#[test]
fn bus_source_has_no_surface_vocabulary() {
    let mut files = Vec::new();
    collect_sources(&repo_root().join("crates/bus/src"), &mut files);
    assert!(!files.is_empty(), "bus source files were found");
    let banned = ["hub", "хаб", "hubd", "plugin", "плагин", "интерфейс", "interface"];
    for file in files {
        let text = fs::read_to_string(&file)
            .unwrap_or_else(|err| panic!("{} is readable: {err}", file.display()))
            .to_lowercase();
        for word in banned {
            assert!(
                !text.contains(word),
                "{} carries surface vocabulary: {word}",
                file.display()
            );
        }
    }
}
