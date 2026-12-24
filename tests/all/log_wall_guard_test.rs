// START_AI_HEADER
// MODULE: tests/all/log_wall_guard_test.rs
// PURPOSE: A server log line cannot be printed without its wall mark: any string
//          literal that opens a log line ("[matrix-hs]" or "cluster mode:") must be
//          the format argument of one of the wall_* macros. The test reads the
//          sources, so a new bare eprintln! fails here and not during an incident.
// DEPENDENCIES: std only (CARGO_MANIFEST_DIR, fs, path)
// PUBLIC_API: none (test target)
// END_AI_HEADER

use std::fs;
use std::path::{Path, PathBuf};

// The start-up marker is matched byte for byte inside the binary by the stand
// scripts, so it stays exactly as it is.
const MARKER: &str = "\"cluster mode: connect=";

// collect:start
//   purpose: Gather every .rs file under `dir`.
//   input:  dir, out
//   output: none (pushes into out)
//   sideEffects: reads the directory tree
// collect:end
fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("source directory is readable") {
        let path = entry.expect("directory entry is readable").path();
        if path.is_dir() {
            collect(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

// bare_lines:start
//   purpose: Line numbers of log-line literals that are not opened by a wall_* macro.
//            Comment lines and the trailing unit-test module are not log sites.
//   input:  text — one source file
//   output: Vec of 1-based line numbers
//   sideEffects: none
// bare_lines:end
fn bare_lines(text: &str) -> Vec<usize> {
    let text = text.split("#[cfg(test)]\nmod ").next().unwrap_or(text);
    let mut bad = Vec::new();
    for prefix in ["\"[matrix-hs]", "\"cluster mode:"] {
        for (at, _) in text.match_indices(prefix) {
            if text[at..].starts_with(MARKER) {
                continue;
            }
            let before = text[..at].trim_end();
            let line_start = text[..at].rfind('\n').map_or(0, |i| i + 1);
            if text[line_start..at].trim_start().starts_with("//") {
                continue;
            }
            let stamped = ["wall_eprintln!(", "wall_println!(", "wall_format!("]
                .iter()
                .any(|m| before.ends_with(m));
            if !stamped {
                bad.push(text[..at].matches('\n').count() + 1);
            }
        }
    }
    bad.sort_unstable();
    bad
}

#[test]
fn observ_wall_guard_catches_a_bare_line() {
    assert_eq!(bare_lines("eprintln!(\"[matrix-hs] x\");"), vec![1]);
    assert_eq!(bare_lines("a();\nprintln!(\n    \"cluster mode: y\"\n);"), vec![3]);
    assert_eq!(bare_lines("let s = format!(\"[matrix-hs] z\");"), vec![1]);
    assert!(bare_lines("mrgd_core::wall_eprintln!(\n    \"[matrix-hs] x\"\n);").is_empty());
    assert!(bare_lines("println!(\"cluster mode: connect={c:?}\");").is_empty());
    assert!(bare_lines("// the \"[matrix-hs]\" prefix").is_empty());
    assert!(bare_lines("#[cfg(test)]\nmod tests { const L: &str = \"[matrix-hs] x\"; }").is_empty());
}

#[test]
fn every_server_log_line_carries_wall() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    collect(&root.join("src"), &mut files);
    for entry in fs::read_dir(root.join("crates")).expect("crates directory is readable") {
        let src = entry.expect("directory entry is readable").path().join("src");
        if src.is_dir() {
            collect(&src, &mut files);
        }
    }
    let mut bad = Vec::new();
    for file in &files {
        let text = fs::read_to_string(file).expect("source is readable");
        for line in bare_lines(&text) {
            bad.push(format!("{}:{line}", file.strip_prefix(&root).unwrap_or(file).display()));
        }
    }
    assert!(
        bad.is_empty(),
        "log lines without a wall mark — use mrgd_core::wall_eprintln!/wall_println!:\n{}",
        bad.join("\n")
    );
}
