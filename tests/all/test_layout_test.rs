// START_AI_HEADER
// MODULE: tests/all/test_layout_test.rs
// PURPOSE: The rules the integration tests are held to: every test file is a
//          module of its package's one program (another file would silently not
//          run), temporary files come from test_dir, a test that changes the
//          environment runs alone, and the runner fails a program that leaves
//          files behind.
// DEPENDENCIES: std, test_dir, scripts/test-runner.sh
// END_AI_HEADER

use std::path::{Path, PathBuf};

fn repo() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn rust_files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).expect("tests directory") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            found.extend(rust_files(&path));
        } else if path.extension().is_some_and(|e| e == "rs") {
            found.push(path);
        }
    }
    found
}

// The tests directories of the root package and of every crate that has one.
fn test_roots() -> Vec<PathBuf> {
    let mut roots = vec![repo().join("tests")];
    for entry in std::fs::read_dir(repo().join("crates")).expect("crates") {
        let tests = entry.expect("entry").path().join("tests");
        if tests.is_dir() {
            roots.push(tests);
        }
    }
    roots
}

// The files of one tests directory that no program includes.
fn unconnected(root: &Path) -> Vec<PathBuf> {
    let top: Vec<PathBuf> = rust_files(root)
        .into_iter()
        .filter(|p| p.parent() == Some(root))
        .collect();
    let all = root.join("all");
    if !all.is_dir() {
        // A package with one test file needs no program of its own.
        return if top.len() > 1 { top } else { Vec::new() };
    }
    let main = std::fs::read_to_string(all.join("main.rs")).expect("main.rs");
    let mut lost = top;
    lost.extend(rust_files(&all).into_iter().filter(|p| {
        let name = p.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        p.parent() == Some(all.as_path())
            && name != "main"
            && !main.lines().any(|l| l == format!("mod {name};"))
    }));
    lost
}

#[test]
fn every_test_file_is_part_of_a_program() {
    for root in test_roots() {
        assert_eq!(unconnected(&root), Vec::<PathBuf>::new(), "these would not run");
    }
    let dir = test_dir::TestDir::new("tests");
    std::fs::create_dir_all(dir.join("all")).unwrap();
    std::fs::write(dir.join("all/main.rs"), "mod a_test;\n").unwrap();
    std::fs::write(dir.join("all/a_test.rs"), "").unwrap();
    std::fs::write(dir.join("all/b_test.rs"), "").unwrap();
    std::fs::write(dir.join("c_test.rs"), "").unwrap();
    assert_eq!(unconnected(&dir), [dir.join("c_test.rs"), dir.join("all/b_test.rs")]);
}

#[test]
fn tests_name_no_temp_directory_and_change_the_environment_only_alone() {
    // Spelled in pieces, so that this file does not match itself.
    let fixed = [["\"/", "tmp"].concat(), ["\"/var/", "tmp"].concat(), ["env::temp", "_dir("].concat()];
    let changes = [["env::set", "_var("].concat(), ["env::remove", "_var("].concat()];
    let this = repo().join(file!());
    for root in test_roots() {
        for path in rust_files(&root) {
            if path == this {
                continue;
            }
            let text = std::fs::read_to_string(&path).expect("test source");
            for word in &fixed {
                assert!(!text.contains(word), "{}: {word}; use test_dir::TestDir", path.display());
            }
            assert!(
                !changes.iter().any(|word| text.contains(word)) || text.contains("test_dir::alone("),
                "{}: changes the environment of the shared program; see test_dir::alone",
                path.display()
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn the_runner_fails_a_program_that_leaves_a_file() {
    use std::os::unix::fs::PermissionsExt;
    let dir = test_dir::TestDir::new("run");
    let tmp = dir.join("tmp");
    std::fs::create_dir_all(dir.join("deps")).unwrap();
    std::fs::create_dir_all(&tmp).unwrap();
    for (name, body, passes) in [
        ("clean", "d=$TMPDIR/x; mkdir \"$d\"; rmdir \"$d\"", true),
        ("leaves", ": > \"$TMPDIR/x\"", false),
    ] {
        let program = dir.join("deps").join(name);
        std::fs::write(&program, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).unwrap();
        let out = std::process::Command::new("sh")
            .arg(repo().join("scripts/test-runner.sh"))
            .arg(&program)
            .env("TMPDIR", &tmp)
            .output()
            .expect("run the runner");
        assert_eq!(out.status.success(), passes, "{name}: {out:?}");
    }
}
