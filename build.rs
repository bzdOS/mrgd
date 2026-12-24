// START_AI_HEADER
// MODULE: build.rs
// PURPOSE: Give a program the commit it is built from (MRGD_BUILD_SHA), for
//          `--version`. A builder without the repository sets the variable;
//          with neither it reads "unknown". Shared by the crates that build a
//          program of their own.
// DEPENDENCIES: git on the builder, optional
// END_AI_HEADER

use std::process::Command;

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    let text = String::from_utf8(out.stdout).ok()?.trim().to_string();
    (out.status.success() && !text.is_empty()).then_some(text)
}

fn main() {
    println!("cargo:rerun-if-env-changed=MRGD_BUILD_SHA");
    println!("cargo:rerun-if-changed=build.rs");
    // The reflog grows with every commit and checkout; a path that does not
    // exist would rebuild every time.
    if let Some(log) = git(&["rev-parse", "--git-path", "logs/HEAD"]) {
        if std::path::Path::new(&log).exists() {
            println!("cargo:rerun-if-changed={log}");
        }
    }
    let sha = std::env::var("MRGD_BUILD_SHA")
        .ok()
        .filter(|sha| !sha.is_empty())
        .or_else(|| git(&["rev-parse", "--short=12", "HEAD"]))
        .unwrap_or_else(|| "unknown".to_string());
    println!("cargo:rustc-env=MRGD_BUILD_SHA={sha}");
}
