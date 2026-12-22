pub mod retry;
pub mod test_child;

// matrix_hs_bin:start
//   purpose: One shared helper that resolves the matrix-hs binary path for the
//            process-level integration tests in tests/. Env override wins;
//            otherwise derive from the test harness executable location
//            (target/debug/deps/<name> -> target/debug/matrix-hs).
//            Freshness guard: if binary mtime < newest src/**/*.rs mtime, panic to
//            prevent tests running against a stale binary on shared CARGO_TARGET_DIR.
//            The test binary (current_exe) is guarded the same way.
//   input:  none
//   output: PathBuf to an existing, fresh matrix-hs binary
//   sideEffects: panics if the resolved path does not exist or is stale
// matrix_hs_bin:end
pub fn matrix_hs_bin() -> std::path::PathBuf {
    // START_MATRIX_HS_BIN_FRESHNESS
    fn newest_src_mtime() -> std::time::SystemTime {
        let mut newest = std::time::SystemTime::UNIX_EPOCH;
        let src_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        if src_root.exists() {
            for entry in walkdir::WalkDir::new(&src_root)
                .into_iter()
                .filter_map(Result::ok)
                .filter(|e| e.path().extension().is_some_and(|ext| ext == "rs"))
            {
                if let Ok(meta) = entry.metadata() {
                    if let Ok(mtime) = meta.modified() {
                        if mtime > newest {
                            newest = mtime;
                        }
                    }
                }
            }
        }
        newest
    }

    fn check_freshness(bin: &std::path::Path, _label: &str) {
        let bin_mtime = std::fs::metadata(bin)
            .and_then(|m| m.modified())
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        let src_mtime = newest_src_mtime();
        if bin_mtime < src_mtime {
            panic!(
                "stale/missing matrix-hs binary: {}; rebuild: cargo build --features cluster (same CARGO_TARGET_DIR)",
                bin.display()
            );
        }
    }
    // END_MATRIX_HS_BIN_FRESHNESS

    // START_MATRIX_HS_BIN_TEST_FRESHNESS
    // Test-binary freshness: the running test executable (current_exe) must also
    // be newer than the newest src mtime; a foreign test binary (e.g. deps/mrgd-<hash>
    // built elsewhere on a shared CARGO_TARGET_DIR) is stale and must be refused.
    fn check_test_freshness(exe: &std::path::Path) {
        let exe_mtime = std::fs::metadata(exe)
            .and_then(|m| m.modified())
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        let src_mtime = newest_src_mtime();
        if exe_mtime < src_mtime {
            panic!(
                "stale/missing test binary: {}; rebuild: cargo test --no-run (same CARGO_TARGET_DIR)",
                exe.display()
            );
        }
    }
    // END_MATRIX_HS_BIN_TEST_FRESHNESS

    if let Ok(v) = std::env::var("MATRIX_HS_BIN") {
        let p = std::path::PathBuf::from(v);
        assert!(p.exists(), "MATRIX_HS_BIN points to missing binary: {}", p.display());
        // START_MATRIX_HS_BIN_OVERRIDE
        // Explicit override via MATRIX_HS_BIN: freshness not checked, only existence.
        // END_MATRIX_HS_BIN_OVERRIDE
        return p;
    }
    let exe = std::env::current_exe().expect("current_exe");
    check_test_freshness(&exe);
    let deps = exe.parent().expect("test exe parent (deps)");
    let debug = deps.parent().expect("deps parent (debug)");
    let bin = debug.join("matrix-hs");
    assert!(
        bin.exists(),
        "matrix-hs binary not found at {}; build it first (same target dir as tests)",
        bin.display()
    );
    // START_MATRIX_HS_BIN_FRESHNESS_CHECK
    check_freshness(&bin, "derived");
    // END_MATRIX_HS_BIN_FRESHNESS_CHECK
    bin
}
