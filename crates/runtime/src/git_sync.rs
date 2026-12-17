// START_AI_HEADER
// MODULE: crates/runtime/src/git_sync.rs
// PURPOSE: Minimal peer git transport for the node (direct-git option B). A thin
//          std::process CLI layer following the proven src/git_remote_mrgd.rs
//          pattern: the node talks to a peer's bare git remote over local /
//          loopback git fetch/push, then hub.rs ingest/materialise owns the
//          hub state. This slice carries transport primitives and a loopback
//          two-bare-repo roundtrip; Matrix/mxc bundle transport is not used here.
// DEPENDENCIES: std only (std::process::Command, std::path, std::fs).
// PUBLIC_API: run_git, fetch, push (peer git CLI primitives).
// END_AI_HEADER

//! Minimal direct-git peer transport (option B).
//!
//! The mrgd node already drives the system `git` binary over
//! [`std::process::Command`] in the git remote helper. This module narrows that
//! pattern to the peer-sync fetch/push primitives the node transport uses around
//! the existing hub replication ingest/materialise path. It deliberately has no
//! Matrix, media or network-protocol surface: remotes are local paths / loopback
//! bare repositories for the test slice.

use std::path::Path;
use std::process::Command;

// hub_git_run:start
//   purpose: Run one git CLI invocation in `cwd`, capturing stdout/stderr. The
//            node requires the system git binary (already a runtime dependency
//            of the remote helper); no git library is linked.
//   input:   cwd working directory, argv (git subcommand + args)
//   output:  Ok(trimmed stdout) on exit 0, Err with rc + stderr otherwise
//   sideEffects: spawns one short-lived git process; may read/write the repo at cwd
// hub_git_run:end
pub(crate) fn run_git(cwd: &Path, args: &[&str]) -> Result<String, String> {
    let out = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .output()
        .map_err(|e| format!("git spawn failed: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    } else {
        Err(format!(
            "git {:?} failed rc={:?}: {}",
            args,
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
}

// hub_git_fetch:start
//   purpose: Fetch one refspec from a peer remote (local path / loopback URL /
//            bundle file) into the repository at `cwd`.
//   input:   remote (path or URL), refspec (e.g. "main"), repo working dir
//   output:  git stdout on success, Err with stderr on failure
//   sideEffects: writes fetched objects/refs into the local git object store
// hub_git_fetch:end
pub(crate) fn fetch(remote: &str, refspec: &str, cwd: &Path) -> Result<String, String> {
    run_git(cwd, &["fetch", "--quiet", remote, refspec])
}

// hub_git_push:start
//   purpose: Push one refspec to a peer bare remote (local path / loopback URL).
//            The node egress leg of direct-git peer sync.
//   input:   remote (path or URL), refspec (e.g. "main"), repo working dir
//   output:  git stdout on success, Err with stderr on rejection/failure
//   sideEffects: updates the peer bare remote ref and transfers objects
// hub_git_push:end
pub(crate) fn push(remote: &str, refspec: &str, cwd: &Path) -> Result<String, String> {
    run_git(cwd, &["push", "--quiet", remote, refspec])
}

#[cfg(test)]
mod loopback_bare_tests {
    use super::*;
    use std::path::PathBuf;

    // hub_git_test_tmp:start
    //   purpose: unique throwaway root under the system temp dir (no tempfile dep)
    //   input:   tag for the test
    //   output:  created empty directory path
    //   sideEffects: removes any previous same-named dir, then creates it
    // hub_git_test_tmp:end
    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("mhs_gitsync_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn git_ok(cwd: &Path, args: &[&str]) -> String {
        run_git(cwd, args)
            .unwrap_or_else(|e| panic!("git {args:?} in {} failed: {e}", cwd.display()))
    }

    // hub_git_test_roundtrip:start
    //   purpose: Prove the minimal direct-git transport over TWO local bare
    //            remotes and loopback worktrees: commit on A worktree, push to
    //            bare A and bare B, clone/fetch from both, file content arrives.
    //            No Matrix/mxc; this is the fetch/push transport slice only.
    //   input:   none (builds temp bare/worktree repos under std::env::temp_dir)
    //   output:  assertions on synced file content; temp dir best-effort cleaned
    //   sideEffects: creates local git repos/files in a temp dir only
    // hub_git_test_roundtrip:end
    #[test]
    fn two_local_bare_remotes_fetch_push_roundtrip() {
        let root = tmp("lb");
        let bare_a = root.join("a.git");
        let bare_b = root.join("b.git");
        let wa = root.join("wa");
        let wb = root.join("wb");
        let wc = root.join("wc");
        let a_s = bare_a.to_str().unwrap();
        let b_s = bare_b.to_str().unwrap();
        let wa_s = wa.to_str().unwrap();

        git_ok(&root, &["init", "--bare", "-b", "main", a_s]);
        git_ok(&root, &["init", "--bare", "-b", "main", b_s]);

        // A-side worktree cloned from bare A (empty remote: first commit lands
        // on the unborn main that bare HEAD already points at).
        git_ok(&root, &["clone", a_s, wa_s]);
        git_ok(&wa, &["config", "user.email", "node@example.com"]);
        git_ok(&wa, &["config", "user.name", "node"]);

        let cards = wa.join("cards");
        std::fs::create_dir_all(&cards).unwrap();
        std::fs::write(cards.join("p.json"), br#"{"kind":"card","id":"p","v":1}"#).unwrap();
        git_ok(&wa, &["add", "."]);
        git_ok(&wa, &["commit", "-m", "hub card p"]);

        // Transport egress via the production push() primitive to two bare peers.
        push(a_s, "main", &wa).expect("push to bare A");
        push(b_s, "main", &wa).expect("push to bare B");

        // B-side worktree clones bare A: fetch/clone leg, file must arrive.
        git_ok(&root, &["clone", a_s, wb.to_str().unwrap()]);
        let in_wb = wb.join("cards/p.json");
        let got_wb = std::fs::read_to_string(&in_wb)
            .unwrap_or_else(|e| panic!("synced file missing in {}: {e}", in_wb.display()));
        assert!(got_wb.contains("\"id\":\"p\""), "unexpected A->wb content: {got_wb}");

        // Second bare remote also serves a clone, and fetch() primitive works.
        git_ok(&root, &["clone", b_s, wc.to_str().unwrap()]);
        let in_wc = wc.join("cards/p.json");
        let got_wc = std::fs::read_to_string(&in_wc)
            .unwrap_or_else(|e| panic!("B clone missing file in {}: {e}", in_wc.display()));
        assert!(got_wc.contains("\"v\":1"), "unexpected B->wc content: {got_wc}");
        fetch(b_s, "main", &wb).expect("explicit fetch primitive against local bare path");

        let _ = std::fs::remove_dir_all(&root);
    }
}
// hub_git_sync:end
