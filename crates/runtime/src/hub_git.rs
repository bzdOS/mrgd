// START_AI_HEADER
// MODULE: crates/runtime/src/hub_git.rs
// PURPOSE: Make the hub directory a git repository: init when missing,
//          exclude the .mxstate state dir via .gitignore, stage the hub
//          files and commit once, and reconcile the mesh peers as catalog
//          remotes. Existing remotes are preserved.
// DEPENDENCIES: std, git CLI via git_sync::run_git.
// PUBLIC_API: reconcile_peer_remotes
// END_AI_HEADER

//! Hub git catalog bootstrap: the node itself runs git init/add/commit in
//! the hub directory (cfg.hub_dir), so the hub catalog is a git repo owned
//! by the node. Sync (fetch/push) of that repo goes through git_sync.

use std::path::Path;

use crate::git_sync::run_git;

// hub_git_ensure:start
//   purpose: Make `hub_dir` a git repository and commit the hub files.
//   input:   hub_dir
//   output:  Ok(()) on success (idempotent: a clean repo commits nothing new)
//   sideEffects: may run git init/add/commit in hub_dir; writes .gitignore
// hub_git_ensure:end
pub(crate) fn ensure_hub_git(hub_dir: &Path) -> Result<(), String> {
    if !hub_dir.join(".git").exists() {
        run_git(hub_dir, &["init", "--quiet"])?;
    }
    // Exclude the state dir (.mxstate) from the catalog.
    let gitignore = hub_dir.join(".gitignore");
    if !gitignore.exists() {
        std::fs::write(&gitignore, ".mxstate/\n")
            .map_err(|e| format!("write {}: {e}", gitignore.display()))?;
    }
    // Stage all hub files (respecting .gitignore).
    run_git(hub_dir, &["add", "-A"])?;
    // Commit only when there are staged changes.
    let status = run_git(hub_dir, &["status", "--porcelain"])?;
    if !status.trim().is_empty() {
        run_git(
            hub_dir,
            &[
                "-c",
                "user.name=mrgd-node",
                "-c",
                "user.email=mrgd-node@local",
                "commit",
                "-m",
                "chore: seed hub git catalog",
            ],
        )?;
    }
    Ok(())
}

// ensure_bare_git:start
//   purpose: Make `bare_dir` a bare git repository with HEAD on `branch`, idempotently.
//            A bare peer has no worktree and holds no commits of its own: it is a
//            fetch/push target for the node's catalog, never a live hub path.
//   input:  bare_dir path, branch name
//   output: Ok(()) when the peer is usable, Err with the git reason
//   sideEffects: may create the parent dir and run git init --bare in bare_dir
// ensure_bare_git:end
pub(crate) fn ensure_bare_git(bare_dir: &Path, branch: &str) -> Result<(), String> {
    if bare_dir.join("HEAD").exists() {
        return Ok(());
    }
    let parent = bare_dir.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|e| format!("create {}: {e}", parent.display()))?;
    let name = bare_dir
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("bare dir {} has no name", bare_dir.display()))?;
    run_git(parent, &["init", "--bare", "--quiet", "-b", branch, name]).map(|_| ())
}

// reconcile_peer_remotes:start
//   purpose: Give the catalog one remote per mesh peer: `remote add <node>
//            mrgd://<node>`, idempotently. A remote that already exists (an
//            operator's own configuration included) is kept exactly as it is;
//            nothing is ever removed or rewritten.
//   input:   hub_dir; peer node ids from the mesh carrier table (the caller
//            leaves this node's own id out)
//   output:  Ok(()) when every peer has its remote
//   sideEffects: bootstraps the catalog repo when needed; may run git remote add
// reconcile_peer_remotes:end
pub fn reconcile_peer_remotes(hub_dir: &Path, peers: &[String]) -> Result<(), String> {
    ensure_hub_git(hub_dir)?;
    let mut configured: Vec<String> = run_git(hub_dir, &["remote"])?
        .lines()
        .map(|line| line.trim().to_string())
        .filter(|line| !line.is_empty())
        .collect();
    for peer in peers {
        let peer = peer.trim();
        if peer.is_empty() || configured.iter().any(|name| name == peer) {
            continue;
        }
        run_git(hub_dir, &["remote", "add", peer, &format!("mrgd://{peer}")])?;
        configured.push(peer.to_string());
    }
    Ok(())
}

#[cfg(test)]
mod hub_git_tests {
    use super::*;
    use std::path::PathBuf;

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("mhs_hubgit_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn git_ok(cwd: &Path, args: &[&str]) -> String {
        run_git(cwd, args)
            .unwrap_or_else(|e| panic!("git {args:?} in {} failed: {e}", cwd.display()))
    }

    #[test]
    fn hub_dir_becomes_git_repo_and_excludes_state() {
        let root = tmp("ex");
        let hub = root.join("hub");
        std::fs::create_dir_all(hub.join("projects")).unwrap();
        std::fs::write(hub.join("projects").join("card.md"), "x").unwrap();
        std::fs::create_dir_all(hub.join(".mxstate")).unwrap();
        std::fs::write(hub.join(".mxstate").join("state.json"), "{}").unwrap();
        ensure_hub_git(&hub).unwrap();
        assert!(hub.join(".git").exists());
        let tracked = git_ok(&hub, &["ls-files"]);
        assert!(tracked.contains("projects/card.md"), "tracked: {tracked}");
        assert!(!tracked.contains(".mxstate"), "state leaked: {tracked}");
        let log = git_ok(&hub, &["log", "--oneline"]);
        assert!(!log.trim().is_empty(), "no commit: {log}");
    }

    #[test]
    fn ensure_is_idempotent() {
        let root = tmp("idem");
        let hub = root.join("hub");
        std::fs::create_dir_all(&hub).unwrap();
        ensure_hub_git(&hub).unwrap();
        ensure_hub_git(&hub).unwrap();
        let n = git_ok(&hub, &["rev-list", "--count", "HEAD"]);
        assert_eq!(n.trim(), "1", "expected 1 commit, got {n}");
    }

    #[test]
    fn existing_remote_is_preserved() {
        let root = tmp("rem");
        let hub = root.join("hub");
        std::fs::create_dir_all(&hub).unwrap();
        let bare = root.join("peer.git");
        let bare_s = bare.to_str().unwrap();
        git_ok(&root, &["init", "--bare", "--quiet", bare_s]);
        git_ok(&hub, &["init", "--quiet"]);
        run_git(&hub, &["remote", "add", "origin", bare_s]).unwrap();
        std::fs::write(hub.join("README.md"), "x").unwrap();
        ensure_hub_git(&hub).unwrap();
        let remotes = git_ok(&hub, &["remote"]);
        assert!(remotes.contains("origin"), "remote lost: {remotes}");
    }

    // peer_remotes_idempotent:start
    //   purpose: A peer remote is added once with the node scheme, while the
    //            operator's own remote (and an operator URL under a peer name)
    //            is never rewritten or removed.
    //   input:   none (temp catalog and bare operator repo)
    //   output:  assertions on the remote list and URLs
    //   sideEffects: creates local git repos in a temp dir only
    // peer_remotes_idempotent:end
    #[test]
    fn peer_remotes_are_added_once_and_operator_remotes_kept() {
        let root = tmp("peers");
        let hub = root.join("hub");
        std::fs::create_dir_all(&hub).unwrap();
        let operator = root.join("operator.git");
        let operator_s = operator.to_str().unwrap();
        git_ok(&root, &["init", "--bare", "--quiet", operator_s]);
        git_ok(&hub, &["init", "--quiet"]);
        run_git(&hub, &["remote", "add", "origin", operator_s]).unwrap();

        let peers = vec!["node-a".to_string(), "node-b".to_string()];
        reconcile_peer_remotes(&hub, &peers).unwrap();
        reconcile_peer_remotes(&hub, &peers).unwrap();

        let remotes = git_ok(&hub, &["remote"]);
        assert_eq!(
            remotes.lines().filter(|line| *line == "node-a").count(),
            1,
            "peer remote must exist exactly once: {remotes}"
        );
        assert!(
            remotes.lines().any(|line| line == "origin"),
            "operator remote lost: {remotes}"
        );
        assert_eq!(
            git_ok(&hub, &["remote", "get-url", "node-a"]),
            "mrgd://node-a"
        );
        assert_eq!(git_ok(&hub, &["remote", "get-url", "origin"]), operator_s);

        // An operator URL under a peer name stays as the operator set it.
        run_git(&hub, &["remote", "set-url", "node-b", operator_s]).unwrap();
        reconcile_peer_remotes(&hub, &["node-b".to_string()]).unwrap();
        assert_eq!(git_ok(&hub, &["remote", "get-url", "node-b"]), operator_s);

        let _ = std::fs::remove_dir_all(&root);
    }
}
