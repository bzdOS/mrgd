// START_AI_HEADER
// MODULE: crates/runtime/src/hub_git.rs
// PURPOSE: Make the hub directory a git repository: init when missing,
//          exclude the .mxstate state dir via .gitignore, stage the hub
//          files and commit once, and reconcile the mesh peers as catalog
//          remotes. Existing remotes are preserved.
// DEPENDENCIES: std, crate::git_sync (in-process git).
// PUBLIC_API: reconcile_peer_remotes; re-exports the git_sync surface the
//          node binary needs for the mrgd:// transport.
// END_AI_HEADER

//! Hub git catalog bootstrap: the node itself runs init/add/commit in
//! the hub directory (cfg.hub_dir), so the hub catalog is a git repo owned
//! by the node. Sync (fetch/push) of that repo goes through git_sync.

use std::path::Path;

use crate::git_sync;

pub use crate::git_sync::{
    ingest_bundle, list_refs, make_bundle, ref_target, register_peer_carrier, PeerCarrier,
};

// hub_git_ensure:start
//   purpose: Make `hub_dir` a git repository and commit the hub files.
//   input:   hub_dir
//   output:  Ok(()) on success (idempotent: a clean repo commits nothing new)
//   sideEffects: may init/commit the repository in hub_dir; writes .gitignore
// hub_git_ensure:end
pub(crate) fn ensure_hub_git(hub_dir: &Path) -> Result<(), String> {
    if !hub_dir.join(".git").exists() {
        git_sync::init(hub_dir)?;
    }
    // Exclude the state dir (.mxstate) from the catalog.
    let gitignore = hub_dir.join(".gitignore");
    // A hub received from another node keeps its own file list: the exclusion
    // then lives in the repository's local excludes, not in a new commit.
    let excluded = crate::hub_write::read_to_string(hub_dir.join(".git/info/exclude"))
        .is_ok_and(|rules| rules.contains(".mxstate/"));
    if !gitignore.exists() && !excluded {
        crate::hub_write::write(&gitignore, ".mxstate/\n")
            .map_err(|e| format!("write {}: {e}", gitignore.display()))?;
    }
    git_sync::commit_all(
        hub_dir,
        "mrgd-node",
        "mrgd-node@local",
        "chore: seed hub git catalog\n",
    )?;
    Ok(())
}

// ensure_bare_git:start
//   purpose: Make `bare_dir` a bare git repository with HEAD on `branch`, idempotently.
//            A bare peer has no worktree and holds no commits of its own: it is a
//            fetch/push target for the node's catalog, never a live hub path.
//   input:  bare_dir path, branch name
//   output: Ok(()) when the peer is usable, Err with the git reason
//   sideEffects: may create bare_dir and its parents
// ensure_bare_git:end
pub(crate) fn ensure_bare_git(bare_dir: &Path, branch: &str) -> Result<(), String> {
    if bare_dir.join("HEAD").exists() {
        return Ok(());
    }
    git_sync::init_bare(bare_dir, branch)
}

// reconcile_peer_remotes:start
//   purpose: Give the catalog one remote per mesh peer: `remote add <node>
//            mrgd://<node>`, idempotently. A remote that already exists (an
//            operator's own configuration included) is kept exactly as it is;
//            nothing is ever removed or rewritten.
//   input:   hub_dir; peer node ids from the mesh carrier table (the caller
//            leaves this node's own id out)
//   output:  Ok(()) when every peer has its remote
//   sideEffects: bootstraps the catalog repo when needed; may add remotes
// reconcile_peer_remotes:end
pub fn reconcile_peer_remotes(hub_dir: &Path, peers: &[String]) -> Result<(), String> {
    ensure_hub_git(hub_dir)?;
    let mut configured = git_sync::remote_names(hub_dir)?;
    for peer in peers {
        let peer = peer.trim();
        if peer.is_empty() || configured.iter().any(|name| name == peer) {
            continue;
        }
        git_sync::add_remote(hub_dir, peer, &format!("mrgd://{peer}"))?;
        configured.push(peer.to_string());
    }
    Ok(())
}

#[cfg(test)]
mod hub_git_tests {
    use super::*;
    use crate::git_sync::fixtures::*;
    use crate::git_sync::{add_remote, init, init_bare, remote_names};
    use std::path::PathBuf;

    fn tmp(tag: &str) -> test_dir::TestDir {
        let d = test_dir::TestDir::new(format!("mhs_hubgit_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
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
        let files = tracked(&hub);
        assert!(
            files.iter().any(|f| f == "projects/card.md"),
            "tracked: {files:?}"
        );
        assert!(
            !files.iter().any(|f| f.starts_with(".mxstate")),
            "state leaked: {files:?}"
        );
        assert_eq!(commit_count(&hub), 1);

        // Edits and removals are staged; an ignored file never is.
        std::fs::remove_file(hub.join("projects").join("card.md")).unwrap();
        std::fs::write(hub.join("projects").join("other.md"), "y").unwrap();
        ensure_hub_git(&hub).unwrap();
        assert_eq!(tracked(&hub), [".gitignore", "projects/other.md"]);
        assert_eq!(commit_count(&hub), 2);
    }

    #[test]
    fn ensure_is_idempotent() {
        let root = tmp("idem");
        let hub = root.join("hub");
        std::fs::create_dir_all(&hub).unwrap();
        ensure_hub_git(&hub).unwrap();
        ensure_hub_git(&hub).unwrap();
        assert_eq!(commit_count(&hub), 1, "expected 1 commit");
    }

    #[test]
    fn existing_remote_is_preserved() {
        let root = tmp("rem");
        let hub = root.join("hub");
        std::fs::create_dir_all(&hub).unwrap();
        let bare = root.join("peer.git");
        init_bare(&bare, "main").unwrap();
        init(&hub).unwrap();
        add_remote(&hub, "origin", path_str(&bare)).unwrap();
        std::fs::write(hub.join("README.md"), "x").unwrap();
        ensure_hub_git(&hub).unwrap();
        let remotes = remote_names(&hub).unwrap();
        assert_eq!(remotes, ["origin"], "remote lost");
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
        init_bare(&operator, "main").unwrap();
        init(&hub).unwrap();
        add_remote(&hub, "origin", operator_s).unwrap();

        let peers = vec!["node-a".to_string(), "node-b".to_string()];
        reconcile_peer_remotes(&hub, &peers).unwrap();
        reconcile_peer_remotes(&hub, &peers).unwrap();

        assert_eq!(remote_names(&hub).unwrap(), ["node-a", "node-b", "origin"]);
        assert_eq!(url_of(&hub, "node-a"), "mrgd://node-a");
        assert_eq!(url_of(&hub, "origin"), operator_s);

        // An operator URL under a peer name stays as the operator set it.
        set_url(&hub, "node-b", operator_s);
        reconcile_peer_remotes(&hub, &["node-b".to_string()]).unwrap();
        assert_eq!(url_of(&hub, "node-b"), operator_s);

        let _ = std::fs::remove_dir_all(&root);
    }
}
