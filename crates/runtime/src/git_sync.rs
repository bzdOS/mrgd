// START_AI_HEADER
// MODULE: crates/runtime/src/git_sync.rs
// PURPOSE: The node's git layer, linked in process (libgit2): repository
//          bootstrap, staging and commit, remotes, fetch/push to a peer,
//          ahead/behind, fast-forward, and the object bundle that carries
//          commits over the mrgd:// transport. No external program is run, so
//          the same code works inside a sandboxed or mobile application.
// DEPENDENCIES: git2 (vendored libgit2, no TLS and no SSH: the network is the
//          node's business), std.
// PUBLIC_API: PeerCarrier, register_peer_carrier, list_refs, ref_target,
//          make_bundle, ingest_bundle; crate-internal repository primitives.
// END_AI_HEADER

//! In-process git for the node.
//!
//! Peers are either plain repositories libgit2 can reach itself (local paths)
//! or `mrgd://<node>` peers. The latter travel over the node's own transport,
//! which lives above this crate: the binary registers it with
//! [`register_peer_carrier`].

use std::io::Write;
use std::path::Path;
use std::sync::{Arc, RwLock};

use git2::{
    build::CheckoutBuilder, IndexAddOption, ObjectType, Oid, PushOptions, Remote, RemoteCallbacks,
    Repository, RepositoryInitOptions, Signature,
};

const BUNDLE_HEADER: &str = "# v2 git bundle\n";
const CARRIER_SCHEME: &str = "mrgd://";

/// Fetch of one branch from an `mrgd://` peer: (catalog dir, remote name, url,
/// branch) -> the peer's tip once its objects are in the catalog, or None when
/// the peer does not carry the branch.
pub type PeerCarrier =
    Arc<dyn Fn(&Path, &str, &str, &str) -> Result<Option<String>, String> + Send + Sync>;

static CARRIER: RwLock<Option<PeerCarrier>> = RwLock::new(None);

// register_peer_carrier:start
//   purpose: Plug in the transport that serves mrgd:// remotes. The last
//            registration wins.
//   input:  carrier
//   output: none
//   sideEffects: replaces the process-wide carrier
// register_peer_carrier:end
pub fn register_peer_carrier(carrier: PeerCarrier) {
    *CARRIER.write().unwrap_or_else(|e| e.into_inner()) = Some(carrier);
}

// git_error:start
//   purpose: One error line: what was attempted and the library's reason.
//   input:  context, git2 error
//   output: String
//   sideEffects: none
// git_error:end
fn git_error(what: &str) -> impl Fn(git2::Error) -> String + '_ {
    move |e| format!("git {what}: {}", e.message())
}

// open:start
//   purpose: Open exactly the repository at `dir` (no upward discovery).
//   input:  worktree or bare directory
//   output: Repository
//   sideEffects: none
// open:end
pub(crate) fn open(dir: &Path) -> Result<Repository, String> {
    Repository::open(dir).map_err(|e| format!("git open {}: {}", dir.display(), e.message()))
}

// init:start
//   purpose: Create a worktree repository at `dir` (branch name from the
//            library's configured default).
//   input:  dir
//   output: Ok(())
//   sideEffects: writes dir/.git
// init:end
pub(crate) fn init(dir: &Path) -> Result<(), String> {
    Repository::init(dir).map(|_| ()).map_err(git_error("init"))
}

// init_bare:start
//   purpose: Create a bare repository with HEAD on `branch`.
//   input:  dir, branch
//   output: Ok(())
//   sideEffects: creates dir and its parents
// init_bare:end
pub(crate) fn init_bare(dir: &Path, branch: &str) -> Result<(), String> {
    let mut options = RepositoryInitOptions::new();
    options.bare(true).mkpath(true).initial_head(branch);
    Repository::init_opts(dir, &options)
        .map(|_| ())
        .map_err(git_error("init --bare"))
}

// head_branch:start
//   purpose: Short name of the branch HEAD points at, born or not.
//   input:  dir
//   output: branch name; Err on a detached HEAD
//   sideEffects: none
// head_branch:end
pub(crate) fn head_branch(dir: &Path) -> Result<String, String> {
    let repo = open(dir)?;
    let head = repo.find_reference("HEAD").map_err(git_error("read HEAD"))?;
    head.symbolic_target()
        .ok()
        .flatten()
        .and_then(|target| target.strip_prefix("refs/heads/"))
        .map(str::to_string)
        .ok_or_else(|| "git HEAD is not on a branch".to_string())
}

// commit_all:start
//   purpose: Stage every change of the worktree (additions, edits, removals;
//            .gitignore respected) and commit it when the tree differs from
//            HEAD.
//   input:  dir, author/committer name and email, message
//   output: true when a commit was made
//   sideEffects: writes the index, objects and the current branch
// commit_all:end
pub(crate) fn commit_all(
    dir: &Path,
    name: &str,
    email: &str,
    message: &str,
) -> Result<bool, String> {
    let repo = open(dir)?;
    let mut index = repo.index().map_err(git_error("index"))?;
    index
        .add_all(["*"], IndexAddOption::DEFAULT, None)
        .map_err(git_error("add"))?;
    index.update_all(["*"], None).map_err(git_error("add"))?;
    index.write().map_err(git_error("write index"))?;
    let tree_id = index.write_tree().map_err(git_error("write tree"))?;
    let parent = match repo.head() {
        Ok(head) => Some(head.peel_to_commit().map_err(git_error("read HEAD"))?),
        Err(e) if e.code() == git2::ErrorCode::UnbornBranch => None,
        Err(e) => return Err(git_error("read HEAD")(e)),
    };
    let unchanged = match &parent {
        Some(commit) => commit.tree_id() == tree_id,
        None => index.is_empty(),
    };
    if unchanged {
        return Ok(false);
    }
    let tree = repo.find_tree(tree_id).map_err(git_error("read tree"))?;
    let who = Signature::now(name, email).map_err(git_error("signature"))?;
    let parents: Vec<&git2::Commit> = parent.iter().collect();
    repo.commit(Some("HEAD"), &who, &who, message, &tree, &parents)
        .map_err(git_error("commit"))?;
    Ok(true)
}

// remote_names:start
//   purpose: Configured remotes in name order (the order peers are walked).
//   input:  dir
//   output: names
//   sideEffects: none
// remote_names:end
pub(crate) fn remote_names(dir: &Path) -> Result<Vec<String>, String> {
    let repo = open(dir)?;
    let list = repo.remotes().map_err(git_error("remote list"))?;
    let mut names: Vec<String> = list
        .iter()
        .filter_map(|name| name.ok().flatten().map(str::to_string))
        .collect();
    names.sort();
    Ok(names)
}

// add_remote:start
//   purpose: Register one remote.
//   input:  dir, name, url or path
//   output: Ok(())
//   sideEffects: writes the repository config
// add_remote:end
pub(crate) fn add_remote(dir: &Path, name: &str, url: &str) -> Result<(), String> {
    open(dir)?
        .remote(name, url)
        .map(|_| ())
        .map_err(git_error("remote add"))
}

// remote_url:start
//   purpose: URL of a configured remote, or `remote` itself when it is not the
//            name of one.
//   input:  repository, remote name or URL
//   output: URL
//   sideEffects: none
// remote_url:end
fn remote_url(repo: &Repository, remote: &str) -> String {
    repo.find_remote(remote)
        .ok()
        .and_then(|found| found.url().ok().map(str::to_string))
        .unwrap_or_else(|| remote.to_string())
}

// open_remote:start
//   purpose: A configured remote by name, otherwise an anonymous one for a URL
//            or path. A relative path is taken from the worktree, not from the
//            process's current directory.
//   input:  repository, remote name or URL
//   output: Remote
//   sideEffects: none
// open_remote:end
fn open_remote<'r>(repo: &'r Repository, remote: &str) -> Result<Remote<'r>, String> {
    let url = remote_url(repo, remote);
    if !url.contains("://") && !url.contains(':') && Path::new(&url).is_relative() {
        let base = repo.workdir().unwrap_or_else(|| repo.path());
        let absolute = base.join(&url);
        let absolute = absolute
            .to_str()
            .ok_or_else(|| "git remote path is not UTF-8".to_string())?;
        return repo.remote_anonymous(absolute).map_err(git_error("remote"));
    }
    match repo.find_remote(remote) {
        Ok(found) => Ok(found),
        Err(_) => repo.remote_anonymous(remote).map_err(git_error("remote")),
    }
}

// fetch:start
//   purpose: Bring one branch of a peer into the repository and record it in
//            FETCH_HEAD, the catalog's own fetch record.
//   input:  remote (name, path or URL), branch, repository dir
//   output: Some(peer tip), None when the peer does not carry the branch, Err
//           when the peer cannot be reached
//   sideEffects: objects, FETCH_HEAD and the remote-tracking ref
// fetch:end
pub(crate) fn fetch(remote: &str, branch: &str, cwd: &Path) -> Result<Option<Oid>, String> {
    let repo = open(cwd)?;
    let url = remote_url(&repo, remote);
    if url.starts_with(CARRIER_SCHEME) {
        return fetch_over_carrier(&repo, remote, &url, branch, cwd);
    }
    let wanted = format!("refs/heads/{branch}");
    let mut peer = open_remote(&repo, remote)?;
    peer.fetch(&[wanted.as_str()], None, None)
        .map_err(git_error("fetch"))?;
    let tip = peer
        .list()
        .map_err(git_error("fetch"))?
        .iter()
        .find(|head| head.name() == wanted)
        .map(|head| head.oid());
    Ok(tip)
}

// fetch_over_carrier:start
//   purpose: fetch for an mrgd:// peer: the registered carrier moves the
//            objects, the tracking ref and the fetch record are written here.
//   input:  repository, remote name, url, branch, repository dir
//   output: as fetch
//   sideEffects: as fetch, plus whatever the carrier does on the network
// fetch_over_carrier:end
fn fetch_over_carrier(
    repo: &Repository,
    remote: &str,
    url: &str,
    branch: &str,
    cwd: &Path,
) -> Result<Option<Oid>, String> {
    let carrier = CARRIER
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
        .ok_or_else(|| format!("no in-process transport for {url}"))?;
    let Some(sha) = carrier(cwd, remote, url, branch)? else {
        return Ok(None);
    };
    let tip = Oid::from_str(&sha).map_err(git_error("peer tip"))?;
    repo.find_commit(tip).map_err(git_error("peer tip"))?;
    if repo.find_remote(remote).is_ok() {
        repo.reference(
            &format!("refs/remotes/{remote}/{branch}"),
            tip,
            true,
            "fetch",
        )
        .map_err(git_error("tracking ref"))?;
    }
    let record = repo.path().join("FETCH_HEAD");
    std::fs::write(&record, format!("{tip}\t\tbranch '{branch}' of {url}\n"))
        .map_err(|e| format!("write {}: {e}", record.display()))?;
    Ok(Some(tip))
}

// push:start
//   purpose: Publish the local branch to the same branch of a peer. A refused
//            update (non fast-forward included) is an error.
//   input:  remote (name, path or URL), branch, repository dir
//   output: Ok(()) once the peer holds the branch
//   sideEffects: moves the peer's ref and transfers objects
// push:end
pub(crate) fn push(remote: &str, branch: &str, cwd: &Path) -> Result<(), String> {
    let repo = open(cwd)?;
    let url = remote_url(&repo, remote);
    if url.starts_with(CARRIER_SCHEME) {
        return Err(format!("push to {url} is not supported: the peer fetches"));
    }
    let mut refused: Option<String> = None;
    {
        let mut callbacks = RemoteCallbacks::new();
        callbacks.push_update_reference(|name, status| {
            if let Some(status) = status {
                refused = Some(format!("git push: {name} refused: {status}"));
            }
            Ok(())
        });
        let mut options = PushOptions::new();
        options.remote_callbacks(callbacks);
        let refspec = format!("refs/heads/{branch}:refs/heads/{branch}");
        open_remote(&repo, remote)?
            .push(&[refspec.as_str()], Some(&mut options))
            .map_err(git_error("push"))?;
    }
    refused.map_or(Ok(()), Err)
}

// head_oid:start
//   purpose: Commit HEAD points at.
//   input:  dir
//   output: Oid
//   sideEffects: none
// head_oid:end
pub(crate) fn head_oid(dir: &Path) -> Result<Oid, String> {
    let repo = open(dir)?;
    let commit = repo
        .head()
        .and_then(|head| head.peel_to_commit())
        .map_err(git_error("read HEAD"))?;
    Ok(commit.id())
}

// ahead_behind:start
//   purpose: Commits only on each side of two tips.
//   input:  dir, local tip, peer tip
//   output: (ahead, behind)
//   sideEffects: none
// ahead_behind:end
pub(crate) fn ahead_behind(dir: &Path, local: Oid, theirs: Oid) -> Result<(usize, usize), String> {
    open(dir)?
        .graph_ahead_behind(local, theirs)
        .map_err(git_error("ahead/behind"))
}

// fast_forward:start
//   purpose: Move the current branch and the worktree to `target`, a
//            descendant of HEAD. A local modification that would be overwritten
//            stops the call before anything moves.
//   input:  dir, target commit
//   output: Ok(())
//   sideEffects: updates worktree, index and the current branch
// fast_forward:end
pub(crate) fn fast_forward(dir: &Path, target: Oid) -> Result<(), String> {
    let repo = open(dir)?;
    let commit = repo.find_commit(target).map_err(git_error("fast-forward"))?;
    let mut checkout = CheckoutBuilder::new();
    checkout.safe();
    repo.checkout_tree(commit.as_object(), Some(&mut checkout))
        .map_err(git_error("fast-forward"))?;
    let mut branch = repo
        .head()
        .map_err(git_error("fast-forward"))?;
    branch
        .set_target(target, "merge: fast-forward")
        .map_err(git_error("fast-forward"))?;
    Ok(())
}

// list_refs:start
//   purpose: Branch refs as remote-helper list lines "<sha1> <refname>", in
//            refname order, packed refs included.
//   input:  repo_dir (worktree, any directory below it, or a git dir)
//   output: lines; empty when the repository is unreadable
//   sideEffects: none
// list_refs:end
pub fn list_refs(repo_dir: &Path) -> Vec<String> {
    let Ok(repo) = Repository::discover(repo_dir) else {
        return Vec::new();
    };
    let Ok(references) = repo.references_glob("refs/heads/*") else {
        return Vec::new();
    };
    let mut refs: Vec<(String, Oid)> = references
        .filter_map(Result::ok)
        .filter_map(|reference| {
            let name = reference.name().ok()?.to_string();
            let target = reference.resolve().ok()?.target()?;
            Some((name, target))
        })
        .collect();
    refs.sort();
    refs.into_iter()
        .map(|(name, target)| format!("{target} {name}"))
        .collect()
}

// ref_target:start
//   purpose: Sha1 a full ref name resolves to.
//   input:  git dir or worktree, refname
//   output: Some(hex) when the ref exists
//   sideEffects: none
// ref_target:end
pub fn ref_target(repo_dir: &Path, refname: &str) -> Option<String> {
    let repo = Repository::discover(repo_dir).ok()?;
    repo.refname_to_id(refname).ok().map(|id| id.to_string())
}

// make_bundle:start
//   purpose: Bundle (git bundle v2 wire form) the objects of `want` (HEAD when
//            empty) the peer lacks given the commit it `have`s. An unknown or
//            absent `have` sends the whole history of the ref.
//   input:  repo_dir, optional have sha1, want refname ("refs/heads/main")
//   output: Ok(Some(bytes)) | Ok(None) nothing new | Err
//   sideEffects: none
// make_bundle:end
pub fn make_bundle(
    repo_dir: &Path,
    have: Option<&str>,
    want: &str,
) -> Result<Option<Vec<u8>>, String> {
    let repo = Repository::discover(repo_dir).map_err(git_error("bundle"))?;
    let refname = if want.is_empty() { "HEAD" } else { want };
    let tip = repo
        .revparse_single(refname)
        .and_then(|object| object.peel(ObjectType::Commit))
        .map_err(git_error("bundle want"))?
        .id();
    let have = have
        .and_then(|sha| Oid::from_str(sha).ok())
        .filter(|id| !id.is_zero() && repo.find_commit(*id).is_ok());
    let mut walk = repo.revwalk().map_err(git_error("bundle walk"))?;
    walk.push(tip).map_err(git_error("bundle walk"))?;
    if let Some(have) = have {
        if have == tip
            || repo
                .graph_descendant_of(have, tip)
                .map_err(git_error("bundle walk"))?
        {
            return Ok(None);
        }
        walk.hide(have).map_err(git_error("bundle walk"))?;
    }
    let mut pack = repo.packbuilder().map_err(git_error("bundle pack"))?;
    pack.insert_walk(&mut walk).map_err(git_error("bundle pack"))?;
    let mut buffer = git2::Buf::new();
    pack.write_buf(&mut buffer).map_err(git_error("bundle pack"))?;

    let mut bundle = BUNDLE_HEADER.as_bytes().to_vec();
    if let Some(have) = have {
        bundle.extend_from_slice(format!("-{have}\n").as_bytes());
    }
    bundle.extend_from_slice(format!("{tip} {refname}\n\n").as_bytes());
    bundle.extend_from_slice(&buffer);
    Ok(Some(bundle))
}

// ingest_bundle:start
//   purpose: Move a bundle's objects into the object store of `repo_dir` and
//            verify every expected (sha1, refname) is offered and present: the
//            caller may only report the batch complete after that.
//   input:  repo_dir, bundle bytes, expected pairs
//   output: Ok when all objects exist locally
//   sideEffects: writes a pack into the object store
// ingest_bundle:end
pub fn ingest_bundle(
    repo_dir: &Path,
    data: &[u8],
    pairs: &[(String, String)],
) -> Result<(), String> {
    let repo = Repository::discover(repo_dir).map_err(git_error("bundle ingest"))?;
    let mut rest = data
        .strip_prefix(BUNDLE_HEADER.as_bytes())
        .ok_or("bundle: not a v2 git bundle")?;
    let mut offered: Vec<String> = Vec::new();
    loop {
        let end = rest
            .iter()
            .position(|byte| *byte == b'\n')
            .ok_or("bundle: truncated header")?;
        let line = std::str::from_utf8(&rest[..end]).map_err(|_| "bundle: header is not UTF-8")?;
        rest = &rest[end + 1..];
        if line.is_empty() {
            break;
        }
        if let Some(needed) = line.strip_prefix('-') {
            let sha = needed.split(' ').next().unwrap_or(needed);
            let id = Oid::from_str(sha).map_err(git_error("bundle prerequisite"))?;
            repo.find_commit(id)
                .map_err(git_error("bundle prerequisite"))?;
        } else if let Some((_, name)) = line.split_once(' ') {
            offered.push(name.to_string());
        }
    }
    if let Some((_, name)) = pairs.iter().find(|(_, name)| !offered.contains(name)) {
        return Err(format!("bundle does not carry {name}"));
    }
    let odb = repo.odb().map_err(git_error("bundle ingest"))?;
    {
        let mut writer = odb.packwriter().map_err(git_error("bundle ingest"))?;
        writer
            .write_all(rest)
            .map_err(|e| format!("bundle ingest: {e}"))?;
        writer.commit().map_err(git_error("bundle ingest"))?;
    }
    odb.refresh().map_err(git_error("bundle ingest"))?;
    for (sha, _) in pairs {
        let id = Oid::from_str(sha).map_err(git_error("bundle ingest"))?;
        if !odb.exists(id) {
            return Err(format!("object {sha} missing after bundle ingest"));
        }
    }
    Ok(())
}

/// Repository fixtures for the tests of this crate, built on the same library.
#[cfg(test)]
pub(crate) mod fixtures {
    use super::*;

    pub(crate) fn path_str(path: &Path) -> &str {
        path.to_str().expect("UTF-8 temp path")
    }

    pub(crate) fn clone(url: &Path, into: &Path) {
        let repo = Repository::clone(path_str(url), into).expect("clone");
        // The library names the unborn branch of an empty clone after its own
        // default; take the source's.
        if repo.is_empty().expect("is_empty") {
            let branch = head_branch(url).expect("source HEAD");
            repo.set_head(&format!("refs/heads/{branch}")).expect("set HEAD");
        }
    }

    pub(crate) fn commit(dir: &Path, who: &str, message: &str) {
        assert!(
            commit_all(dir, who, &format!("{who}@example.com"), message).expect("commit"),
            "nothing to commit in {}",
            dir.display()
        );
    }

    pub(crate) fn set_url(dir: &Path, name: &str, url: &str) {
        open(dir).unwrap().remote_set_url(name, url).expect("set-url");
    }

    pub(crate) fn remove_remote(dir: &Path, name: &str) {
        open(dir).unwrap().remote_delete(name).expect("remote remove");
    }

    pub(crate) fn url_of(dir: &Path, name: &str) -> String {
        remote_url(&open(dir).unwrap(), name)
    }

    /// Text of `<rev>:<path>`.
    pub(crate) fn show(dir: &Path, spec: &str) -> String {
        let repo = open(dir).unwrap();
        let object = repo.revparse_single(spec).expect("revparse");
        let blob = object.peel_to_blob().expect("blob");
        let text = String::from_utf8_lossy(blob.content()).into_owned();
        text
    }

    pub(crate) fn tracked(dir: &Path) -> Vec<String> {
        let repo = open(dir).unwrap();
        let index = repo.index().expect("index");
        let paths = index
            .iter()
            .map(|entry| String::from_utf8_lossy(&entry.path).into_owned())
            .collect();
        paths
    }

    pub(crate) fn commit_count(dir: &Path) -> usize {
        let repo = open(dir).unwrap();
        let mut walk = repo.revwalk().expect("revwalk");
        walk.push_head().expect("HEAD");
        walk.count()
    }
}

#[cfg(test)]
mod loopback_bare_tests {
    use super::fixtures::*;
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

    // hub_git_test_roundtrip:start
    //   purpose: Fetch/push over TWO local bare remotes and loopback
    //            worktrees: commit on the A worktree, push to bare A and bare
    //            B, clone/fetch from both, file content arrives.
    //   input:   none (builds temp repositories under std::env::temp_dir)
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

        init_bare(&bare_a, "main").unwrap();
        init_bare(&bare_b, "main").unwrap();
        clone(&bare_a, &wa);

        let cards = wa.join("cards");
        std::fs::create_dir_all(&cards).unwrap();
        std::fs::write(cards.join("p.json"), br#"{"kind":"card","id":"p","v":1}"#).unwrap();
        commit(&wa, "node", "hub card p");

        push(path_str(&bare_a), "main", &wa).expect("push to bare A");
        push(path_str(&bare_b), "main", &wa).expect("push to bare B");

        clone(&bare_a, &wb);
        let got_wb = std::fs::read_to_string(wb.join("cards/p.json")).expect("synced file");
        assert!(got_wb.contains("\"id\":\"p\""), "unexpected A->wb content: {got_wb}");

        clone(&bare_b, &wc);
        let got_wc = std::fs::read_to_string(wc.join("cards/p.json")).expect("synced file");
        assert!(got_wc.contains("\"v\":1"), "unexpected B->wc content: {got_wc}");
        let tip = fetch(path_str(&bare_b), "main", &wb).expect("fetch from a local bare path");
        assert_eq!(tip, Some(head_oid(&wa).unwrap()));
        assert_eq!(fetch(path_str(&bare_b), "absent", &wb), Ok(None));

        // A non fast-forward publish is refused.
        std::fs::write(wc.join("cards/q.json"), "q").unwrap();
        commit(&wc, "other", "diverge");
        std::fs::write(wa.join("cards/r.json"), "r").unwrap();
        commit(&wa, "node", "advance");
        push(path_str(&bare_b), "main", &wa).expect("fast-forward push");
        assert!(push(path_str(&bare_b), "main", &wc).is_err());

        let _ = std::fs::remove_dir_all(&root);
    }

    // bundle_roundtrip:start
    //   purpose: The mrgd:// wire form: a full bundle and an incremental one
    //            move the commits into another repository; an up-to-date peer
    //            gets nothing; an unknown have sends everything.
    //   input:   none (temp repositories)
    //   output:  assertions on the objects of the receiving repository
    //   sideEffects: creates local git repos/files in a temp dir only
    // bundle_roundtrip:end
    #[test]
    fn bundle_moves_full_and_incremental_history() {
        let root = tmp("bundle");
        let source = root.join("source");
        let sink = root.join("sink.git");
        std::fs::create_dir_all(&source).unwrap();
        init(&source).unwrap();
        let branch = head_branch(&source).unwrap();
        let refname = format!("refs/heads/{branch}");
        init_bare(&sink, &branch).unwrap();

        std::fs::write(source.join("a"), "one\n".repeat(200)).unwrap();
        commit(&source, "node", "one");
        let first = head_oid(&source).unwrap().to_string();
        assert_eq!(list_refs(&source), vec![format!("{first} {refname}")]);

        let full = make_bundle(&source, None, &refname).unwrap().expect("full");
        let pairs = vec![(first.clone(), refname.clone())];
        ingest_bundle(&sink, &full, &pairs).unwrap();
        assert!(make_bundle(&source, Some(&first), &refname).unwrap().is_none());

        std::fs::write(source.join("a"), "one\n".repeat(200) + "two\n").unwrap();
        commit(&source, "node", "two");
        let second = head_oid(&source).unwrap().to_string();
        let step = make_bundle(&source, Some(&first), &refname)
            .unwrap()
            .expect("incremental");
        let pairs = vec![(second.clone(), refname.clone())];
        ingest_bundle(&sink, &step, &pairs).unwrap();
        assert!(open(&sink)
            .unwrap()
            .find_commit(Oid::from_str(&second).unwrap())
            .is_ok());

        let unknown = "1".repeat(40);
        let again = make_bundle(&source, Some(&unknown), &refname).unwrap().expect("full");
        let fresh = root.join("fresh.git");
        init_bare(&fresh, &branch).unwrap();
        ingest_bundle(&fresh, &again, &pairs).unwrap();
        // The incremental bundle alone lacks its prerequisite.
        let empty = root.join("empty.git");
        init_bare(&empty, &branch).unwrap();
        assert!(ingest_bundle(&empty, &step, &pairs).is_err());

        let _ = std::fs::remove_dir_all(&root);
    }
}
// hub_git_sync:end
