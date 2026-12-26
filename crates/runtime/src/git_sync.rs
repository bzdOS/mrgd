// START_AI_HEADER
// MODULE: crates/runtime/src/git_sync.rs
// PURPOSE: The node's git layer, linked in process (libgit2): repository
//          bootstrap, staging and commit, remotes, fetch/push to a peer,
//          ahead/behind, fast-forward, three-way merge, the object bundle that
//          carries commits over the mrgd:// transport, and the raw object packs
//          of the node-to-node transfer (mrgd-node://). No external program is run, so
//          the same code works inside a sandboxed or mobile application.
// DEPENDENCIES: git2 (vendored libgit2 built without TLS and SSH: the network
//          is the node's business, and ssh:// comes from hub_sync::ssh), std.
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
use mrgd_core::sync::RwLock;
use std::sync::Arc;

use git2::{
    build::CheckoutBuilder, IndexAddOption, ObjectType, Oid, PushOptions, Remote, RemoteCallbacks,
    Repository, RepositoryInitOptions, Signature,
};

const BUNDLE_HEADER: &str = "# v2 git bundle\n";
const CARRIER_SCHEME: &str = "mrgd://";
pub(crate) const NODE_SCHEME: &str = "mrgd-node://";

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
//   sideEffects: the first time, writes core.symlinks into the repository's
//            own configuration
// open:end
pub(crate) fn open(dir: &Path) -> Result<Repository, String> {
    let repo = Repository::open(dir)
        .map_err(|e| format!("git open {}: {}", dir.display(), e.message()))?;
    no_links(&repo)?;
    Ok(repo)
}

// no_links:start
//   purpose: Make every checkout of this repository write a symbolic link as a
//            plain file holding its target: what others push never becomes a
//            link on this device. Set before the handle is used, libgit2 keeps
//            what it has read.
//   input:  repository just opened or created
//   output: Ok, or why the setting could not be written
//   sideEffects: writes .git/config unless it says so already or is sealed
// no_links:end
pub(crate) fn no_links(repo: &Repository) -> Result<(), String> {
    if repo.is_bare() || crate::hub_write::is_sealed(repo.path()) {
        return Ok(());
    }
    let mut config = repo.config().map_err(git_error("config"))?;
    let local = config
        .open_level(git2::ConfigLevel::Local)
        .and_then(|local| local.get_bool("core.symlinks"));
    if matches!(local, Ok(false)) {
        return Ok(());
    }
    config
        .set_bool("core.symlinks", false)
        .map_err(git_error("config core.symlinks"))
}

// init:start
//   purpose: Create a worktree repository at `dir` (branch name from the
//            library's configured default).
//   input:  dir
//   output: Ok(())
//   sideEffects: writes dir/.git
// init:end
pub(crate) fn init(dir: &Path) -> Result<(), String> {
    crate::hub_write::check(dir).map_err(|e| e.to_string())?;
    let repo = Repository::init(dir).map_err(git_error("init"))?;
    no_links(&repo)
}

// init_bare:start
//   purpose: Create a bare repository with HEAD on `branch`.
//   input:  dir, branch
//   output: Ok(())
//   sideEffects: creates dir and its parents
// init_bare:end
pub(crate) fn init_bare(dir: &Path, branch: &str) -> Result<(), String> {
    crate::hub_write::check(dir).map_err(|e| e.to_string())?;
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
    let head = repo
        .find_reference("HEAD")
        .map_err(git_error("read HEAD"))?;
    head.symbolic_target()
        .ok()
        .flatten()
        .and_then(|target| target.strip_prefix("refs/heads/"))
        .map(str::to_string)
        .ok_or_else(|| "git HEAD is not on a branch".to_string())
}

// CONTRACT: `open` for a caller that is about to write the repository.
pub(crate) fn open_to_write(dir: &Path) -> Result<Repository, String> {
    crate::hub_write::check(dir).map_err(|e| e.to_string())?;
    open(dir)
}

// refresh_index:start
//   purpose: Bring the stat facts in the index up to the files, so that a later
//            comparison reads no file whose content has not changed. Such a
//            file is read once here: one whose times moved under it, and one
//            written so close to the index that git cannot tell (racy).
//   input:  dir
//   output: Ok; nothing is staged, a changed file stays changed
//   sideEffects: writes the index when a stat fact in it was out of date
// refresh_index:end
pub(crate) fn refresh_index(dir: &Path) -> Result<(), String> {
    let repo = open_to_write(dir)?;
    let _writing = crate::hub_sync::recover::writing(&repo)?;
    let mut options = git2::StatusOptions::new();
    options.include_untracked(false).update_index(true);
    repo.statuses(Some(&mut options))
        .map_err(git_error("refresh index"))?;
    Ok(())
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
    let repo = open_to_write(dir)?;
    let _writing = crate::hub_sync::recover::writing(&repo)?;
    crate::hub_sync::recover::settle(&repo)?;
    let mut index = repo.index().map_err(git_error("index"))?;
    // A file still being written, or left by a killed writer, is not a record.
    let mut skip = |path: &Path, _: &[u8]| {
        let name = path.to_string_lossy();
        i32::from(name.ends_with(crate::hub_write::TMP_SUFFIX))
    };
    index
        .add_all(["*"], IndexAddOption::DEFAULT, Some(&mut skip))
        .map_err(git_error("add"))?;
    index.update_all(["*"], None).map_err(git_error("add"))?;
    leave_torn_lines(&mut index, dir)?;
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

// leave_torn_lines:start
//   purpose: A log whose last line was cut off (a writer killed or out of disk)
//            is not sent with the stub. A stub that has lain for a while is
//            removed from the file, a fresh one only from what is committed.
//   input:  index with everything staged, worktree
//   output: Ok
//   sideEffects: rewrites index entries; truncates a stale stub
// leave_torn_lines:end
fn leave_torn_lines(index: &mut git2::Index, dir: &Path) -> Result<(), String> {
    const STALE: std::time::Duration = std::time::Duration::from_secs(2);
    let logs: Vec<git2::IndexEntry> = index
        .iter()
        .filter(|entry| entry.path.ends_with(b".jsonl"))
        .collect();
    for entry in logs {
        let path = dir.join(String::from_utf8_lossy(&entry.path).as_ref());
        if !ends_open(&path) {
            continue;
        }
        let at = |e: std::io::Error| format!("git add: {}: {e}", path.display());
        let content = crate::hub_write::read(&path).map_err(at)?;
        let whole = content.iter().rposition(|b| *b == b'\n').map_or(0, |i| i + 1);
        let tail = &content[whole..];
        if tail.is_empty() || serde_json::from_slice::<serde::de::IgnoredAny>(tail).is_ok() {
            continue;
        }
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .map_err(at)?;
        let now = file.metadata().map_err(at)?;
        let age = now.modified().ok().and_then(|when| when.elapsed().ok());
        if now.len() == content.len() as u64 && age.is_some_and(|age| age > STALE) {
            file.set_len(whole as u64).map_err(at)?;
        }
        index
            .add_frombuffer(&entry, &content[..whole])
            .map_err(git_error("add"))?;
    }
    Ok(())
}

// CONTRACT: Whether a file has content that does not end in a newline.
fn ends_open(path: &Path) -> bool {
    use std::io::{Read as _, Seek as _, SeekFrom};
    let mut last = [b'\n'];
    let read = crate::hub_write::open(path).and_then(|mut file| {
        file.seek(SeekFrom::End(-1))?;
        file.read_exact(&mut last)
    });
    read.is_ok() && last != [b'\n']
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
    let repo = open_to_write(dir)?;
    let _writing = crate::hub_sync::recover::writing(&repo)?;
    repo.remote(name, url)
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

// CONTRACT: Every name in the tree of `id` (a commit or a tree) is an ordinary
// file name. Asked of anything received, before a file is written or removed.
pub(crate) fn check_names(repo: &Repository, id: Oid) -> Result<(), String> {
    let tree = repo
        .find_object(id, None)
        .and_then(|object| object.peel_to_tree())
        .map_err(git_error("tree"))?;
    let mut refused = None;
    let walked = tree.walk(git2::TreeWalkMode::PreOrder, |dir, entry| {
        if entry.name().is_ok_and(crate::hub_write::safe_name) {
            return git2::TreeWalkResult::Ok;
        }
        let name = String::from_utf8_lossy(entry.name_bytes());
        refused = Some(format!("{dir}{name}"));
        git2::TreeWalkResult::Abort
    });
    match refused {
        Some(path) => Err(format!("hub: the repository is refused, it holds an unsafe file name: {path:?}")),
        None => walked.map_err(git_error("tree")),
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
    let tip = fetch_tip(remote, branch, cwd)?;
    if let Some(tip) = tip {
        check_names(&open(cwd)?, tip)?;
    }
    Ok(tip)
}

fn fetch_tip(remote: &str, branch: &str, cwd: &Path) -> Result<Option<Oid>, String> {
    let repo = open_to_write(cwd)?;
    let _writing = crate::hub_sync::recover::writing(&repo)?;
    let url = remote_url(&repo, remote);
    if url.starts_with(NODE_SCHEME) {
        #[cfg(feature = "carrier")]
        return Ok(crate::hub_sync::peer::fetch(cwd, remote, branch)?);
        #[cfg(not(feature = "carrier"))]
        return Err(format!("this build carries no transport for {url}"));
    }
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
    crate::hub_write::write(&record, format!("{tip}\t\tbranch '{branch}' of {url}\n"))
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
    let repo = open_to_write(cwd)?;
    let _writing = crate::hub_sync::recover::writing(&repo)?;
    let url = remote_url(&repo, remote);
    if url.starts_with(NODE_SCHEME) {
        #[cfg(feature = "carrier")]
        return Ok(crate::hub_sync::peer::push(cwd, remote, branch)?);
        #[cfg(not(feature = "carrier"))]
        return Err(format!("this build carries no transport for {url}"));
    }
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

// checkout_safely:start
//   purpose: A safe checkout of `target` over HEAD that also moves past links.
//            A link is on disk as a plain file, which libgit2 takes for a local
//            change of the link's kind and refuses to update: such a file, when
//            it still holds what HEAD says, is removed and written apart.
//   input:  repository, the commit or tree to take
//   output: Ok, or the library's refusal for any other local change
//   sideEffects: the worktree and the index
// checkout_safely:end
pub(crate) fn checkout_safely(repo: &Repository, target: &git2::Object<'_>) -> Result<(), git2::Error> {
    check_names(repo, target.id()).map_err(|why| git2::Error::from_str(&why))?;
    let mut checkout = CheckoutBuilder::new();
    checkout.safe();
    let (Some(root), Ok(head)) = (repo.workdir(), repo.head().and_then(|h| h.peel_to_tree()))
    else {
        return repo.checkout_tree(target, Some(&mut checkout));
    };
    let tree = target.peel_to_tree()?;
    let diff = repo.diff_tree_to_tree(Some(&head), Some(&tree), None)?;
    let (mut links, mut rest) = (Vec::new(), Vec::new());
    for delta in diff.deltas() {
        let old = delta.old_file();
        let Some(path) = old.path().or_else(|| delta.new_file().path()) else {
            continue;
        };
        let file = root.join(path);
        let held = old.mode() == git2::FileMode::Link
            && std::fs::symlink_metadata(&file).is_ok_and(|m| m.is_file())
            && Oid::hash_file(ObjectType::Blob, &file).is_ok_and(|id| id == old.id());
        if held {
            links.push((path, file));
        } else {
            rest.push(path);
        }
    }
    if links.is_empty() {
        return repo.checkout_tree(target, Some(&mut checkout));
    }
    let failed = |file: &Path, e: std::io::Error| {
        git2::Error::from_str(&format!("{}: {e}", file.display()))
    };
    for (_, file) in &links {
        std::fs::remove_file(file).map_err(|e| failed(file, e))?;
    }
    // An empty path list would mean every path.
    if !rest.is_empty() {
        checkout.disable_pathspec_match(true);
        for path in rest {
            checkout.path(path);
        }
        repo.checkout_tree(target, Some(&mut checkout))?;
    }
    // libgit2 does not write a path whose kind changes and whose file is gone:
    // these are written here, at paths it had checked out itself.
    let mut index = repo.index()?;
    index.read(true)?;
    for (path, file) in &links {
        index.remove_path(path)?;
        let Ok(entry) = tree.get_path(path) else {
            continue;
        };
        if entry.kind() != Some(ObjectType::Blob) {
            continue;
        }
        let blob = repo.find_blob(entry.id())?;
        std::fs::write(file, blob.content()).map_err(|e| failed(file, e))?;
        index.add(&git2::IndexEntry {
            ctime: git2::IndexTime::new(0, 0),
            mtime: git2::IndexTime::new(0, 0),
            dev: 0,
            ino: 0,
            mode: entry.filemode() as u32,
            uid: 0,
            gid: 0,
            file_size: blob.size() as u32,
            id: entry.id(),
            flags: 0,
            flags_extended: 0,
            path: path.as_os_str().as_encoded_bytes().to_vec(),
        })?;
    }
    index.write()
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
    let repo = open_to_write(dir)?;
    check_names(&repo, target)?;
    let _writing = crate::hub_sync::recover::writing(&repo)?;
    crate::hub_sync::recover::settle(&repo)?;
    let commit = repo
        .find_commit(target)
        .map_err(git_error("fast-forward"))?;
    crate::hub_sync::recover::checkout_marked(&repo, commit.tree_id(), || {
        checkout_safely(&repo, commit.as_object())
            .map_err(git_error("fast-forward"))?;
        let mut branch = repo.head().map_err(git_error("fast-forward"))?;
        branch
            .set_target(target, "merge: fast-forward")
            .map_err(git_error("fast-forward"))?;
        Ok(())
    })
}

// merge:start
//   purpose: Three-way merge of `theirs` into the checked-out branch, committed
//            as a merge and checked out. A path both sides changed is settled
//            without stopping the sync: an appended log (*.jsonl) gets the
//            lines of both, anything else takes the peer's version.
//   input:  dir (worktree with everything committed), the peer's tip,
//           committer; `apart` for a history too short to find a base: the
//           peer's tip taken last and what this node sent since. A file only
//           this node writes (its name carries the node's) then keeps this
//           side's content, and the commit leaves out what was never sent: the
//           push carries the changes and nothing the other side already has.
//           With nothing left to bring, the branch just takes the peer's tip.
//   output: paths where the peer's version replaced a local change; the local
//           version stays in the first parent of the merge commit
//   sideEffects: writes objects, moves the branch, updates the worktree
// merge:end
pub(crate) fn merge(
    dir: &Path,
    theirs: Oid,
    apart: Option<(Oid, Option<Oid>)>,
    name: &str,
    email: &str,
) -> Result<Vec<String>, String> {
    let repo = open_to_write(dir)?;
    check_names(&repo, theirs)?;
    let _writing = crate::hub_sync::recover::writing(&repo)?;
    crate::hub_sync::recover::settle(&repo)?;
    let ours = repo
        .head()
        .and_then(|head| head.peel_to_commit())
        .map_err(git_error("merge"))?;
    let theirs = repo.find_commit(theirs).map_err(git_error("merge"))?;
    let mut index = match apart {
        Some((base, _)) => {
            let base = repo.find_commit(base).map_err(git_error("merge"))?;
            repo.merge_trees(
                &base.tree().map_err(git_error("merge"))?,
                &ours.tree().map_err(git_error("merge"))?,
                &theirs.tree().map_err(git_error("merge"))?,
                None,
            )
        }
        None => repo.merge_commits(&ours, &theirs, None),
    }
    .map_err(git_error("merge"))?;
    let mut lost = Vec::new();
    if index.has_conflicts() {
        let conflicts = index
            .conflicts()
            .and_then(|all| all.collect::<Result<Vec<_>, _>>())
            .map_err(git_error("merge conflicts"))?;
        for conflict in conflicts {
            let sides = [&conflict.ancestor, &conflict.our, &conflict.their];
            let paths: Vec<String> = sides
                .iter()
                .filter_map(|side| side.as_ref())
                .map(|entry| String::from_utf8_lossy(&entry.path).into_owned())
                .collect();
            for path in &paths {
                index
                    .remove_path(Path::new(path))
                    .map_err(git_error("merge resolve"))?;
            }
            let Some(path) = paths.first() else { continue };
            let read = |entry: &git2::IndexEntry| -> Result<Vec<u8>, String> {
                repo.find_blob(entry.id)
                    .map(|blob| blob.content().to_vec())
                    .map_err(git_error("merge read"))
            };
            let own = apart.is_some()
                && [format!(".{name}."), format!(".{name}-")]
                    .iter()
                    .any(|mark| path.contains(mark));
            let resolved = match (conflict.our, conflict.their) {
                (Some(mine), Some(mut peer)) if path.ends_with(".jsonl") => {
                    let base = conflict.ancestor.as_ref().map(&read).transpose()?;
                    let joined =
                        union_lines(&base.unwrap_or_default(), &read(&mine)?, &read(&peer)?);
                    peer.id = repo.blob(&joined).map_err(git_error("merge write"))?;
                    Some(peer)
                }
                // A log one side removed (moved into its month) keeps what the
                // other side added since, and nothing that was moved.
                (Some(mut mine), None) if path.ends_with(".jsonl") => {
                    let base = conflict.ancestor.as_ref().map(&read).transpose()?;
                    let added = union_lines(&base.unwrap_or_default(), &read(&mine)?, b"");
                    mine.id = repo.blob(&added).map_err(git_error("merge write"))?;
                    (!added.is_empty()).then_some(mine)
                }
                (Some(mine), _) if own => Some(mine),
                (mine, peer) => {
                    if mine.is_some() {
                        lost.push(path.clone());
                    }
                    peer
                }
            };
            if let Some(mut entry) = resolved {
                // Stage 0: the resolved entry is no longer one side of a conflict.
                entry.flags &= !0x3000;
                index.add(&entry).map_err(git_error("merge resolve"))?;
            }
        }
    }
    let tree_id = index
        .write_tree_to(&repo)
        .map_err(git_error("merge tree"))?;
    let tree = repo.find_tree(tree_id).map_err(git_error("merge tree"))?;
    let who = Signature::now(name, email).map_err(git_error("signature"))?;
    // Without history the commits made here since the last push are dropped,
    // unless one of their versions lost and has to stay findable.
    let short = apart.is_some() && lost.is_empty();
    let sent = match apart.and_then(|(_, sent)| sent).filter(|_| short) {
        Some(sent) => repo.find_commit(sent).ok().filter(|s| s.id() != theirs.id()),
        None => None,
    };
    let nothing_new = short && tree_id == theirs.tree_id();
    let parents: Vec<&git2::Commit<'_>> = match (short, &sent) {
        (false, _) => vec![&ours, &theirs],
        (true, Some(sent)) => vec![sent, &theirs],
        (true, None) => vec![&theirs],
    };
    crate::hub_sync::recover::checkout_marked(&repo, tree_id, || {
        checkout_safely(&repo, tree.as_object())
            .map_err(git_error("merge checkout"))?;
        let made = match nothing_new {
            true => theirs.id(),
            false => repo
                .commit(
                    None,
                    &who,
                    &who,
                    "merge: fleet hub into this node\n",
                    &tree,
                    &parents,
                )
                .map_err(git_error("merge commit"))?,
        };
        let mut branch = repo.head().map_err(git_error("merge commit"))?;
        branch
            .set_target(made, "merge")
            .map_err(git_error("merge commit"))
    })?;
    Ok(lost)
}

// union_lines:start
//   purpose: Both sides of an appended log: the peer's content, then every line
//            this side added that the peer does not have.
//   input:  ancestor, ours, theirs
//   output: joined content
//   sideEffects: none
// union_lines:end
fn union_lines(ancestor: &[u8], ours: &[u8], theirs: &[u8]) -> Vec<u8> {
    let lines = |data| <[u8]>::split(data, |byte| *byte == b'\n').filter(|line| !line.is_empty());
    let known: std::collections::HashSet<&[u8]> = lines(ancestor).chain(lines(theirs)).collect();
    let mut out = theirs.to_vec();
    if !out.is_empty() && !out.ends_with(b"\n") {
        out.push(b'\n');
    }
    for line in lines(ours).filter(|line| !known.contains(line)) {
        out.extend_from_slice(line);
        out.push(b'\n');
    }
    out
}

/// Objects one side sends the other: the branch tip and the pack that brings it.
#[cfg(feature = "carrier")]
pub(crate) struct Pack {
    pub branch: String,
    pub tip: Oid,
    pub data: Vec<u8>,
    /// Sent commits whose parents are not sent: the receiver's history ends there.
    pub boundary: Vec<Oid>,
}

// pack_since:start
//   purpose: Pack what a node lacks. With no `have`: the tip commit and its tree
//            only (a shallow first load). With `have`: the commits since the
//            first of them, without the objects they already reach. Only reads.
//   input:  repository (worktree or bare), branch ("" = HEAD's), commits the
//           receiver holds
//   output: None when the receiver is current
//   sideEffects: none
// pack_since:end
#[cfg(feature = "carrier")]
pub(crate) fn pack_since(dir: &Path, branch: &str, have: &[Oid]) -> Result<Option<Pack>, String> {
    let mut data = Vec::new();
    let built = pack_into(dir, branch, have, None, &mut data)?;
    Ok(built.map(|pack| Pack { data, ..pack }))
}

// pack_into:start
//   purpose: pack_since, the pack written out as it is made instead of gathered
//            in memory.
//   input:  repository, branch ("" = the head's), commits held, a config file
//           bounding the memory of the build (kept out of the repository's own
//           config), where to write
//   output: the pack without its data, or None when the tip is held
//   sideEffects: writes to `out`
// pack_into:end
#[cfg(feature = "carrier")]
pub(crate) fn pack_into(
    dir: &Path,
    branch: &str,
    have: &[Oid],
    limits: Option<&Path>,
    out: &mut dyn Write,
) -> Result<Option<Pack>, String> {
    let repo = open(dir)?;
    let branch = if branch.is_empty() {
        head_branch(dir)?
    } else {
        branch.to_string()
    };
    let tip = repo
        .refname_to_id(&format!("refs/heads/{branch}"))
        .map_err(git_error("pack"))?;
    if have.contains(&tip) {
        return Ok(None);
    }
    if let Some(limits) = limits {
        repo.config()
            .and_then(|mut config| config.add_file(limits, git2::ConfigLevel::App, false))
            .map_err(git_error("pack"))?;
    }
    let mut builder = repo.packbuilder().map_err(git_error("pack"))?;
    // Every thread holds a delta window and an allocator arena of its own.
    builder.set_threads(1);
    let mut boundary = Vec::new();
    if have.is_empty() {
        builder.insert_commit(tip).map_err(git_error("pack"))?;
        boundary.push(tip);
    } else {
        let mut walk = repo.revwalk().map_err(git_error("pack"))?;
        walk.push(tip).map_err(git_error("pack"))?;
        for id in have {
            walk.hide(*id).map_err(git_error(
                "pack: the peer holds a commit this repository lacks",
            ))?;
        }
        let sent = walk
            .collect::<Result<std::collections::HashSet<Oid>, _>>()
            .map_err(git_error("pack"))?;
        for id in &sent {
            let commit = repo.find_commit(*id).map_err(git_error("pack"))?;
            if commit
                .parent_ids()
                .any(|parent| !sent.contains(&parent) && !have.contains(&parent))
            {
                boundary.push(*id);
            }
        }
        let mut walk = repo.revwalk().map_err(git_error("pack"))?;
        walk.push(tip).map_err(git_error("pack"))?;
        for id in have {
            walk.hide(*id).map_err(git_error("pack"))?;
        }
        builder.insert_walk(&mut walk).map_err(git_error("pack"))?;
    }
    let mut failed = None;
    let written = builder.foreach(|chunk| match out.write_all(chunk) {
        Ok(()) => true,
        Err(e) => {
            failed = Some(e);
            false
        }
    });
    if let Some(e) = failed {
        return Err(format!("pack: {e}"));
    }
    written.map_err(git_error("pack"))?;
    Ok(Some(Pack {
        branch,
        tip,
        data: Vec::new(),
        boundary,
    }))
}

// store_pack:start
//   purpose: Put a received pack into the object store and record where the
//            history it brought ends, then check that the tip is there.
//   input:  repository, pack bytes, expected tip, boundary commits
//   output: Ok when the tip commit and its tree are readable
//   sideEffects: writes a pack and, for a boundary, the shallow file
// store_pack:end
#[cfg(feature = "carrier")]
pub(crate) fn store_pack(
    dir: &Path,
    data: &[u8],
    tip: Oid,
    boundary: &[Oid],
) -> Result<(), String> {
    index_pack(dir, |out| {
        out.write_all(data).map_err(|e| format!("store pack: {e}"))
    })?;
    end_history(dir, tip, boundary)
}

// index_pack:start
//   purpose: Index a pack while it is being produced, so that it is never held
//            whole in memory.
//   input:  repository, the producer writing the pack
//   output: what the producer returned; the pack is kept only when it wrote one
//           and succeeded
//   sideEffects: writes a pack into the object store
// index_pack:end
#[cfg(feature = "carrier")]
pub(crate) fn index_pack<T>(
    dir: &Path,
    fill: impl FnOnce(&mut dyn Write) -> Result<T, String>,
) -> Result<T, String> {
    struct Counted<'a>(&'a mut dyn Write, u64);
    impl Write for Counted<'_> {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            let n = self.0.write(bytes)?;
            self.1 += n as u64;
            Ok(n)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            self.0.flush()
        }
    }
    let repo = open_to_write(dir)?;
    let odb = repo.odb().map_err(git_error("store pack"))?;
    let mut writer = odb.packwriter().map_err(git_error("store pack"))?;
    let (value, written) = {
        let mut counted = Counted(&mut writer, 0);
        let value = fill(&mut counted)?;
        (value, counted.1)
    };
    if written > 0 {
        writer.commit().map_err(git_error("store pack"))?;
    }
    Ok(value)
}

// end_history:start
//   purpose: Record where the history of a received pack ends and check that the
//            tip is there.
//   input:  repository, expected tip, boundary commits
//   output: Ok when the tip commit and its tree are readable
//   sideEffects: writes the shallow file for a boundary
// end_history:end
#[cfg(feature = "carrier")]
pub(crate) fn end_history(dir: &Path, tip: Oid, boundary: &[Oid]) -> Result<(), String> {
    let repo = open_to_write(dir)?;
    let _writing = crate::hub_sync::recover::writing(&repo)?;
    let git_dir = repo.path().to_path_buf();
    if !boundary.is_empty() {
        let path = git_dir.join("shallow");
        let mut ends = crate::hub_write::read_to_string(&path).unwrap_or_default();
        for id in boundary {
            let line = format!("{id}\n");
            if !ends.contains(&line) {
                ends.push_str(&line);
            }
        }
        crate::hub_write::write(&path, ends).map_err(|e| format!("write {}: {e}", path.display()))?;
    }
    let repo = open(dir)?;
    repo.find_commit(tip)
        .and_then(|commit| {
            commit.tree()?;
            for parent in commit.parent_ids() {
                repo.find_commit(parent)?;
            }
            Ok(())
        })
        .map_err(git_error("store pack"))
}

// set_ref:start
//   purpose: Point a ref at a commit.
//   sideEffects: writes the ref
// set_ref:end
// read_ref_file:start
//   purpose: One file of the commit a ref points at (how the hub side leaves a
//            note in a mailbox).
//   input:  repository, ref name, path in that commit
//   output: bytes, or None without the ref or the file
//   sideEffects: none
// read_ref_file:end
#[cfg(feature = "carrier")]
pub(crate) fn read_ref_file(dir: &Path, name: &str, path: &str) -> Result<Option<Vec<u8>>, String> {
    let repo = open(dir)?;
    let reference = match repo.find_reference(name) {
        Ok(reference) => reference,
        Err(e) if e.code() == git2::ErrorCode::NotFound => return Ok(None),
        Err(e) => return Err(git_error("git ref")(e)),
    };
    let tree = reference.peel_to_tree().map_err(git_error("git ref"))?;
    let Ok(entry) = tree.get_path(Path::new(path)) else {
        return Ok(None);
    };
    let blob = repo.find_blob(entry.id()).map_err(git_error("git ref"))?;
    Ok(Some(blob.content().to_vec()))
}

#[cfg(feature = "carrier")]
pub(crate) fn set_ref(dir: &Path, name: &str, target: Oid) -> Result<(), String> {
    let repo = open_to_write(dir)?;
    let _writing = crate::hub_sync::recover::writing(&repo)?;
    repo.reference(name, target, true, "mrgd")
        .map(|_| ())
        .map_err(git_error("set ref"))
}

// init_mailbox:start
//   purpose: A bare repository that receives other nodes' commits and reads the
//            hub's objects through an alternate, so the hub is never written.
//   input:  mailbox directory, the hub repository
//   output: Ok once it exists
//   sideEffects: creates the mailbox
// init_mailbox:end
#[cfg(feature = "carrier")]
pub(crate) fn init_mailbox(mailbox: &Path, hub: &Path) -> Result<(), String> {
    if !mailbox.join("HEAD").exists() {
        init_bare(mailbox, "main")?;
    }
    let objects = open(hub)?.path().join("objects");
    let objects =
        std::fs::canonicalize(&objects).map_err(|e| format!("{}: {e}", objects.display()))?;
    let info = mailbox.join("objects").join("info");
    std::fs::create_dir_all(&info).map_err(|e| format!("{}: {e}", info.display()))?;
    crate::hub_write::write(&info.join("alternates"), format!("{}\n", objects.display()))
        .map_err(|e| format!("{}: {e}", info.display()))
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
    pack.insert_walk(&mut walk)
        .map_err(git_error("bundle pack"))?;
    let mut buffer = git2::Buf::new();
    pack.write_buf(&mut buffer)
        .map_err(git_error("bundle pack"))?;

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
    crate::hub_write::check(repo.path()).map_err(|e| e.to_string())?;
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
            repo.set_head(&format!("refs/heads/{branch}"))
                .expect("set HEAD");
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
        open(dir)
            .unwrap()
            .remote_set_url(name, url)
            .expect("set-url");
    }

    pub(crate) fn remove_remote(dir: &Path, name: &str) {
        open(dir)
            .unwrap()
            .remote_delete(name)
            .expect("remote remove");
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
    fn tmp(tag: &str) -> test_dir::TestDir {
        let d = test_dir::TestDir::new(format!("mhs_gitsync_{tag}_{}", std::process::id()));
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
        assert!(
            got_wb.contains("\"id\":\"p\""),
            "unexpected A->wb content: {got_wb}"
        );

        clone(&bare_b, &wc);
        let got_wc = std::fs::read_to_string(wc.join("cards/p.json")).expect("synced file");
        assert!(
            got_wc.contains("\"v\":1"),
            "unexpected B->wc content: {got_wc}"
        );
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
        assert!(make_bundle(&source, Some(&first), &refname)
            .unwrap()
            .is_none());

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
        let again = make_bundle(&source, Some(&unknown), &refname)
            .unwrap()
            .expect("full");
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
