// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/remote.rs
// PURPOSE: The hub of a device kept in a plain git repository, once joined
//          (hub_sync::join does that): fetch main, merge here and send the
//          result to this device's own ref; and what the status says.
// INTENT: The device never writes main. It sends refs/nodes/<node> only, and
//         the repository side merges that into main; before taking it, that
//         side may refuse with a line "device: <reason>", which is the verdict
//         the status shows. Records are written under the node name of the
//         connection, because the repository side accepts no other from this
//         device. The device key lives in the repository's own directory, which
//         is never replicated, readable by its owner only, sealed when the
//         application gives a storage key (hub_sync::seal), and is named in no
//         log and no error. Every write into the hub passes crate::hub_write:
//          on a read-only hub join and sync refuse before the network.
// DEPENDENCIES: crate::git_sync, crate::hub_write,
//          crate::hub_sync::{join, seal, space, ssh}, crate::hub_error, git2,
//          serde_json
// PUBLIC_API (crate): names_repository, linked_node, sync, details,
//          seal_stored_key
// END_AI_HEADER

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use mrgd_core::sync::Mutex;
use std::sync::{Arc, LazyLock, MutexGuard};
use std::time::Duration;

use git2::Oid;
use russh::keys::{Algorithm, PrivateKey, PublicKey};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::seal::{self, StoreKey};
use super::{join, pack, space, ssh};
use crate::hub_error::{kind, HubError};
use crate::{git_sync, hub_write};

/// Name of the git remote of a joined hub.
pub(crate) const REMOTE: &str = "fleet";
pub(super) const BRANCH: &str = "main";
const STATE_DIR: &str = "mrgd-remote";
pub(super) const CHECKING_OUT: &str = "join-checkout";
/// Beside link.json while an exchange has not finished: empty, or why it failed.
const EXCHANGE: &str = "exchange.json";
/// What stays on the device: state, and presence/ (what travels is
/// presence.<node>.json).
pub(super) const EXCLUDE: &str = ".mxstate/\npresence/\n";
const IDLE: Duration = Duration::from_secs(60);
/// The last main this device has taken in: HEAD holds it.
pub(super) const TAKEN: &str = "refs/mrgd/taken";

/// The commit of a hub the repository side refused. It is not offered again
/// until the hub has another one or the process starts anew.
static REFUSED: LazyLock<Mutex<HashMap<PathBuf, Oid>>> = LazyLock::new(Mutex::default);

// The call running in a hub directory, for the status.
static PROGRESS: LazyLock<Mutex<HashMap<PathBuf, Load>>> = LazyLock::new(Default::default);

/// What a running call is at: "connect", "download" or "unpack"; the bytes
/// taken from the server; files written and in all while unpacking.
#[derive(Clone, Copy, Default)]
pub(super) struct Load {
    pub phase: &'static str,
    pub received: u64,
    pub done: usize,
    pub total: usize,
}

pub(super) fn show(hub_dir: &Path, load: Load) {
    let mut all = PROGRESS.lock().unwrap_or_else(|e| e.into_inner());
    all.insert(hub_dir.to_path_buf(), load);
}

pub(super) fn shown_done(hub_dir: &Path) {
    let mut all = PROGRESS.lock().unwrap_or_else(|e| e.into_inner());
    all.remove(hub_dir);
}

// CONTRACT: What is kept of it; the key has a file of its own.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Link {
    pub url: String,
    #[serde(default)]
    pub host_key: String,
    pub node: String,
}

// CONTRACT: The repository side's answer about a commit this device sent.
#[derive(Serialize, Deserialize)]
struct Verdict {
    node: String,
    head: String,
    ok: bool,
    #[serde(default)]
    reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kind: Option<String>,
}

// CONTRACT: The kind of a failure to talk to the repository side.
fn not_reached(message: String, heard: &ssh::Heard) -> HubError {
    if let Some(fault) = heard.fault {
        return HubError::new(fault, message);
    }
    match device_reason(&format!("{}\n{message}", heard.said)) {
        Some(reason) => HubError {
            said: Some(reason),
            ..HubError::new(kind::REFUSED, message)
        },
        None => HubError::new(kind::OFFLINE, message),
    }
}

// CONTRACT: A repository that was joined has a right address: a name that does
// not resolve now is a device without a network.
fn proven(mut error: HubError) -> HubError {
    if error.kind == kind::ADDRESS {
        error.kind = kind::OFFLINE;
    }
    error
}

// noted:start
//   purpose: Run one exchange and keep on disk that it did not finish, so that
//            the next start of the application does not call it synced.
//   input:  hub directory with its state directory, the exchange
//   output: what the exchange returned
//   sideEffects: exchange.json beside link.json, removed on success
// noted:end
pub(super) fn noted<T>(
    hub_dir: &Path,
    exchange: impl FnOnce() -> Result<T, HubError>,
) -> Result<T, HubError> {
    let path = state_dir(hub_dir).join(EXCHANGE);
    // A failure that never heard the server says nothing about the key: a
    // revocation heard before stands.
    let revoked = crate::hub_write::read_to_string(&path)
        .ok()
        .filter(|record| field_of(record, "kind") == Some(kind::REVOKED.into()));
    hub_write::write(&path, "{}").map_err(at(&path))?;
    match exchange() {
        Ok(done) => {
            hub_write::remove_file(&path).map_err(at(&path))?;
            Ok(done)
        }
        Err(failure) => {
            let answered = [kind::REVOKED, kind::REFUSED, kind::SERVER_KEY];
            let reason = failure.said.as_deref().unwrap_or(&failure.message);
            let text = revoked
                .filter(|_| !answered.contains(&failure.kind))
                .unwrap_or_else(|| json!({"kind": failure.kind, "reason": reason}).to_string());
            // Where this cannot be written the empty record says "offline".
            let _ = hub_write::write(&path, text);
            Err(failure)
        }
    }
}

fn field_of(record: &str, key: &str) -> Option<String> {
    let value: Value = serde_json::from_str(record).ok()?;
    Some(value.get(key)?.as_str()?.to_string())
}

// CONTRACT: Drop the record of an unfinished call.
pub(super) fn forget_failure(hub_dir: &Path) -> Result<(), HubError> {
    let path = state_dir(hub_dir).join(EXCHANGE);
    match unfinished(hub_dir) {
        true => hub_write::remove_file(&path).map_err(at(&path)),
        false => Ok(()),
    }
}

/// Whether the last exchange with the repository did not finish.
pub(crate) fn unfinished(hub_dir: &Path) -> bool {
    state_dir(hub_dir).join(EXCHANGE).exists()
}

pub(super) fn failed(what: &str) -> impl Fn(git2::Error) -> String + '_ {
    move |e| format!("hub {what}: {}", e.message())
}

pub(super) fn at(path: &Path) -> impl Fn(std::io::Error) -> HubError + '_ {
    move |e| HubError::io(path, e)
}

pub(super) fn lock(files: &Mutex<()>) -> MutexGuard<'_, ()> {
    files.lock().unwrap_or_else(|e| e.into_inner())
}

// names_repository:start
//   purpose: Tell a connection record from an invite of a node.
//   input:  JSON text
//   output: true when it is an object with "url"
//   sideEffects: none
// names_repository:end
pub(crate) fn names_repository(json: &str) -> bool {
    serde_json::from_str::<Value>(json).is_ok_and(|value| value.get("url").is_some())
}

pub(super) fn state_dir(hub_dir: &Path) -> PathBuf {
    hub_dir.join(".git").join(STATE_DIR)
}

// link:start
//   purpose: The connection of a joined hub. The remote is added last, so a
//            join that did not finish leaves none.
//   input:  hub directory
//   output: Some when joined
//   sideEffects: none
// link:end
pub(super) fn link(hub_dir: &Path) -> Option<Link> {
    let text = crate::hub_write::read_to_string(state_dir(hub_dir).join("link.json")).ok()?;
    let repo = git_sync::open(hub_dir).ok()?;
    repo.find_remote(REMOTE).ok()?;
    serde_json::from_str(&text).ok()
}

/// The node name a joined hub writes under.
pub(crate) fn linked_node(hub_dir: &Path) -> Option<String> {
    link(hub_dir).map(|link| link.node)
}

pub(super) fn is_local(url: &str) -> bool {
    url.starts_with("file://") || Path::new(url).is_absolute()
}

// CONTRACT: How a joined hub is reached, as the status says it: "disk" only for
// an address that is certainly on this device, "ssh" for every other one. An
// application decides by it whether the hub may have no device key.
fn transport(url: &str) -> &'static str {
    if is_local(url) {
        "disk"
    } else {
        "ssh"
    }
}

#[cfg(test)]
mod tests {
    use super::transport;

    #[test]
    fn only_a_path_of_this_device_is_disk() {
        for url in ["/srv/hub.git", "file:///srv/hub.git"] {
            assert_eq!(transport(url), "disk", "{url}");
        }
        for url in [
            "ssh://git@host.example/hub.git",
            "git@host.example:hub.git",
            "host.example:/srv/hub.git",
            "https://host.example/hub.git",
            "hub.git",
            "",
        ] {
            assert_eq!(transport(url), "ssh", "{url}");
        }
    }
}

// identity:start
//   purpose: The keys of an ssh connection, checked before anything is stored.
//   input:  server key line, private key in OpenSSH form
//   output: identity, or what is wrong without repeating either value
//   sideEffects: none
// identity:end
pub(super) fn identity(host_key: &str, key: &str) -> Result<ssh::Identity, HubError> {
    let unreadable = |what: &str| HubError::new(kind::RECORD, what);
    // The only host key algorithm built in.
    let host_key = PublicKey::from_openssh(host_key.trim())
        .ok()
        .filter(|key| key.algorithm() == Algorithm::Ed25519)
        .ok_or_else(|| unreadable("hub: the host key is not an ssh-ed25519 public key"))?;
    let device_key = PrivateKey::from_openssh(key)
        .ok()
        .filter(|key| !key.is_encrypted() && key.algorithm() == Algorithm::Ed25519)
        .ok_or_else(|| {
            unreadable("hub: the device key is not an ed25519 key without a passphrase")
        })?;
    Ok(ssh::Identity {
        host_key,
        device_key: Arc::new(device_key),
        idle: IDLE,
        stop: Arc::default(),
    })
}

// keys:start
//   purpose: The stored identity of a link.
//   input:  hub directory, link, storage key
//   output: None for a local repository
//   sideEffects: reads the key file; seals one kept in the open
// keys:end
pub(super) fn keys(
    hub_dir: &Path,
    link: &Link,
    store_key: Option<&StoreKey>,
) -> Result<Option<ssh::Identity>, HubError> {
    if is_local(&link.url) {
        return Ok(None);
    }
    if let Some(store_key) = store_key {
        seal::adopt(&key_path(hub_dir), store_key)?;
    }
    let key = seal::read(&key_path(hub_dir), store_key)?;
    identity(&link.host_key, &key).map(Some)
}

pub(super) fn key_path(hub_dir: &Path) -> PathBuf {
    state_dir(hub_dir).join("key")
}

/// Seal a key an earlier start kept in the open. A failure leaves it "plain" in
/// the status; the next sync tries again and says why.
pub(crate) fn seal_stored_key(hub_dir: &Path, store_key: &StoreKey) {
    let _ = seal::adopt(&key_path(hub_dir), store_key);
}

// online:start
//   purpose: Run git calls that reach the repository, on a thread of their own:
//            the transport cannot run inside a caller's async runtime.
//   input:  identity, the calls
//   output: what they returned and what was heard of the server
//   sideEffects: a thread for the length of the call
// online:end
fn online<T: Send>(
    identity: Option<ssh::Identity>,
    work: impl FnOnce() -> Result<T, String> + Send,
) -> (Result<T, String>, ssh::Heard) {
    std::thread::scope(|scope| {
        scope
            .spawn(move || ssh::with(identity, work))
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

/// main of the server as fetched, and as it was before.
type Tips = (Option<Oid>, Option<Oid>);

// fetch_main:start
//   purpose: Bring the repository's main here and see what it holds under this
//            device's ref.
//   input:  hub directory, link, identity, depth (0 = all that is missing),
//           a watcher of the bytes taken (false stops the download)
//   output: (main, this device's ref), None for one the repository lacks, and
//           what was heard of the server
//   sideEffects: network; objects, the tracking ref, FETCH_HEAD
// fetch_main:end
pub(super) fn fetch_main(
    hub_dir: &Path,
    link: &Link,
    identity: Option<ssh::Identity>,
    depth: i32,
    refspec: &str,
    taken: &(dyn Fn(u64, bool) -> bool + Sync),
) -> (Result<Tips, HubError>, ssh::Heard) {
    // A download that would fill the disk is given up while there is room.
    let full = AtomicBool::new(false);
    let checked = AtomicU64::new(0);
    let (result, heard) = online(identity, || {
        let repo = git_sync::open_to_write(hub_dir)?;
        let mut remote = repo.remote_anonymous(&link.url).map_err(failed("fetch"))?;
        let mut callbacks = git2::RemoteCallbacks::new();
        callbacks.transfer_progress(|progress| {
            let received = progress.received_bytes() as u64;
            if received >= checked.load(Ordering::Relaxed) {
                checked.store(received + (1 << 20), Ordering::Relaxed);
                full.store(space::require(hub_dir, 0).is_err(), Ordering::Relaxed);
            }
            // Everything is here; what is left is this device's own work.
            let indexing = progress.total_objects() > 0
                && progress.received_objects() == progress.total_objects();
            !full.load(Ordering::Relaxed) && taken(received, indexing)
        });
        let mut options = git2::FetchOptions::new();
        options.remote_callbacks(callbacks);
        options.download_tags(git2::AutotagOption::None);
        if depth > 0 {
            options.depth(depth);
        }
        remote
            .fetch(&[refspec], Some(&mut options), None)
            .map_err(failed("fetch"))?;
        let heads = remote.list().map_err(failed("fetch"))?;
        let find = |name: String| heads.iter().find(|h| h.name() == name).map(|h| h.oid());
        Ok((
            find(format!("refs/heads/{BRANCH}")),
            find(format!("refs/nodes/{}", link.node)),
        ))
    });
    let result = result.map_err(|e| {
        let message = with_said(e, &heard.said);
        match full.load(Ordering::Relaxed) {
            true => HubError::new(kind::NO_SPACE, message),
            false => not_reached(message, &heard),
        }
    });
    // Before anything is written from it.
    let result = result.and_then(|tips| {
        let refused = |why: String| HubError::new(kind::REFUSED, why);
        let repo = git_sync::open(hub_dir).map_err(refused)?;
        for tip in [tips.0, tips.1].into_iter().flatten() {
            // A tip the refspec did not ask for is not here.
            if repo.find_commit(tip).is_ok() {
                git_sync::check_names(&repo, tip).map_err(refused)?;
            }
        }
        Ok(tips)
    });
    (result, heard)
}

fn with_said(error: String, said: &str) -> String {
    match said.trim() {
        "" => error,
        said if error.contains(said) => error,
        said => format!("{error}: {said}"),
    }
}

/// The reason in the first "device: <reason>" line of what the server wrote.
fn device_reason(text: &str) -> Option<String> {
    text.lines()
        .find_map(|line| line.split_once("device: "))
        .map(|(_, reason)| reason.trim().to_string())
}

// send:start
//   purpose: Put the local main under this device's ref and record the answer.
//   input:  hub directory, link, identity, the commit main is at
//   output: Ok for an accepted commit and for one refused by a "device:" line;
//           Err when no answer came or the repository could not take it
//   sideEffects: network; the verdict file, and the tracking ref of an
//           accepted commit
// send:end
fn send(
    hub_dir: &Path,
    link: &Link,
    identity: Option<ssh::Identity>,
    head: Oid,
) -> Result<(), HubError> {
    let mut server = Vec::new();
    let mut status = None::<String>;
    let (result, heard) = online(identity, || {
        let repo = git_sync::open(hub_dir)?;
        let mut remote = repo.remote_anonymous(&link.url).map_err(failed("send"))?;
        let mut callbacks = git2::RemoteCallbacks::new();
        callbacks.sideband_progress(|text| {
            server.extend_from_slice(text);
            true
        });
        callbacks.push_update_reference(|_, refused| {
            status = refused.map(str::to_string);
            Ok(())
        });
        let mut options = git2::PushOptions::new();
        options.remote_callbacks(callbacks);
        let refspec = format!("+refs/heads/{BRANCH}:refs/nodes/{}", link.node);
        remote
            .push(&[refspec.as_str()], Some(&mut options))
            .map_err(failed("send"))
    });
    let said = &heard.said;
    let server = format!("{}\n{said}", String::from_utf8_lossy(&server));
    let reason = device_reason(&server);
    // A refusal is an answer whether the library reports it or fails on it.
    let refused = match (result, status, reason) {
        (_, _, Some(reason)) => Some(reason),
        // Without a "device:" line the repository side judged nothing: it could
        // not take the commit (a full disk, a broken ref), and it is sent again.
        (Ok(()), Some(status), None) => {
            let e = format!("hub sync: send: the repository did not take the commit: {status}");
            return Err(HubError::new(kind::OFFLINE, with_said(e, said)));
        }
        (Ok(()), None, None) => None,
        (Err(e), _, None) => {
            let heard = ssh::Heard {
                said: server.clone(),
                ..heard.clone()
            };
            return Err(proven(not_reached(with_said(e, said), &heard)));
        }
    };
    record(hub_dir, link, head, refused.as_deref())?;
    let mut answered = REFUSED.lock().unwrap_or_else(|e| e.into_inner());
    if refused.is_some() {
        answered.insert(hub_dir.to_path_buf(), head);
    } else {
        answered.remove(hub_dir);
        git_sync::open_to_write(hub_dir)?
            .reference(&node_tracking(link), head, true, "send")
            .map_err(failed("send"))?;
    }
    Ok(())
}

fn node_tracking(link: &Link) -> String {
    format!("refs/remotes/{REMOTE}/{}", link.node)
}

fn record(hub_dir: &Path, link: &Link, head: Oid, refused: Option<&str>) -> Result<(), HubError> {
    let verdict = Verdict {
        node: link.node.clone(),
        head: head.to_string(),
        ok: refused.is_none(),
        reason: refused.unwrap_or_default().to_string(),
        kind: refused.map(|_| kind::REFUSED.to_string()),
    };
    let path = state_dir(hub_dir).join("verdict.json");
    let text = serde_json::to_string(&verdict).map_err(|e| e.to_string())?;
    hub_write::write(&path, text).map_err(at(&path))
}

fn commit(hub_dir: &Path, node: &str) -> Result<bool, String> {
    // A join whose checkout did not finish has nothing of its own to commit.
    if hub_dir.join(".mxstate").join(CHECKING_OUT).exists() {
        return Ok(false);
    }
    git_sync::commit_all(
        hub_dir,
        node,
        &format!("{node}@local"),
        &format!("hub: records of {node}\n"),
    )
}

// CONTRACT: The last main taken in. A hub from before the mark has the tracking
// ref, which counts only when HEAD holds it.
fn anchor(repo: &git2::Repository) -> Option<Oid> {
    if let Ok(oid) = repo.refname_to_id(TAKEN) {
        return Some(oid);
    }
    let seen = repo
        .refname_to_id(&format!("refs/remotes/{REMOTE}/{BRANCH}"))
        .ok()?;
    let head = repo.head().ok()?.target()?;
    (head == seen || repo.graph_descendant_of(head, seen).unwrap_or(false)).then_some(seen)
}

/// The refspec that brings main.
pub(super) fn main_refspec() -> String {
    format!("+refs/heads/{BRANCH}:refs/remotes/{REMOTE}/{BRANCH}")
}

// adopt:start
//   purpose: The repository took a commit of this device that is not here (the
//            hub was put back from a copy, or joined again): it takes nothing
//            that does not come after it. Make HEAD descend from it; a log of this
//            device with lines only there is written as the accepted one with
//            the lines made here after it, so what the repository has already
//            taken stays the beginning. Lines moved into another log (a month)
//            are not written twice.
//   input:  hub directory, node, the accepted commit (fetched, one deep)
//   output: Ok
//   sideEffects: a merge commit, the branch and the worktree
// adopt:end
fn adopt(hub_dir: &Path, node: &str, accepted: Oid) -> Result<(), String> {
    let repo = git_sync::open_to_write(hub_dir)?;
    let head = repo
        .head()
        .and_then(|h| h.peel_to_commit())
        .map_err(failed("sync"))?;
    let accepted = repo.find_commit(accepted).map_err(failed("sync"))?;
    let tree = head.tree().map_err(failed("sync"))?;
    let marks = [format!(".{node}."), format!(".{node}-")];
    let logs = |of: &git2::Tree<'_>| -> Result<Vec<(String, Vec<u8>)>, String> {
        let mut found = Vec::new();
        of.walk(git2::TreeWalkMode::PreOrder, |dir, entry| {
            let name = entry.name().unwrap_or_default();
            let path = format!("{dir}{name}");
            if path.ends_with(".jsonl") && marks.iter().any(|mark| path.contains(mark)) {
                if let Ok(blob) = repo.find_blob(entry.id()) {
                    found.push((path, blob.content().to_vec()));
                }
            }
            git2::TreeWalkResult::Ok
        })
        .map_err(failed("sync"))?;
        Ok(found)
    };
    let lines = |data: &'_ [u8]| -> Vec<Vec<u8>> {
        data.split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(<[u8]>::to_vec)
            .collect()
    };
    let here = logs(&tree)?;
    let mut updates = git2::build::TreeUpdateBuilder::new();
    for (path, data) in logs(&accepted.tree().map_err(failed("sync"))?)? {
        let same: Vec<Vec<u8>> = here
            .iter()
            .filter(|(other, _)| *other == path)
            .flat_map(|(_, data)| lines(data))
            .collect();
        let moved: std::collections::HashSet<Vec<u8>> = here
            .iter()
            .filter(|(other, _)| *other != path)
            .flat_map(|(_, data)| lines(data))
            .collect();
        let mut kept: Vec<Vec<u8>> = lines(&data)
            .into_iter()
            .filter(|line| !moved.contains(line))
            .collect();
        let known: std::collections::HashSet<Vec<u8>> = kept.iter().cloned().collect();
        let had: std::collections::HashSet<&Vec<u8>> = same.iter().collect();
        if kept.iter().all(|line| had.contains(line)) {
            continue;
        }
        kept.extend(same.iter().filter(|line| !known.contains(*line)).cloned());
        let mut content = kept.join(&b'\n');
        content.push(b'\n');
        let blob = repo.blob(&content).map_err(failed("sync"))?;
        updates.upsert(path, blob, git2::FileMode::Blob);
    }
    let id = updates
        .create_updated(&repo, &tree)
        .map_err(failed("sync"))?;
    let joined = repo.find_tree(id).map_err(failed("sync"))?;
    let who = git2::Signature::now(node, &format!("{node}@local")).map_err(failed("sync"))?;
    crate::hub_sync::recover::checkout_marked(&repo, id, || {
        git_sync::checkout_safely(&repo, joined.as_object()).map_err(failed("sync"))?;
        let made = repo
            .commit(
                None,
                &who,
                &who,
                "merge: what the hub took from this node\n",
                &joined,
                &[&accepted, &head],
            )
            .map_err(failed("sync"))?;
        let mut branch = repo.head().map_err(failed("sync"))?;
        branch.set_target(made, "merge").map_err(failed("sync"))?;
        Ok(())
    })
}

// take:start
//   purpose: Bring main into the local branch: nothing, a fast-forward or a
//            merge. Everything local is committed. A shallow hub (`apart`: the
//            last main taken in and what was sent) has no history to ask: main
//            is taken as it is when nothing here is newer than what was taken,
//            else merged against the files of what was taken.
//   input:  hub directory, node, main, apart
//   output: paths where main's version replaced a local change
//   sideEffects: moves the branch and the worktree
// take:end
fn take(
    hub_dir: &Path,
    node: &str,
    theirs: Oid,
    apart: Option<(Oid, Option<Oid>)>,
) -> Result<Vec<String>, HubError> {
    let local = git_sync::head_oid(hub_dir)?;
    if local == theirs || apart.is_some_and(|(seen, _)| seen == theirs) {
        return Ok(Vec::new());
    }
    let (ahead, behind) = match apart {
        Some((seen, _)) => (usize::from(local != seen), 1),
        None => git_sync::ahead_behind(hub_dir, local, theirs)?,
    };
    if behind == 0 {
        return Ok(Vec::new());
    }
    let repo = git_sync::open(hub_dir)?;
    space::require_checkout(&repo, Some(local), theirs)?;
    if ahead == 0 {
        git_sync::fast_forward(hub_dir, theirs)?;
        return Ok(Vec::new());
    }
    Ok(git_sync::merge(
        hub_dir,
        theirs,
        apart,
        node,
        &format!("{node}@local"),
    )?)
}

// sync:start
//   purpose: One exchange of a joined hub: commit, fetch main, merge it here,
//            send the result to this device's ref when that ref holds another
//            commit. A refusal of the repository side is recorded, not an error.
//   input:  hub directory, the lock of its writers (not held by the caller),
//           storage key
//   output: Ok, or why the repository was not reached or a local change was
//           replaced by main's
//   sideEffects: network; commits, the worktree, the verdict
// sync:end
pub(crate) fn sync(
    hub_dir: &Path,
    files: &Mutex<()>,
    store_key: Option<&StoreKey>,
) -> Result<(), HubError> {
    hub_write::check(hub_dir)
        .map_err(|e| HubError::new(kind::READ_ONLY, format!("hub sync: {e}")))?;
    let link = link(hub_dir).ok_or("hub sync: this hub has not joined")?;
    let lost = noted(hub_dir, || exchange(hub_dir, files, &link, store_key))?;
    if lost.is_empty() {
        return Ok(());
    }
    Err(HubError::new(
        kind::CONFLICT,
        format!(
            "both sides changed {}: the repository's version is kept, the local one is in the history",
            lost.join(", ")
        ),
    ))
}

// CONTRACT: The steps of one sync; returns the paths where main won.
fn exchange(
    hub_dir: &Path,
    files: &Mutex<()>,
    link: &Link,
    store_key: Option<&StoreKey>,
) -> Result<Vec<String>, HubError> {
    let identity = keys(hub_dir, link, store_key)?;
    space::require(hub_dir, 0)?;
    {
        let _writers = lock(files);
        commit(hub_dir, &link.node)?;
    }
    let (seen, shallow) = {
        let repo = git_sync::open(hub_dir)?;
        (anchor(&repo), repo.is_shallow())
    };
    // One commit deep on a shallow hub: asked for all that is missing, a merge
    // made elsewhere of a branch older than the boundary sends the server down
    // to the first commit, and any depth above one reaches as far back as the
    // merges do.
    let (fetched, _) = fetch_main(
        hub_dir,
        link,
        identity.clone(),
        i32::from(shallow),
        &main_refspec(),
        &|received, indexing| {
            let phase = if indexing { "unpack" } else { "download" };
            show(
                hub_dir,
                Load {
                    phase,
                    received,
                    ..Load::default()
                },
            );
            true
        },
    );
    shown_done(hub_dir);
    let (main, there) = fetched.map_err(proven)?;
    let main =
        main.ok_or_else(|| HubError::new(kind::REFUSED, "hub sync: the repository has no main"))?;
    let missing = there.filter(|accepted| {
        git_sync::open(hub_dir).is_ok_and(|repo| repo.find_commit(*accepted).is_err())
    });
    if missing.is_some() {
        let refspec = format!("+refs/nodes/{}:refs/mrgd/accepted", link.node);
        let (fetched, _) = fetch_main(
            hub_dir,
            link,
            identity.clone(),
            i32::from(shallow),
            &refspec,
            &|_, _| true,
        );
        fetched.map_err(proven)?;
    }
    let (lost, head) = {
        let _writers = lock(files);
        commit(hub_dir, &link.node)?;
        let apart = seen.filter(|_| shallow).map(|seen| (seen, there));
        let lost = take(hub_dir, &link.node, main, apart)?;
        git_sync::open_to_write(hub_dir)?
            .reference(TAKEN, main, true, "taken")
            .map_err(failed("sync"))?;
        if let Some(accepted) = missing {
            adopt(hub_dir, &link.node, accepted)?;
        }
        // Every exchange brings a pack of its own.
        pack::tidy(hub_dir)?;
        (lost, git_sync::head_oid(hub_dir)?)
    };
    let repo = git_sync::open_to_write(hub_dir)?;
    let tracking = node_tracking(link);
    // A head that is main has nothing of this device's to send, and a push of
    // it may cost the whole tree: libgit2 leaves out only what the server
    // names, and main may have moved on by then.
    if head == main && missing.is_none() {
        repo.reference(&tracking, head, true, "fetch")
            .map_err(failed("sync"))?;
        record(hub_dir, link, head, None)?;
        return Ok(lost);
    }
    match there {
        Some(oid) if repo.find_commit(oid).is_ok() => {
            repo.reference(&tracking, oid, true, "fetch")
                .map_err(failed("sync"))?;
        }
        _ => {
            if let Ok(mut stale) = repo.find_reference(&tracking) {
                stale.delete().map_err(failed("sync"))?;
            }
        }
    }
    let refused = REFUSED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(hub_dir)
        .copied();
    if there == Some(head) {
        record(hub_dir, link, head, None)?;
    } else if refused != Some(head) {
        send(hub_dir, link, identity, head)?;
    }
    Ok(lost)
}

// details:start
//   purpose: What the status says about a hub kept in a repository: "joined",
//            what a running call is at ("phase", "received" bytes, "done" and
//            "total" files while unpacking), a join that is not finished (see
//            join::details), "transport" of a joined hub ("disk" or "ssh"), "unsent" (this device's ref holds another commit
//            than the hub does), "verdict" and "key_storage" ("plain" or
//            "sealed").
//   input:  hub directory, whether a call is running, whether "unsent" is
//           wanted, the answer to fill
//   output: true when the hub is joined or being loaded from a repository
//   sideEffects: none
// details:end
pub(crate) fn details(
    hub_dir: &Path,
    syncing: bool,
    count_unsent: bool,
    answer: &mut Map<String, Value>,
) -> bool {
    let load = PROGRESS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(hub_dir)
        .copied();
    if let Some(load) = load {
        answer.insert("phase".into(), load.phase.into());
        answer.insert("received".into(), load.received.into());
        if load.total > 0 {
            answer.insert("done".into(), load.done.into());
            answer.insert("total".into(), load.total.into());
        }
    }
    let failure = (!syncing).then(|| last_failure(hub_dir)).flatten();
    let failed = failure.is_some();
    if let Some(failure) = failure {
        answer.insert("verdict".into(), failure);
    }
    let Some(link) = link(hub_dir) else {
        answer.insert("joined".into(), false.into());
        let pending = join::details(hub_dir, answer);
        return load.is_some() || failed || pending;
    };
    answer.insert("joined".into(), true.into());
    answer.insert("transport".into(), transport(&link.url).into());
    if let Some(how) = seal::storage(&key_path(hub_dir)) {
        answer.insert("key_storage".into(), how.into());
    }
    if count_unsent && !syncing && unsent(hub_dir, &link).unwrap_or(false) {
        answer.insert("unsent".into(), true.into());
    }
    let verdict = std::fs::read_to_string(state_dir(hub_dir).join("verdict.json"))
        .ok()
        .and_then(|text| serde_json::from_str::<Value>(&text).ok());
    if let Some(verdict) = verdict.filter(|_| !failed) {
        answer.insert("verdict".into(), verdict);
    }
    true
}

// CONTRACT: The verdict of an exchange that did not finish, in the form of the
// repository side's own.
fn last_failure(hub_dir: &Path) -> Option<Value> {
    let state = state_dir(hub_dir);
    let read = |name: &str| {
        let text = std::fs::read_to_string(state.join(name)).ok()?;
        Some(serde_json::from_str::<Value>(&text).unwrap_or_default())
    };
    let failure = read(EXCHANGE)?;
    let field =
        |value: &Value, name: &str, or: &str| value[name].as_str().unwrap_or(or).to_string();
    Some(json!({
        "node": field(&read("link.json").unwrap_or_default(), "node", ""),
        "head": git_sync::head_oid(hub_dir).map(|head| head.to_string()).unwrap_or_default(),
        "ok": false,
        "kind": field(&failure, "kind", kind::OFFLINE),
        "reason": field(&failure, "reason", "the last exchange did not finish"),
    }))
}

fn unsent(hub_dir: &Path, link: &Link) -> Result<bool, String> {
    let repo = git_sync::open(hub_dir)?;
    let dirty = !repo
        .statuses(Some(git2::StatusOptions::new().include_untracked(true)))
        .map_err(failed("status"))?
        .is_empty();
    let head = git_sync::head_oid(hub_dir)?;
    Ok(dirty || repo.refname_to_id(&node_tracking(link)).ok() != Some(head))
}
