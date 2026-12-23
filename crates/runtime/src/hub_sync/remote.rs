// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/remote.rs
// PURPOSE: The hub of a device kept in a plain git repository: join by one
//          connection record (a shallow first load), then fetch main, merge
//          here and send the result to this device's own ref.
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
//          crate::hub_sync::{seal, ssh, unpack}, git2, serde_json
// PUBLIC_API (crate): names_repository, linked_node, join, sync, details,
//          history_is_ours, seal_stored_key
// END_AI_HEADER

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, RwLock};
use std::time::Duration;

use git2::{ObjectType, Oid, Repository, TreeWalkMode, TreeWalkResult};
use russh::keys::{Algorithm, PrivateKey, PublicKey};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use super::seal::{self, StoreKey};
use super::{ssh, unpack};
use crate::{git_sync, hub_write};

/// Name of the git remote of a joined hub.
pub(crate) const REMOTE: &str = "fleet";
const BRANCH: &str = "main";
const STATE_DIR: &str = "mrgd-remote";
const HELD_DIR: &str = "pre-join";
const CHECKING_OUT: &str = "join-checkout";
/// Beside link.json while an exchange has not finished: empty, or why it failed.
const EXCHANGE: &str = "exchange.json";
// What the status says about such an exchange, as "verdict.kind".
const REVOKED: &str = "revoked";
const REFUSED_KIND: &str = "refused";
const OFFLINE: &str = "offline";
// The first project card and the ignore file that opening an empty hub makes.
const PLACEHOLDER_CARD: (&str, &str) = ("projects/home.md", "# Home\n");
const PLACEHOLDER_IGNORE: (&str, &str) = (".gitignore", ".mxstate/\n");
/// What stays on the device: state, and presence/ (what travels is
/// presence.<node>.json).
const EXCLUDE: &str = ".mxstate/\npresence/\n";
const SEED_MESSAGE: &str = "chore: seed hub git catalog\n";
const IDLE: Duration = Duration::from_secs(60);

/// The commit of a hub the repository side refused. It is not offered again
/// until the hub has another one or the process starts anew.
static REFUSED: LazyLock<Mutex<HashMap<PathBuf, Oid>>> = LazyLock::new(Mutex::default);

// Objects done and in all, of the load running into a hub directory.
static PROGRESS: LazyLock<Mutex<HashMap<PathBuf, (usize, usize)>>> =
    LazyLock::new(Default::default);

// CONTRACT: The connection record given to `join`.
#[derive(Deserialize)]
struct Connection {
    url: String,
    #[serde(default)]
    host_key: String,
    node: String,
    #[serde(default)]
    key: String,
}

// CONTRACT: What is kept of it; the key has a file of its own.
#[derive(Clone, Serialize, Deserialize)]
struct Link {
    url: String,
    #[serde(default)]
    host_key: String,
    node: String,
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

// CONTRACT: Why an exchange failed: the kind a client acts on, the reason it
// shows, and the error the call returns.
struct Failed {
    kind: &'static str,
    reason: String,
    message: String,
}

impl From<String> for Failed {
    fn from(message: String) -> Failed {
        Failed {
            kind: OFFLINE,
            reason: message.clone(),
            message,
        }
    }
}

// CONTRACT: The kind of a failure to talk to the repository side.
fn not_reached(message: String, said: &str, key_refused: bool) -> Failed {
    if key_refused {
        return Failed {
            kind: REVOKED,
            ..Failed::from(message)
        };
    }
    match device_reason(&format!("{said}\n{message}")) {
        Some(reason) => Failed {
            kind: REFUSED_KIND,
            reason,
            message,
        },
        None => Failed::from(message),
    }
}

// noted:start
//   purpose: Run one exchange and keep on disk that it did not finish, so that
//            the next start of the application does not call it synced.
//   input:  hub directory with its state directory, the exchange
//   output: what the exchange returned
//   sideEffects: exchange.json beside link.json, removed on success
// noted:end
fn noted<T>(hub_dir: &Path, exchange: impl FnOnce() -> Result<T, Failed>) -> Result<T, String> {
    let path = state_dir(hub_dir).join(EXCHANGE);
    // A lost link says nothing about the key: a revocation heard before stands.
    let revoked = std::fs::read_to_string(&path)
        .ok()
        .filter(|record| field_of(record, "kind") == Some(REVOKED.into()));
    hub_write::write(&path, "{}").map_err(at(&path))?;
    match exchange() {
        Ok(done) => {
            hub_write::remove_file(&path).map_err(at(&path))?;
            Ok(done)
        }
        Err(failure) => {
            let text = revoked
                .filter(|_| failure.kind == OFFLINE)
                .unwrap_or_else(|| json!({"kind": failure.kind, "reason": failure.reason}).to_string());
            // Where this cannot be written the empty record says "offline".
            let _ = hub_write::write(&path, text);
            Err(failure.message)
        }
    }
}

fn field_of(record: &str, key: &str) -> Option<String> {
    let value: Value = serde_json::from_str(record).ok()?;
    Some(value.get(key)?.as_str()?.to_string())
}

/// Whether the last exchange with the repository did not finish.
pub(crate) fn unfinished(hub_dir: &Path) -> bool {
    state_dir(hub_dir).join(EXCHANGE).exists()
}

fn failed(what: &str) -> impl Fn(git2::Error) -> String + '_ {
    move |e| format!("hub {what}: {}", e.message())
}

fn at(path: &Path) -> impl Fn(std::io::Error) -> String + '_ {
    move |e| format!("hub: {}: {e}", path.display())
}

fn lock(files: &Mutex<()>) -> MutexGuard<'_, ()> {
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

fn state_dir(hub_dir: &Path) -> PathBuf {
    hub_dir.join(".git").join(STATE_DIR)
}

// link:start
//   purpose: The connection of a joined hub. The remote is added last, so a
//            join that did not finish leaves none.
//   input:  hub directory
//   output: Some when joined
//   sideEffects: none
// link:end
fn link(hub_dir: &Path) -> Option<Link> {
    let text = std::fs::read_to_string(state_dir(hub_dir).join("link.json")).ok()?;
    let repo = git_sync::open(hub_dir).ok()?;
    repo.find_remote(REMOTE).ok()?;
    serde_json::from_str(&text).ok()
}

/// The node name a joined hub writes under.
pub(crate) fn linked_node(hub_dir: &Path) -> Option<String> {
    link(hub_dir).map(|link| link.node)
}

fn is_local(url: &str) -> bool {
    url.starts_with("file://") || Path::new(url).is_absolute()
}

fn valid_node(node: &str) -> bool {
    node.strip_prefix("bc-").is_some_and(|rest| {
        rest.len() == 8
            && rest
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    })
}

// identity:start
//   purpose: The keys of an ssh connection, checked before anything is stored.
//   input:  server key line, private key in OpenSSH form
//   output: identity, or what is wrong without repeating either value
//   sideEffects: none
// identity:end
fn identity(host_key: &str, key: &str) -> Result<ssh::Identity, String> {
    // The only host key algorithm built in.
    let host_key = PublicKey::from_openssh(host_key.trim())
        .ok()
        .filter(|key| key.algorithm() == Algorithm::Ed25519)
        .ok_or("hub: the host key is not an ssh-ed25519 public key")?;
    let device_key = PrivateKey::from_openssh(key)
        .ok()
        .filter(|key| !key.is_encrypted() && key.algorithm() == Algorithm::Ed25519)
        .ok_or("hub: the device key is not an ed25519 key without a passphrase")?;
    Ok(ssh::Identity {
        host_key,
        device_key: Arc::new(device_key),
        idle: IDLE,
    })
}

// keys:start
//   purpose: The stored identity of a link.
//   input:  hub directory, link, storage key
//   output: None for a local repository
//   sideEffects: reads the key file; seals one kept in the open
// keys:end
fn keys(
    hub_dir: &Path,
    link: &Link,
    store_key: Option<&StoreKey>,
) -> Result<Option<ssh::Identity>, String> {
    if is_local(&link.url) {
        return Ok(None);
    }
    if let Some(store_key) = store_key {
        seal::adopt(&key_path(hub_dir), store_key)?;
    }
    let key = seal::read(&key_path(hub_dir), store_key)?;
    identity(&link.host_key, &key).map(Some)
}

fn key_path(hub_dir: &Path) -> PathBuf {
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
//   output: what they returned and what the server wrote on stderr
//   sideEffects: a thread for the length of the call
// online:end
fn online<T: Send>(
    identity: Option<ssh::Identity>,
    work: impl FnOnce() -> Result<T, String> + Send,
) -> (Result<T, String>, String, bool) {
    std::thread::scope(|scope| {
        scope
            .spawn(move || ssh::with(identity, work))
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

// fetch_main:start
//   purpose: Bring the repository's main here and see what it holds under this
//            device's ref.
//   input:  hub directory, link, identity, depth (0 = all that is missing)
//   output: (main, this device's ref); None for one the repository lacks
//   sideEffects: network; objects, the tracking ref, FETCH_HEAD, progress
// fetch_main:end
fn fetch_main(
    hub_dir: &Path,
    link: &Link,
    identity: Option<ssh::Identity>,
    depth: i32,
) -> Result<(Option<Oid>, Option<Oid>), Failed> {
    let (result, said, key_refused) = online(identity, || {
        let repo = git_sync::open_to_write(hub_dir)?;
        let mut remote = repo.remote_anonymous(&link.url).map_err(failed("fetch"))?;
        let mut callbacks = git2::RemoteCallbacks::new();
        callbacks.transfer_progress(|progress| {
            PROGRESS.lock().unwrap_or_else(|e| e.into_inner()).insert(
                hub_dir.to_path_buf(),
                (progress.indexed_objects(), progress.total_objects()),
            );
            true
        });
        let mut options = git2::FetchOptions::new();
        options.remote_callbacks(callbacks);
        options.download_tags(git2::AutotagOption::None);
        if depth > 0 {
            options.depth(depth);
        }
        let refspec = format!("+refs/heads/{BRANCH}:refs/remotes/{REMOTE}/{BRANCH}");
        remote
            .fetch(&[refspec.as_str()], Some(&mut options), None)
            .map_err(failed("fetch"))?;
        let heads = remote.list().map_err(failed("fetch"))?;
        let find = |name: String| heads.iter().find(|h| h.name() == name).map(|h| h.oid());
        Ok((
            find(format!("refs/heads/{BRANCH}")),
            find(format!("refs/nodes/{}", link.node)),
        ))
    });
    PROGRESS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(hub_dir);
    result.map_err(|e| not_reached(with_said(e, &said), &said, key_refused))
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
) -> Result<(), Failed> {
    let mut server = Vec::new();
    let mut status = None::<String>;
    let (result, said, key_refused) = online(identity, || {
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
    let server = format!("{}\n{said}", String::from_utf8_lossy(&server));
    let reason = device_reason(&server);
    // A refusal is an answer whether the library reports it or fails on it.
    let refused = match (result, status, reason) {
        (_, _, Some(reason)) => Some(reason),
        // Without a "device:" line the repository side judged nothing: it could
        // not take the commit (a full disk, a broken ref), and it is sent again.
        (Ok(()), Some(status), None) => {
            let e = format!("hub sync: send: the repository did not take the commit: {status}");
            return Err(with_said(e, &said).into());
        }
        (Ok(()), None, None) => None,
        (Err(e), _, None) => return Err(not_reached(with_said(e, &said), &server, key_refused)),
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

fn record(hub_dir: &Path, link: &Link, head: Oid, refused: Option<&str>) -> Result<(), String> {
    let verdict = Verdict {
        node: link.node.clone(),
        head: head.to_string(),
        ok: refused.is_none(),
        reason: refused.unwrap_or_default().to_string(),
        kind: refused.map(|_| REFUSED_KIND.to_string()),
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

// take:start
//   purpose: Bring main into the local branch: nothing, a fast-forward or a
//            merge. Everything local is committed.
//   input:  hub directory, node, main
//   output: paths where main's version replaced a local change
//   sideEffects: moves the branch and the worktree
// take:end
fn take(hub_dir: &Path, node: &str, theirs: Oid) -> Result<Vec<String>, String> {
    let local = git_sync::head_oid(hub_dir)?;
    if local == theirs {
        return Ok(Vec::new());
    }
    match git_sync::ahead_behind(hub_dir, local, theirs)? {
        (_, 0) => Ok(Vec::new()),
        (0, _) => git_sync::fast_forward(hub_dir, theirs).map(|()| Vec::new()),
        _ => git_sync::merge(hub_dir, theirs, node, &format!("{node}@local")),
    }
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
) -> Result<(), String> {
    hub_write::check(hub_dir).map_err(|e| format!("hub sync: {e}"))?;
    let link = link(hub_dir).ok_or("hub sync: this hub has not joined")?;
    let lost = noted(hub_dir, || exchange(hub_dir, files, &link, store_key))?;
    if lost.is_empty() {
        return Ok(());
    }
    Err(format!(
        "both sides changed {}: the repository's version is kept, the local one is in the history",
        lost.join(", ")
    ))
}

// CONTRACT: The steps of one sync; returns the paths where main won.
fn exchange(
    hub_dir: &Path,
    files: &Mutex<()>,
    link: &Link,
    store_key: Option<&StoreKey>,
) -> Result<Vec<String>, Failed> {
    let identity = keys(hub_dir, link, store_key)?;
    {
        let _writers = lock(files);
        commit(hub_dir, &link.node)?;
    }
    let (main, there) = fetch_main(hub_dir, link, identity.clone(), 0)?;
    let main = main.ok_or("hub sync: the repository has no main".to_string())?;
    let (lost, head) = {
        let _writers = lock(files);
        commit(hub_dir, &link.node)?;
        let lost = take(hub_dir, &link.node, main)?;
        (lost, git_sync::head_oid(hub_dir)?)
    };
    let repo = git_sync::open_to_write(hub_dir)?;
    let tracking = node_tracking(link);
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

// join:start
//   purpose: Attach a hub to a repository and load it. The first load is one
//            commit deep. Records made here before are kept, under the node
//            name of the connection. A join that was cut off is done again from
//            the start by calling it again.
//   input:  hub directory, the lock of its writers, the name records are
//           written under, storage key, connection record
//           {"url","host_key","node","key"}; a local path or file:// needs
//           neither key
//   output: Ok once the files are checked out and the first sync is done; a
//           failure of that sync is returned, the hub stays joined
//   sideEffects: network; replaces the repository of the hub, writes the key,
//           the worktree and the node name
// join:end
pub(crate) fn join(
    hub_dir: &Path,
    files: &Mutex<()>,
    writer: &RwLock<String>,
    store_key: Option<&StoreKey>,
    record: &str,
) -> Result<(), String> {
    hub_write::check(hub_dir).map_err(|e| format!("hub: join: {e}"))?;
    // The parser's own message may quote the record, which holds the key.
    let connection: Connection = serde_json::from_str(record)
        .map_err(|_| "hub: join: not a connection record".to_string())?;
    if !valid_node(&connection.node) {
        return Err("hub: join: the node name is not bc- and eight of a-z0-9".into());
    }
    let local = is_local(&connection.url);
    if !local && !connection.url.starts_with("ssh://") {
        return Err("hub: join: the address is neither ssh:// nor a local path".into());
    }
    let identity = match local {
        true => None,
        false => Some(identity(&connection.host_key, &connection.key)?),
    };
    if link(hub_dir).is_some() {
        return Err("hub: join: this hub has already joined".into());
    }
    let link = Link {
        url: connection.url,
        host_key: connection.host_key,
        node: connection.node,
    };
    {
        let _writers = lock(files);
        prepare(hub_dir, &link, &connection.key, store_key)?;
    }
    // The local transport of libgit2 has no shallow fetch.
    let depth = i32::from(!local);
    noted(hub_dir, || {
        let (main, _) = fetch_main(hub_dir, &link, identity, depth)?;
        let main = main.ok_or("hub: join: the repository has no main".to_string())?;
        let _writers = lock(files);
        check_out(hub_dir, &link.node, main)?;
        *writer.write().unwrap_or_else(|e| e.into_inner()) = link.node.clone();
        git_sync::add_remote(hub_dir, REMOTE, &link.url)?;
        Ok(())
    })?;
    // The hub is here either way. A refusal of the repository side is in the
    // verdict; anything else (a full disk, no answer) is said, not swallowed.
    sync(hub_dir, files, store_key)
        .map_err(|e| format!("hub: joined and loaded, but the first sync failed: {e}"))
}

// CONTRACT: Whether the repository under the hub is this application's: joined
// by it, made by its own syncs, or not there yet. Anything unreadable is not.
pub(crate) fn history_is_ours(hub_dir: &Path) -> bool {
    !hub_dir.join(".git").exists()
        || state_dir(hub_dir).join("link.json").exists()
        || matches!(has_own_history(hub_dir), Ok(false))
}

// CONTRACT: A remote, or a commit anything but a sync of an unjoined hub made.
fn has_own_history(hub_dir: &Path) -> Result<bool, String> {
    let repo = Repository::open(hub_dir).map_err(failed("join"))?;
    if !repo.remotes().map_err(failed("join"))?.is_empty() {
        return Ok(true);
    }
    if repo.head().and_then(|head| head.peel_to_commit()).is_err() {
        return Ok(false);
    }
    let mut walk = repo.revwalk().map_err(failed("join"))?;
    walk.push_head().map_err(failed("join"))?;
    for id in walk {
        let commit = id
            .and_then(|id| repo.find_commit(id))
            .map_err(failed("join"))?;
        if commit.message_bytes() != SEED_MESSAGE.as_bytes() {
            return Ok(true);
        }
    }
    Ok(false)
}

// prepare:start
//   purpose: A fresh repository holding the connection. A history of the hub's
//            own is refused; the seed commits of syncs made before joining and
//            what a join that did not finish left are not one.
//   input:  hub directory, link, private key ("" for a local repository), storage
//           key
//   output: Ok
//   sideEffects: replaces .git
// prepare:end
fn prepare(
    hub_dir: &Path,
    link: &Link,
    key: &str,
    store_key: Option<&StoreKey>,
) -> Result<(), String> {
    hub_write::check(hub_dir).map_err(at(hub_dir))?;
    let git = hub_dir.join(".git");
    if git.exists() {
        let ours = state_dir(hub_dir).join("link.json").exists();
        // Without HEAD it is the leftover of an init that was cut off.
        if !ours && git.join("HEAD").exists() && has_own_history(hub_dir)? {
            return Err("hub: join: this hub already has a history of its own".into());
        }
        hub_write::remove_dir_all(&git).map_err(at(&git))?;
    }
    let mut options = git2::RepositoryInitOptions::new();
    options.initial_head(BRANCH);
    Repository::init_opts(hub_dir, &options).map_err(failed("join"))?;
    let info = git.join("info");
    hub_write::create_dir_all(&info).map_err(at(&info))?;
    let exclude = info.join("exclude");
    hub_write::write(&exclude, EXCLUDE).map_err(at(&exclude))?;
    let state = state_dir(hub_dir);
    hub_write::create_dir_all(&state).map_err(at(&state))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700))
            .map_err(at(&state))?;
    }
    if !key.is_empty() && !is_local(&link.url) {
        seal::write(&key_path(hub_dir), store_key, key)?;
    }
    let text = serde_json::to_string(link).map_err(|e| e.to_string())?;
    seal::write_private(&state.join("link.json"), text.as_bytes())
}

// check_out:start
//   purpose: Put main's files into the hub directory around what was written
//            here: that is set aside, main checked out, then it is added back.
//   input:  hub directory, node, main
//   output: Ok
//   sideEffects: the worktree, the branch, .mxstate
// check_out:end
fn check_out(hub_dir: &Path, node: &str, main: Oid) -> Result<(), String> {
    let repo = git_sync::open(hub_dir)?;
    let state = hub_dir.join(".mxstate");
    hub_write::create_dir_all(&state).map_err(at(&state))?;
    let marker = state.join(CHECKING_OUT);
    if marker.exists() {
        // A checkout was cut off: its files are main's, not records made here.
        remove_tree_files(&repo, hub_dir, main)?;
    }
    let held = state.join(HELD_DIR);
    set_aside(hub_dir, &held, node)?;
    hub_write::write(&marker, b"").map_err(at(&marker))?;
    unpack::checkout_first(&repo, BRANCH, main)?;
    hub_write::remove_file(&marker).map_err(at(&marker))?;
    put_back(&held, hub_dir)
}

fn remove_tree_files(repo: &Repository, hub_dir: &Path, main: Oid) -> Result<(), String> {
    let tree = repo
        .find_commit(main)
        .and_then(|commit| commit.tree())
        .map_err(failed("join"))?;
    tree.walk(TreeWalkMode::PreOrder, |dir, entry| {
        if entry.kind() != Some(ObjectType::Tree) {
            if let Ok(name) = entry.name() {
                let _ = hub_write::remove_file(&hub_dir.join(format!("{dir}{name}")));
            }
        }
        TreeWalkResult::Ok
    })
    .map_err(failed("join"))
}

// CONTRACT: Files under `dir`, relative and with "/", without .git, .mxstate and
// presence at the top.
fn files_of(dir: &Path) -> Result<Vec<String>, String> {
    let mut found = Vec::new();
    let mut left = vec![String::new()];
    while let Some(prefix) = left.pop() {
        let path = dir.join(&prefix);
        let entries = match std::fs::read_dir(&path) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(at(&path)(e)),
        };
        for entry in entries {
            let entry = entry.map_err(at(&path))?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if prefix.is_empty() && [".git", ".mxstate", "presence"].contains(&name.as_str()) {
                continue;
            }
            let relative = format!("{prefix}{name}");
            match entry.file_type().map_err(at(&path))?.is_dir() {
                true => left.push(format!("{relative}/")),
                false => found.push(relative),
            }
        }
    }
    found.sort();
    Ok(found)
}

// CONTRACT: The name a record made here gets under `node`: its own log and
// journal files are the ones the repository side accepts from it.
fn named_for(relative: &str, node: &str) -> String {
    if relative.starts_with("tasks.") && relative.ends_with(".events.jsonl") {
        format!("tasks.{node}.events.jsonl")
    } else if relative.starts_with("journal.") && relative.ends_with(".jsonl") {
        format!("journal.{node}.jsonl")
    } else {
        relative.to_string()
    }
}

// move_record:start
//   purpose: Move one file: a log's lines are appended, another file is moved
//            only where there is none.
//   input:  source, target
//   output: Ok; the source is gone
//   sideEffects: writes the target
// move_record:end
fn move_record(source: &Path, target: &Path) -> Result<(), String> {
    let content = std::fs::read(source).map_err(at(source))?;
    if let Some(parent) = target.parent() {
        hub_write::create_dir_all(parent).map_err(at(parent))?;
    }
    if target.extension().is_some_and(|e| e == "jsonl") {
        hub_write::append(target, &content).map_err(at(target))?;
    } else if !target.exists() {
        hub_write::write(target, &content).map_err(at(target))?;
    }
    hub_write::remove_file(source).map_err(at(source))
}

fn set_aside(hub_dir: &Path, held: &Path, node: &str) -> Result<(), String> {
    for relative in files_of(hub_dir)? {
        let source = hub_dir.join(&relative);
        let placeholder = [PLACEHOLDER_CARD, PLACEHOLDER_IGNORE]
            .iter()
            .any(|(name, text)| {
                relative == *name && std::fs::read_to_string(&source).is_ok_and(|t| t == *text)
            });
        if placeholder {
            hub_write::remove_file(&source).map_err(at(&source))?;
        } else {
            move_record(&source, &held.join(named_for(&relative, node)))?;
        }
    }
    Ok(())
}

// CONTRACT: Add what was set aside to the checked-out hub; a file main has stays
// main's.
fn put_back(held: &Path, hub_dir: &Path) -> Result<(), String> {
    for relative in files_of(held)? {
        move_record(&held.join(&relative), &hub_dir.join(&relative))?;
    }
    Ok(())
}

// details:start
//   purpose: What the status says about a hub kept in a repository: "joined",
//            "done"/"total" (objects of a running load), "unsent" (this
//            device's ref holds another commit than the hub does), "verdict"
//            and "key_storage" ("plain" or "sealed").
//   input:  hub directory, whether a call is running, the answer to fill
//   output: true when the hub is joined or being loaded from a repository
//   sideEffects: none
// details:end
pub(crate) fn details(hub_dir: &Path, syncing: bool, answer: &mut Map<String, Value>) -> bool {
    let progress = PROGRESS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(hub_dir)
        .copied();
    if let Some((done, total)) = progress {
        answer.insert("done".into(), done.into());
        answer.insert("total".into(), total.into());
    }
    let failure = (!syncing).then(|| last_failure(hub_dir)).flatten();
    let failed = failure.is_some();
    if let Some(failure) = failure {
        answer.insert("verdict".into(), failure);
    }
    let Some(link) = link(hub_dir) else {
        answer.insert("joined".into(), false.into());
        return progress.is_some() || failed;
    };
    answer.insert("joined".into(), true.into());
    if let Some(how) = seal::storage(&key_path(hub_dir)) {
        answer.insert("key_storage".into(), how.into());
    }
    if !syncing && unsent(hub_dir, &link).unwrap_or(false) {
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
        "kind": field(&failure, "kind", OFFLINE),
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
