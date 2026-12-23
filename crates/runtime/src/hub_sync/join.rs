// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/join.rs
// PURPOSE: The first load of a hub from a plain git repository: join by one
//          connection record, and finish by itself a join that was cut off.
// INTENT: A join is not finished while link.json is there and the remote is
//         not (it is added last). joining.json beside it keeps the attempts.
//         git cannot resume a pack, so a download that was cut starts again;
//         a pack that arrived whole is kept, and what is cut after it (the
//         checkout) goes on without the network. An attempt is repeated only
//         when the repository has answered before and did not refuse: a wrong
//         address or a revoked key is said once and left to the user.
// DEPENDENCIES: crate::git_sync, crate::hub_write,
//          crate::hub_sync::{remote, seal, space, ssh, unpack, HubSync},
//          crate::hub_error, git2, serde_json
// PUBLIC_API (crate): join, resume, pending, details, history_is_ours, Hub,
//          Retrier
// END_AI_HEADER

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use git2::{ObjectType, Oid, Repository, TreeWalkMode, TreeWalkResult};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::remote::{
    self, at, failed, is_local, key_path, lock, state_dir, Link, Load, BRANCH, CHECKING_OUT,
    EXCLUDE, REMOTE,
};
use super::seal::{self, StoreKey};
use super::{space, ssh, unpack, HubSync};
use crate::hub_error::{kind, HubError};
use crate::{git_sync, hub_write};

const HELD_DIR: &str = "pre-join";
const RECORD: &str = "joining.json";
/// Seconds before the second attempt; each next pause is twice as long.
const FIRST_PAUSE: u64 = 5;
const LONGEST_PAUSE: u64 = 300;
// The first project card and the ignore file that opening an empty hub makes.
const PLACEHOLDER_CARD: (&str, &str) = ("projects/home.md", "# Home\n");
const PLACEHOLDER_IGNORE: (&str, &str) = (".gitignore", ".mxstate/\n");
const SEED_MESSAGE: &str = "chore: seed hub git catalog\n";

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

// CONTRACT: How far a join that is not finished has got.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
struct Joining {
    attempt: u32,
    /// The repository has answered in some attempt.
    answered: bool,
    /// No further attempt by itself.
    stopped: bool,
    retry_at: Option<u64>,
    /// Main, once its objects are all here.
    fetched: Option<String>,
    phase: String,
    received: u64,
}

fn saved(hub_dir: &Path) -> Joining {
    std::fs::read_to_string(state_dir(hub_dir).join(RECORD))
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default()
}

fn save(hub_dir: &Path, joining: &Joining) -> Result<(), HubError> {
    let path = state_dir(hub_dir).join(RECORD);
    let text = serde_json::to_string(joining).map_err(|e| e.to_string())?;
    hub_write::replace(&path, text).map_err(at(&path))
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

// CONTRACT: The pause after attempt number `attempt`.
fn pause(attempt: u32) -> u64 {
    FIRST_PAUSE
        .saturating_mul(1 << attempt.saturating_sub(1).min(16))
        .min(LONGEST_PAUSE)
}

fn stored_link(hub_dir: &Path) -> Option<Link> {
    let text = std::fs::read_to_string(state_dir(hub_dir).join("link.json")).ok()?;
    serde_json::from_str(&text).ok()
}

/// Whether a join was begun here and is not finished.
pub(crate) fn pending(hub_dir: &Path) -> bool {
    stored_link(hub_dir).is_some() && remote::linked_node(hub_dir).is_none()
}

// details:start
//   purpose: For a join that goes on by itself: "state":"joining", "attempt",
//            "retry_at" and, between attempts, the "phase" and "received" of the
//            last one.
//   input:  hub directory that has not joined, the answer to fill
//   output: whether a join was begun here
//   sideEffects: none
// details:end
pub(crate) fn details(hub_dir: &Path, answer: &mut Map<String, Value>) -> bool {
    if stored_link(hub_dir).is_none() {
        return false;
    }
    let joining = saved(hub_dir);
    if !joining.stopped && joining.attempt > 0 {
        answer.insert("state".into(), "joining".into());
        answer.insert("attempt".into(), joining.attempt.into());
        answer.insert("retry_at".into(), joining.retry_at.into());
        answer
            .entry("phase")
            .or_insert_with(|| joining.phase.into());
        answer
            .entry("received")
            .or_insert_with(|| joining.received.into());
    }
    true
}

/// The hub a join works on.
pub(crate) struct Hub<'a> {
    pub dir: &'a Path,
    /// Held by whoever writes the hub's files.
    pub files: &'a Mutex<()>,
    pub store_key: Option<&'a StoreKey>,
    /// Set when the node is closing.
    pub stop: &'a Arc<AtomicBool>,
}

// join:start
//   purpose: Attach a hub to a repository and load it. The first load is one
//            commit deep. Records made here before are kept, under the node
//            name of the connection. A join of the same connection that was cut
//            off goes on from what it had, with the key given now.
//   input:  hub, the name records are written under, connection record
//           {"url","host_key","node","key"}; a local path or file:// needs
//           neither key
//   output: Ok once the files are checked out and the first sync is done; a
//           failure of that sync is returned, the hub stays joined
//   sideEffects: network; replaces the repository of the hub, writes the key,
//           the worktree and the node name
// join:end
pub(crate) fn join(hub: &Hub, writer: &RwLock<String>, record: &str) -> Result<(), HubError> {
    writable(hub.dir)?;
    let unreadable = |what: &str| HubError::new(kind::RECORD, what);
    // The parser's own message may quote the record, which holds the key.
    let connection: Connection = serde_json::from_str(record)
        .map_err(|_| unreadable("hub: join: not a connection record"))?;
    if !valid_node(&connection.node) {
        return Err(unreadable(
            "hub: join: the node name is not bc- and eight of a-z0-9",
        ));
    }
    let local = is_local(&connection.url);
    if !local && !connection.url.starts_with("ssh://") {
        return Err(HubError::new(
            kind::ADDRESS,
            "hub: join: the address is neither ssh:// nor a local path",
        ));
    }
    if !local {
        ssh::check(&connection.url)
            .map_err(|e| HubError::new(kind::ADDRESS, format!("hub: join: {e}")))?;
        remote::identity(&connection.host_key, &connection.key)?;
    }
    if remote::linked_node(hub.dir).is_some() {
        return Err(HubError::new(
            kind::JOINED,
            "hub: join: this hub has already joined",
        ));
    }
    let link = Link {
        url: connection.url,
        host_key: connection.host_key,
        node: connection.node,
    };
    {
        let _writers = lock(hub.files);
        if stored_link(hub.dir).as_ref() == Some(&link) {
            if !local {
                let path = key_path(hub.dir);
                seal::write(&path, hub.store_key, &connection.key)?;
            }
            let joining = saved(hub.dir);
            let again = Joining {
                attempt: 0,
                stopped: false,
                retry_at: None,
                ..joining
            };
            save(hub.dir, &again)?;
            // What was said of the earlier key says nothing about this one.
            remote::forget_failure(hub.dir)?;
        } else {
            prepare(hub.dir, &link, &connection.key, hub.store_key)?;
        }
    }
    resume(hub, writer)
}

// resume:start
//   purpose: One attempt to finish the join begun here, then the first sync.
//   input:  hub, the name records are written under
//   output: as `join`
//   sideEffects: network; joining.json, the worktree, the remote, the node name
// resume:end
pub(crate) fn resume(hub: &Hub, writer: &RwLock<String>) -> Result<(), HubError> {
    writable(hub.dir)?;
    let link = stored_link(hub.dir).ok_or("hub: join: nothing to finish")?;
    let mut joining = saved(hub.dir);
    joining.attempt = joining.attempt.saturating_add(1);
    joining.stopped = false;
    joining.retry_at = None;
    joining.phase = "connect".into();
    joining.received = 0;
    save(hub.dir, &joining)?;
    remote::show(
        hub.dir,
        Load {
            phase: "connect",
            ..Load::default()
        },
    );
    let done = remote::noted(hub.dir, || load(hub, &link, &mut joining, writer));
    remote::shown_done(hub.dir);
    if let Err(failure) = done {
        // Closing is not a failure to wait after.
        if !hub.stop.load(Ordering::SeqCst) {
            let answered = [kind::REVOKED, kind::REFUSED, kind::SERVER_KEY];
            joining.stopped = answered.contains(&failure.kind) || !joining.answered;
            joining.retry_at = (!joining.stopped).then(|| now() + pause(joining.attempt));
        }
        save(hub.dir, &joining)?;
        return Err(failure);
    }
    let record = state_dir(hub.dir).join(RECORD);
    hub_write::remove_file(&record).map_err(at(&record))?;
    // The hub is here either way. A refusal of the repository side is in the
    // verdict; anything else (a full disk, no answer) is said, not swallowed.
    remote::sync(hub.dir, hub.files, hub.store_key)
        .map_err(|e| e.said_after("hub: joined and loaded, but the first sync failed: "))
}

fn writable(hub_dir: &Path) -> Result<(), HubError> {
    hub_write::check(hub_dir).map_err(|e| HubError::new(kind::READ_ONLY, format!("hub: join: {e}")))
}

// load:start
//   purpose: Get main, unless an earlier attempt got it whole, and check it out.
//   input:  hub, link, the attempt's record, the name records are written under
//   output: Ok once the hub is joined
//   sideEffects: network; objects, the worktree, the remote, the record
// load:end
fn load(
    hub: &Hub,
    link: &Link,
    joining: &mut Joining,
    writer: &RwLock<String>,
) -> Result<(), HubError> {
    space::require(hub.dir, 0)?;
    let have = joining
        .fetched
        .as_deref()
        .and_then(|text| Oid::from_str(text).ok())
        .filter(|main| {
            git_sync::open(hub.dir)
                .is_ok_and(|repo| repo.find_commit(*main).and_then(|c| c.tree()).is_ok())
        });
    let main = match have {
        Some(main) => main,
        None => download(hub, link, joining)?,
    };
    joining.phase = "unpack".into();
    save(hub.dir, joining)?;
    let _writers = lock(hub.files);
    let unpacking = Load {
        phase: "unpack",
        received: joining.received,
        ..Load::default()
    };
    remote::show(hub.dir, unpacking);
    check_out(hub.dir, &link.node, main, &|done, total| {
        remote::show(
            hub.dir,
            Load {
                done,
                total,
                ..unpacking
            },
        )
    })?;
    *writer.write().unwrap_or_else(|e| e.into_inner()) = link.node.clone();
    git_sync::add_remote(hub.dir, REMOTE, &link.url)?;
    Ok(())
}

// download:start
//   purpose: Fetch main for the first checkout, one commit deep, and keep in
//            the record what a later attempt needs.
//   input:  hub, link, the attempt's record
//   output: main, all its objects here; why not, "refused" when the repository
//           side ended the call with an error before any answer
//   sideEffects: network; objects, the record
// download:end
fn download(hub: &Hub, link: &Link, joining: &mut Joining) -> Result<Oid, HubError> {
    let mut identity = remote::keys(hub.dir, link, hub.store_key)?;
    if let Some(identity) = &mut identity {
        identity.stop = hub.stop.clone();
    }
    // The local transport of libgit2 has no shallow fetch.
    let depth = i32::from(!is_local(&link.url));
    // What is known so far is written as soon as bytes come: a killed process
    // leaves it.
    let seen = Mutex::new(joining.clone());
    let taken = |received: u64| {
        let mut seen = seen.lock().unwrap_or_else(|e| e.into_inner());
        if received > 0 && !seen.answered {
            seen.answered = true;
            seen.phase = "download".into();
            let _ = save(hub.dir, &seen);
        }
        seen.received = received;
        seen.phase = "download".into();
        remote::show(
            hub.dir,
            Load {
                phase: "download",
                received,
                ..Load::default()
            },
        );
        !hub.stop.load(Ordering::SeqCst)
    };
    let (fetched, heard) = remote::fetch_main(hub.dir, link, identity, depth, &taken);
    *joining = seen.into_inner().unwrap_or_else(|e| e.into_inner());
    joining.answered |= heard.answered;

    let main = match fetched {
        Ok((main, _)) => main
            .ok_or_else(|| HubError::new(kind::REFUSED, "hub: join: the repository has no main"))?,
        Err(failure) if heard.denied && failure.kind == kind::OFFLINE => {
            return Err(HubError::new(kind::REFUSED, failure.message))
        }
        // The repository has answered at this address before.
        Err(failure) if joining.answered && failure.kind == kind::ADDRESS => {
            return Err(HubError::new(kind::OFFLINE, failure.message))
        }
        Err(failure) => return Err(failure),
    };
    joining.answered = true;
    joining.fetched = Some(main.to_string());
    save(hub.dir, joining)?;
    Ok(main)
}

fn valid_node(node: &str) -> bool {
    node.strip_prefix("bc-").is_some_and(|rest| {
        rest.len() == 8
            && rest
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    })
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
) -> Result<(), HubError> {
    hub_write::check(hub_dir).map_err(at(hub_dir))?;
    let git = hub_dir.join(".git");
    if git.exists() {
        let ours = state_dir(hub_dir).join("link.json").exists();
        // Without HEAD it is the leftover of an init that was cut off.
        if !ours && git.join("HEAD").exists() && has_own_history(hub_dir)? {
            return Err(HubError::new(
                kind::JOINED,
                "hub: join: this hub already has a history of its own",
            ));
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
//   input:  hub directory, node, main, a watcher of (files written, in all)
//   output: Ok
//   sideEffects: the worktree, the branch, .mxstate
// check_out:end
fn check_out(
    hub_dir: &Path,
    node: &str,
    main: Oid,
    written: &dyn Fn(usize, usize),
) -> Result<(), HubError> {
    let repo = git_sync::open(hub_dir)?;
    let state = hub_dir.join(".mxstate");
    hub_write::create_dir_all(&state).map_err(at(&state))?;
    let marker = state.join(CHECKING_OUT);
    let held = state.join(HELD_DIR);
    // Cut off after the checkout: what was set aside is all that is left.
    if repo.head().and_then(|head| head.peel_to_commit()).is_ok() {
        if marker.exists() {
            hub_write::remove_file(&marker).map_err(at(&marker))?;
        }
        return put_back(&held, hub_dir);
    }
    if marker.exists() {
        // A checkout was cut off: its files are main's, not records made here.
        remove_tree_files(&repo, hub_dir, main)?;
    }
    // An index of a cut checkout would name files that are not there.
    let index = repo.path().join("index");
    if index.exists() {
        hub_write::remove_file(&index).map_err(at(&index))?;
    }
    space::require(hub_dir, tree_bytes(&repo, main)?)?;
    set_aside(hub_dir, &held, node)?;
    hub_write::write(&marker, b"").map_err(at(&marker))?;
    unpack::checkout_first(&repo, BRANCH, main, written)?;
    hub_write::remove_file(&marker).map_err(at(&marker))?;
    put_back(&held, hub_dir)
}

// CONTRACT: What the files of a commit take when written out.
fn tree_bytes(repo: &Repository, main: Oid) -> Result<u64, String> {
    let odb = repo.odb().map_err(failed("join"))?;
    let tree = repo
        .find_commit(main)
        .and_then(|commit| commit.tree())
        .map_err(failed("join"))?;
    let mut bytes = 0;
    tree.walk(TreeWalkMode::PreOrder, |_, entry| {
        if entry.kind() == Some(ObjectType::Blob) {
            bytes += odb
                .read_header(entry.id())
                .map_or(0, |(size, _)| size as u64);
        }
        TreeWalkResult::Ok
    })
    .map_err(failed("join"))?;
    Ok(bytes)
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
fn files_of(dir: &Path) -> Result<Vec<String>, HubError> {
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
fn move_record(source: &Path, target: &Path) -> Result<(), HubError> {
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

fn set_aside(hub_dir: &Path, held: &Path, node: &str) -> Result<(), HubError> {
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
fn put_back(held: &Path, hub_dir: &Path) -> Result<(), HubError> {
    for relative in files_of(held)? {
        move_record(&held.join(&relative), &hub_dir.join(&relative))?;
    }
    Ok(())
}

/// The thread of a node that takes up a join which is not finished.
pub(crate) struct Retrier {
    wake: Option<Sender<()>>,
    thread: Option<JoinHandle<()>>,
    stop: Arc<AtomicBool>,
}

impl Retrier {
    // Retrier::start:start
    //   purpose: Make the attempts of an unfinished join: one at once, then
    //            after the pauses joining.json names.
    //   input:  the node's sync handle, the name records are written under,
    //           what to do once an attempt has joined the hub
    //   output: the handle; dropping it gives up a running load and waits
    //   sideEffects: a thread for the life of the node
    // Retrier::start:end
    pub(crate) fn start(
        sync: Arc<HubSync>,
        writer: Arc<RwLock<String>>,
        joined: impl Fn() + Send + 'static,
    ) -> Retrier {
        let (wake, woken) = channel();
        let stop = sync.stopping.clone();
        let thread = std::thread::Builder::new()
            .name("hub-join".into())
            .spawn(move || {
                let mut at_once = true;
                while !sync.stopping.load(Ordering::SeqCst) {
                    let dir: PathBuf = sync.hub_dir().into();
                    let waits = pending(&dir).then(|| saved(&dir)).filter(|j| !j.stopped);
                    let due = match &waits {
                        None => None,
                        Some(_) if at_once => Some(0),
                        // A clock set back does not put an attempt off for longer.
                        Some(j) => Some(
                            j.retry_at
                                .map_or(0, |when| when.saturating_sub(now()).min(LONGEST_PAUSE)),
                        ),
                    };
                    at_once = false;
                    let slept = match due {
                        Some(0) => {
                            let _ = sync.finish_join(&writer);
                            if !pending(&dir) {
                                joined();
                                continue;
                            }
                            // Another call may hold the hub, or nothing could be
                            // written: not at once again.
                            woken.recv_timeout(Duration::from_secs(1))
                        }
                        Some(seconds) => woken.recv_timeout(Duration::from_secs(seconds)),
                        None => woken.recv().map_err(|_| RecvTimeoutError::Disconnected),
                    };
                    if slept == Err(RecvTimeoutError::Disconnected) {
                        break;
                    }
                }
            })
            .ok();
        Retrier {
            wake: Some(wake),
            thread,
            stop,
        }
    }

    /// Something may have changed: see again what is due.
    pub(crate) fn look(&self) {
        if let Some(wake) = &self.wake {
            let _ = wake.send(());
        }
    }
}

impl Drop for Retrier {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.wake = None;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    // CONTRACT: Pauses between attempts: 5 seconds, doubling, at most 300.
    #[test]
    fn pauses_grow_from_five_seconds_to_five_minutes() {
        let pauses: Vec<u64> = (1..=9).map(super::pause).collect();
        assert_eq!(pauses, [5, 10, 20, 40, 80, 160, 300, 300, 300]);
        assert_eq!(super::pause(u32::MAX), 300);
    }
}
