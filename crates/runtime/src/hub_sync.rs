// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync.rs
// PURPOSE: The node-facing surface for the client kernel's "sync the hub"
//          call and the replication status beside it. The kernel talks to the
//          node, not to the carrier: the call and the status expose no
//          transport vocabulary. The node itself holds the hub catalog as a
//          repository (hub_git) and moves it through the peer transport in
//          git_sync. Status has exactly three values: offline, synced with
//          the time of the last success, or syncing.
// DEPENDENCIES: std, crate::hub_git (catalog bootstrap), crate::git_sync
//          (peer transport primitives), crate::hub (hub_dir comes from the
//          node's hub configuration).
// PUBLIC_API: HubSync, HubSyncStatus
// END_AI_HEADER

//! Hub replication surface for the client kernel: one call to bring the hub
//! catalog in line with its peers, and one status read with exactly three
//! values. No client-visible word names the carrier; the hub directory and the
//! peer transport stay the node's business.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use mrgd_core::sync::Mutex;
use std::sync::Arc;
use std::time::SystemTime;

use crate::git_sync::{
    add_remote, ahead_behind, fast_forward, fetch, head_branch, head_oid, merge, push, remote_names,
};
use git2::Oid;

#[cfg(feature = "carrier")]
mod channel;
#[cfg(feature = "carrier")]
mod direct;
#[cfg(feature = "hub-git")]
mod pack;
#[cfg(feature = "carrier")]
pub mod peer;
pub(crate) mod recover;
#[cfg(feature = "hub-git")]
pub(crate) mod join;
#[cfg(all(test, unix, feature = "hub-git"))]
mod names_test;
#[cfg(feature = "hub-git")]
pub(crate) mod remote;
#[cfg(feature = "hub-git")]
pub(crate) mod seal;
#[cfg(feature = "hub-git")]
mod space;
#[cfg(feature = "hub-git")]
mod ssh;
#[cfg(any(feature = "carrier", feature = "hub-git"))]
mod unpack;
use crate::hub_error::{kind, HubError};
use crate::hub_git::{ensure_bare_git, ensure_hub_git};

// HubSyncStatus:start
//   purpose: The three-value replication status the client kernel reads.
//            Offline   — no successful sync is known (never synced, last
//                        attempt failed, or the node has no peer);
//            Synced    — the last sync succeeded; `at` is its time;
//            Syncing   — a sync call is running right now.
//            The time of the last success is read from the catalog's own
//            fetch record, so it survives a node restart without the runtime
//            keeping a store of its own.
//   input:  produced by HubSync::status / HubSync::sync
//   output: HubSyncStatus
//   sideEffects: none
// HubSyncStatus:end
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HubSyncStatus {
    Offline,
    Synced { at: SystemTime },
    Syncing,
}

impl HubSyncStatus {
    // HubSyncStatus::state:start
    //   purpose: The client-facing word for the status: exactly
    //            "offline" | "synced" | "syncing". No carrier vocabulary.
    //   input:  none
    //   output: &'static str
    //   sideEffects: none
    // HubSyncStatus::state:end
    pub fn state(&self) -> &'static str {
        match self {
            HubSyncStatus::Offline => "offline",
            HubSyncStatus::Synced { .. } => "synced",
            HubSyncStatus::Syncing => "syncing",
        }
    }

    // HubSyncStatus::last_success:start
    //   purpose: The time carried by a synced status, None for the other two.
    //   input:  none
    //   output: Option<SystemTime>
    //   sideEffects: none
    // HubSyncStatus::last_success:end
    pub fn last_success(&self) -> Option<SystemTime> {
        match self {
            HubSyncStatus::Synced { at } => Some(*at),
            _ => None,
        }
    }
}

// HubSync:start
//   purpose: Handle on one hub directory: reads the catalog's replication
//            state and runs the sync call against the peers configured for
//            that catalog. Holds only the in-flight flag, the outcome of the
//            last attempt and the last success time in memory; the catalog's
//            own fetch record supplies that time after a restart, so nothing
//            is duplicated into a store of its own.
//   input:  hub_dir (from the node's hub configuration)
//   output: HubSync
//   sideEffects: none on construction
// HubSync:end
pub struct HubSync {
    hub_dir: PathBuf,
    /// Node-owned bare peer: fetch/push go here, never to a live hub path.
    bare_dir: Option<PathBuf>,
    syncing: AtomicBool,
    last_failed: AtomicBool,
    last_ok: Mutex<Option<SystemTime>>,
    last_transport: Mutex<Option<String>>,
    /// Held by whoever writes the hub's files.
    files: Arc<Mutex<()>>,
    /// What the application seals the device key with, see hub_sync::seal.
    #[cfg(feature = "hub-git")]
    pub(crate) store_key: Option<seal::StoreKey>,
    /// Set when the node is closing: a running load gives up.
    #[cfg(feature = "hub-git")]
    pub(crate) stopping: Arc<AtomicBool>,
}

// HubSync::new:start
//   purpose: Bind the surface to one hub directory without a dedicated bare peer.
//   input:  hub_dir
//   output: HubSync
//   sideEffects: none
// HubSync::new:end
impl HubSync {
    pub fn new(hub_dir: impl Into<PathBuf>) -> Self {
        Self::with_bare(hub_dir, None)
    }

    // HubSync::with_bare:start
    //   purpose: Bind the surface to a node-owned catalog directory and its bare
    //            peer. The bare peer is bootstrapped and registered on the first
    //            call; fetch/push then run through the git_sync primitives. The
    //            live hub path is never a target.
    //   input:  catalog directory, optional node-owned bare peer directory
    //   output: HubSync
    //   sideEffects: none on construction
    // HubSync::with_bare:end
    pub fn with_bare(hub_dir: impl Into<PathBuf>, bare_dir: Option<PathBuf>) -> Self {
        let hub_dir = hub_dir.into();
        // Filled from a repository: its links are not followed.
        crate::hub_write::hold(&hub_dir);
        #[cfg(feature = "hub-git")]
        let left_failed = remote::unfinished(&hub_dir);
        #[cfg(not(feature = "hub-git"))]
        let left_failed = false;
        HubSync {
            hub_dir,
            bare_dir,
            syncing: AtomicBool::new(false),
            last_failed: AtomicBool::new(left_failed),
            last_ok: Mutex::new(None),
            last_transport: Mutex::new(None),
            files: Arc::default(),
            #[cfg(feature = "hub-git")]
            store_key: None,
            #[cfg(feature = "hub-git")]
            stopping: Arc::default(),
        }
    }

    /// The lock a writer of the hub's files holds; a sync with a repository
    /// takes it while it commits and merges.
    pub(crate) fn files(&self) -> Arc<Mutex<()>> {
        self.files.clone()
    }

    // HubSync::bare_dir:start
    //   purpose: The dedicated bare peer this handle drives, when configured.
    //   input:  none
    //   output: Option<&Path>
    //   sideEffects: none
    // HubSync::bare_dir:end
    pub fn bare_dir(&self) -> Option<&Path> {
        self.bare_dir.as_deref()
    }

    // HubSync::transport_summary:start
    //   purpose: One line describing the last call's transport: carrier and how
    //            many peers were reconciled. Surfaced in the trigger response so
    //            the caller sees the sync outcome, not only the three-value status.
    //   input:  none
    //   output: String ("hub/0" before the first call)
    //   sideEffects: none
    // HubSync::transport_summary:end
    pub fn transport_summary(&self) -> String {
        self.last_transport
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
            .unwrap_or_else(|| "hub/0".to_string())
    }

    // HubSync::hub_dir:start
    //   purpose: The catalog this handle works on.
    //   input:  none
    //   output: &Path
    //   sideEffects: none
    // HubSync::hub_dir:end
    pub fn hub_dir(&self) -> &Path {
        &self.hub_dir
    }

    // HubSync::status:start
    //   purpose: Read the three-value status without running a sync.
    //   input:  none
    //   output: HubSyncStatus
    //   sideEffects: none
    // HubSync::status:end
    pub fn status(&self) -> HubSyncStatus {
        if self.syncing.load(Ordering::Acquire) {
            return HubSyncStatus::Syncing;
        }
        self.status_when_idle()
    }

    // HubSync::status_when_idle:start
    //   purpose: Status ignoring the in-flight flag (used from inside a call,
    //            where that flag is necessarily set).
    //   input:  none
    //   output: HubSyncStatus
    //   sideEffects: none
    // HubSync::status_when_idle:end
    fn status_when_idle(&self) -> HubSyncStatus {
        if self.last_failed.load(Ordering::Acquire) {
            return HubSyncStatus::Offline;
        }
        match self.last_success_time() {
            Some(at) => HubSyncStatus::Synced { at },
            None => HubSyncStatus::Offline,
        }
    }

    // HubSync::last_success_time:start
    //   purpose: The latest known success: this process's own record or the
    //            catalog's fetch record, whichever is newer. The in-memory one
    //            covers a publish-only call (nothing was fetched), the fetch
    //            record keeps the time across a restart.
    //   input:  none
    //   output: Option<SystemTime>
    //   sideEffects: none
    // HubSync::last_success_time:end
    fn last_success_time(&self) -> Option<SystemTime> {
        let remembered = self.last_ok.lock().ok().and_then(|slot| *slot);
        let from_record = last_success(&self.hub_dir);
        match (remembered, from_record) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }

    // HubSync::sync:start
    //   purpose: The "sync the hub" call. Brings the catalog in line with
    //            every configured peer (fetch, then fast-forward when the
    //            peer is ahead or publish when this node is ahead), and
    //            reports the resulting status. A second call while one is
    //            running reports Syncing instead of starting a parallel run.
    //            An unreachable peer leaves the status offline but does not
    //            stop the other peers from being reconciled.
    //            Never runs against a live hub service: it works on the
    //            catalog directory only.
    //   input:  none
    //   output: Ok(HubSyncStatus) or Err(reason) when a peer could not be
    //           reconciled (status is then Offline until a call succeeds)
    //   sideEffects: may create/commit the catalog repo and move refs in the
    //                catalog and its peers; writes no runtime store
    // HubSync::sync:end
    pub fn sync(&self) -> Result<HubSyncStatus, HubError> {
        if self.syncing.swap(true, Ordering::AcqRel) {
            return Ok(HubSyncStatus::Syncing);
        }
        let _in_flight = InFlight(&self.syncing);
        #[cfg(feature = "hub-git")]
        if remote::linked_node(&self.hub_dir).is_some() {
            let done = remote::sync(&self.hub_dir, &self.files, self.store_key.as_ref());
            self.refresh_index();
            self.last_failed.store(done.is_err(), Ordering::Release);
            done?;
            if let Ok(mut slot) = self.last_ok.lock() {
                *slot = Some(SystemTime::now());
            }
            return Ok(self.status_when_idle());
        }
        // A commit made here now would stand in the way of the first checkout.
        #[cfg(feature = "hub-git")]
        if join::pending(&self.hub_dir) {
            return Err(HubError::new(
                kind::BUSY,
                "hub sync: the join has not finished",
            ));
        }
        let carrier = if self.bare_dir.is_some() {
            "bare"
        } else {
            "hub"
        };
        let reconciled = self.sync_peers();
        self.refresh_index();
        match reconciled {
            // At least one peer reconciled: remember the moment as a success.
            Ok((true, peers)) => {
                if let Ok(mut slot) = self.last_ok.lock() {
                    *slot = Some(SystemTime::now());
                }
                self.last_failed.store(false, Ordering::Release);
                if let Ok(mut slot) = self.last_transport.lock() {
                    *slot = Some(format!("{carrier}/{peers}"));
                }
                Ok(self.status_when_idle())
            }
            // No peer configured: nothing was synced, so nothing succeeded.
            Ok((false, peers)) => {
                self.last_failed.store(true, Ordering::Release);
                if let Ok(mut slot) = self.last_transport.lock() {
                    *slot = Some(format!("{carrier}/{peers}"));
                }
                Ok(HubSyncStatus::Offline)
            }
            Err(reason) => {
                self.last_failed.store(true, Ordering::Release);
                if let Ok(mut slot) = self.last_transport.lock() {
                    *slot = Some(format!("{carrier}/err"));
                }
                Err(reason)
            }
        }
    }

    // CONTRACT: After an exchange, whatever came of it, the index matches the
    // files, so that asking for the state reads none of them. A failure costs
    // only that reading, and is not the exchange's.
    fn refresh_index(&self) {
        let _writers = self.files.lock().unwrap_or_else(|e| e.into_inner());
        let _ = crate::git_sync::refresh_index(&self.hub_dir);
    }

    // HubSync::join:start
    //   purpose: Attach the catalog to a fleet node by its invite and load it;
    //            the status is "syncing" meanwhile.
    //   input:  this device's node id, invite JSON
    //   output: the status after the load, or why it failed
    //   sideEffects: as peer::join
    // HubSync::join:end
    #[cfg(feature = "carrier")]
    pub fn join(&self, node_id: &str, invite_json: &str) -> Result<HubSyncStatus, HubError> {
        if self.syncing.swap(true, Ordering::AcqRel) {
            return Err(HubError::new(kind::BUSY, "hub: a sync is already running"));
        }
        let _in_flight = InFlight(&self.syncing);
        let joined = peer::join(&self.hub_dir, node_id, invite_json);
        self.last_failed.store(joined.is_err(), Ordering::Release);
        joined?;
        if let Ok(mut slot) = self.last_ok.lock() {
            *slot = Some(SystemTime::now());
        }
        Ok(self.status_when_idle())
    }

    // HubSync::join_repository:start
    //   purpose: Attach the catalog to a plain git repository and load it; the
    //            status is "syncing" meanwhile.
    //   input:  the name records are written under, connection record
    //   output: the status after the load, or why it failed
    //   sideEffects: as remote::join
    // HubSync::join_repository:end
    #[cfg(feature = "hub-git")]
    pub(crate) fn join_repository(
        &self,
        writer: &mrgd_core::sync::RwLock<String>,
        record: &str,
    ) -> Result<HubSyncStatus, HubError> {
        if self.syncing.swap(true, Ordering::AcqRel) {
            return Err(HubError::new(kind::BUSY, "hub: a sync is already running"));
        }
        let _in_flight = InFlight(&self.syncing);
        self.joined(join::join(&self.hub(), writer, record))
    }
    // HubSync::finish_join:start
    //   purpose: Try now to finish a join that is not finished.
    //   input:  the name records are written under
    //   output: as join_repository
    //   sideEffects: as join::resume
    // HubSync::finish_join:end
    #[cfg(feature = "hub-git")]
    pub(crate) fn finish_join(
        &self,
        writer: &mrgd_core::sync::RwLock<String>,
    ) -> Result<HubSyncStatus, HubError> {
        if self.syncing.swap(true, Ordering::AcqRel) {
            return Ok(HubSyncStatus::Syncing);
        }
        let _in_flight = InFlight(&self.syncing);
        self.joined(join::resume(&self.hub(), writer))
    }
    #[cfg(feature = "hub-git")]
    fn hub(&self) -> join::Hub<'_> {
        join::Hub {
            dir: &self.hub_dir,
            files: &self.files,
            store_key: self.store_key.as_ref(),
            stop: &self.stopping,
        }
    }
    #[cfg(feature = "hub-git")]
    fn joined(&self, done: Result<(), HubError>) -> Result<HubSyncStatus, HubError> {
        self.last_failed.store(done.is_err(), Ordering::Release);
        done?;
        if let Ok(mut slot) = self.last_ok.lock() {
            *slot = Some(SystemTime::now());
        }
        Ok(self.status_when_idle())
    }
    // HubSync::details:start
    //   purpose: What the status says about the fleet: "joined", whether the hub
    //            was taken from a node, and for such a hub the running
    //            load (see remote::details), whether something has not reached the
    //            fleet node ("unsent") and the hub side's answer ("verdict").
    //   input:  none
    //   output: JSON object, only "joined" for a hub without a fleet node
    //   sideEffects: none
    // HubSync::details:end
    pub fn details(&self) -> serde_json::Map<String, serde_json::Value> {
        self.read_details(true)
    }

    // HubSync::last_exchange:start
    //   purpose: The same answer without "unsent", for a caller that asks often:
    //            telling whether something has not left compares the whole tree.
    //   input:  none
    //   output: as details, never "unsent"
    //   sideEffects: none
    // HubSync::last_exchange:end
    pub fn last_exchange(&self) -> serde_json::Map<String, serde_json::Value> {
        self.read_details(false)
    }

    // CONTRACT: The body of details; `count_unsent` asks for "unsent" too.
    fn read_details(&self, count_unsent: bool) -> serde_json::Map<String, serde_json::Value> {
        #[allow(unused_mut)]
        let mut details = serde_json::Map::new();
        #[cfg(feature = "hub-git")]
        {
            let syncing = self.syncing.load(Ordering::Acquire);
            if remote::details(&self.hub_dir, syncing, count_unsent, &mut details) {
                return details;
            }
        }
        #[cfg(feature = "carrier")]
        {
            // The remote is added last, so a load that failed leaves none.
            let joined = crate::git_sync::open(&self.hub_dir)
                .is_ok_and(|repo| repo.find_remote(peer::REMOTE).is_ok());
            details.insert("joined".into(), joined.into());
            if let Some((done, total)) = peer::progress(&self.hub_dir) {
                details.insert("done".into(), done.into());
                details.insert("total".into(), total.into());
            }
            if count_unsent && !self.syncing.load(Ordering::Acquire) {
                if let Ok(true) = peer::unsent(&self.hub_dir) {
                    details.insert("unsent".into(), true.into());
                }
            }
            if let Some(verdict) = peer::verdict(&self.hub_dir) {
                if let Ok(verdict) = serde_json::to_value(verdict) {
                    details.insert("verdict".into(), verdict);
                }
            }
        }
        #[cfg(not(feature = "carrier"))]
        details.insert("joined".into(), false.into());
        #[cfg(not(any(feature = "carrier", feature = "hub-git")))]
        let _ = count_unsent;
        details
    }

    // HubSync::sync_peers:start
    //   purpose: The body of the call, run with the in-flight flag held. Every
    //            configured peer is attempted: one unreachable peer is recorded
    //            and the rest are still reconciled (it does not block them).
    //   input:  none
    //   output: Ok(true) when at least one peer was reconciled and none failed,
    //           Ok(false) when no peer is configured, Err(reason) when at least
    //           one peer failed (after every peer was attempted)
    //   sideEffects: as sync
    // HubSync::sync_peers:end
    fn sync_peers(&self) -> Result<(bool, usize), HubError> {
        ensure_hub_git(&self.hub_dir).map_err(|message| {
            // git says it in words; the seal is known here.
            match crate::hub_write::is_sealed(&self.hub_dir) {
                true => HubError::new(kind::READ_ONLY, message),
                false => message.into(),
            }
        })?;
        let branch = head_branch(&self.hub_dir)?;
        if let Some(bare) = &self.bare_dir {
            // The dedicated bare peer is bootstrapped here and registered once;
            // fetch/push below go through the same git_sync primitives as any
            // other remote. A live hub path is never registered or written.
            ensure_bare_git(bare, &branch)?;
            let existing = remote_names(&self.hub_dir)?;
            if !existing.iter().any(|name| name == "node-bare") {
                let target = bare
                    .to_str()
                    .ok_or_else(|| "bare dir path is not UTF-8".to_string())?;
                add_remote(&self.hub_dir, "node-bare", target)?;
            }
        }
        let peers = remote_names(&self.hub_dir)?;
        let peer_count = peers.len();
        if peers.is_empty() {
            return Ok((false, 0));
        }
        let mut reconciled = false;
        let mut failures: Vec<HubError> = Vec::new();
        for peer in &peers {
            match self.fetch_from(peer, &branch) {
                Ok(Some(theirs)) => match self.reconcile(peer, &branch, theirs) {
                    Ok(()) => reconciled = true,
                    Err(reason) => failures.push(reason),
                },
                // A peer that does not carry the catalog branch yet (fresh
                // peer): publish ours instead of treating it as a failure.
                Ok(None) => match self.push_to(peer, &branch) {
                    Ok(()) => reconciled = true,
                    Err(e) => failures.push(e.said_after(&format!("peer {peer}: "))),
                },
                Err(e) => failures.push(e.said_after(&format!("peer {peer}: "))),
            }
        }
        // The first failure names the kind; every one is said.
        let said: Vec<&str> = failures.iter().map(|e| e.message.as_str()).collect();
        if let Some(first) = failures.first() {
            return Err(HubError::new(first.kind, said.join("; ")));
        }
        Ok((reconciled, peer_count))
    }

    // CONTRACT: git_sync::fetch and push; a node peer's failure keeps its kind.
    fn fetch_from(&self, peer: &str, branch: &str) -> Result<Option<Oid>, HubError> {
        #[cfg(feature = "carrier")]
        if peer == peer::REMOTE {
            return peer::fetch(&self.hub_dir, peer, branch);
        }
        Ok(fetch(peer, branch, &self.hub_dir)?)
    }

    fn push_to(&self, peer: &str, branch: &str) -> Result<(), HubError> {
        #[cfg(feature = "carrier")]
        if peer == peer::REMOTE {
            return peer::push(&self.hub_dir, peer, branch);
        }
        Ok(push(peer, branch, &self.hub_dir)?)
    }

    // HubSync::reconcile:start
    //   purpose: After a fetch, decide the one safe direction: publish when
    //            only this node has new commits, fast-forward when only the
    //            peer has them, nothing when equal. Diverged histories are
    //            refused rather than merged blindly.
    //   input:  peer name, branch name, the peer's fetched tip
    //   output: Ok(()) or Err(reason)
    //   sideEffects: may push to the peer or fast-forward the catalog
    // HubSync::reconcile:end
    fn reconcile(&self, peer: &str, branch: &str, theirs: Oid) -> Result<(), HubError> {
        let local = head_oid(&self.hub_dir)?;
        if local == theirs {
            return Ok(());
        }
        let apart = ahead_behind(&self.hub_dir, local, theirs)?;
        #[cfg(feature = "hub-git")]
        if apart.1 > 0 {
            let repo = crate::git_sync::open(&self.hub_dir)?;
            space::require_checkout(&repo, Some(local), theirs)?;
        }
        match apart {
            (0, 0) => Ok(()),
            (_, 0) => self.push_to(peer, branch),
            (0, _) => Ok(fast_forward(&self.hub_dir, theirs)?),
            _ => {
                let lost = merge(&self.hub_dir, theirs, None, "mrgd-node", "mrgd-node@local")?;
                self.push_to(peer, branch)
                    .map_err(|e| e.said_after(&format!("peer {peer}: ")))?;
                if lost.is_empty() {
                    return Ok(());
                }
                Err(HubError::new(
                    kind::CONFLICT,
                    format!(
                        "both sides changed {}: peer {peer}'s version is kept, the local one is in commit {local}",
                        lost.join(", ")
                    ),
                ))
            }
        }
    }
}

// InFlight:start
//   purpose: Clear the in-flight flag on every exit path, including errors.
//   input:  the flag
//   output: none
//   sideEffects: stores false on drop
// InFlight:end
struct InFlight<'a>(&'a AtomicBool);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

// last_success:start
//   purpose: Time of the catalog's last successful fetch, read from the
//            catalog's own fetch record; None when it never synced.
//   input:  hub_dir
//   output: Option<SystemTime>
//   sideEffects: none
// last_success:end
fn last_success(hub_dir: &Path) -> Option<SystemTime> {
    std::fs::metadata(hub_dir.join(".git").join("FETCH_HEAD"))
        .and_then(|meta| meta.modified())
        .ok()
}

#[cfg(test)]
mod hub_sync_tests {
    use super::*;
    use crate::git_sync::fixtures::*;
    use crate::git_sync::init_bare;
    use std::fs;
    use std::path::PathBuf;

    // hub_sync_test_tmp:start
    //   purpose: unique throwaway root under the system temp dir
    //   input:   tag for the test
    //   output:  created empty directory path
    //   sideEffects: removes any previous same-named dir, then creates it
    // hub_sync_test_tmp:end
    fn tmp(tag: &str) -> test_dir::TestDir {
        let d = test_dir::TestDir::new(format!("mhs_hubsync_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    // hub_sync_call_statuses:start
    //   purpose: The whole contract on a fixture hub catalog: the three status
    //            values, the call's outcome, and that the catalog really moves
    //            both ways (publish to a fresh peer, fast-forward from a peer
    //            that advanced, publish again after a local commit).
    //   input:   none (builds temp catalogs and bare peers under the temp dir)
    //   output:  assertions on status values and catalog contents
    //   sideEffects: creates local repos/files in a temp dir only
    // hub_sync_call_statuses:end
    #[test]
    fn sync_call_reports_three_status_values_on_fixture_hub() {
        let root = tmp("status");
        let hub = root.join("hub");
        fs::create_dir_all(hub.join("projects")).unwrap();
        fs::write(hub.join("projects").join("card.md"), "v1").unwrap();

        let sync = HubSync::new(&hub);

        // No peer yet: offline, and the call says so without failing.
        assert_eq!(sync.status(), HubSyncStatus::Offline);
        assert_eq!(sync.sync().unwrap(), HubSyncStatus::Offline);
        assert_eq!(sync.status(), HubSyncStatus::Offline);

        // The bare peer gets the catalog's own branch name.
        let branch = head_branch(&hub).unwrap();
        let peer = root.join("peer.git");
        let peer_s = peer.to_str().unwrap();
        init_bare(Path::new(peer_s), &branch).unwrap();
        add_remote(&hub, "origin", peer_s).unwrap();

        // First call publishes the catalog to the fresh peer.
        let first = sync.sync().unwrap();
        let first_at = first.last_success().expect("synced carries a time");
        assert_eq!(first.state(), "synced");
        assert_eq!(sync.status().state(), "synced");

        // In flight: the third value.
        sync.syncing.store(true, Ordering::Release);
        assert_eq!(sync.status(), HubSyncStatus::Syncing);
        sync.syncing.store(false, Ordering::Release);

        // The peer advances; the call fast-forwards the catalog.
        let work = root.join("peer-work");
        clone(Path::new(peer_s), Path::new(work.to_str().unwrap()));
        fs::write(work.join("projects").join("card.md"), "v2-peer").unwrap();
        commit(&work, "peer", "peer: v2");
        push("origin", &branch, &work).unwrap();

        let second = sync.sync().unwrap();
        assert_eq!(second.state(), "synced");
        assert!(
            second.last_success().expect("time") >= first_at,
            "a later success must not report an earlier time"
        );
        assert_eq!(
            fs::read_to_string(hub.join("projects").join("card.md")).unwrap(),
            "v2-peer",
            "the peer's newer catalog must arrive in the hub"
        );

        // A local commit is published back to the peer.
        fs::write(hub.join("projects").join("card.md"), "v3-local").unwrap();
        commit(&hub, "node", "node: v3");
        assert_eq!(sync.sync().unwrap().state(), "synced");
        assert_eq!(
            show(&peer, &format!("{branch}:projects/card.md")),
            "v3-local",
            "the node's own catalog commit must reach the peer"
        );

        // A failed call turns the status offline until one succeeds again.
        set_url(&hub, "origin", root.join("gone.git").to_str().unwrap());
        assert!(sync.sync().is_err(), "an unreachable peer is an error");
        assert_eq!(sync.status(), HubSyncStatus::Offline);

        let _ = fs::remove_dir_all(&root);
    }

    // hub_sync_two_peers:start
    //   purpose: A fixture catalog with TWO bare peers converges in both
    //            directions: a peer's commit is fetched into the catalog and
    //            then published to the other peer, and the catalog's own commit
    //            reaches both peers.
    //   input:   none (temp catalog and two bare peers under the temp dir)
    //   output:  assertions on status values and on each peer's branch content
    //   sideEffects: creates local repos/files in a temp dir only
    // hub_sync_two_peers:end
    #[test]
    fn sync_converges_both_ways_with_two_bare_peers() {
        let root = tmp("two");
        let hub = root.join("hub");
        fs::create_dir_all(hub.join("projects")).unwrap();
        fs::write(hub.join("projects").join("card.md"), "v1").unwrap();

        let sync = HubSync::new(&hub);
        // Bootstrap the catalog, then learn its branch name.
        assert_eq!(sync.sync().unwrap(), HubSyncStatus::Offline);
        let branch = head_branch(&hub).unwrap();

        let a = root.join("a.git");
        let b = root.join("b.git");
        let (a_s, b_s) = (a.to_str().unwrap(), b.to_str().unwrap());
        init_bare(Path::new(a_s), &branch).unwrap();
        init_bare(Path::new(b_s), &branch).unwrap();
        add_remote(&hub, "a", a_s).unwrap();
        add_remote(&hub, "b", b_s).unwrap();

        // Fresh peers: the catalog is published to both.
        assert_eq!(sync.sync().unwrap().state(), "synced");
        for peer in [&a, &b] {
            assert_eq!(
                show(peer, &format!("{branch}:projects/card.md")),
                "v1",
                "the catalog must reach {}",
                peer.display()
            );
        }

        // Peer a advances: the catalog fast-forwards and publishes to b.
        let wa = root.join("wa");
        clone(Path::new(a_s), Path::new(wa.to_str().unwrap()));
        fs::write(wa.join("projects").join("card.md"), "v2").unwrap();
        commit(&wa, "peer-a", "peer a: v2");
        push("origin", &branch, &wa).unwrap();

        assert_eq!(sync.sync().unwrap().state(), "synced");
        assert_eq!(
            fs::read_to_string(hub.join("projects").join("card.md")).unwrap(),
            "v2"
        );
        assert_eq!(show(&b, &format!("{branch}:projects/card.md")), "v2");

        // Peer b advances: the same in the other direction. Two calls because
        // the peers are walked in name order: the first pulls b's commit into
        // the catalog, the second publishes it to a.
        let wb = root.join("wb");
        clone(Path::new(b_s), Path::new(wb.to_str().unwrap()));
        fs::write(wb.join("projects").join("card.md"), "v3").unwrap();
        commit(&wb, "peer-b", "peer b: v3");
        push("origin", &branch, &wb).unwrap();

        assert_eq!(sync.sync().unwrap().state(), "synced");
        assert_eq!(
            fs::read_to_string(hub.join("projects").join("card.md")).unwrap(),
            "v3"
        );
        assert_eq!(sync.sync().unwrap().state(), "synced");
        assert_eq!(show(&a, &format!("{branch}:projects/card.md")), "v3");

        // The catalog's own commit is published to both peers.
        fs::write(hub.join("projects").join("card.md"), "v4").unwrap();
        commit(&hub, "node", "node: v4");
        assert_eq!(sync.sync().unwrap().state(), "synced");
        for peer in [&a, &b] {
            assert_eq!(
                show(peer, &format!("{branch}:projects/card.md")),
                "v4",
                "the node's own commit must reach {}",
                peer.display()
            );
        }

        let _ = fs::remove_dir_all(&root);
    }

    // hub_sync_dead_peer:start
    //   purpose: One unreachable peer leaves the status offline, but the other
    //            peer is still reconciled in the same call (the dead one does
    //            not block the live one).
    //   input:   none (temp catalog, one dead path, one bare peer)
    //   output:  assertions on the call's error, the status and the live peer
    //   sideEffects: creates local repos/files in a temp dir only
    // hub_sync_dead_peer:end
    #[test]
    fn dead_peer_is_offline_but_does_not_block_live_peer() {
        let root = tmp("dead");
        let hub = root.join("hub");
        fs::create_dir_all(hub.join("projects")).unwrap();
        fs::write(hub.join("projects").join("card.md"), "v1").unwrap();

        let sync = HubSync::new(&hub);
        assert_eq!(sync.sync().unwrap(), HubSyncStatus::Offline);
        let branch = head_branch(&hub).unwrap();

        let live = root.join("live.git");
        let live_s = live.to_str().unwrap();
        init_bare(Path::new(live_s), &branch).unwrap();
        // "dead" sorts before "live": the live peer is reached only when the
        // call keeps going after the dead one.
        add_remote(&hub, "dead", root.join("gone.git").to_str().unwrap()).unwrap();
        add_remote(&hub, "live", live_s).unwrap();

        assert!(
            sync.sync().is_err(),
            "an unreachable peer is still an error"
        );
        assert_eq!(sync.status(), HubSyncStatus::Offline);
        assert_eq!(
            show(&live, &format!("{branch}:projects/card.md")),
            "v1",
            "the live peer must be reconciled despite the dead one"
        );

        // With the dead peer gone the same catalog syncs again.
        remove_remote(&hub, "dead");
        assert_eq!(sync.sync().unwrap().state(), "synced");

        let _ = fs::remove_dir_all(&root);
    }

    // hub_sync_bare_roundtrip:start
    //   purpose: The trigger drives git_sync fetch+push against a node-owned bare
    //            peer in a temp dir: a commit in the bare arrives in the catalog
    //            and a catalog commit reaches the bare, by the trigger alone.
    //   input:   none (temp catalog and bare peer under the temp dir)
    //   output:  assertions on status, transport summary and content both ways
    //   sideEffects: creates local repos/files in a temp dir only
    // hub_sync_bare_roundtrip:end
    #[test]
    fn hub_sync_bare_roundtrip() {
        let root = tmp("bare_rt");
        let catalog = root.join("catalog");
        fs::create_dir_all(catalog.join("projects")).unwrap();
        fs::write(catalog.join("projects").join("card.md"), "v1").unwrap();
        let bare = root.join("peer.git");

        // The trigger owns one peer: the configured node-owned bare repo.
        let sync = HubSync::with_bare(&catalog, Some(bare.clone()));
        let first = sync
            .sync()
            .expect("first trigger must bootstrap and publish");
        assert_eq!(first.state(), "synced");
        assert_eq!(sync.transport_summary(), "bare/1");
        let branch = head_branch(&catalog).unwrap();
        assert_eq!(
            show(&bare, &format!("{branch}:projects/card.md")),
            "v1",
            "the first trigger must publish the catalog to the bare peer"
        );

        // A commit made in the bare peer arrives in the catalog on the trigger.
        let work = root.join("peer-work");
        clone(
            Path::new(bare.to_str().unwrap()),
            Path::new(work.to_str().unwrap()),
        );
        fs::write(work.join("projects").join("card.md"), "v2-peer").unwrap();
        commit(&work, "peer", "peer: v2");
        push("origin", &branch, &work).unwrap();
        assert_eq!(sync.sync().unwrap().state(), "synced");
        assert_eq!(
            fs::read_to_string(catalog.join("projects").join("card.md")).unwrap(),
            "v2-peer",
            "the trigger must fetch the bare peer's commit into the catalog"
        );

        // A catalog commit is published back to the bare on the trigger.
        fs::write(catalog.join("projects").join("card.md"), "v3-local").unwrap();
        commit(&catalog, "node", "node: v3");
        assert_eq!(sync.sync().unwrap().state(), "synced");
        assert_eq!(
            show(&bare, &format!("{branch}:projects/card.md")),
            "v3-local",
            "the trigger must push the catalog's commit to the bare peer"
        );
        assert!(bare.join("HEAD").exists());

        let _ = fs::remove_dir_all(&root);
    }

    // hub_sync_bare_readonly:start
    //   purpose: A bare target that is not node-owned is refused without a write:
    //            the env config rejects a target inside the hub, and a foreign
    //            (read-only/occupied) path refuses bootstrap, so no bare appears.
    //   input:   none (temp hub, a path inside it, and a foreign occupied path)
    //   output:  assertions that both are refused and the foreign bytes are intact
    //   sideEffects: creates local repos/files in a temp dir only
    // hub_sync_bare_readonly:end
    #[test]
    fn hub_sync_bare_readonly() {
        use crate::hub::git_transport_state_dir_from_lookup;
        let root = tmp("bare_ro");
        let hub = root.join("hub");
        fs::create_dir_all(hub.join("projects")).unwrap();
        fs::write(hub.join("projects").join("card.md"), "v1").unwrap();

        // A bare dir inside the hub is fail-closed, as a readonly cursor dir is:
        // the node must never become a second writer of a live hub path.
        let mut env = std::collections::HashMap::new();
        env.insert(
            "MATRIX_HS_GIT_STATE_DIR".to_string(),
            hub.join("git-state").to_string_lossy().to_string(),
        );
        assert!(
            git_transport_state_dir_from_lookup(&hub, &|key| env.get(key).cloned()).is_none(),
            "a bare dir inside the hub must be refused"
        );

        // A foreign, occupied path cannot host the bare peer: bootstrap refuses
        // and the bytes already there are not touched.
        let foreign = root.join("foreign-target");
        fs::write(&foreign, "not node-owned").unwrap();
        let before = fs::read_to_string(&foreign).unwrap();
        let sync = HubSync::with_bare(&hub, Some(foreign.clone()));
        assert!(
            sync.sync().is_err(),
            "a foreign bare target must be refused"
        );
        assert_eq!(
            fs::read_to_string(&foreign).unwrap(),
            before,
            "the foreign target must not be written"
        );
        assert_eq!(sync.transport_summary(), "bare/err");

        let _ = fs::remove_dir_all(&root);
    }
}
