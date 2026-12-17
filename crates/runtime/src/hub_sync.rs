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
use std::sync::Mutex;
use std::time::SystemTime;

use crate::git_sync::{fetch, push, run_git};
use crate::hub_git::ensure_hub_git;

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
    syncing: AtomicBool,
    last_failed: AtomicBool,
    last_ok: Mutex<Option<SystemTime>>,
}

// HubSync::new:start
//   purpose: Bind the surface to one hub directory.
//   input:  hub_dir
//   output: HubSync
//   sideEffects: none
// HubSync::new:end
impl HubSync {
    pub fn new(hub_dir: impl Into<PathBuf>) -> Self {
        HubSync {
            hub_dir: hub_dir.into(),
            syncing: AtomicBool::new(false),
            last_failed: AtomicBool::new(false),
            last_ok: Mutex::new(None),
        }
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
    pub fn sync(&self) -> Result<HubSyncStatus, String> {
        if self.syncing.swap(true, Ordering::AcqRel) {
            return Ok(HubSyncStatus::Syncing);
        }
        let _in_flight = InFlight(&self.syncing);
        match self.sync_peers() {
            // At least one peer reconciled: remember the moment as a success.
            Ok(true) => {
                if let Ok(mut slot) = self.last_ok.lock() {
                    *slot = Some(SystemTime::now());
                }
                self.last_failed.store(false, Ordering::Release);
                Ok(self.status_when_idle())
            }
            // No peer configured: nothing was synced, so nothing succeeded.
            Ok(false) => {
                self.last_failed.store(true, Ordering::Release);
                Ok(HubSyncStatus::Offline)
            }
            Err(reason) => {
                self.last_failed.store(true, Ordering::Release);
                Err(reason)
            }
        }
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
    fn sync_peers(&self) -> Result<bool, String> {
        ensure_hub_git(&self.hub_dir)?;
        let remotes = run_git(&self.hub_dir, &["remote"])?;
        let peers: Vec<&str> = remotes
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect();
        if peers.is_empty() {
            return Ok(false);
        }
        let branch = run_git(&self.hub_dir, &["symbolic-ref", "--short", "HEAD"])?;
        let mut reconciled = false;
        let mut failures: Vec<String> = Vec::new();
        for peer in peers {
            match fetch(peer, &branch, &self.hub_dir) {
                Ok(_) => match self.reconcile(peer, &branch) {
                    Ok(()) => reconciled = true,
                    Err(reason) => failures.push(reason),
                },
                // A peer that does not carry the catalog branch yet (fresh
                // peer): publish ours instead of treating it as a failure.
                Err(_) => match push(peer, &branch, &self.hub_dir) {
                    Ok(_) => reconciled = true,
                    Err(reason) => failures.push(format!("peer {peer}: {reason}")),
                },
            }
        }
        if !failures.is_empty() {
            return Err(failures.join("; "));
        }
        Ok(reconciled)
    }

    // HubSync::reconcile:start
    //   purpose: After a fetch, decide the one safe direction: publish when
    //            only this node has new commits, fast-forward when only the
    //            peer has them, nothing when equal. Diverged histories are
    //            refused rather than merged blindly.
    //   input:  peer name, branch name
    //   output: Ok(()) or Err(reason)
    //   sideEffects: may push to the peer or fast-forward the catalog
    // HubSync::reconcile:end
    fn reconcile(&self, peer: &str, branch: &str) -> Result<(), String> {
        let local = run_git(&self.hub_dir, &["rev-parse", "HEAD"])?;
        let theirs = run_git(&self.hub_dir, &["rev-parse", "FETCH_HEAD"])?;
        if local == theirs {
            return Ok(());
        }
        let ahead = commit_count(&self.hub_dir, &format!("{theirs}..{local}"))?;
        let behind = commit_count(&self.hub_dir, &format!("{local}..{theirs}"))?;
        match (ahead, behind) {
            (0, 0) => Ok(()),
            (_, 0) => push(peer, branch, &self.hub_dir).map(|_| ()),
            (0, _) => run_git(&self.hub_dir, &["merge", "--ff-only", &theirs]).map(|_| ()),
            _ => Err(format!("hub history diverged from peer {peer}")),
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

// commit_count:start
//   purpose: Number of commits in one range, for the ahead/behind decision.
//   input:  hub_dir, range (e.g. "a..b")
//   output: u64
//   sideEffects: none
// commit_count:end
fn commit_count(hub_dir: &Path, range: &str) -> Result<u64, String> {
    run_git(hub_dir, &["rev-list", "--count", range])?
        .parse()
        .map_err(|e| format!("hub catalog: bad commit count: {e}"))
}

#[cfg(test)]
mod hub_sync_tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;

    // hub_sync_test_tmp:start
    //   purpose: unique throwaway root under the system temp dir
    //   input:   tag for the test
    //   output:  created empty directory path
    //   sideEffects: removes any previous same-named dir, then creates it
    // hub_sync_test_tmp:end
    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("mhs_hubsync_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    fn ok(cwd: &Path, args: &[&str]) -> String {
        run_git(cwd, args)
            .unwrap_or_else(|e| panic!("catalog command {args:?} in {} failed: {e}", cwd.display()))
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
        let branch = ok(&hub, &["symbolic-ref", "--short", "HEAD"]);
        let peer = root.join("peer.git");
        let peer_s = peer.to_str().unwrap();
        ok(&root, &["init", "--bare", "-q", "-b", &branch, peer_s]);
        ok(&hub, &["remote", "add", "origin", peer_s]);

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
        ok(&root, &["clone", "-q", peer_s, work.to_str().unwrap()]);
        ok(&work, &["config", "user.name", "peer"]);
        ok(&work, &["config", "user.email", "peer@example.com"]);
        fs::write(work.join("projects").join("card.md"), "v2-peer").unwrap();
        ok(&work, &["add", "-A"]);
        ok(&work, &["commit", "-q", "-m", "peer: v2"]);
        ok(&work, &["push", "-q", "origin", &branch]);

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
        ok(&hub, &["add", "-A"]);
        ok(&hub, &["commit", "-q", "-m", "node: v3"]);
        assert_eq!(sync.sync().unwrap().state(), "synced");
        assert_eq!(
            ok(&peer, &["show", &format!("{branch}:projects/card.md")]),
            "v3-local",
            "the node's own catalog commit must reach the peer"
        );

        // A failed call turns the status offline until one succeeds again.
        ok(&hub, &["remote", "set-url", "origin", root.join("gone.git").to_str().unwrap()]);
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
        let branch = ok(&hub, &["symbolic-ref", "--short", "HEAD"]);
        ok(&hub, &["config", "user.name", "node"]);
        ok(&hub, &["config", "user.email", "node@example.com"]);

        let a = root.join("a.git");
        let b = root.join("b.git");
        let (a_s, b_s) = (a.to_str().unwrap(), b.to_str().unwrap());
        ok(&root, &["init", "--bare", "-q", "-b", &branch, a_s]);
        ok(&root, &["init", "--bare", "-q", "-b", &branch, b_s]);
        ok(&hub, &["remote", "add", "a", a_s]);
        ok(&hub, &["remote", "add", "b", b_s]);

        // Fresh peers: the catalog is published to both.
        assert_eq!(sync.sync().unwrap().state(), "synced");
        for peer in [&a, &b] {
            assert_eq!(
                ok(peer, &["show", &format!("{branch}:projects/card.md")]),
                "v1",
                "the catalog must reach {}",
                peer.display()
            );
        }

        // Peer a advances: the catalog fast-forwards and publishes to b.
        let wa = root.join("wa");
        ok(&root, &["clone", "-q", a_s, wa.to_str().unwrap()]);
        ok(&wa, &["config", "user.name", "peer-a"]);
        ok(&wa, &["config", "user.email", "peer-a@example.com"]);
        fs::write(wa.join("projects").join("card.md"), "v2").unwrap();
        ok(&wa, &["add", "-A"]);
        ok(&wa, &["commit", "-q", "-m", "peer a: v2"]);
        ok(&wa, &["push", "-q", "origin", &branch]);

        assert_eq!(sync.sync().unwrap().state(), "synced");
        assert_eq!(
            fs::read_to_string(hub.join("projects").join("card.md")).unwrap(),
            "v2"
        );
        assert_eq!(
            ok(&b, &["show", &format!("{branch}:projects/card.md")]),
            "v2"
        );

        // Peer b advances: the same in the other direction. Two calls because
        // the peers are walked in name order: the first pulls b's commit into
        // the catalog, the second publishes it to a.
        let wb = root.join("wb");
        ok(&root, &["clone", "-q", b_s, wb.to_str().unwrap()]);
        ok(&wb, &["config", "user.name", "peer-b"]);
        ok(&wb, &["config", "user.email", "peer-b@example.com"]);
        fs::write(wb.join("projects").join("card.md"), "v3").unwrap();
        ok(&wb, &["add", "-A"]);
        ok(&wb, &["commit", "-q", "-m", "peer b: v3"]);
        ok(&wb, &["push", "-q", "origin", &branch]);

        assert_eq!(sync.sync().unwrap().state(), "synced");
        assert_eq!(
            fs::read_to_string(hub.join("projects").join("card.md")).unwrap(),
            "v3"
        );
        assert_eq!(sync.sync().unwrap().state(), "synced");
        assert_eq!(
            ok(&a, &["show", &format!("{branch}:projects/card.md")]),
            "v3"
        );

        // The catalog's own commit is published to both peers.
        fs::write(hub.join("projects").join("card.md"), "v4").unwrap();
        ok(&hub, &["add", "-A"]);
        ok(&hub, &["commit", "-q", "-m", "node: v4"]);
        assert_eq!(sync.sync().unwrap().state(), "synced");
        for peer in [&a, &b] {
            assert_eq!(
                ok(peer, &["show", &format!("{branch}:projects/card.md")]),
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
        let branch = ok(&hub, &["symbolic-ref", "--short", "HEAD"]);

        let live = root.join("live.git");
        let live_s = live.to_str().unwrap();
        ok(&root, &["init", "--bare", "-q", "-b", &branch, live_s]);
        // "dead" sorts before "live": the live peer is reached only when the
        // call keeps going after the dead one.
        ok(
            &hub,
            &[
                "remote",
                "add",
                "dead",
                root.join("gone.git").to_str().unwrap(),
            ],
        );
        ok(&hub, &["remote", "add", "live", live_s]);

        assert!(
            sync.sync().is_err(),
            "an unreachable peer is still an error"
        );
        assert_eq!(sync.status(), HubSyncStatus::Offline);
        assert_eq!(
            ok(&live, &["show", &format!("{branch}:projects/card.md")]),
            "v1",
            "the live peer must be reconciled despite the dead one"
        );

        // With the dead peer gone the same catalog syncs again.
        ok(&hub, &["remote", "remove", "dead"]);
        assert_eq!(sync.sync().unwrap().state(), "synced");

        let _ = fs::remove_dir_all(&root);
    }
}
