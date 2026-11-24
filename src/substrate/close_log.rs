//! Session close-reason logging for the cluster data plane.
//!
//! Each node appends one line to its own log when an obfs/zenoh session closes:
//!   CLOSE-REASON <сторона> <причина> mono=<ms> wall=<unix_secs>
//!
//! <сторона> is one of:
//!   initiator — this node asked for the session to close (operator signal)
//!   replica   — this node detected a peer transport vanish without asking
//!
//! <причина> is the best reason the high-level Zenoh API exposes:
//!   signal  — the close was triggered by SIGUSR1 (operator / scenario)
//!   eof     — a peer transport disappeared with no close request from this side
//!             (TCP FIN/RST, keepalive timeout or lease expiry all land here;
//!             zenoh 1.9 surfaces no distinct cause for a lost peer, so the
//!             field reports what is observable and the distinction is a known gap
//!             still to be measured on the live link).
//!
//! When MRGD_CLOSE_DIAG is set the SIGUSR1 handler is installed; without it
//! SIGUSR1 keeps its default action (terminate), so production is unchanged.
//! The line is written only when MRGD_OBSERV is enabled, so the scenario opts
//! in through both variables and a quiet deployment stays quiet.
//!
//! WHAT IT DOES NOT DO. It does not open or close a session; it observes the
//! session already held by ClusterState and reacts to a signal. The peer set is
//! polled with session.info().peers_zid(), which zenoh's base (non-unstable)
//! API exposes and which drops a peer the moment its transport is removed.

#[cfg(feature = "cluster")]
use std::collections::HashSet;

#[cfg(feature = "cluster")]
use tokio::sync::watch;

// close_diags_wanted:start
//   purpose: Whether the operator signal that closes this node's session should
//            be armed. Opt-in so a node in production keeps SIGUSR1's default
//            (terminate) and only a diagnosed run trades it for a clean close.
//   input:  none (reads MRGD_CLOSE_DIAG)
//   output: bool — true when the variable is set to a non-empty value
//   sideEffects: reads the environment once on first call
// close_diags_wanted:end
pub fn close_diags_wanted() -> bool {
    std::env::var("MRGD_CLOSE_DIAG")
        .map(|v| !v.is_empty())
        .unwrap_or(false)
}

// close_reason_line:start
//   purpose: Build the one log line this module owns.
//   input:  side — "initiator" or "replica"; reason — e.g. "signal" or "eof"
//   output: "CLOSE-REASON <side> <reason> mono=<ms> wall=<unix_secs>"
//   sideEffects: reads the process (mono) and the wall clocks
// close_reason_line:end
pub fn close_reason_line(side: &str, reason: &str) -> String {
    format!(
        "CLOSE-REASON {side} {reason} mono={} wall={}",
        crate::substrate::observ::mono_millis(),
        crate::substrate::observ::wall_unix_secs()
    )
}

// emit_close:start
//   purpose: Write one ready CLOSE-REASON line to stderr (the node log) when
//            observability is enabled. Kept in one place so every caller writes
//            through the same gate; the line itself comes from close_reason_line
//            plus any suffix the caller appends (e.g. which peer vanished).
//   input:  line — the full line to write
//   output: none
//   sideEffects: writes to stderr when MRGD_OBSERV is set; no-op otherwise
// emit_close:end
pub fn emit_close(line: &str) {
    if !crate::substrate::observ::enabled() {
        return;
    }
    eprintln!("{line}");
}

#[cfg(feature = "cluster")]
// peers:start
//   purpose: Snapshot the current set of connected peer ZenohIds.
//   input:  session — an open zenoh::Session (Arc-backed, cheap to clone)
//   output: HashSet<ZenohId> of peers connected right now
//   sideEffects: one info() query; no mutation
// peers:end
async fn peers(session: &zenoh::Session) -> HashSet<zenoh::session::ZenohId> {
    // peers_zid() resolves to Box<dyn Iterator<Item = ZenohId>>; collect directly.
    session.info().peers_zid().await.collect()
}

#[cfg(feature = "cluster")]
// spawn:start
//   purpose: Start the two halves of close-reason logging for one node:
//            (1) a SIGUSR1 handler that closes this node's zenoh session when
//                MRGD_CLOSE_DIAG is set, logging "CLOSE-REASON initiator signal";
//            (2) a peer-watch task that polls the session's peer set and logs
//                "CLOSE-REASON replica eof" for every peer that vanishes
//                without this node asking. The watcher runs only when
//                MRGD_OBSERV is set, so a quiet deployment neither writes nor
//                polls; and it stops once this node closes its own session, so
//                an initiator never reports its former peers as replica losses.
//   input:  session — the master zenoh::Session (cloned per watcher, cheap);
//           shutdown — fires when the cluster state drops, ending the watcher
//   output: none
//   sideEffects: may install a SIGUSR1 handler; spawns one background task
// spawn:end
pub fn spawn(session: zenoh::Session, mut shutdown: watch::Receiver<()>) {
    use std::sync::Arc;

    // A node that closed its own session is an initiator, not a replica of its
    // former peers: once its handler fires, the watcher below stops instead of
    // reporting every vanished peer as a replica loss.
    let initiated = Arc::new(std::sync::atomic::AtomicBool::new(false));

    // (1) operator signal -> initiator close (opt-in)
    if close_diags_wanted() {
        install_sigusr1_close(session.clone(), Arc::clone(&initiated));
    }

    // (2) peer watcher -> replica close lines (observability opt-in)
    if !crate::substrate::observ::enabled() {
        return;
    }
    let seen_own_close = Arc::clone(&initiated);
    tokio::spawn(async move {
        // Let the mesh form before the baseline is taken: nodes dial in over the
        // first seconds, and a peer that arrives after the baseline is not a loss.
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        let mut known = peers(&session).await;
        // A poll tick is far shorter than a disconnect, so a vanished peer is
        // seen within a second or two; the timeout only bounds how long a
        // silently-dead tick can stall the watcher before it re-checks.
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(1));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = shutdown.changed() => break,
                _ = ticker.tick() => {}
            }
            // The initiator's own close is not a peer loss: stop before polling
            // so former peers are never reported as replica lines on this node.
            if seen_own_close.load(std::sync::atomic::Ordering::Relaxed) {
                break;
            }
            let now = peers(&session).await;
            for gone in known.difference(&now) {
                emit_close(&format!(
                    "{} peer_zid={gone}",
                    close_reason_line("replica", "eof")
                ));
            }
            // peers that (re)appeared are learned silently; only a loss is a close
            known = now;
        }
    });
}

#[cfg(feature = "cluster")]
// install_sigusr1_close:start
//   purpose: Arm SIGUSR1 to close this node's zenoh session (initiator) instead
//            of terminating. Installs a tokio signal handler; if that fails it
//            falls back to SIG_IGN so the signal can never kill the node before
//            the watcher has logged. Marks initiated before closing so the peer
//            watcher stops and never reports former peers as replica losses.
//   input:  session — the master session to close; initiated — set true on fire
//   output: none
//   sideEffects: installs a process-wide SIGUSR1 disposition (opt-in only)
// install_sigusr1_close:end
fn install_sigusr1_close(
    session: zenoh::Session,
    initiated: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    use tokio::signal::unix::{signal, SignalKind};
    match signal(SignalKind::user_defined1()) {
        Ok(mut s) => {
            tokio::spawn(async move {
                while s.recv().await.is_some() {
                    initiated.store(true, std::sync::atomic::Ordering::Relaxed);
                    emit_close(&close_reason_line("initiator", "signal"));
                    if let Err(e) = session.close().await {
                        eprintln!("[matrix-hs] CLOSE-REASON initiator signal: session close failed: {e}");
                    }
                }
            });
        }
        Err(e) => {
            eprintln!("[matrix-hs] SIGUSR1 listener unavailable ({e}); setting SIG_IGN");
            // SAFETY: SIG_IGN installation is async-signal-safe and done once at startup.
            unsafe {
                libc::signal(libc::SIGUSR1, libc::SIG_IGN);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    // close_reason_wall_test:start
    //   purpose: The close line carries the wall (UTC unix epoch second) and mono (ms since start) stamps.
    //   input:  side, reason
    //   output: line starts with "CLOSE-REASON <side> <reason>" and carries mono= and wall=
    //   sideEffects: none
    // close_reason_wall_test:end
    #[test]
    fn close_reason_line_carries_wall_time() {
        let line = super::close_reason_line("initiator", "signal");
        assert!(line.starts_with("CLOSE-REASON initiator signal"), "{line}");
        assert!(line.contains("mono="), "{line}");
        assert!(line.contains("wall="), "{line}");
        let wall = line.split("wall=").nth(1).expect("wall= in close line");
        let secs: u64 = wall.trim().parse().expect("wall must be a unix epoch second");
        assert!(secs > 1_500_000_000, "wall must be a plausible unix epoch second: {secs}");
    }
}
