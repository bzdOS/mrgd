// START_AI_HEADER
// MODULE: matrix-hs/src/main.rs
// PURPOSE: Binary entry-point.  Binds the axum router on the address from
//          MATRIX_HS_LISTEN (default 127.0.0.1:8448, the Matrix default port).
//
//          Persistence: when MATRIX_HS_DATA_DIR is set, build_state calls
//          persist::replay_from_dir to restore rooms/accounts/aliases from the
//          append-only journals before starting the listener.  Unset → pure in-memory.
//          After replay, compact_all is called to collapse duplicate re-appends and
//          keep journal size O(unique events).
//
//          cluster feature: opens a Zenoh session and enables multi-master delta-CRDT
//          sync.  Endpoints (both comma-separated) come from:
//            MATRIX_HS_ZENOH_CONNECT — connect/endpoints (e.g. "tcp/peer-host:7448")
//            MATRIX_HS_ZENOH_LISTEN  — listen/endpoints  (e.g. "tcp/0.0.0.0:7448")
//          A cross-host peer needs one side to LISTEN on a known port and the other to
//          CONNECT to it (multicast/gossip scouting does not cross subnets).  With neither
//          var set the server starts in peer mode with scouting off (opt in: MATRIX_HS_ZENOH_SCOUTING=on).
//          MATRIX_HS_ZENOH_PREFIX controls the key prefix (default "mrgd/matrix/room").
//
//          Distributed barrier (cluster feature) — coordination-free grow-set:
//            Username AND alias uniqueness is implemented WITHOUT a distributed lock or
//            coordinator.  Each node uses GrowSetClaimStore (mrgd::substrate::barrier_growset):
//            local optimistic claim + publish to a Zenoh grow-set
//            (mrgd/coupling/barrier/claims) + deterministic ReconcileDriver resolves the
//            rare concurrent-claim conflict identically on every node (min ts, node_id
//            winner).
//
//            Loser handler dispatches by key prefix:
//              mx:username: → AppState::mark_rename_required (username account flagged)
//              mx:alias:    → AppState::mark_alias_relinquished (alias removed locally)
//
//            The CP path (RoutedClaimStore + BarrierCoordinator) is PARKED (not wired in):
//            the types are compiled and tested but not started here.  It can be re-enabled
//            for the OTK barrier (Policy::Strict) in a future milestone.
//
//            MATRIX_HS_BARRIER_KEY — CRDT key prefix for grow-set transport
//                                    (default "mrgd/coupling/barrier").
//            MATRIX_HS_NODE_ID     — stable node identifier for tiebreaking
//                                    (default: "node-<pid>").
//
//          Catch-up (cluster feature) — Zenoh pub/sub does NOT replay to subscribers
//          that were absent, so anything published while a node was unreachable is
//          lost to it unless it asks. This node both serves and asks, over wildcards:
//            Serving: two queryables, "<prefix>/*/history" (a room's RoomLog delta)
//              and "<prefix>/*/state" (its current state), each answering from live
//              state at query time. One per node, not one per room — a per-room
//              queryable declared at startup could never serve a room created later.
//            Asking: one GET per channel, covering every room every peer has. The
//              room_id is read off each REPLY key, so a room this node has never
//              heard of identifies itself. See catchup_pass.
//            When: once after replay+compaction (startup), and thereafter from a
//              background task whenever the peer set grows or a backstop timer
//              elapses — that is what recovers a node that stayed UP through a
//              partition. Safe to repeat because a pass is idempotent.
//            Startup waits for a peer AND for that peer's signing key before asking:
//              caught-up PDUs are signature-verified, so querying before the key
//              lands recovers rooms with every event in them rejected.
//            Best-effort throughout: no peer, or a timeout, → proceed with local
//              state, no error.
// DEPENDENCIES: tokio, axum, matrix_hs
// END_AI_HEADER

use mrgd::persist::{compact_all, replay_from_dir};
#[cfg(feature = "cluster")]
use mrgd::state::{ClusterConfig, ClusterState};
use mrgd::{router, AppState};
#[cfg(feature = "cluster")]
use mrgd::substrate::barrier_growset::{GrowSetClaimStore, ReconcileDriver};
#[cfg(feature = "cluster")]
use mrgd::substrate::crdt::ZenohCrdtSink;
#[cfg(feature = "cluster")]
use mrgd::substrate::matrix_events::delta_to_bytes;
use std::{net::SocketAddr, path::PathBuf};
#[cfg(feature = "cluster")]
use std::{sync::Arc, time::Duration};

#[cfg(target_os = "freebsd")]
mod memprobe;

// Not behind the cluster feature on purpose: the env decision has to be testable on a
// build that does not carry the layer, which is the build that needs telling.
mod cluster_env;

#[cfg(feature = "cluster")]
mod zenoh_session;
#[cfg(feature = "cluster")]
use zenoh_session::{catchup_pass, open_cluster_session, room_fingerprints};

// main:start
//   purpose: Process entry: install memprobe or the SIGUSR2 guard, build AppState, optionally open
//            the cluster layer and bridges, serve the router until a shutdown signal.
//   input:  env (MATRIX_HS_*)
//   output: Ok(()) after graceful shutdown, Err on startup failure
//   sideEffects: binds the listen socket, spawns background tasks, reads and writes the data dir
// main:end
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Allocator statistics on SIGUSR2, when MATRIX_HS_MEMPROBE_LOG is set.
    // Inert otherwise — see src/memprobe.rs. Installed before anything is
    // built or served so the first sample is the startup baseline.
    #[cfg(target_os = "freebsd")]
    let usr2_inactive_reason: Option<String> = memprobe::install();
    #[cfg(not(target_os = "freebsd"))]
    let usr2_inactive_reason: Option<String> = Some("unsupported platform".to_string());
    // SIGUSR2 must never kill the process: the default action is termination, and
    // external samplers send it to every node regardless of platform or env.
    #[cfg(unix)]
    if let Some(reason) = usr2_inactive_reason {
        guard_sigusr2(reason);
    }
    #[cfg(not(unix))]
    let _ = usr2_inactive_reason;

    let listen: SocketAddr = std::env::var("MATRIX_HS_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:8448".to_string())
        .parse()?;

    let state = build_state().await?;

    // Register the server with memprobe so its three blind structures
    // (to_device_seen, typing outer rooms, uia_sessions) are sampled into the
    // probe line — see src/memprobe.rs. Inert unless MATRIX_HS_MEMPROBE_LOG is
    // set, exactly like install() above.
    #[cfg(target_os = "freebsd")]
    memprobe::watch(state.clone());

    // Load DC++-style Lua server scripts (on_room_visible, ...). Missing dir or
    // no scripts → no-op (server runs fully spec-compliant). Override path with
    // MATRIX_HS_SCRIPTS_DIR. Hot-reload: SIGHUP-friendly via re-calling load_dir.
    // The default is relative to the working directory, so a checkout runs without
    // configuration; set the env var when the scripts live elsewhere.
    let scripts_dir = std::env::var("MATRIX_HS_SCRIPTS_DIR")
        .unwrap_or_else(|_| "scripts".to_string());
    state.scripting.load_dir(&scripts_dir);

    // hubd queue bridge: mirror queues/<role>.<node>.queue.md into well-known rooms
    // and remote rooms back into per-host files. No-op unless
    // MATRIX_HS_HUBD_QUEUES_DIR is set — see src/hubd_bridge.rs.
    mrgd::hubd_bridge::spawn(state.clone());

    // hub state replication: journals, task event logs and project cards ride
    // the mesh in place of git mesh-sync. No-op unless MATRIX_HS_HUBD_HUB_DIR
    // is set — see src/hub_replic.rs.
    mrgd::hub_replic::spawn(state.clone());

    let app = router(state);

    println!("matrix-hs listening on http://{listen}");

    // Periodic RSS/swap self-report (gamma-33): matrix-hs went silent for two
    // days on a node while leaking 20 GiB, and the journal held exactly one
    // line — nothing to correlate a regression against. Ten minutes of
    // quiet-node memory numbers are a few kB of journal and turn "it got slow
    // sometime last week" into a curve. Linux-only path; other OSes skip.
    tokio::spawn(async_loop_report_rss());

    let listener = tokio::net::TcpListener::bind(listen).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

// guard_sigusr2:start
//   purpose: Keep SIGUSR2 from terminating the process when memprobe does not own it; log the first
//            signal, count later ones.
//   input:  reason: why memprobe is inactive
//   output: none
//   sideEffects: spawns a tokio listener task, or sets SIG_IGN when the listener cannot be
//                registered
// guard_sigusr2:end
/// Keep SIGUSR2 from terminating the process when memprobe does not own it.
/// The first signal logs one stderr line; later ones are counted silently.
/// Falls back to SIG_IGN if the tokio listener cannot be registered.
#[cfg(unix)]
fn guard_sigusr2(reason: String) {
    use tokio::signal::unix::{signal, SignalKind};
    match signal(SignalKind::user_defined2()) {
        Ok(mut s) => {
            tokio::spawn(async move {
                let mut n: u64 = 0;
                while s.recv().await.is_some() {
                    n += 1;
                    if n == 1 {
                        eprintln!(
                            "[matrix-hs] SIGUSR2 received, memprobe not active ({reason}) — ignored (further signals counted silently)"
                        );
                    }
                }
            });
        }
        Err(e) => {
            eprintln!("[matrix-hs] SIGUSR2 listener unavailable ({e}); setting SIG_IGN");
            // SAFETY: SIG_IGN installation is async-signal-safe and done once at startup.
            unsafe {
                libc::signal(libc::SIGUSR2, libc::SIG_IGN);
            }
        }
    }
}

// async_shutdown_signal:start
//   purpose: resolve when the operator asks the process to stop, so it leaves
//            through main() instead of being stopped at the signal.
//   why: a process that has no handler for SIGTERM/SIGINT is killed by the
//        kernel at the signal — nothing the process registered as an exit hook
//        runs, so MALLOC_CONF=stats_print printed no dump at all and a stopped
//        service could never show a final snapshot. This resolves on the first
//        TERM or INT and hands control back to serve(), which then finishes the
//        requests it already accepted.
//   kills: (1) the first TERM or INT wins, so a second Ctrl-C is not a question
//            an unattended stop has to answer; (2) nothing here escalates to
//            SIGKILL — the allocator has to be able to finish its statistics
//            before the process exits, and that is the whole point.
//   exposes: nothing. The future resolves exactly once.
//   todo: the USR2 allocator sampler is a separate handler and is untouched.
async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};

    let mut term = match signal(SignalKind::terminate()) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!("[matrix-hs] shutdown: SIGTERM handler unavailable: {e}");
            None
        }
    };
    let mut int = match signal(SignalKind::interrupt()) {
        Ok(s) => Some(s),
        Err(e) => {
            eprintln!("[matrix-hs] shutdown: SIGINT handler unavailable: {e}");
            None
        }
    };

    let which = match (term.as_mut(), int.as_mut()) {
        (Some(t), Some(i)) => tokio::select! {
            _ = t.recv() => "SIGTERM",
            _ = i.recv() => "SIGINT",
        },
        (Some(t), None) => {
            t.recv().await;
            "SIGTERM"
        }
        (None, Some(i)) => {
            i.recv().await;
            "SIGINT"
        }
        // Neither signal can be caught: behave as before rather than inventing
        // a shutdown nobody asked for.
        (None, None) => {
            std::future::pending::<()>().await;
            unreachable!()
        }
    };

    println!(
        "[matrix-hs] {which} received — draining accepted requests, then exiting through main()"
    );
}
// async_shutdown_signal:end

// async_loop_report_rss:start
//   purpose: Log VmRSS/VmSwap/VmHWM from /proc/self/status every 10 minutes,
//            forever. Cheap (one small file read per tick) and the only
//            steady-state telemetry this server emits. Best-effort: if
//            /proc is unavailable the loop logs nothing and keeps ticking.
//   input:  none
//   output: none (logs to stderr)
//   sideEffects: none
// async_loop_report_rss:end
async fn async_loop_report_rss() {
    loop {
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            let pick = |key: &str| -> String {
                status
                    .lines()
                    .find(|l| l.starts_with(key))
                    .and_then(|l| l.split_whitespace().nth(1))
                    .map(|v| format!("{v} kB"))
                    .unwrap_or_else(|| "?".to_string())
            };
            eprintln!(
                "[matrix-hs] mem: rss={} swap={} peak={}",
                pick("VmRSS:"),
                pick("VmSwap:"),
                pick("VmHWM:")
            );
        }
        tokio::time::sleep(std::time::Duration::from_secs(600)).await;
    }
}

// build_state:start
//   purpose: Construct AppState, optionally replaying from on-disk journals, and
//            optionally enabling the cluster layer when MATRIX_HS_ZENOH_CONNECT is
//            set (cluster feature only).
//            Without the feature flag or the env var, returns a plain single-node state.
//            After replay (default or cluster), compact_all is called to eliminate
//            duplicate re-appends in the on-disk journals.
//            Cluster-only: after replay+compact, declares the two wildcard catch-up
//            queryables, runs one catch-up pass, and spawns the background re-query
//            task (see the module header).
//   input:  MATRIX_HS_DATA_DIR env  — data directory for journals (optional)
//           MATRIX_HS_ZENOH_CONNECT env — comma-separated connect endpoints (optional)
//           MATRIX_HS_ZENOH_LISTEN  env — comma-separated listen endpoints (optional)
//           MATRIX_HS_ZENOH_PREFIX  env — CRDT key prefix (optional, default "mrgd/matrix/room")
//           MATRIX_HS_BARRIER_KEY env — grow-set key prefix for barrier CRDT transport
//                                       (default "mrgd/coupling/barrier")
//           MATRIX_HS_NODE_ID env  — stable node identifier for tiebreaking (default: "node-<pid>")
//   output: Arc<AppState>
//   sideEffects: may read/write journal files from MATRIX_HS_DATA_DIR;
//                (cluster) opens a zenoh::Session; prints startup info to stdout;
//                (cluster) opens ZenohCrdtSink + GrowSetClaimStore + ReconcileDriver;
//                (cluster) spawns loser handler task;
//                (cluster) declares two wildcard queryables (Box::leaked);
//                (cluster) waits for a peer + its signing key, then runs a catch-up
//                pass, then spawns the mid-life re-query task (Box::leaked)
// build_state:end
async fn build_state() -> Result<std::sync::Arc<AppState>, Box<dyn std::error::Error + Send + Sync>>
{
    let data_dir: Option<PathBuf> = std::env::var("MATRIX_HS_DATA_DIR").ok().map(PathBuf::from);

    #[cfg(feature = "cluster")]
    {
        let prefix = std::env::var("MATRIX_HS_ZENOH_PREFIX")
            .unwrap_or_else(|_| "mrgd/matrix/room".to_string());

        // server_name doubles as this node's signing node_id (AppState::with_cluster
        // uses ClusterConfig.server_name, NOT the env var directly, so that two nodes
        // sharing one process — e.g. cluster_test.rs — can have distinct identities;
        // in this single-node-per-process production binary reading the env once here
        // is equivalent to the previous behaviour).
        let server_name =
            std::env::var("MATRIX_HS_SERVER_NAME").unwrap_or_else(|_| "localhost".to_string());

// The env decision, and the endpoint list it implies, are in cluster_env so that
        // a unit test can read the same four variables this function reads. A binary
        // built WITHOUT the cluster feature cannot run this code at all, and that is
        // exactly the case the stand-lift gate (scripts/stand-lift.sh, "no cluster
        // layer") exists to catch: the layer cannot report itself from inside.
        //
        // Parse MATRIX_HS_ZENOH_CONNECT="tcp/ip:port,tcp/ip2:port" into Zenoh config.
        // Format: JSON5 array of endpoint strings, e.g. ["tcp/192.0.2.1:7447"].
        // If unset: peer mode, no listener, scouting off (see below).
        //
        // MATRIX_HS_ZENOH_SCOUTING=off disables multicast discovery, so the only
        // peers are the ones named above. Three reasons it exists, all measured:
        //   - it is the difference between "these two nodes are meshed the way I
        //     configured" and "they found each other some other way". Without it a
        //     carrier test can pass over a link it was not testing (this is how a
        //     first obfs verification produced a false positive, 2026-08-20).
        //   - on a host that also runs a node, scouting makes the cluster test
        //     suite discover it and ~4 tests fail per run with a shifting set.
        //   - two unrelated clusters on one host TOFU-trust each other's key
        //     announcements (the deployment topology record (kept private) §3).
        // Default is OFF since 2026-11: zenoh's own default opens UDP multicast on
        // 224.0.0.224:7446 over every interface, including a public one. Scouting
        // runs only with MATRIX_HS_ZENOH_SCOUTING=on, optionally confined by
        // MATRIX_HS_ZENOH_SCOUTING_INTERFACE; LAN peer mode needs that opt-in.
        //
        // MATRIX_HS_ZENOH_MODE=client switches the session to zenoh CLIENT mode —
        // the topology a ROUTER carrier is built for. Peer-mode sessions behind a
        // router relay unreliably between each other: measured 2026-08-21 on the
        // three-node mesh (Alpha router + beta/delta via ssh -R), a peer-mode
        // publish from one tunnel client reached the direct client but NOT the
        // other tunnel client, both directions, while catch-up QUERIES worked —
        // exactly the "peer-mode routing flakiness" the router's own source
        // names when it says nodes should connect as clients. Default stays
        // peer: LAN peer mode (ladder rung 1) has no router and needs it.
        let env = cluster_env::ClusterEnv::from_process_env();
        let to_json5 = cluster_env::to_json5_endpoints;
        let connect = env.connect.clone();
        let client_mode = env.client_mode;
        env.validate_transport_security()
            .map_err(|e| format!("refusing to start: {e}"))?;
        // Cluster mode has no clear-text key sink: a missing or empty PSK is refused
        // before any session is opened.
        let keys_psk = mrgd::cluster_psk_required::keys_psk_or_refuse(
            env.wants_cluster(),
            std::env::var("MATRIX_HS_KEYS_PSK").ok().as_deref(),
        )?;
        let session = if env.wants_cluster() {
            let mut cfg = zenoh::Config::default();
            if client_mode {
                cfg.insert_json5("mode", "\"client\"")
                    .map_err(|e| format!("zenoh mode config: {e}"))?;
            }
            if let Some(c) = connect.as_deref() {
                cfg.insert_json5("connect/endpoints", &to_json5(c))
                    .map_err(|e| format!("zenoh connect config: {e}"))?;
            }
            // Always explicit: unset LISTEN must not fall back to the zenoh peer
            // default (tcp/[::]:0, all interfaces).
            cfg.insert_json5("listen/endpoints", &env.listen_endpoints_json5())
                .map_err(|e| format!("zenoh listen config: {e}"))?;
            for (k, v) in env.scouting_config() {
                cfg.insert_json5(k, &v)
                    .map_err(|e| format!("zenoh scouting config {k}: {e}"))?;
            }
            if let Some(w) = env.scouting_warning() {
                eprintln!("{w}");
            }
            // The line the stand-lift gate greps for, printed from the same function
            // the unit test checks, so the marker cannot drift from the marker.
            println!("{}", env.describe(&prefix));
            zenoh::open(cfg).await?
        } else {
            println!("{}", env.describe(&prefix));
            let mut cfg = zenoh::Config::default();
            cfg.insert_json5("listen/endpoints", &env.listen_endpoints_json5())
                .map_err(|e| format!("zenoh listen config: {e}"))?;
            for (k, v) in env.scouting_config() {
                cfg.insert_json5(k, &v)
                    .map_err(|e| format!("zenoh scouting config {k}: {e}"))?;
            }
            if let Some(w) = env.scouting_warning() {
                eprintln!("{w}");
            }
            zenoh::open(cfg).await?
        };

        // ── Coordination-free grow-set barrier ────────────────────────────────
        // No coordinator, no distributed lock.  Each node claims locally and
        // publishes to a Zenoh grow-set.  ReconcileDriver resolves conflicts
        // deterministically (min ts, node_id) and flags the loser.
        //
        // CP path (RoutedClaimStore + BarrierCoordinator) is PARKED — compiled but
        // not started.  Re-enable for OTK/alias barrier (Policy::Strict) in future.
        let barrier_key_prefix = std::env::var("MATRIX_HS_BARRIER_KEY")
            .unwrap_or_else(|_| "mrgd/coupling/barrier".to_string());

        let node_id = std::env::var("MATRIX_HS_NODE_ID")
            .unwrap_or_else(|_| format!("node-{}", std::process::id()));

        // Propagate node_id into MRGD_NODE_ID so observ::node_id() picks it up.
        // set_var before any observ::emit call so the OnceLock reads the right value.
        // Safety: single-threaded at this point in main; no concurrent env readers.
        // SAFETY: called once before tokio tasks are spawned from this path.
        unsafe {
            std::env::set_var("MRGD_NODE_ID", &node_id);
        }

        // Construct the grow-set sink (subscribes to barrier_key_prefix/**).
        let barrier_sink = Arc::new(
            ZenohCrdtSink::new(session.clone(), &barrier_key_prefix)
                .await
                .map_err(|e| format!("barrier grow-set sink: {e}"))?,
        );

        // Observability: emit connected Zenoh peers at startup.
        // session.info().peers_zid().await returns Box<dyn Iterator<Item = ZenohId>>.
        // This must run before session is moved into ClusterConfig.
        if mrgd::substrate::observ::enabled() {
            let peers_iter = session.info().peers_zid().await;
            let mut peer_strs: Vec<String> = Vec::new();
            for zid in peers_iter {
                peer_strs.push(zid.to_string());
            }
            let peers_joined = if peer_strs.is_empty() {
                "(none)".to_string()
            } else {
                peer_strs.join(",")
            };
            mrgd::substrate::observ::emit("zenoh.peers", &[("peers", &peers_joined)]);
        }

        let (growset_store, synced_view) =
            GrowSetClaimStore::new(barrier_sink.clone(), node_id.clone());

        let barrier_store: Arc<dyn mrgd::substrate::barrier::ClaimStore + Send + Sync> =
            Arc::new(growset_store);

        println!(
            "cluster mode: grow-set barrier started \
             node_id={node_id} prefix={barrier_key_prefix}"
        );

        // ── ReconcileDriver — loser handler ───────────────────────────────────
        // Spawns background reconcile loop.  When a loser is detected, sets
        // UserRecord::rename_required=true.  Full rename flow is deferred.
        let (loser_tx, mut loser_rx) =
            tokio::sync::mpsc::unbounded_channel::<mrgd::substrate::barrier_growset::LostClaim>();

        // Startup gate: only a node with an explicitly configured peer. It holds
        // grow-set writes (register, alias claims) until the first catch-up with the
        // peer is done and the peer's claims arrived, or MATRIX_HS_GROWSET_GATE_MAX_MS.
        // A listen-only node (no CONNECT) is gated too when MATRIX_HS_NODE_KEYS is
        // anchored and names a node other than this one: its peers dial in after a
        // restart, and until their claims arrive it must not accept a taken name.
        let node_keys_env = std::env::var("MATRIX_HS_NODE_KEYS").ok();
        let startup_gate = if mrgd::startup_gate::gate_wanted(
            connect.as_deref(),
            node_keys_env.as_deref(),
            &server_name,
        ) {
            let g = mrgd::startup_gate::StartupGate::new(
                mrgd::startup_gate::StartupGate::max_wait_from_env(),
            );
            println!(
                "cluster mode: grow-set gate armed (max {} ms) until peer catch-up and claims sync",
                mrgd::startup_gate::StartupGate::max_wait_from_env().as_millis()
            );
            Some(g)
        } else {
            None
        };
        let mut driver = ReconcileDriver::new(
            barrier_sink,
            synced_view,
            node_id.clone(),
            loser_tx,
            Duration::from_secs(1),
        );
        if let Some(g) = startup_gate.as_ref() {
            driver = driver.with_sync_gate(g.clone());
        }
        // Leak the driver join-handle for process lifetime.
        Box::leak(Box::new(driver.spawn()));

        // ── TOFU key distribution (P1.1 internal-task item 4) ──────────────────────────
        // Open the key-announcement sink BEFORE `session` is moved into ClusterConfig
        // below (session.clone() is cheap — Arc<SessionInner> refcount bump).
        let keys_prefix = std::env::var("MATRIX_HS_KEYS_PREFIX")
            .unwrap_or_else(|_| "mrgd/matrix/keys".to_string());
        let keys_psk = keys_psk.expect("cluster mode always yields a PSK");
        let keys_sink_base = Arc::new(
            ZenohCrdtSink::new(session.clone(), &keys_prefix)
                .await
                .map_err(|e| format!("key-announcement sink: {e}"))?,
        );

        // Key announcements are always encrypted: the scope key is derived from the
        // PSK, so a node outside this deployment cannot read what the key sink carries.
        let keys_sink: Arc<dyn mrgd::substrate::crdt::CrdtSink + Send + Sync> =
            Arc::new(mrgd::substrate::encrypted_crdt::EncryptedCrdtSink::new(
                keys_sink_base,
                mrgd::substrate::encrypted_crdt::derive_scope_key(&keys_psk),
            ));

        let state = AppState::with_cluster(ClusterConfig {
            session,
            key_prefix: prefix.clone(),
            server_name: server_name.clone(),
        });
        let state = AppState::with_barrier_store(state, barrier_store);
        let state = match startup_gate.as_ref() {
            Some(g) => AppState::with_startup_gate(state, g.clone()),
            None => state,
        };

        // Publish this node's own (node_id=server_name, pubkey) once immediately, then
        // periodically re-publish (anti-entropy — Zenoh pub/sub has no replay, so a
        // late-joining peer only learns our key from a re-publish after its subscriber
        // comes up) AND drain incoming announcements, TOFU-inserting each into
        // state.key_store.
        // ⚠ This distribution channel is UNAUTHENTICATED (the announcement itself
        // carries no signature) — it is sound only once the mesh itself is
        // authenticated (mTLS / PSK / out-of-band trust anchor). See internal-task (mesh auth
        // is owner/infra scope, off-limits here). Until then, the sender-binding check
        // in Pdu::verify_sig (mrgd::substrate::matrix_events) limits blast radius: a race-claimed
        // key can only sign PDUs whose sender domain equals the claimed node_id, so it
        // cannot forge senders on OTHER domains.
        let own_announcement = mrgd::substrate::node_auth::encode_key_announcement(
            &server_name,
            &state.signer.verifying_key_bytes(),
        );
        if let Err(e) = keys_sink.publish("announce", own_announcement.clone()) {
            eprintln!("[matrix-hs] key announcement publish failed: {e}");
        }
        {
            let keys_sink_bg = keys_sink.clone();
            let key_store_bg = state.key_store.clone();
            let announcement_bg = own_announcement.clone();
            let bg_task = tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(5));
                loop {
                    interval.tick().await;
                    if let Err(e) = keys_sink_bg.publish("announce", announcement_bg.clone()) {
                        eprintln!("[matrix-hs] key announcement re-publish failed: {e}");
                    }
                    match keys_sink_bg.drain("announce") {
                        Ok(blobs) => {
                            for blob in blobs {
                                match mrgd::substrate::node_auth::decode_key_announcement(&blob) {
                                    Some((peer_node_id, pubkey)) => {
                                        key_store_bg.insert(&peer_node_id, pubkey);
                                    }
                                    None => eprintln!(
                                        "[matrix-hs] key announcement: malformed blob \
                                         ({} bytes) — skipped",
                                        blob.len()
                                    ),
                                }
                            }
                        }
                        Err(e) => eprintln!("[matrix-hs] key announcement drain error: {e}"),
                    }
                }
            });
            // Leak the join-handle for process lifetime (same pattern as the barrier driver).
            Box::leak(Box::new(bg_task));
        }

        // Spawn the loser handler: drains the ReconcileDriver's loser channel and
        // dispatches by key prefix:
        //   mx:username:<localpart>  → apply_username_loss (rename the losing account
        //                              to a deterministic new localpart; record in renamed map;
        //                              whoami/login resolve old tokens to new user_id)
        //   mx:alias:<full_alias>    → mark_alias_relinquished (alias removed locally)
        //   (unknown prefix)         → log and ignore
        // The handler runs for the process lifetime; state is Arc-cloned cheaply.
        {
            let state_for_loser = state.clone();
            tokio::spawn(async move {
                while let Some(lost) = loser_rx.recv().await {
                    eprintln!(
                        "[matrix-hs] grow-set loser: key={:?} \
                         winner={:?} loser={:?}",
                        lost.username, lost.winner_claimant, lost.loser_claimant,
                    );
                    if let Some(localpart) = lost.username.strip_prefix("mx:username:") {
                        // Username conflict: apply deterministic rename to the losing account.
                        // loser_claimant is the full MXID "@<localpart>:<server>".
                        if let Err(e) = state_for_loser.apply_username_loss(
                            localpart,
                            &lost.loser_claimant,
                            &lost.winner_claimant,
                        ) {
                            eprintln!("[matrix-hs] apply_username_loss error: {e}");
                        }
                    } else if let Some(alias) = lost.username.strip_prefix("mx:alias:") {
                        // Alias conflict: relinquish the losing alias locally.
                        if let Err(e) =
                            state_for_loser.mark_alias_relinquished(alias, &lost.winner_claimant)
                        {
                            eprintln!("[matrix-hs] mark_alias_relinquished error: {e}");
                        }
                    } else {
                        eprintln!(
                            "[matrix-hs] grow-set loser: unrecognised key prefix {:?} — ignored",
                            lost.username
                        );
                    }
                }
            });
        }

        if let Some(ref dir) = data_dir {
            println!("persistence: replaying from {}", dir.display());
            replay_from_dir(&state, dir).map_err(|e| format!("replay failed: {e}"))?;
            println!("persistence: compacting journals after replay");
            compact_all(dir);
        }

        // ── Catch-up queryables + startup catch-up ────────────────────────────
        //
        // Two queryables serve peers:
        //   "<prefix>/*/history"  → a room's RoomLog delta (binary, same wire
        //                           format as CRDT delta pub/sub)
        //   "<prefix>/*/state"    → its current state as a StateCatchupMsg
        //
        // ONE queryable each, wildcard over the room segment, answering from
        // whatever this node knows AT QUERY TIME.
        //
        // They used to be declared per room, over the set replayed at startup,
        // each on its own Zenoh session. That had two consequences worth naming,
        // because both looked like "replication is flaky" rather than like bugs:
        //   1. A room created after startup got no queryable at all, so no peer
        //      could ever recover it — including a peer that was simply offline
        //      when the room was created and saw no traffic for it afterwards.
        //   2. N rooms meant 2N+2 Zenoh sessions.
        // A wildcard queryable reads live state per query, which fixes (1), and
        // needs one session for all rooms, which fixes (2).
        // Share the cluster's own session rather than opening a sibling from the same
        // env. A sibling re-applies MATRIX_HS_ZENOH_LISTEN and so tries to bind a port
        // this process already holds — on a listening node that fails with "Address
        // already in use" and the whole catch-up subsystem below is skipped. See
        // ClusterState::session. The queryables are declared allowed_origin(Remote)
        // so a shared session never answers this node's own catch-up queries.
        let qsession = match state.cluster.as_ref() {
            Some(c) => c.session(),
            None => match open_cluster_session().await {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("[matrix-hs] startup: queryable session: {e}; skipping catch-up");
                    return Ok(state);
                }
            },
        };

        // History queryable.
        {
            let hist_wild = format!("{prefix}/*/history");
            let qable = match qsession
                .clone()
                .declare_queryable(&hist_wild)
                .allowed_origin(zenoh::sample::Locality::Remote)
                .await
            {
                Ok(q) => q,
                Err(e) => {
                    eprintln!("[matrix-hs] startup: declare_queryable({hist_wild}): {e}");
                    return Ok(state);
                }
            };
            let handler = qable.handler().clone();
            let state_clone = state.clone();
            let prefix_clone = prefix.clone();
            let qable_task = tokio::spawn(async move {
                while let Ok(query) = handler.recv_async().await {
                    let known: Vec<String> = state_clone.lock_rooms().keys().cloned().collect();
                    let wanted = ClusterState::rooms_for_query(
                        query.key_expr().as_str(),
                        &prefix_clone,
                        "history",
                        known,
                    );
                    for room_id in wanted {
                        let delta_bytes: Vec<u8> = state_clone
                            .lock_rooms()
                            .get(&room_id)
                            .map(|log| delta_to_bytes(&log.delta_signed()))
                            .unwrap_or_default();
                        // A known room with no events still replies, with an empty
                        // delta (0 PDUs = 4 zero bytes).
                        let payload = if delta_bytes.is_empty() {
                            vec![0u8; 4]
                        } else {
                            delta_bytes
                        };
                        let reply_key = format!(
                            "{prefix_clone}/{}/history",
                            mrgd::substrate::keyexpr::encode_segment(&room_id)
                        );
                        let _ = query.reply(&reply_key, payload).await;
                    }
                }
            });
            // Hold the queryable struct + task for process lifetime by leaking them.
            Box::leak(Box::new(qable));
            Box::leak(Box::new(qable_task));
        }

        // State queryable (Phase 1 P1.1).
        {
            let state_wild = format!("{prefix}/*/state");
            let qable_state = match qsession
                .clone()
                .declare_queryable(&state_wild)
                .allowed_origin(zenoh::sample::Locality::Remote)
                .await
            {
                Ok(q) => q,
                Err(e) => {
                    eprintln!("[matrix-hs] startup: declare_queryable({state_wild}): {e}");
                    return Ok(state);
                }
            };
            let handler_state = qable_state.handler().clone();
            let state_clone = state.clone();
            let prefix_clone = prefix.clone();
            let qable_state_task = tokio::spawn(async move {
                while let Ok(query) = handler_state.recv_async().await {
                    let known: Vec<String> = match state_clone.room_state.lock() {
                        Ok(rs) => rs.keys().cloned().collect(),
                        Err(e) => {
                            eprintln!("[matrix-hs] state queryable: room_state lock: {e}");
                            continue;
                        }
                    };
                    let wanted = ClusterState::rooms_for_query(
                        query.key_expr().as_str(),
                        &prefix_clone,
                        "state",
                        known,
                    );
                    for room_id in wanted {
                        let state_bytes: Vec<u8> = match state_clone.room_state.lock() {
                            Ok(rs) => match rs.get(&room_id) {
                                Some(events) => {
                                    let msg: mrgd::routes::room_state::StateCatchupMsg =
                                        events.into();
                                    serde_json::to_vec(&msg).unwrap_or_default()
                                }
                                None => Vec::new(),
                            },
                            Err(e) => {
                                eprintln!("[matrix-hs] state queryable: room_state lock: {e}");
                                continue;
                            }
                        };
                        let reply_key = format!(
                            "{prefix_clone}/{}/state",
                            mrgd::substrate::keyexpr::encode_segment(&room_id)
                        );
                        let _ = query.reply(&reply_key, state_bytes).await;
                    }
                }
            });
            Box::leak(Box::new(qable_state));
            Box::leak(Box::new(qable_state_task));
        }

        // Media queryable: "<prefix>/media/*" → the blob, if this node holds it.
        // Media is never gossiped (blobs would swamp the channel that carries room
        // events); a node that lacks a blob fetches it on the first request that
        // needs it, and that request lands here.
        {
            let media_wild = format!("{prefix}/media/*");
            let qable_media = match qsession
                .clone()
                .declare_queryable(&media_wild)
                .allowed_origin(zenoh::sample::Locality::Remote)
                .await
            {
                Ok(q) => q,
                Err(e) => {
                    eprintln!("[matrix-hs] startup: declare_queryable({media_wild}): {e}");
                    return Ok(state);
                }
            };
            let handler_media = qable_media.handler().clone();
            let state_clone = state.clone();
            let prefix_clone = prefix.clone();
            let qable_media_task = tokio::spawn(async move {
                while let Ok(query) = handler_media.recv_async().await {
                    let qkey = query.key_expr().as_str().to_string();
                    let Some(media_id) = ClusterState::media_from_key(&qkey, &prefix_clone) else {
                        continue;
                    };
                    // Stay SILENT when we do not have it. An empty reply would be
                    // indistinguishable from a real one at the far end, and every
                    // node in the mesh would send one for every miss.
                    let Some(entry) = state_clone.get_media(media_id) else {
                        continue;
                    };
                    let payload = ClusterState::encode_media_reply(
                        &entry.content_type,
                        &entry.owner_node,
                        &entry.bytes,
                    );
                    let reply_key = ClusterState::media_key(&prefix_clone, media_id);
                    let _ = query.reply(&reply_key, payload).await;
                }
            });
            Box::leak(Box::new(qable_media));
            Box::leak(Box::new(qable_media_task));
        }

        // OTK claim queryable: "<prefix>/keys/claim/**" → a claimed one-time-key,
        // if this node owns the targeted device's keys. Mirrors the media
        // queryable above (concrete key, silent on a miss); extracted into
        // routes/keys.rs::serve_otk_claims rather than kept inline like the
        // other three, so a lib test can declare the same queryable directly
        // (this function, build_state, lives in the bin target).
        if let Err(e) = mrgd::routes::keys::serve_otk_claims(state.clone()).await {
            eprintln!("[matrix-hs] startup: serve_otk_claims: {e}");
            return Ok(state);
        }

        // Keep the queryable session open for the process lifetime.
        Box::leak(Box::new(qsession));

        // ── Startup catch-up: one wildcard GET per channel ────────────────────
        // Ask peers for EVERY room they have, instead of asking only about rooms
        // already known locally. That is what makes a node with no local state —
        // fresh, or one that missed a room entirely while offline — converge on
        // startup rather than waiting for live traffic that may never come.
        // The room_id is read off each REPLY key, so an unknown room identifies
        // itself. Timeout 2 s per receive; no reply → proceed.
        let catchup_timeout = Duration::from_secs(2);
        // Same shared session as the queryables above, and for the same reason: a
        // sibling opened from the env re-binds MATRIX_HS_ZENOH_LISTEN and dies with
        // "Address already in use" on any node that listens. Asking over the cluster's
        // own session cannot collide, and the queryables' allowed_origin(Remote) keeps
        // this node from answering its own query.
        let catchup_session = match state.cluster.as_ref() {
            Some(c) => c.session(),
            None => match open_cluster_session().await {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("[matrix-hs] startup: catch-up session: {e}; skipping catch-up");
                    return Ok(state);
                }
            },
        };

        // Peer discovery is asynchronous, and catch-up is the one thing that cannot
        // simply be retried later — it runs once, at startup. On a cold start the
        // session normally has no peers for the first moment, so a GET issued right
        // away matches no queryable anywhere and comes back empty: catch-up would
        // report success having converged nothing. Wait for the mesh before asking.
        //
        // Two things must be true before asking, not one:
        //   a) a peer is connected, otherwise the GET matches nothing;
        //   b) we hold that peer's signing key, because caught-up PDUs are verified
        //      against key_store (apply_delta_verified). The key is announced over
        //      the same mesh and lands asynchronously — query before it arrives and
        //      catch-up recovers the ROOM but rejects every EVENT in it, which reads
        //      in the log as a forgery warning rather than as a race.
        //
        // The two conditions get different deadlines, because they fail differently.
        //   - No peer at all is the ordinary single-node case. Notice it quickly and
        //     stop waiting: there is nothing to catch up from.
        //     (MATRIX_HS_CATCHUP_PEER_WAIT_MS, default 3 s; 0 disables the wait.)
        //   - A peer whose key has not arrived yet is a slow start, not an absence.
        //     Key announcements re-publish on a 5 s interval and we joined after the
        //     peer's first publish, so this legitimately takes longer than one tick;
        //     anything under ~10 s would time out every time.
        //     (MATRIX_HS_CATCHUP_KEY_WAIT_MS, default 12 s.)
        let peer_wait_ms = std::env::var("MATRIX_HS_CATCHUP_PEER_WAIT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(3000);
        let key_wait_ms = std::env::var("MATRIX_HS_CATCHUP_KEY_WAIT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(12000);
        // An explicit CONNECT means a peer exists by configuration: a link that comes
        // up after 3 s is a slow link, and starting empty makes join answer 404 until
        // the background pass. Wait for it as long as for the key.
        let no_peer_wait_ms = mrgd::requery_backoff::startup_no_peer_deadline_ms(
            connect.as_deref().is_some_and(|c| !c.trim().is_empty()),
            peer_wait_ms,
            key_wait_ms,
        );
        if peer_wait_ms > 0 {
            let started = tokio::time::Instant::now();
            let mut peers_seen = false;
            loop {
                if !peers_seen && catchup_session.info().peers_zid().await.count() > 0 {
                    peers_seen = true;
                }
                // Any node_id other than our own means a peer key has landed.
                let have_peer_key = state
                    .key_store
                    .snapshot()
                    .keys()
                    .any(|k| k.as_str() != server_name.as_str());
                if peers_seen && have_peer_key {
                    // Connected and trusted; give queryable declarations a moment to
                    // propagate before querying them.
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    break;
                }
                let waited = started.elapsed().as_millis() as u64;
                if !peers_seen && waited >= no_peer_wait_ms {
                    println!(
                        "cluster mode: no Zenoh peers after {no_peer_wait_ms} ms — \
                         nothing to catch up from"
                    );
                    break;
                }
                if peers_seen && waited >= key_wait_ms {
                    println!(
                        "cluster mode: peers found but no peer signing key after \
                         {key_wait_ms} ms — history catch-up will reject their events"
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }

        let mut startup_stats = mrgd::requery_backoff::CatchupStats::default();
        let converged = catchup_pass(
            &state,
            &catchup_session,
            &prefix,
            data_dir.as_deref(),
            catchup_timeout,
            "startup catch-up",
            &mut startup_stats,
        // Startup asks for everything on purpose: it is the one moment where
        // the set of rooms is genuinely unknown to us, and it runs once.
        &mrgd::requery_backoff::PassScope::Full,
        )
        .await;
        if !converged.is_empty() {
            println!(
                "cluster mode: catch-up complete for {} rooms",
                converged.len()
            );
        }
        if let Some(g) = startup_gate.as_ref() {
            g.note_catchup_done();
        }

        // ── Mid-life re-query ─────────────────────────────────────────────────
        // Everything above happens once, at startup. A node that is already UP
        // when a partition heals has no reason to ask again: it resumes seeing
// The pass is level-triggered on two things, both of them still here:
//   - when the peer set GROWS, because a peer (re)appearing is what a
//     healed partition looks like from this side. That pass is a wildcard: a
//     peer we did not know of can be holding rooms we never heard of;
//   - and on a slow timer, because a link can drop samples without the
//     transport ever going away, and no peer event fires. That pass asks
        //     only the rooms whose fingerprint moved, and asks nothing at all when
        //     none of them did.
        //   - and every MATRIX_HS_CATCHUP_INTERVAL_SECS (default 300 s) a wildcard
        //     fires on the clock, whatever the dirty set says and whether or not any
        //     pass ran in between. That clock is the fix for the order of events the
        //     two triggers above both miss: the startup pass runs before the peer's
        //     handshake lands, so the peer is already in the loop's baseline (no
        //     `peer_grew`), and a node with no local write has no dirty room (no
        //     targeted pass) — the node then never discovers a room that has been on
        //     the peer all along. A counter of executed passes cannot cover that; a
        //     clock advances on its own. The pass is cheap (an idle wildcard answered
        //     rooms=0 replies=0 in the run log), which is what buys the trade.
        // Repeating is safe because a pass is idempotent — see catchup_pass.
        {
            let state_bg = state.clone();
            let session_bg = catchup_session.clone();
            let prefix_bg = prefix.clone();
            let dir_bg = data_dir.clone();
            let backstop_secs = std::env::var("MATRIX_HS_CATCHUP_INTERVAL_SECS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(300);
            let settle_ms = std::env::var("MATRIX_HS_CATCHUP_SETTLE_MS")
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(6000);
            let poll = Duration::from_secs(5);
            let server_name_bg = server_name.clone();
            let bg_task = tokio::spawn(async move {
                let mut seen_peers: std::collections::HashSet<_> =
                    session_bg.info().peers_zid().await.collect();
    // Re-query backoff: a peer whose PDUs are systematically rejected
    // (TOFU key mismatch, bad signature) must not cost a full-history
    // re-query every MATRIX_HS_CATCHUP_INTERVAL_SECS forever.
    let mut backoff =
        mrgd::requery_backoff::RequeryBackoff::new(backstop_secs);
    let mut stats = mrgd::requery_backoff::CatchupStats::default();
    // Explicit-room passes. The scope is decided on EVERY poll, not only when a
    // timer happened to fire: "ask nothing" is one of the three answers, and it
    // has to be reachable to exist. The planner owns the clocks, so their
    // arithmetic is a unit test rather than a thing to read and hope.
    let mut dirty_tracker = mrgd::requery_backoff::DirtyTracker::default();
    // Baseline before the first poll: the startup pass has just filled the
    // state, so without this every room would look dirty on the first poll.
    let _ = dirty_tracker.update(room_fingerprints(&state_bg));
    // The clock that owns the periodic full pass. Zero switches it off: a node then
    // asks for everything only when a peer appears. It used to be
    // `if backstop_secs == 0 { CATCHUP_FULL_MIN_INTERVAL_SECS }`, i.e. asking for 0
    // kept a 300 s timer running — the setting could not express "off", and the
    // timer was the one thing that could still find a room the startup pass missed.
    let full_interval = Duration::from_secs(backstop_secs);
    let mut planner = mrgd::requery_backoff::PassPlanner::new(full_interval);
    loop {
        tokio::time::sleep(poll).await;

        let peers: std::collections::HashSet<_> =
            session_bg.info().peers_zid().await.collect();
        let grew = peers.difference(&seen_peers).next().is_some();
        seen_peers = peers;

        // Sampled every poll, because "moved since the last completed pass" is
        // the question — not "moved since the last poll".
        let dirty = dirty_tracker.update(room_fingerprints(&state_bg));
        let plan = planner.plan(mrgd::requery_backoff::PollTick {
            poll,
            peer_grew: grew,
            backstop_delay: Duration::from_secs(backoff.delay_secs()),
            dirty: &dirty,
        });

        let label = if grew {
            "re-query (peer appeared)"
        } else {
            "re-query (periodic)"
        };

        if !plan.execute {
            // Nothing moved and no discovery pass is due: issue no query at all.
            // The line prints once per interval, marked [skip], so a report can
            // tell "asked nothing" from "asked and got nothing".
            if plan.report_skip {
                // reset_and_format, not format_summary: the counters still hold the
                // last executed pass, and a [skip] line that prints them describes a
                // pass that never happened.
                eprintln!(
                    "{}",
                    mrgd::sweep_alloc::reset_and_format(&format!("{label} [skip]"))
                );
                planner.note_reported();
            }
            continue;
        }

        if grew && settle_ms > 0 {
            // A peer that just appeared may not have announced its
            // signing key yet (5 s republish interval). Querying before
            // it does would reject every PDU it sends back.
            // Wait for the key, not for the clock: settle_ms is a ceiling. If a
            // peer key is already held (re-appearing peer) only the short pause for
            // queryable declarations remains.
            let t0 = tokio::time::Instant::now();
            loop {
                let have_peer_key = state_bg
                    .key_store
                    .snapshot()
                    .keys()
                    .any(|k| k.as_str() != server_name_bg.as_str());
                if have_peer_key || t0.elapsed().as_millis() as u64 >= settle_ms {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }

        stats.reset();
        let converged = catchup_pass(
            &state_bg,
            &session_bg,
            &prefix_bg,
            dir_bg.as_deref(),
            catchup_timeout,
            label,
            &mut stats,
            &plan.scope,
        )
        .await;
        backoff.note_pass(stats);
        planner.note_executed(plan.full_due);
        // Re-baseline: the pass just changed what we hold, so "moved since the
        // last pass" must be measured against what the pass left behind. Without
        // this, every room looks dirty right after a full pass.
        let _ = dirty_tracker.update(room_fingerprints(&state_bg));
        if backoff.delay_secs() > backstop_secs {
            println!(
                "cluster mode: {label}: systematic reject, next re-query in {} s",
                backoff.delay_secs()
            );
        }
        if !converged.is_empty() {
            println!(
                "cluster mode: {label}: {} room(s) answered",
                converged.len()
            );
        }
    }
            });
            // Runs for the process lifetime.
            Box::leak(Box::new(bg_task));
        }

        Ok(state)
    }

    #[cfg(not(feature = "cluster"))]
    {
        if let Some(ref dir) = data_dir {
            println!("persistence enabled: data_dir={}", dir.display());
            let state = AppState::with_data_dir(dir.clone());
            replay_from_dir(&state, dir).map_err(|e| format!("replay failed: {e}"))?;
            println!("persistence: compacting journals after replay");
            compact_all(dir);
            return Ok(state);
        }
        println!("single-node mode (build with --features cluster for multi-master)");
        Ok(AppState::new())
    }
}
