// START_AI_HEADER
// MODULE: src/lib.rs
// PURPOSE: Matrix CS-API Stage 2 skeleton.
//          Thin HTTP layer (axum) over an in-memory CRDT event-store (RoomLog from
//          `substrate`, this crate's protocol-agnostic coordination-free replication
//          core — see substrate/mod.rs). `substrate` has no axum dependency and must
//          never gain one; it is a module boundary, not a crate boundary, kept purely
//          for engineering hygiene now that matrix-hs is this crate's only consumer
//          (see ARCHITECTURE-boundaries.md for the history of that split).
//          Stage 1: push/pull round-trip through the CRDT store.
//          Stage 2: extended routes for Element handshake (discovery, account, room state,
//                   stubs for keys/voip/push, incremental sync with since tokens, long-poll).
//          Stage 3 OTK: keys/upload + keys/claim (OWNERSHIP-PARTITION exactly-once barrier).
//          Media repository: routes/media.rs — upload/download/thumbnail/config under
//          both /_matrix/media/v3 and /_matrix/client/v1/media (local-node storage;
//          cross-node fetch is a documented, tested, deferred seam — see that module).
// DEPENDENCIES: axum 0.8, tokio, serde_json, substrate::matrix_events::{Pdu, RoomLog}, image (jpeg+png)
// PUBLIC_API: AppState, router, substrate
// END_AI_HEADER

pub mod alloc_bound;
pub mod auth;
pub mod carriers;
pub mod cluster_env;
#[cfg(feature = "cluster")]
pub mod catchup;
pub mod catchup_policy;
pub mod cluster_psk_required;
#[cfg(feature = "cluster")]
pub mod node_invite;
pub mod error;
pub mod embed;
pub mod hubd_bridge;
#[cfg(feature = "http-client")]
pub mod apns_gateway;
pub mod hub_host;
pub mod persist;
pub mod requery_backoff;
#[cfg(feature = "cluster")]
pub mod relay;
#[cfg(feature = "http-client")]
pub mod wake;
pub mod routes;
pub mod substrate;
pub mod startup_gate;
pub mod state;
pub mod sweep_alloc;
#[cfg(feature = "cluster")]
pub mod zenoh_session;
pub mod zenoh_prefix;

// matrix_hs_bin:start
//   purpose: One test-only helper that resolves the matrix-hs binary path for
//            process-level integration tests that were moved from tests/*.rs into
//            crate modules. Env override wins; otherwise derive from the test
//            harness executable location (target/debug/deps/<name> -> target/debug/matrix-hs).
//            Freshness guard: if binary mtime < newest src/**/*.rs mtime, panic to
//            prevent tests running against a stale binary on shared CARGO_TARGET_DIR.
//            The test binary (current_exe) is guarded the same way.
//   input:  none
//   output: PathBuf to an existing, fresh matrix-hs binary
//   sideEffects: panics if the resolved path does not exist or is stale
// matrix_hs_bin:end
#[cfg(test)]
pub(crate) fn matrix_hs_bin() -> std::path::PathBuf {
    // START_MATRIX_HS_BIN_FRESHNESS
    fn newest_src_mtime() -> std::time::SystemTime {
        let mut newest = std::time::SystemTime::UNIX_EPOCH;
        let src_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        if src_root.exists() {
            for entry in walkdir::WalkDir::new(&src_root)
                .into_iter()
                .filter_map(Result::ok)
                .filter(|e| e.path().extension().is_some_and(|ext| ext == "rs"))
            {
                if let Ok(meta) = entry.metadata() {
                    if let Ok(mtime) = meta.modified() {
                        if mtime > newest {
                            newest = mtime;
                        }
                    }
                }
            }
        }
        newest
    }

    fn check_freshness(bin: &std::path::Path, label: &str) {
        let bin_mtime = std::fs::metadata(bin)
            .and_then(|m| m.modified())
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        let src_mtime = newest_src_mtime();
        if bin_mtime < src_mtime {
            panic!(
                "stale/missing matrix-hs binary: {}; rebuild: cargo build --features cluster (same CARGO_TARGET_DIR)",
                bin.display()
            );
        }
    }
    // END_MATRIX_HS_BIN_FRESHNESS

    // START_MATRIX_HS_BIN_TEST_FRESHNESS
    // Test-binary freshness: the running test executable (current_exe) must also
    // be newer than the newest src mtime; a foreign test binary (e.g. deps/mrgd-<hash>
    // built elsewhere on a shared CARGO_TARGET_DIR) is stale and must be refused.
    fn check_test_freshness(exe: &std::path::Path) {
        let exe_mtime = std::fs::metadata(exe)
            .and_then(|m| m.modified())
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        let src_mtime = newest_src_mtime();
        if exe_mtime < src_mtime {
            panic!(
                "stale/missing test binary: {}; rebuild: cargo test --no-run (same CARGO_TARGET_DIR)",
                exe.display()
            );
        }
    }
    // END_MATRIX_HS_BIN_TEST_FRESHNESS

    if let Ok(v) = std::env::var("MATRIX_HS_BIN") {
        let p = std::path::PathBuf::from(v);
        assert!(p.exists(), "MATRIX_HS_BIN points to missing binary: {}", p.display());
        // START_MATRIX_HS_BIN_OVERRIDE
        // Explicit override via MATRIX_HS_BIN: freshness not checked, only existence.
        // END_MATRIX_HS_BIN_OVERRIDE
        return p;
    }
    let exe = std::env::current_exe().expect("current_exe");
    check_test_freshness(&exe);
    let deps = exe.parent().expect("test exe parent (deps)");
    let debug = deps.parent().expect("deps parent (debug)");
    let bin = debug.join("matrix-hs");
    assert!(
        bin.exists(),
        "matrix-hs binary not found at {}; build it first (same target dir as tests)",
        bin.display()
    );
    // START_MATRIX_HS_BIN_FRESHNESS_CHECK
    check_freshness(&bin, "derived");
    // END_MATRIX_HS_BIN_FRESHNESS_CHECK
    bin
}

// test_util:start
//   purpose: Shared test-only helpers. ZENOH_TEST_LOCK serializes every test that opens a
//            real zenoh::Session: since the 2026-08 crate merge, all `#[cfg(test)]` modules
//            (formerly split across the `mrgd` and `matrix-hs` crates, run as two separate
//            test binaries) now live in ONE test binary. Rust's test harness runs tests in
//            that binary concurrently (default = num_cpus threads), so ~13 tests that each
//            open a real peer-mode Zenoh session (multicast scouting on loopback) now race
//            each other in the same process — this reliably hung/stalled past 5 minutes
//            under default parallelism, and passed in ~100s with `--test-threads=1`.
//            Acquiring this semaphore for a test's full body forces those ~13 tests to run
//            one at a time while leaving the other ~delta (pure in-memory, no network) free to
//            run in parallel as before.
//   input:  none
//   output: a permit; drop it (end of scope) to release
//   sideEffects: none beyond serializing callers
// test_util:end
// Gated on `cluster` as well as `test`: every caller is a cluster-only test, so in a
// default-feature test build the static has no users and trips dead_code.
#[cfg(all(test, feature = "cluster"))]
pub(crate) mod test_util {
    use std::sync::atomic::{AtomicU32, Ordering};

    pub(crate) static ZENOH_TEST_LOCK: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

    // unique_prefix:start
    //   purpose: A key prefix that cannot collide with any other Zenoh participant —
    //            not the deployed node on this host (bsdos/*), not another run of this
    //            suite left behind, not a second consumer of the default namespace.
    //            Content-addressed dedup means a collision would not corrupt data, but
    //            a wildcard discovery subscriber or catch-up queryable on a shared
    //            prefix WOULD pull strangers' rooms into a test's assertions.
    //   input:  a human-readable base, e.g. "mrgd/matrix/room/cluster-test-0"
    //   output: base + "/run<pid>-<n>", n unique within this process
    //   sideEffects: bumps a process-local counter
    // unique_prefix:end
    pub(crate) fn unique_prefix(base: &str) -> String {
        static COUNTER: AtomicU32 = AtomicU32::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        format!("{base}/run{}-{}", std::process::id(), n)
    }

    // wait_for_join_rules:start
    //   purpose: A node may only admit a joiner by the room's m.room.join_rules, and a
    //            room with no rule is treated as invite-only (the spec default), so a
    //            cluster test that joins on a second node has to let the room's state
    //            replicate there first instead of joining an empty shell. Drains the
    //            cluster the way /sync does and, while the rule is absent, runs a
    //            targeted one-room catch-up pull — design section 5 for a room the node
    //            has already acquired (ensure_room_state): subscribe/drain first, query
    //            second, so state published before the acquisition still arrives instead
    //            of depending on wire arrival ordering. The pull is scoped to the one
    //            room and filtered by selective_in_set, so it never widens the set.
    //   input:  the joining node's state, room_id
    //   output: returns once m.room.join_rules is in that node's room_state; panics after ~15s
    //   sideEffects: drains cluster deltas into the node's state; queries the peers'
    //                legacy state leaves for the room (first ~40 loop iterations)
    // wait_for_join_rules:end
    pub(crate) async fn wait_for_join_rules(state: &std::sync::Arc<crate::AppState>, room_id: &str) {
        for i in 0..200 {
            let _ = crate::routes::sync::drain_all_cluster(state).await;
            let seen = state
                .room_state
                .lock()
                .unwrap()
                .get(room_id)
                .is_some_and(|evs| evs.iter().any(|e| e.event_type == "m.room.join_rules"));
            if seen {
                return;
            }
            if i < 40 {
                if let Some(cluster) = &state.cluster {
                    let session = cluster.session();
                    let prefix = cluster.key_prefix().to_string();
                    let data_dir = state.persist.data_dir.clone();
                    let budget = cluster
                        .catchup_config()
                        .timeout
                        .min(std::time::Duration::from_millis(200));
                    let _converged = crate::catchup::catchup_room(
                        state,
                        &session,
                        &prefix,
                        data_dir.as_deref(),
                        room_id,
                        budget,
                        "join-rules wait catch-up",
                        cluster.catchup_config().max_response_bytes,
                    )
                    .await;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("m.room.join_rules of {room_id} never replicated to this node");
    }

    // open_mesh:start
    //   purpose: N Zenoh sessions that form a PRIVATE mesh: every session listens on
    //            its own ephemeral loopback port and connects to the ports of the
    //            sessions opened before it (full mesh, no transit-routing assumptions),
    //            with multicast AND gossip scouting disabled so no participant outside
    //            this call can join or be discovered. Replaces
    //            `zenoh::open(Config::default())`, which relied on loopback multicast
    //            scouting — and therefore merged the test mesh with whatever else was
    //            scouting on the host (deployed matrix-hs node, the hubd queue
    //            router), making ~4 cluster tests fail per run with a shifting set.
    //            Explicit listen/connect is also what production does; tests now
    //            exercise the same carrier shape.
    //   input:  N, inferred from the destructuring pattern
    //   output: N linked sessions, scouting off, on unique loopback ports
    //   sideEffects: binds loopback ports for the sessions' lifetime
    // open_mesh:end
    // free_loopback_addr:start
    //   purpose: One free loopback endpoint in zenoh's "tcp/host:port" form, for a test
    //            that has to open its own sessions because the ORDER of the handshakes
    //            is the thing under test (a peer that connects after the other side's
    //            startup pass). `open_mesh` links its sessions as it opens them, so it
    //            cannot express a late joiner.
    //   input:  none
    //   output: "tcp/127.0.0.1:<free port>"
    //   sideEffects: binds and immediately releases a loopback port
    // free_loopback_addr:end
    pub(crate) fn free_loopback_addr() -> String {
        // The window before zenoh re-binds is negligible: every caller holds
        // ZENOH_TEST_LOCK, so nothing else in this process races for it.
        format!("tcp/127.0.0.1:{}", free_loopback_port())
    }

    // free_loopback_port:start
    //   purpose: A port the OS says is free right now, as a bare number. Split out of
    //            free_loopback_addr because one test needs the port itself: it builds its
    //            own endpoint string with a transport prefix of its own (obfs), not tcp.
    //   input:  none
    //   output: u16 — a port that was bindable a moment ago
    //   sideEffects: binds and immediately releases a loopback port
    //
    //   What "free" means, precisely, because callers now depend on it: the kernel had no
    //   listener on this port at the moment of the probe. That is all it means — the port is
    //   released again before the caller binds it, so anything else on the HOST can take it
    //   in between. Callers that bind for real must therefore be prepared for "already in
    //   use" and retry; see the obfs listener in cluster_test.rs.
    // free_loopback_port:end
    pub(crate) fn free_loopback_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .expect("probe loopback port")
            .local_addr()
            .expect("loopback addr")
            .port()
    }

    // open_at:start
    //   purpose: One Zenoh session on an explicit endpoint, optionally connected to
    //            endpoints opened earlier. Same configuration as `open_mesh` — private
    //            loopback mesh, multicast AND gossip scouting off — because a test that
    //            scouted would merge with the deployed node and with other tests, and
    //            then every assertion here would be about strangers.
    //   input:  listen endpoint, endpoints to connect to
    //   output: the session
    //   sideEffects: binds the loopback port for the session's lifetime
    // open_at:end
    pub(crate) async fn open_at(listen: &str, connect: &[String]) -> zenoh::Session {
        assert_loopback_endpoint(listen);
        connect.iter().for_each(|c| assert_loopback_endpoint(c));
        let mut cfg = zenoh::Config::default();
        cfg.insert_json5("listen/endpoints", &format!("[\"{listen}\"]"))
            .expect("zenoh listen config");
        if !connect.is_empty() {
            let quoted: Vec<String> = connect.iter().map(|a| format!("\"{a}\"")).collect();
            cfg.insert_json5("connect/endpoints", &format!("[{}]", quoted.join(",")))
                .expect("zenoh connect config");
        }
        cfg.insert_json5("scouting/multicast/enabled", "false")
            .expect("zenoh scouting config");
        cfg.insert_json5("scouting/gossip/enabled", "false")
            .expect("zenoh gossip config");
        zenoh::open(cfg).await.expect("isolated zenoh session")
    }

    // assert_loopback_endpoint:start
    //   purpose: Guard for the rule "a test may only listen on 127.0.0.1": panics unless the
    //            endpoint is `<proto>/127.0.0.1:<port>[#config]`. Called by `open_at` for
    //            every listen and connect endpoint, so no helper-built session can bind a
    //            public interface (wildcard, [::], a LAN address) by accident.
    //   input:  zenoh endpoint string
    //   output: nothing; panics on a non-loopback host
    //   sideEffects: none
    // assert_loopback_endpoint:end
    pub(crate) fn assert_loopback_endpoint(ep: &str) {
        let host_port = ep.split_once('/').map(|(_, r)| r).unwrap_or("");
        let host_port = host_port.split('#').next().unwrap_or("");
        let ok = host_port.starts_with("127.0.0.1:");
        assert!(ok, "test zenoh endpoint must be loopback (127.0.0.1), got {ep:?}");
    }

    // loopback_guard_accepts_loopback_only:start
    //   purpose: assert_loopback_endpoint accepts 127.0.0.1 endpoints (tcp and obfs) and panics on
    //            wildcard, hostname, public or empty ones.
    // loopback_guard_accepts_loopback_only:end
    #[test]
    fn loopback_guard_accepts_loopback_only() {
        assert_loopback_endpoint("tcp/127.0.0.1:0");
        assert_loopback_endpoint("obfs/127.0.0.1:7447#obfs_psk_base64=AAAA");
        for bad in ["tcp/[::]:0", "tcp/0.0.0.0:0", "tcp/192.0.2.1:7447", "tcp/localhost:1", ""] {
            assert!(
                std::panic::catch_unwind(|| assert_loopback_endpoint(bad)).is_err(),
                "{bad:?} must be rejected"
            );
        }
    }

    pub(crate) async fn open_mesh<const N: usize>() -> [zenoh::Session; N] {
        let mut addrs: Vec<String> = Vec::with_capacity(N);
        let mut sessions: Vec<zenoh::Session> = Vec::with_capacity(N);
        for _ in 0..N {
            let addr = free_loopback_addr();
            sessions.push(open_at(&addr, &addrs).await);
            addrs.push(addr);
        }
        sessions
            .try_into()
            .unwrap_or_else(|_| panic!("open_mesh: internal size error"))
    }
}

#[cfg(test)]
mod alloc_bound_test;
#[cfg(test)]
mod seam_bus_guard_test;
#[cfg(test)]
mod sweep_alloc_test;
#[cfg(test)]
mod test_child;
mod account_data_test;
#[cfg(test)]
mod account_password_test;
#[cfg(test)]
mod as_socket_test;
#[cfg(test)]
mod alias_relinquish_test;
#[cfg(all(test, feature = "cluster"))]
mod cluster_test;
#[cfg(test)]
mod createroom_extras_test;
#[cfg(test)]
mod leak_survey_test;
#[cfg(test)]
mod soak_caps_test;
#[cfg(all(test, feature = "cluster"))]
mod sink_growth_test;
#[cfg(test)]
mod join_not_found_test;
#[cfg(test)]
mod member_gate_test;
#[cfg(all(test, feature = "cluster"))]
mod device_lists_cluster_test;
#[cfg(test)]
mod device_lists_test;
#[cfg(test)]
mod element_handshake_test;
#[cfg(test)]
mod encryption_test;
#[cfg(all(test, feature = "cluster"))]
mod ephemeral_cluster_test;
#[cfg(test)]
mod ephemeral_member_gate_test;
#[cfg(test)]
mod report_event_test;
#[cfg(test)]
mod ephemeral_test;
#[cfg(test)]
mod hubd_bridge_test;
#[cfg(test)]
mod private_rooms_test;
#[cfg(test)]
mod hubd_readonly_test;
#[cfg(all(test, feature = "cluster"))]
mod hub_replic_test;
#[cfg(all(test, feature = "cluster"))]
mod hub_sync_loopback_test;
mod hub_state_test;
#[cfg(test)]
mod hub_sync_test;
#[cfg(test)]
mod hub_project_rooms_test;
#[cfg(test)]
mod hub_project_reply_test;
#[cfg(test)]
mod hub_room_curation_test;
#[cfg(all(test, feature = "cluster"))]
mod keys_cluster_test;
#[cfg(all(test, feature = "cluster"))]
mod two_pool_demo_test;
#[cfg(test)]
mod keys_test;
#[cfg(test)]
mod logout_test;
#[cfg(all(test, unix))]
mod observer_admin_test;
#[cfg(test)]
mod device_keys_persist_test;
#[cfg(test)]
mod stand_replay_peak_test;
#[cfg(test)]
mod psk_required_test;
#[cfg(test)]
mod retry_shutdown_test;
#[cfg(test)]
mod shutdown_drain_cap_test;
#[cfg(test)]
mod sigusr2_safe_test;
#[cfg(test)]
mod git_remote_runtime_guard_test;
#[cfg(test)]
mod sync_longpoll_budget_test;
#[cfg(test)]
mod sync_timeline_limit_test;
#[cfg(test)]
mod media_test;
#[cfg(test)]
mod membership_test;
#[cfg(test)]
mod messages_test;
#[cfg(test)]
mod observer_test;
#[cfg(test)]
mod persist_test;
#[cfg(test)]
mod gc_orphan_test;
#[cfg(test)]
mod timeline_limited_signal_test;
#[cfg(all(test, feature = "http-client"))]
mod apns_gateway_test;
#[cfg(test)]
mod push_test;
#[cfg(test)]
mod bridge_rehearsal_test;
#[cfg(test)]
mod profile_displayname_test;
#[cfg(test)]
mod redact_test;
#[cfg(test)]
mod register_test;
#[cfg(test)]
mod rename_test;
#[cfg(test)]
mod room_keys_test;
#[cfg(test)]
mod rooms_test;
#[cfg(all(test, feature = "scripting"))]
mod scripting_test;
#[cfg(test)]
mod sliding_sync_test;
#[cfg(all(test, feature = "cluster"))]
mod state_replication_cluster_test;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod user_directory_test;
#[cfg(test)]
mod voip_test;

pub use state::AppState;

use axum::extract::DefaultBodyLimit;
use axum::Router;
use std::sync::Arc;

// router:start
//   purpose: Build the axum Router wiring all CS-API endpoints onto the shared AppState.
//            All HTTP deps are confined to this crate; mrgd has no axum dependency.
//   input:  state — Arc<AppState> shared across all handlers
//   output: Router — ready to bind and serve
//   sideEffects: none (pure construction)
// router:end
// observer_write_guard:start
//   purpose: The one choke point behind "an observer writes nothing". Every non-GET
//            request under the CS-API nests that carries a VALID observer token is
//            refused with 403 M_FORBIDDEN before any handler runs — send, join, leave,
//            state, profile, redact, createRoom, invites, media, to-device, pushers,
//            logout and foreign-device-key endpoints (keys/signatures/upload,
//            keys/device_signing/upload) all die here, so none of them can drift out
//            of compliance by forgetting a check of its own. Two exemptions, both
//            not writes: POST */keys/upload (routes/keys.rs keys that store by the
//            token subject, so it can only ever carry the caller's OWN device keys —
//            the carve-out the observer rule itself names, "device keys except their
//            own") and the sliding-sync POSTs, which are reads despite the verb.
//            Unauthenticated requests, non-mxt tokens (application-service bearers)
//            and ordinary users pass through untouched: this layer never authenticates
//            on behalf of a handler, it only recognises a known observer.
//   input:  state — Arc<AppState>; req — incoming request; next — remaining stack
//   output: 403 {"errcode":"M_FORBIDDEN"} for observer writes, else next.run(req)
//   sideEffects: read-only users lookup under lock
// observer_write_guard:end
async fn observer_write_guard(
    axum::extract::State(state): axum::extract::State<std::sync::Arc<AppState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::Method;
    let method = req.method().clone();
    if method == Method::GET || method == Method::HEAD || method == Method::OPTIONS {
        return next.run(req).await;
    }
    // Read-semantics POSTs an observer keeps (contract above); anything else
    // reaching the write methods below is refused if the caller is an observer.
    let path = req.uri().path();
    if method == Method::POST
        && (path.ends_with("/keys/upload")
            || path == "/_matrix/client/v1/sync"
            || path.ends_with("/org.matrix.msc3575/sync")
            || path.ends_with("/org.matrix.simplified_msc3575/sync"))
    {
        return next.run(req).await;
    }
    if let Some(bearer) = crate::auth::bearer_token(req.headers()) {
        if let Some((user_id, _, _)) = crate::auth::verify_token(&state.token_secret, &bearer) {
            if state.is_observer(&user_id) {
                use axum::response::IntoResponse;
                return (
                    axum::http::StatusCode::FORBIDDEN,
                    axum::Json(serde_json::json!({
                        "errcode": "M_FORBIDDEN",
                        "error": "observer accounts are read-only",
                    })),
                )
                    .into_response();
            }
        }
    }
    next.run(req).await
}

pub fn router(state: Arc<AppState>) -> Router {
    use axum::routing::{get, post};

    // Axum caps request bodies at 2 MiB by default, and that cap is enforced
    // BEFORE any handler runs — so post_upload's own max_media_upload_bytes()
    // check never saw an oversized body, and the server advertised
    // `m.upload.size` = 50 MiB in /media/v3/config while silently refusing
    // anything past 2 MiB. Found in production: a camera pipeline whose JPEG
    // snapshots (under 2 MiB) all succeeded while every MP4 clip (3-8 MiB)
    // failed with a bare 413, 94 of them in three hours.
    //
    // The headroom above the advertised limit is deliberate. With the layer set
    // exactly at the limit, axum rejects an oversized upload itself and the
    // client gets a 413 with no body — but the spec wants M_TOO_LARGE, which
    // only post_upload can produce. One spare MiB lets a normal overshoot reach
    // the handler and get the proper error, while still bounding what a peer
    // can make this process buffer.
    const UPLOAD_LIMIT_HEADROOM: u64 = 1024 * 1024;
    let upload_body_limit = usize::try_from(
        state
            .max_media_upload_bytes()
            .saturating_add(UPLOAD_LIMIT_HEADROOM),
    )
    .unwrap_or(usize::MAX);

    Router::new()
        // ── Well-known discovery ──────────────────────────────────────────────
        .route(
            "/.well-known/matrix/client",
            get(routes::discovery::get_well_known),
        )
        // ── Versions ─────────────────────────────────────────────────────────
        .route(
            "/_matrix/client/versions",
            get(routes::versions::get_versions),
        )
        // ── Hub state (read-only, Bearer) ─────────────────────────────────────
        //   The semantic state of the hub: tasks, journal, queue, decisions.
        //   The model lives in the hub-rooms crate; the handler only reads the
        //   hub mirror and renders it.
        .route("/_mrgd/hub_state", get(routes::hub_state::get_hub_state))
        // ── Hub sync surface (Bearer) ────────────────────────────────────────
        //   The client kernel's status read and "sync the hub" call. One
        //   path for both: GET answers offline | synced(time) | syncing, POST
        //   runs the call and answers the resulting status. No transport
        //   vocabulary leaves the node.
        .route(
            "/_mrgd/hub_sync",
            get(routes::hub_sync::get_hub_sync).post(routes::hub_sync::post_hub_sync),
        )
        // ── CS-API mounted under BOTH prefixes ────────────────────────────────
        //   v3 = current spec name (Element, modern clients).
        //   r0 = legacy spec name, still emitted by matrix-nio / matrix-commander
        //        and many older clients. r0 and v3 are wire-identical for these
        //        endpoints, so we serve one route table under both mount points.
        .nest("/_matrix/client/v3", cs_api_routes())
        .route(
            "/_matrix/client/unstable/org.matrix.msc3575/sync",
            post(routes::sliding_sync::post_sliding_sync),
        )
        .route(
            "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync",
            post(routes::sliding_sync::post_sliding_sync),
        )
        .route(
            "/_matrix/client/v1/sync",
            post(routes::sliding_sync::post_sliding_sync),
        )
        .nest("/_matrix/client/r0", cs_api_routes())
        // ── Media repository ──────────────────────────────────────────────────
        //   Authenticated v1 client-media paths + legacy /_matrix/media/v3 paths
        //   share the same handlers (see routes/media.rs module header).
        .route(
            "/_matrix/client/v1/media/upload",
            post(routes::media::post_upload).layer(DefaultBodyLimit::max(upload_body_limit)),
        )
        .route(
            "/_matrix/client/v1/media/download/{server_name}/{media_id}",
            get(routes::media::get_download),
        )
        .route(
            "/_matrix/client/v1/media/thumbnail/{server_name}/{media_id}",
            get(routes::media::get_thumbnail),
        )
        .route(
            "/_matrix/client/v1/media/config",
            get(routes::media::get_config),
        )
        .route(
            "/_matrix/media/v3/upload",
            post(routes::media::post_upload).layer(DefaultBodyLimit::max(upload_body_limit)),
        )
        .route(
            "/_matrix/media/v3/download/{server_name}/{media_id}",
            get(routes::media::get_download),
        )
        .route(
            "/_matrix/media/v3/thumbnail/{server_name}/{media_id}",
            get(routes::media::get_thumbnail),
        )
        .route("/_matrix/media/v3/config", get(routes::media::get_config))
        .fallback(fallback_unrecognized)
        // Applied over the whole router (both CS-API nests, media, sliding sync):
        // observer tokens are refused on every write method, everywhere (contract:
        // observer_write_guard above).
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            observer_write_guard,
        ))
        .with_state(state)
}

// fallback_unrecognized:start
//   purpose: Handle any request that matched no route. axum's own default 404 has
//            an EMPTY body — but every Matrix response, including errors, MUST be a
//            JSON object with errcode/error (spec requirement). A bare empty body on
//            an unmatched endpoint (e.g. a client probing GET /_matrix/client/v1/
//            auth_metadata to check for OIDC support, which this server does not
//            implement) can crash strict client-side JSON error parsers instead of
//            letting them gracefully fall back to legacy login — reproduced live
//            with FluffyChat (Dart matrix SDK): the empty 404 on auth_metadata surfaced
//            as an unhandled "Oops, something went wrong" instead of silently
//            continuing to password login.
//   input:  none (catches every unmatched method+path)
//   output: 404 {"errcode":"M_UNRECOGNIZED","error":"Unrecognized request"}
//   sideEffects: none
// fallback_unrecognized:end
async fn fallback_unrecognized() -> impl axum::response::IntoResponse {
    (
        axum::http::StatusCode::NOT_FOUND,
        axum::Json(serde_json::json!({
            "errcode": "M_UNRECOGNIZED",
            "error": "Unrecognized request"
        })),
    )
}

// cs_api_routes:start
//   purpose: Build the prefix-relative CS-API route table, mounted under both
//            /_matrix/client/v3 and /_matrix/client/r0 (wire-identical prefixes).
//   input:  none
//   output: Router<Arc<AppState>> — state applied by the caller via with_state.
//   sideEffects: none (pure construction)
// cs_api_routes:end
fn cs_api_routes() -> Router<Arc<AppState>> {
    use axum::routing::{delete, get, post, put};

    Router::new()
        // ── Login: GET lists flows, POST authenticates ────────────────────────
        .route(
            "/login",
            get(routes::discovery::get_login_flows).post(routes::login::post_login),
        )
        // ── Create room ───────────────────────────────────────────────────────
        .route("/createRoom", post(routes::rooms::post_create_room))
        // ── Send message event → Pdu → RoomLog.add ───────────────────────────
        .route(
            "/rooms/{room_id}/send/{event_type}/{txn_id}",
            put(routes::send::put_send_event),
        )
        // ── Sync ──────────────────────────────────────────────────────────────
        .route("/sync", get(routes::sync::get_sync))
        // ── Account ───────────────────────────────────────────────────────────
        .route("/account/whoami", get(routes::account::get_whoami))
        .route(
            "/account/deactivate",
            post(routes::account::post_deactivate),
        )
        .route("/logout", post(routes::account::post_logout))
        .route("/logout/all", post(routes::account::post_logout_all))
        .route(
            "/user_directory/search",
            post(routes::account::post_user_directory_search),
        )
        .route(
            "/account/password",
            post(routes::account_password::post_change_password),
        )
        .route("/capabilities", get(routes::account::get_capabilities))
        .route("/pushrules/", get(routes::account::get_pushrules))
        .route(
            "/user/{user_id}/filter",
            post(routes::account::post_user_filter),
        )
        .route(
            "/user/{user_id}/filter/{filter_id}",
            get(routes::account::get_user_filter),
        )
        .route("/joined_rooms", get(routes::account::get_joined_rooms))
        .route("/profile/{user_id}", get(routes::account::get_profile))
        .route(
            "/profile/{user_id}/displayname",
            get(routes::account::get_displayname),
        )
        .route("/devices", get(routes::account::get_devices))
        .route("/delete_devices", post(routes::account::post_delete_devices))
        .route("/devices/{device_id}", delete(routes::account::delete_device))
        // ── Room join & directory ─────────────────────────────────────────────
        .route(
            "/join/{room_id_or_alias}",
            post(routes::room_state::post_join_room_or_alias),
        )
        .route(
            "/rooms/{room_id}/join",
            post(routes::room_state::post_join_room),
        )
        .route(
            "/directory/room/{room_alias}",
            get(routes::room_state::get_directory_room),
        )
        // ── Room membership: leave / invite / kick / ban / unban / forget ─────
        .route(
            "/rooms/{room_id}/leave",
            post(routes::room_state::post_leave_room),
        )
        .route(
            "/rooms/{room_id}/invite",
            post(routes::room_state::post_invite_room),
        )
        .route(
            "/rooms/{room_id}/kick",
            post(routes::room_state::post_kick_room),
        )
        .route(
            "/rooms/{room_id}/ban",
            post(routes::room_state::post_ban_room),
        )
        .route(
            "/rooms/{room_id}/unban",
            post(routes::room_state::post_unban_room),
        )
        .route(
            "/rooms/{room_id}/forget",
            post(routes::room_state::post_forget_room),
        )
        // ── Room state read/write ─────────────────────────────────────────────
        .route(
            "/rooms/{room_id}/state",
            get(routes::room_state::get_room_state),
        )
        // Empty-state_key form (no trailing segment) — see
        // get_room_state_event_empty_key's contract comment: matchit does not
        // match an empty final path segment to a {param} capture, so state_key=""
        // events (m.room.create, m.room.name, m.room.encryption, ...) must be
        // reachable via this 2-segment route rather than a trailing slash.
        .route(
            "/rooms/{room_id}/state/{event_type}",
            get(routes::room_state::get_room_state_event_empty_key)
                .put(routes::room_state::put_room_state_event_empty_key),
        )
        // Same form WITH the trailing slash. matrix-rust-sdk (the backend of
        // FluffyChat/Element-X, and BareChat via FFI) builds the empty-state_key
        // state GET as ".../state/{event_type}/" — a literal trailing slash —
        // which matches NEITHER the 2-segment route above NOR the 3-segment
        // one below. Found live 2026-08-24 driving BareChat's real SDK against
        // this server: the pre-send m.room.encryption probe 404'd with
        // M_UNRECOGNIZED and surfaced as every sendMessage failing.
        .route(
            "/rooms/{room_id}/state/{event_type}/",
            get(routes::room_state::get_room_state_event_empty_key)
                .put(routes::room_state::put_room_state_event_empty_key),
        )
        .route(
            "/rooms/{room_id}/state/{event_type}/{state_key}",
            get(routes::room_state::get_room_state_event)
                .put(routes::room_state::put_room_state_event),
        )
        .route(
            "/rooms/{room_id}/members",
            get(routes::room_state::get_room_members),
        )
        .route(
            "/rooms/{room_id}/joined_members",
            get(routes::room_state::get_joined_members),
        )
        .route(
            "/rooms/{room_id}/messages",
            get(routes::room_state::get_room_messages),
        )
        .route(
            "/rooms/{room_id}/redact/{event_id}/{txn_id}",
            put(routes::redact::put_redact_event),
        )
        // ── Registration ──────────────────────────────────────────────────────
        .route("/register", post(routes::register::post_register))
        .route(
            "/register/available",
            get(routes::register::get_register_available),
        )
        // ── E2EE key endpoints (OWNERSHIP-PARTITION OTK barrier) ─────────────
        .route("/keys/upload", post(routes::keys::post_keys_upload))
        .route("/keys/query", post(routes::keys::post_keys_query))
        .route("/keys/claim", post(routes::keys::post_keys_claim))
        // ── Cross-signing (MVP — see routes/keys.rs post_device_signing_upload
        //    for the UIA seam note) ─────────────────────────────────────────
        .route(
            "/keys/device_signing/upload",
            post(routes::keys::post_device_signing_upload),
        )
        .route(
            "/keys/signatures/upload",
            post(routes::keys::post_signatures_upload),
        )
        // ── E2EE key backup (/room_keys) — single-node, per-user storage ────
        .route(
            "/room_keys/version",
            get(routes::room_keys::get_room_keys_version_current)
                .post(routes::room_keys::post_room_keys_version),
        )
        .route(
            "/room_keys/version/{version}",
            get(routes::room_keys::get_room_keys_version)
                .put(routes::room_keys::put_room_keys_version)
                .delete(routes::room_keys::delete_room_keys_version),
        )
        .route(
            "/room_keys/keys",
            get(routes::room_keys::get_room_keys_all)
                .put(routes::room_keys::put_room_keys_all)
                .delete(routes::room_keys::delete_room_keys_all),
        )
        .route(
            "/room_keys/keys/{room_id}",
            get(routes::room_keys::get_room_keys_room)
                .put(routes::room_keys::put_room_keys_room)
                .delete(routes::room_keys::delete_room_keys_room),
        )
        .route(
            "/room_keys/keys/{room_id}/{session_id}",
            get(routes::room_keys::get_room_keys_session)
                .put(routes::room_keys::put_room_keys_session)
                .delete(routes::room_keys::delete_room_keys_session),
        )
        .route("/voip/turnServer", get(routes::voip::get_voip_turn_server))
        .route("/pushers", get(routes::pushers::get_pushers))
        .route("/pushers/set", post(routes::pushers::post_pushers_set))
        .route(
            "/sendToDevice/{event_type}/{txn_id}",
            put(routes::to_device::put_send_to_device),
        )
        .route(
            "/rooms/{room_id}/read_markers",
            post(routes::ephemeral::post_read_markers),
        )
        .route(
            "/rooms/{room_id}/report/{event_id}",
            post(routes::report::post_room_report),
        )
        .route(
            "/rooms/{room_id}/receipt/{receipt_type}/{event_id}",
            post(routes::ephemeral::post_receipt),
        )
        .route(
            "/rooms/{room_id}/typing/{user_id}",
            put(routes::ephemeral::put_typing),
        )
        // ── Account data + room tags ──────────────────────────────────────────
        .route(
            "/user/{user_id}/account_data/{event_type}",
            put(routes::account_data::put_account_data_global)
                .get(routes::account_data::get_account_data_global),
        )
        .route(
            "/user/{user_id}/rooms/{room_id}/account_data/{event_type}",
            put(routes::account_data::put_account_data_room)
                .get(routes::account_data::get_account_data_room),
        )
        .route(
            "/user/{user_id}/rooms/{room_id}/tags",
            get(routes::account_data::get_room_tags),
        )
        .route(
            "/user/{user_id}/rooms/{room_id}/tags/{tag}",
            put(routes::account_data::put_room_tag).delete(routes::account_data::delete_room_tag),
        )
}

#[cfg(test)]
mod authz_test;
