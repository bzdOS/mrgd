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

pub use mrgd_core::alloc_bound;
pub use mrgd_core::carriers;
pub use mrgd_core::cluster_env;
pub use mrgd_core::catchup_policy;
pub use mrgd_core::cluster_psk_required;
pub use mrgd_core::requery_backoff;
pub use mrgd_core::substrate;
pub use mrgd_core::startup_gate;
pub use mrgd_core::sweep_alloc;
#[cfg(feature = "cluster")]
pub use mrgd_core::zenoh_session;
pub use mrgd_core::zenoh_prefix;

// The replication and server halves live in their own packages now; re-exported
// here so every existing path (`mrgd::routes::…`, `mrgd::state::…`) still names
// the same item, and the binary and the integration tests keep one entry point.
pub use mrgd_repl::{auth, error, persist, state};
#[cfg(feature = "cluster")]
pub use mrgd_repl::{catchup, node_invite, relay};
#[cfg(feature = "http-client")]
pub use mrgd_repl::wake;

pub use mrgd_server::{embed, hub_host, hubd_bridge, lifecycle, router, routes};
#[cfg(feature = "http-client")]
pub use mrgd_server::apns_gateway;

pub use mrgd_core::test_port;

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
#[cfg(feature = "cluster")]
#[allow(dead_code)]
pub mod test_util {
    use std::sync::atomic::{AtomicU32, Ordering};

    // The zenoh serialization lock, the private-mesh session opener and its
    // endpoint helpers live in mrgd-core now (a substrate test needs them
    // without this crate); re-exported so every existing call site and
    // integration test keeps its path.
    pub use mrgd_core::test_util::{
        assert_loopback_endpoint, free_loopback_addr, free_loopback_port, open_at, open_mesh,
        ZENOH_TEST_LOCK,
    };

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
    pub fn unique_prefix(base: &str) -> String {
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
    pub async fn wait_for_join_rules(state: &std::sync::Arc<crate::AppState>, room_id: &str) {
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

}

#[cfg(test)]
mod tests;

pub use state::AppState;
