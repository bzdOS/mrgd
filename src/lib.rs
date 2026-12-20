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
pub mod auth;
pub use mrgd_core::carriers;
pub use mrgd_core::cluster_env;
#[cfg(feature = "cluster")]
pub mod catchup;
pub use mrgd_core::catchup_policy;
pub use mrgd_core::cluster_psk_required;
#[cfg(feature = "cluster")]
pub mod node_invite;
pub mod error;
pub mod embed;
pub mod hubd_bridge;
#[cfg(feature = "http-client")]
pub mod apns_gateway;
pub mod hub_host;
pub mod persist;
pub use mrgd_core::requery_backoff;
#[cfg(feature = "cluster")]
pub mod relay;
#[cfg(feature = "http-client")]
pub mod wake;
pub mod routes;
pub use mrgd_core::substrate;
pub use mrgd_core::startup_gate;
pub mod state;
pub use mrgd_core::sweep_alloc;
#[cfg(feature = "cluster")]
pub use mrgd_core::zenoh_session;
pub use mrgd_core::zenoh_prefix;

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

