// START_AI_HEADER
// MODULE: mrgd-server/src/lib.rs
// PURPOSE: The Matrix CS-API half of the node: every axum route and the hub
//          bridge/host on top of the replication crate. Re-exports the repl and
//          core modules at their old paths, so moved code keeps its `crate::`
//          paths unchanged.
// END_AI_HEADER

pub use mrgd_core::alloc_bound;
pub use mrgd_core::carriers;
pub use mrgd_core::catchup_policy;
pub use mrgd_core::cluster_env;
pub use mrgd_core::cluster_psk_required;
pub use mrgd_core::requery_backoff;
pub use mrgd_core::startup_gate;
pub use mrgd_core::substrate;
pub use mrgd_core::sweep_alloc;
pub use mrgd_core::zenoh_prefix;

pub use mrgd_repl::{auth, error, persist, state};
#[cfg(feature = "cluster")]
pub use mrgd_repl::catchup;
#[cfg(feature = "cluster")]
pub use mrgd_repl::node_invite;
#[cfg(feature = "cluster")]
pub use mrgd_repl::relay;
#[cfg(feature = "cluster")]
pub use mrgd_core::zenoh_session;
#[cfg(feature = "http-client")]
pub use mrgd_repl::wake;

pub use state::AppState;

#[cfg(feature = "http-client")]
pub mod apns_gateway;
pub mod embed;
pub mod hub_host;
pub mod hubd_bridge;
pub mod lifecycle;
pub mod routes;
#[cfg(feature = "cluster")]
pub mod test_util;

use axum::extract::DefaultBodyLimit;
use axum::http::{header, Extensions, HeaderMap, StatusCode, Version};
use axum::Router;
use std::sync::Arc;
use tower_http::compression::predicate::{Predicate, SizeAbove};
use tower_http::compression::CompressionLayer;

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

// json_compression:start
//   purpose: gzip for the client JSON answers, negotiated by Accept-Encoding:
//            a request that does not offer gzip is answered uncompressed. Only
//            application/json bodies of at least COMPRESS_MIN_BYTES are
//            compressed, so media (served with its own content type, usually
//            already compressed) and streams pass through; a long-poll answer is
//            one JSON body and is compressed when it is produced.
//   input:  none
//   output: the response compression layer
//   sideEffects: none
// json_compression:end
// START_JSON_COMPRESSION
const COMPRESS_MIN_BYTES: u16 = 1024;

fn json_compression() -> CompressionLayer<impl Predicate> {
    CompressionLayer::new().compress_when(SizeAbove::new(COMPRESS_MIN_BYTES).and(
        |_: StatusCode, _: Version, headers: &HeaderMap, _: &Extensions| {
            headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|t| t.starts_with("application/json"))
        },
    ))
}
// END_JSON_COMPRESSION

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
            get(routes::media::get_download_v1),
        )
        .route(
            "/_matrix/client/v1/media/thumbnail/{server_name}/{media_id}",
            get(routes::media::get_thumbnail_v1),
        )
        .route(
            "/_matrix/client/v1/media/config",
            get(routes::media::get_config_v1),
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
        // Contract: unwritten_guard below.
        .layer(axum::middleware::from_fn_with_state(state.clone(), unwritten_guard))
        // Applied over the whole router (both CS-API nests, media, sliding sync):
        // observer tokens are refused on every write method, everywhere (contract:
        // observer_write_guard above).
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            observer_write_guard,
        ))
        // Outermost, so it sees the final body (contract: json_compression).
        .layer(json_compression())
        .with_state(state)
}

// CONTRACT: While a journal line is unwritten, a request that would change
// something is refused with 507 before it does, after one more attempt to write
// what waits; and a change that leaves a line unwritten is answered 507, so
// that nothing is confirmed that is not on disk. Reads pass. The requests that
// end a session are not refused: they take effect and only then report it.
async fn unwritten_guard(
    axum::extract::State(state): axum::extract::State<Arc<AppState>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::http::Method;
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let reads = !(method == Method::PUT || method == Method::POST || method == Method::DELETE)
        || ["/sync", "/keys/query", "/publicRooms", "/search"].iter().any(|end| path.ends_with(end));
    if reads {
        return next.run(request).await;
    }
    let ends_session = ["/logout", "/logout/all", "/delete_devices", "/account/deactivate", "/account/password"]
        .iter()
        .any(|end| path.ends_with(end))
        || (method == Method::DELETE && path.contains("/devices/"));
    if !ends_session && state.flush_unwritten().is_err() {
        return mrgd_repl::error::storage_response();
    }
    let response = next.run(request).await;
    if response.status().is_success() && state.flush_unwritten().is_err() {
        return mrgd_repl::error::storage_response();
    }
    response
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

