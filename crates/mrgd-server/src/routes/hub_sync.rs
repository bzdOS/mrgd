// START_AI_HEADER
// MODULE: matrix-hs/src/routes/hub_sync.rs
// PURPOSE: The client kernel's hub replication surface: GET /_mrgd/hub_sync
//          reads the three-value status (offline | synced with the time of the
//          last success | syncing) and POST /_mrgd/hub_sync runs one sync and
//          answers with the resulting status. The path and the body carry no
//          transport vocabulary: the catalog, its peers and how they are
//          reached stay inside the node. Bearer access token required.
//          Surface choice for this slice: a narrow node path, not an
//          extension of the /sync response and not a service-room event.
//          /sync is every client's long-poll hot path, its payload is a
//          timeline contract, and replication state in it would be stale
//          between polls and coupled to per-user room visibility; a service
//          room needs the client joined and listening, is asynchronous, loses
//          the last state on restart, and needs a second channel for the
//          trigger. One narrow path answers both the status read and the call,
//          and the trigger and the status share one in-flight flag.
// DEPENDENCIES: axum, serde_json, runtime::hub_sync, crate::{auth, error, state}
// PUBLIC_API: get_hub_sync, post_hub_sync
// END_AI_HEADER

use std::sync::Arc;
use std::time::UNIX_EPOCH;

use axum::extract::State;
use axum::http::HeaderMap;
use axum::Json;
use serde_json::{json, Value};

use crate::auth::authenticate;
use crate::error::HsError;
use crate::state::AppState;
use runtime::hub_sync::HubSyncStatus;

// hub_sync_status_json:start
//   purpose: The client-facing body: exactly one of the three states, and
//            the time of the last success only for synced (milliseconds since
//            the epoch, what a client renders a date from).
//   input:  status
//   output: JSON object
//   sideEffects: none
// hub_sync_status_json:end
fn status_json(status: HubSyncStatus) -> Value {
    match status {
        HubSyncStatus::Synced { at } => {
            let ms = at
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis())
                .unwrap_or(0);
            json!({"state": "synced", "last_success_ms": ms})
        }
        other => json!({"state": other.state()}),
    }
}

// CONTRACT: A read-only hub is never synchronised: both calls answer 403.
fn refuse_read_only(state: &AppState) -> Result<(), HsError> {
    if state.hub_dir().is_some_and(|d| runtime::hub_write::is_sealed(&d)) {
        return Err(HsError::Forbidden(format!(
            "hub sync is off: the hub is read-only on this node ({}=1)",
            runtime::hub_write::ENV_READONLY
        )));
    }
    Ok(())
}

// get_hub_sync:start
//   purpose: Answer the current status without running a sync; the client
//            polls this while it shows the state. No hub directory configured
//            answers offline (nothing can be synced).
//   input:  headers (Authorization), AppState
//   output: Json<Value> {"state": "offline" | "synced" | "syncing", ...}, plus
//           "gaps" [{room_id, waiting, missing, asked}] while a room waits
//   sideEffects: none
// get_hub_sync:end
pub async fn get_hub_sync(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, HsError> {
    let (_user_id, _device_id) = authenticate(&headers, &state)?;
    refuse_read_only(&state)?;
    let status = state
        .hub_sync()
        .map(|sync| sync.status())
        .unwrap_or(HubSyncStatus::Offline);
    #[allow(unused_mut)]
    let mut body = status_json(status);
    // Rooms whose events wait for an ancestor no peer has sent yet.
    #[cfg(feature = "cluster")]
    if let Some(Ok(gaps)) = state.cluster.as_ref().map(|c| c.gaps.lock()) {
        if !gaps.is_empty() {
            body["gaps"] = json!(gaps.values().collect::<Vec<_>>());
        }
    }
    Ok(Json(body))
}

// post_hub_sync:start
//   purpose: Run the "sync the hub" call once and answer with the resulting
//            status. A call already running answers syncing instead of
//            starting a second one (the shared handle reports the first).
//            A failed attempt answers offline: the client contract has three
//            values and no error state; the reason stays in the node log.
//   input:  headers (Authorization), AppState
//   output: Json<Value> as get_hub_sync plus one `transport` field naming the
//           carrier and how many peers the call reconciled
//   sideEffects: reconciles the hub catalog with its peers (moves refs in the
//                catalog and its peers; see runtime::hub_sync)
// post_hub_sync:end
pub async fn post_hub_sync(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Result<Json<Value>, HsError> {
    let (_user_id, _device_id) = authenticate(&headers, &state)?;
    refuse_read_only(&state)?;
    let Some(sync) = state.hub_sync() else {
        return Ok(Json(status_json(HubSyncStatus::Offline)));
    };
    let worker = sync.clone();
    let outcome = tokio::task::spawn_blocking(move || worker.sync())
        .await
        .map_err(|e| HsError::Internal(format!("hub sync: {e}")))?;
    let status = match outcome {
        Ok(status) => status,
        Err(reason) => {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-sync call: offline ({reason})");
            HubSyncStatus::Offline
        }
    };
    let transport = sync.transport_summary();
    let mut body = status_json(status);
    if let Value::Object(map) = &mut body {
        map.insert("transport".to_string(), json!(transport));
    }
    Ok(Json(body))
}
