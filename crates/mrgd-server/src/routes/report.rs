// START_AI_HEADER
// MODULE: matrix-hs/src/routes/report.rs
// PURPOSE: POST /rooms/{roomId}/report/{eventId} — accept a client report of one event
//          (Matrix client-server report endpoint; needed for the App Review report flow).
//          A joined member reporting an event that exists gets 200 {} and the report is
//          stored in the node-local moderation queue (state.account_data.room_reports),
//          mirrored into the moderator's account_data_global inbox (m.room_reports) so the
//          operator reads it with the stock account_data GET. A non-member gets 403, an
//          unknown event 404, and a missing/invalid token 401. The report reason and score
//          are written only to the store, never to a server log line.
// DEPENDENCIES: axum, serde_json, std::sync::Arc,
//               crate::{auth, error, routes::room_state, state}
// PUBLIC_API: post_room_report
// END_AI_HEADER

use axum::{
    extract::{Path, State},
    http::HeaderMap,
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

use crate::auth::authenticate;
use crate::error::HsError;
use crate::routes::room_state::require_joined_room;
use crate::state::AppState;

/// account_data_global event type that holds the moderator inbox copy of the queue.
pub const ROOM_REPORTS_TYPE: &str = "m.room_reports";

// post_room_report:start
//   purpose: Accept a Matrix event report. Authenticate, require a joined member of the
//            room, verify the target event exists in the room timeline, then append the
//            report (reporter, room, event, reason, score, ts) to the moderation queue and
//            mirror it into the moderator account_data_global inbox.
//   input:  room_id, event_id path params; Authorization: Bearer <token>; optional JSON
//           body {"reason": <string>, "score": <number>}
//   output: JSON {} on success;
//           401 M_MISSING_TOKEN / M_UNKNOWN_TOKEN without a valid token;
//           403 M_FORBIDDEN if the caller is not a joined member of the room;
//           404 M_NOT_FOUND if the room or the event does not exist
//   sideEffects: appends to state.account_data.room_reports[room_id] and to the moderator
//                account_data_global[m.room_reports] inbox; no log line carries reason text
// post_room_report:end
pub async fn post_room_report(
    State(state): State<Arc<AppState>>,
    Path((room_id, event_id)): Path<(String, String)>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> Result<Json<Value>, HsError> {
    let (user_id, _device_id) = authenticate(&headers, &state)?;

    let room_id = state.resolve_room_id(&room_id);
    // Known room + joined sender before any event probe: an unknown room is 404 and a
    // stranger is 403, so a non-member cannot use this route to probe event ids.
    require_joined_room(&state, &room_id, &user_id)?;

    // The event must be present in the node-local room timeline (the (pos, event_json)
    // journal appended by the send path through insert_pdu).
    let event_exists = {
        let timeline = state
            .room_timeline
            .lock()
            .map_err(|e| HsError::Internal(e.to_string()))?;
        timeline
            .get(&room_id)
            .map(|events| {
                events.iter().any(|(_pos, ev)| {
                    ev.get("event_id").and_then(|v| v.as_str()) == Some(event_id.as_str())
                })
            })
            .unwrap_or(false)
    };
    if !event_exists {
        return Err(HsError::NotFound(format!(
            "event {event_id} not found in room {room_id}"
        )));
    }

    let body = body.map(|b| b.0).unwrap_or_else(|| json!({}));
    let reason = body.get("reason").cloned().unwrap_or(Value::Null);
    let score = body.get("score").cloned().unwrap_or(Value::Null);
    let ts = crate::state::now_ms();

    let report = json!({
        "reporter": user_id.clone(),
        "room_id": room_id.clone(),
        "event_id": event_id.clone(),
        "reason": reason,
        "score": score,
        "ts": ts,
    });

    // Canonical room-keyed moderation queue. Reason/score land here only, never in a log.
    {
        let mut queue = state
            .account_data
            .room_reports
            .lock()
            .map_err(|e| HsError::Internal(e.to_string()))?;
        queue
            .entry(room_id.clone())
            .or_insert_with(Vec::new)
            .push(report.clone());
    }

    // Mirror the report into the moderator's own account_data_global inbox so the operator
    // reads the queue with the stock GET /user/{moderator}/account_data/m.room_reports
    // route; the own-data authorization passes because the moderator reads with that
    // account's token.
    let moderator = moderator_user(&state);
    {
        let mut global = state
            .account_data
            .account_data_global
            .lock()
            .map_err(|e| HsError::Internal(e.to_string()))?;
        let user_map = global.entry(moderator).or_default();
        let inbox = user_map
            .entry(ROOM_REPORTS_TYPE.to_string())
            .or_insert_with(|| json!([]));
        if let Some(arr) = inbox.as_array_mut() {
            arr.push(report);
        }
    }

    Ok(Json(json!({})))
}

// moderator_user:start
//   purpose: Resolve the Matrix user id of the moderation inbox owner. Overridable with
//            MATRIX_HS_REPORT_MODERATOR (a full "@local:server" id); defaults to the
//            moderator localpart on this node's server_name.
//   input:  AppState (server_name), optional MATRIX_HS_REPORT_MODERATOR env var
//   output: full Matrix user id used as the account_data_global inbox key
//   sideEffects: reads one environment variable per report
// moderator_user:end
fn moderator_user(state: &AppState) -> String {
    if let Some(m) = std::env::var("MATRIX_HS_REPORT_MODERATOR")
        .ok()
        .filter(|s| !s.is_empty())
    {
        return m;
    }
    format!("@moderator:{}", state.server_name)
}
