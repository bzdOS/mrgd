// START_AI_HEADER
// MODULE: matrix-hs/src/routes/sliding_sync.rs
// PURPOSE: MSC4186 Simplified Sliding Sync — POST /_matrix/client/unstable/
//          org.matrix.simplified_msc3575/sync (+ /_matrix/client/v1/sync), and the
//          standard MSC3575 alias POST /_matrix/client/unstable/org.matrix.msc3575/sync.
//          Makes matrix-hs usable by sliding-sync-only clients (Element X, modern
//          FluffyChat). Reuses the SAME model as classic sync.rs (room_timeline /
//          room_state / stream_pos); reads the local converged replica only — adds
//          nothing to the multi-master coordination path.
// DEPENDENCIES: axum, serde_json, AppState, routes::rooms::state_event_to_json
// PUBLIC_API: post_sliding_sync
// END_AI_HEADER

use crate::{error::HsError, routes::rooms::state_event_to_json, state::AppState};
use axum::{
    extract::{Query, State},
    http::HeaderMap,
    Json,
};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use crate::routes::{room_state::require_joined_room, sync::new_to};
use mrgd_repl::changes::Change;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

// authenticate now lives in auth.rs (canonical implementation shared across route
// modules). Sliding sync requires authentication per Matrix spec, same as /sync.
use crate::auth::authenticate;

#[derive(Debug, Deserialize, Default)]
pub struct SsQuery {
    pub pos: Option<String>,
    pub timeout: Option<u64>,
    pub conn_id: Option<String>,
}

// required_state spec matcher: each entry is [event_type, state_key]; "*" is wildcard.
fn state_matches(specs: &[Value], ev_type: &str, ev_key: &str) -> bool {
    specs.iter().any(|pair| {
        let t = pair.get(0).and_then(|v| v.as_str()).unwrap_or("");
        let k = pair.get(1).and_then(|v| v.as_str()).unwrap_or("");
        (t == "*" || t == ev_type) && (k == "*" || k == ev_key)
    })
}

// post_sliding_sync:start
//   purpose: MSC4186 simplified sliding sync. Returns all joined rooms (windowing is
//            a no-op for a small personal server) with timeline (last timeline_limit
//            message events), required_state filtered by the request specs, and a pos
//            token = "s<stream_pos>" (same token space as classic /sync).
//   input:  State(AppState), Query(pos,timeout,conn_id), optional JSON body (lists,
//           room_subscriptions, extensions).
//   output: JSON MSC4186 response {pos, lists, rooms, extensions}
//   sideEffects: (cluster) drains Zenoh inbox; may long-poll up to timeout ms
// post_sliding_sync:end
pub async fn post_sliding_sync(
    State(state): State<Arc<AppState>>,
    Query(q): Query<SsQuery>,
    headers: HeaderMap,
    body: Option<Json<Value>>,
) -> Result<Json<Value>, HsError> {
    let start = Instant::now();
    let req = body.map(|Json(v)| v).unwrap_or_else(|| json!({}));

    #[cfg(feature = "cluster")]
    crate::routes::sync::drain_all_cluster(&state).await?;

    // As in /sync: a position that says nothing starts the connection anew.
    let since_pos = q.pos.as_deref().and_then(|p| state.read_token(p));
    let timeout_ms = q.timeout.unwrap_or(0);

    if let Some(since) = since_pos {
        crate::routes::sync::wait_for_news(&state, since, start, timeout_ms).await?;
    }

    let current_pos = state.stream_pos.load(Ordering::SeqCst);
    let initial = since_pos.is_none();

    // SECURITY: sliding sync requires authentication per Matrix spec, same as /sync.
    // build_rooms below is scoped to this caller's own joined rooms only.
    let caller = authenticate(&headers, &state)?;

    let lists_req = req.get("lists").and_then(|v| v.as_object());

    // Union required_state across lists; timeline_limit = max requested (default 20).
    let mut specs: Vec<Value> = Vec::new();
    let mut timeline_limit: usize = 20;
    if let Some(lists) = lists_req {
        for (_n, l) in lists {
            if let Some(rs) = l.get("required_state").and_then(|v| v.as_array()) {
                specs.extend(rs.iter().cloned());
            }
            if let Some(tl) = l.get("timeline_limit").and_then(|v| v.as_u64()) {
                timeline_limit = timeline_limit.max(tl as usize);
            }
        }
    }
    if specs.is_empty() {
        specs = vec![
            json!(["m.room.create", ""]),
            json!(["m.room.name", ""]),
            json!(["m.room.topic", ""]),
            json!(["m.room.avatar", ""]),
            json!(["m.room.canonical_alias", ""]),
            json!(["m.room.join_rules", ""]),
            // m.room.encryption: needed so Element X (and other E2EE clients) can see
            // a room is encrypted from the sliding-sync default required_state alone,
            // without having to explicitly request it (mirrors createRoom's
            // apply_initial_state in routes/rooms.rs, which is how this state event
            // gets set in the first place).
            json!(["m.room.encryption", ""]),
            json!(["m.room.member", "*"]),
        ];
    }

    let caller_user_id = Some(caller.0.as_str());
    let (rooms_map, room_count) =
        build_rooms(&state, &specs, timeline_limit, initial, caller_user_id)?;
    let (typing_rooms, receipts_rooms) = build_ephemeral_extensions(&state, &caller.0, since_pos)?;

    let mut lists_resp = Map::new();
    if let Some(lists) = lists_req {
        for (name, _l) in lists {
            lists_resp.insert(name.clone(), json!({ "count": room_count }));
        }
    }

    // account_data extension (MSC4186 "Extensions" account_data) — see
    // AppState::account_data_global_events / account_data_room_events.
    let (global_account_data, rooms_account_data) =
        build_account_data_extension(&state, Some(&caller), since_pos);

    // The extension has its own token; only it acknowledges to-device messages,
    // for a client may run a connection that does not read them.
    let to_device_token = req.pointer("/extensions/to_device/since").and_then(Value::as_str);
    let to_device_since = to_device_token.and_then(|s| state.read_token(s));
    let to_device_events = state
        .drain_to_device(&caller.0, &caller.1, to_device_since, current_pos)
        .map_err(HsError::Internal)?;

    // e2ee.device_one_time_keys_count: caller's own remaining OTK inventory (reuses
    // keys.rs's count_by_algorithm, same as classic sync.rs).
    let otk_key = (caller.0.clone(), caller.1.clone());
    let device_one_time_keys_count = state
        .e2ee
        .device_otks
        .lock()
        .map_err(|e| HsError::Internal(e.to_string()))?
        .get(&otk_key)
        .map(crate::routes::keys::count_by_algorithm)
        .unwrap_or_else(|| json!({}));

    let mut body = json!({
        "pos": state.next_token(current_pos, q.pos.as_deref()),
        "lists": lists_resp,
        "rooms": rooms_map,
        "extensions": {
            "to_device":    { "events": to_device_events, "next_batch": state.next_token(current_pos, to_device_token) },
            "e2ee":         { "device_one_time_keys_count": device_one_time_keys_count, "device_unused_fallback_key_types": [] },
            "account_data": { "global": global_account_data, "rooms": rooms_account_data },
            "receipts":     { "rooms": receipts_rooms },
            "typing":       { "rooms": typing_rooms }
        }
    });
    if let Some(rooms) = body["rooms"].as_object_mut() {
        for room in rooms.values_mut() {
            if let Some(events) = room["timeline"].as_array_mut() {
                state.echo_txn(events, &caller.0, &caller.1);
            }
        }
    }
    Ok(Json(body))
}

// build_ephemeral_extensions:start
//   purpose: Build the MSC4186 "typing" and "receipts" extension "rooms" maps from
//            the same AppState ephemeral helpers classic /sync uses (see
//            routes/sync.rs ephemeral_events_for_room) — one entry per room where
//            who is typing / the receipts changed since the position. The other
//            rooms are omitted.
//   input:  state — Arc<AppState>; viewer; since — None for all there is
//   output: Result<(Map<String,Value>, Map<String,Value>), HsError> —
//           (typing.rooms, receipts.rooms)
//   sideEffects: none (read-only; briefly locks state.rooms to enumerate room_ids)
// build_ephemeral_extensions:end
type EphemeralExt = (Map<String, Value>, Map<String, Value>);
fn build_ephemeral_extensions(
    state: &Arc<AppState>,
    viewer: &str,
    since: Option<u64>,
) -> Result<EphemeralExt, HsError> {
    let room_ids: Vec<String> = {
        let guard = state
            .rooms
            .lock()
            .map_err(|e| HsError::Internal(e.to_string()))?;
        guard.keys().cloned().collect()
    };

    let mut typing_rooms = Map::new();
    let mut receipts_rooms = Map::new();

    // Typing and receipts of the rooms the caller is joined to.
    for room_id in room_ids.iter().filter(|r| require_joined_room(state, r, viewer).is_ok()) {
        // A room joined since: all of it, as in /sync.
        let since = since.filter(|&pos| {
            let timelines = state.room_timeline.lock().unwrap_or_else(|e| e.into_inner());
            timelines.get(room_id).is_none_or(|t| !new_to(&t[t.partition_point(|e| e.pos < pos)..], viewer))
        });
        let typing_ids = state.typing_user_ids(room_id);
        if state.changed_since(Change::Typing, room_id, viewer, since) && (since.is_some() || !typing_ids.is_empty()) {
            typing_rooms.insert(room_id.clone(), json!({ "user_ids": typing_ids }));
        }
        let receipts = state.changed_since(Change::Receipts, room_id, viewer, since);
        if let Some(content) = receipts.then(|| state.receipt_event_content(room_id, viewer)).flatten() {
            receipts_rooms.insert(
                room_id.clone(),
                json!({
                    "type":    "m.receipt",
                    "content": content
                }),
            );
        }
    }

    Ok((typing_rooms, receipts_rooms))
}

// build_account_data_extension:start
//   purpose: Build the MSC4186 "account_data" extension payload: the caller's
//            global account_data events, plus a "rooms" map of room_id -> its
//            account_data.events array (same per-room content classic /sync
//            returns — see AppState::account_data_room_events, which also folds
//            in a synthetic m.tag event when the user has tags on that room).
//            Only what changed since the position; rooms with no
//            account_data/tags set are omitted from the map.
//   input:  state — Arc<AppState>; caller — Some((user_id, device_id)) for an
//           authenticated request, None otherwise; since — None for all
//   output: (Vec<Value> global events, Map<String, Value> per-room events);
//           both empty when caller is None
//   sideEffects: none (read-only; briefly locks state.rooms to enumerate room_ids)
// build_account_data_extension:end
fn build_account_data_extension(
    state: &Arc<AppState>,
    caller: Option<&(String, String)>,
    since: Option<u64>,
) -> (Vec<Value>, Map<String, Value>) {
    let Some((user_id, _device_id)) = caller else {
        return (Vec::new(), Map::new());
    };

    let changed = |room_id: &str| state.changed_since(Change::Settings, room_id, user_id, since);
    let global = if changed("") { state.account_data_global_events(user_id) } else { Vec::new() };

    let mut rooms = Map::new();
    {
        let guard = state.lock_rooms();
        for room_id in guard.keys().filter(|room_id| changed(room_id)) {
            let events = state.account_data_room_events(user_id, room_id);
            if !events.is_empty() {
                rooms.insert(room_id.clone(), json!({ "events": events }));
            }
        }
    }

    (global, rooms)
}

// build_rooms:start
//   purpose: Build the sliding-sync rooms map, scoped to caller_user_id's own
//            joined rooms only.
//            SECURITY: previously iterated every room in the server with no
//            membership check at all — any authenticated (or even
//            unauthenticated) caller got every other user's rooms, full
//            history included. Same live-confirmed bug as classic sync.rs's
//            build_join_rooms (fixed there identically); fixed here too.
//   input:  state, specs (required_state matcher), timeline_limit, initial;
//           caller_user_id — the authenticated caller's user_id, or None for
//           an unauthenticated request (returns no rooms)
//   output: (room_id -> room JSON, count of rooms actually included)
//   sideEffects: acquires rooms/room_state/room_timeline mutexes
// build_rooms:end
fn build_rooms(
    state: &Arc<AppState>,
    specs: &[Value],
    timeline_limit: usize,
    initial: bool,
    caller_user_id: Option<&str>,
) -> Result<(Map<String, Value>, usize), HsError> {
    let Some(caller_user_id) = caller_user_id else {
        return Ok((Map::new(), 0));
    };

    let rooms_guard = state
        .rooms
        .lock()
        .map_err(|e| HsError::Internal(e.to_string()))?;
    let room_state_guard = state
        .room_state
        .lock()
        .map_err(|e| HsError::Internal(e.to_string()))?;
    let rt_guard = state
        .room_timeline
        .lock()
        .map_err(|e| HsError::Internal(e.to_string()))?;

    let mut out = Map::new();
    let mut count = 0usize;
    for room_id in rooms_guard.keys() {
        let state_events = room_state_guard
            .get(room_id.as_str())
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        let caller_is_joined = state_events.iter().any(|ev| {
            ev.event_type == "m.room.member"
                && ev.state_key == caller_user_id
                && ev.content.get("membership").and_then(|v| v.as_str()) == Some("join")
        });
        // Scripting hook: on_room_visible may extend visibility beyond joined
        // rooms (mirror of routes/sync.rs::build_join_rooms).
        // Observer accounts see every room as a participant (same rule as /sync).
        let visible = caller_is_joined
            || state.is_observer(caller_user_id)
            || state
                .scripting
                .on_room_visible(caller_user_id, room_id.as_str());
        if !visible {
            continue;
        }

        count += 1;
        let timeline_entries = rt_guard
            .get(room_id.as_str())
            .map(|v| &v[..])
            .unwrap_or(&[]);

        let msgs = crate::routes::sync::newest_messages(state, room_id, timeline_entries, timeline_limit);
        let total = timeline_entries.iter().filter(|e| e.state_key.is_none()).count();
        let limited = total > timeline_limit;

        let req_state: Vec<Value> = state_events
            .iter()
            .filter(|ev| state_matches(specs, &ev.event_type, &ev.state_key))
            .map(state_event_to_json)
            .collect();

        let name = state_events
            .iter()
            .find(|ev| ev.event_type == "m.room.name")
            .and_then(|ev| ev.content.get("name"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());

        let joined_count = state_events
            .iter()
            .filter(|ev| {
                ev.event_type == "m.room.member"
                    && ev.content.get("membership").and_then(|v| v.as_str()) == Some("join")
            })
            .count();

        let mut room = json!({
            "initial": initial,
            "required_state": req_state,
            "timeline": msgs,
            "prev_batch": "",
            "limited": limited,
            "joined_count": joined_count,
            "invited_count": 0,
            "notification_count": 0,
            "highlight_count": 0,
            "num_live": 0,
            "bump_stamp": 0
        });
        if let Some(n) = name {
            room["name"] = json!(n);
        }
        out.insert(room_id.clone(), room);
    }
    Ok((out, count))
}
