// START_AI_HEADER
// MODULE: matrix-hs/src/routes/sync.rs
// PURPOSE: GET /_matrix/client/v3/sync — return the event timeline for joined rooms.
//          This is the "pull" half of the push/pull proof.
//
//          Stage 1 sync model:
//            - No filtering, no since-token pagination (full snapshot every time).
//            - All rooms in the store are returned as "joined" rooms.
//            - Timeline events = message events from RoomLog.ordered() only.
//            - State events go in room.state.events, NOT timeline.events.
//
//          Stage 2 additions:
//            - SyncParams: since, timeout, filter, full_state, set_presence
//            - since="s<N>": incremental sync — only events with stream_pos > N
//            - Long-poll: if since given, no new events, and timeout > 0, wait
//            - next_batch = "s<stream_pos>"
//            - State events in state.events (initial) or state.events (changed, incremental)
//            - Message events in timeline.events only
//            - Full response envelope: account_data, presence, to_device, device_lists, etc.
//
//          cluster feature: drain deltas, assign stream positions to new PDUs.
//
// DEPENDENCIES: axum, crate::substrate::matrix_events::RoomLog, AppState
// PUBLIC_API: get_sync
// END_AI_HEADER

use crate::{
    error::HsError,
    routes::rooms::state_event_to_json,
    state::{AppState, StateEvent},
};
use axum::{
    extract::{Query, State},
    http::HeaderMap,
    Json,
};
use mrgd_repl::state::TimelineEntry;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

// extract_caller now lives in auth.rs (canonical implementation shared across route
// modules — see routes/keys.rs, routes/sliding_sync.rs, routes/to_device.rs). Derives
// (user_id, device_id) from the signed Bearer token, to know whose to-device queue to
// drain. Returns None when the header is absent or the token is invalid — callers
// treat that as "no known device", so to_device.events stays empty (unchanged
// behaviour for any caller that doesn't authenticate, e.g. existing tests).
use crate::auth::authenticate;

// SyncParams:start
//   purpose: Query parameters for GET /sync.
//   input:  query string from client
//   output: SyncParams struct
//   sideEffects: none
// SyncParams:end
#[derive(Debug, Deserialize, Default)]
pub struct SyncParams {
    pub since: Option<String>,
    pub timeout: Option<u64>,
    pub filter: Option<String>,
    pub full_state: Option<bool>,
    pub set_presence: Option<String>,
}

// SyncFilter:start
//   purpose: Parse the Matrix /sync filter JSON and extract room.timeline.limit
//            (spec default 10) and lazy_load_members flag.
//            Only applied during initial sync (since_pos=None).
//   input:  filter_string — optional JSON string from query param
//   output: SyncFilter
//   sideEffects: none
// SyncFilter:end
#[derive(Debug, Default)]
struct SyncFilter {
    room_timeline_limit: usize,
    lazy_load_members: bool,
}

impl SyncFilter {
    fn parse(raw: Option<&str>) -> Self {
        let Some(raw) = raw else {
            return Self { room_timeline_limit: 10, lazy_load_members: false };
        };
        let Ok(root) = serde_json::from_str::<serde_json::Value>(raw) else {
            return Self { room_timeline_limit: 10, lazy_load_members: false };
        };

        let limit = root
            .get("room")
            .and_then(|r| r.get("timeline"))
            .and_then(|t| t.get("limit"))
            .and_then(|v| v.as_u64())
            .filter(|&n| n > 0)
            .map(|n| n as usize)
            .unwrap_or(10);

        let llm = root
            .get("room")
            .and_then(|r| r.get("state"))
            .and_then(|s| s.get("lazy_load_members"))
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        Self {
            room_timeline_limit: limit,
            lazy_load_members: llm,
        }
    }
}

// compute_longpoll_wait_ms:start
//   purpose: Compute the long-poll wait timeout respecting the nginx 60s budget.
//            nginx proxy_read_timeout is 60s; we leave 5s margin for response
//            serialization and network. Total budget = 55s. The wait is capped at
//            30s (Matrix spec default) and the remaining budget.
//   input:  elapsed_ms — time spent so far in the request (including initial drain)
//           timeout_ms — client-requested timeout (0 = no long-poll)
//   output: wait_ms — milliseconds to wait for notify, 0 if budget exhausted
//   sideEffects: none
// compute_longpoll_wait_ms:end
pub(crate) fn compute_longpoll_wait_ms(elapsed_ms: u64, timeout_ms: u64) -> u64 {
    const TOTAL_BUDGET_MS: u64 = 55_000;
    const MAX_WAIT_MS: u64 = 30_000;
    let remaining_budget = TOTAL_BUDGET_MS.saturating_sub(elapsed_ms);
    timeout_ms.min(MAX_WAIT_MS).min(remaining_budget)
}

// get_sync:start
//   purpose: Return a sync response.
//            Without since: full state snapshot + all timeline message events.
//            With since=sN: incremental — only events with stream_pos > N.
//            Long-poll: if since present, no new events, timeout > 0: wait up to timeout ms.
//            State events go in room.state.events; message events in timeline.events.
//            cluster mode: drain pending Zenoh deltas into each room's RoomLog first.
//   input:  State(AppState), Query(SyncParams), headers
//   output: JSON sync response
//   sideEffects: (cluster) drains Zenoh inbox; may block up to timeout ms
// get_sync:end
pub async fn get_sync(
    State(state): State<Arc<AppState>>,
    Query(params): Query<SyncParams>,
    headers: HeaderMap,
) -> Result<Json<Value>, HsError> {
    let start = Instant::now();

    // cluster: run the unified drain sequence (timeline deltas, to-device gossip,
    // ephemeral gossip, room-state deltas, device-list gossip) before building the
    // response — see drain_all_cluster for the fixed order and why it matters.
    #[cfg(feature = "cluster")]
    drain_all_cluster(&state).await?;

    // A token this server cannot tell anything from (another run without stored
    // positions) is answered like a first sync, marked limited where it omits.
    // A sync token, whether or not it says anything about this node's stream.
    let asked = params.since.as_deref().filter(|s| {
        s.strip_prefix('s').is_some_and(|n| n.starts_with(|c: char| c.is_ascii_digit()))
    });
    let since_pos = asked.and_then(|s| state.read_token(s));
    let resumed = asked.is_some() && since_pos.is_none();
    let timeout_ms = params.timeout.unwrap_or(0);

    // Long-poll: if incremental sync with no new events and timeout > 0, wait.
    if since_pos.is_some() && timeout_ms > 0 {
        let current = state.stream_pos.load(Ordering::SeqCst);
        let since_n = since_pos.unwrap_or(0);

        if current <= since_n {
            let elapsed_ms = start.elapsed().as_millis() as u64;
            let wait_ms = compute_longpoll_wait_ms(elapsed_ms, timeout_ms);

            if wait_ms > 0 {
                eprintln!("[syncwake] longpoll wait since={:?} pos={} wait_ms={}", since_pos, current, wait_ms);
                let notified = state.notify.notified();
                let timed_out = tokio::time::timeout(
                    tokio::time::Duration::from_millis(wait_ms),
                    notified,
                )
                .await
                .is_err();
                eprintln!("[syncwake] longpoll outcome timed_out={} woken={}", timed_out, !timed_out);

                // Only drain again if we were notified (new events may have arrived).
                // If we timed out, the client will re-request; a redundant drain just
                // wastes budget and can push us over the nginx 60s limit.
                if !timed_out {
                    #[cfg(feature = "cluster")]
                    drain_all_cluster(&state).await?;
                }
            }
        }
    }

    let current_pos = state.stream_pos.load(Ordering::SeqCst);
    let next_batch = state.next_token(current_pos, asked);

    // SECURITY: /sync requires authentication per Matrix CS spec — unauthenticated requests
    // must receive 401 M_MISSING_TOKEN; a bad token gets 401 M_UNKNOWN_TOKEN.
    let caller = authenticate(&headers, &state)?;

    // To-device / device-lists changes: require authentication. An unauthenticated caller
    // used to receive these empty defaults via extract_caller None — now rejected above.
    let account_data_user = &caller.0;
    let ignored = ignored_users(&state, account_data_user);
    let global_account_data: Vec<Value> = state.account_data_global_events(account_data_user);

    // Parse the sync filter once; it is used only during initial sync (since_pos=None).
    let sync_filter = SyncFilter::parse(params.filter.as_deref());

    let join_rooms = build_join_rooms(
        &state,
        since_pos,
        current_pos,
        resumed,
        Some(account_data_user),
        &sync_filter,
        &ignored,
    )?;
    let invite_rooms = build_invite_rooms(&state, account_data_user, &ignored);

    let to_device_events = state
        .drain_to_device(&caller.0, &caller.1, since_pos, current_pos)
        .map_err(HsError::Internal)?;

    // device_lists.changed: Matrix-correct only on an INCREMENTAL sync (since given) — an
    // initial sync's client is expected to run its own full keys/query instead (see
    // module header). Requires authentication (caller guaranteed Some above).
    let device_lists_changed: Vec<String> = match since_pos {
        Some(since_n) => {
            let shared = state.users_sharing_room_with(&caller.0);
            // Include a changed user if they share a room with the caller OR they
            // ARE the caller. A user must always learn about their OWN device-list /
            // cross-signing changes via device_lists.changed so the client re-queries
            // its own keys — without this, a freshly-registered user (not yet in any
            // room) never sees their own cross-signing key upload, and e.g.
            // matrix-dart-sdk's bootstrap spins forever in its "waiting for master to
            // be created" oneShotSync loop. Self is always relevant to self.
            let mut changed: Vec<String> = state
                .device_list_changes_since(since_n)
                .into_iter()
                .filter(|u| u == &caller.0 || shared.contains(u))
                .collect();
            changed.sort();
            changed
        }
        // Which changed is not known: have the client ask for all of them.
        None if resumed => {
            let mut all = state.users_sharing_room_with(&caller.0);
            all.insert(caller.0.clone());
            let mut all: Vec<String> = all.into_iter().collect();
            all.sort();
            all
        }
        None => Vec::new(),
    };

    // device_one_time_keys_count: the CALLER's own remaining OTK inventory (reuses
    // keys.rs's count_by_algorithm — the same tally keys/upload and keys/query return).
    let otk_key = (caller.0.clone(), caller.1.clone());
    let device_one_time_keys_count = state
        .e2ee
        .device_otks
        .lock()
        .map_err(|e| HsError::Internal(e.to_string()))?
        .get(&otk_key)
        .map(crate::routes::keys::count_by_algorithm)
        .unwrap_or_else(|| json!({}));

    // org.mrgd.renamed: server-push counterpart to GET /whoami's pull-based rename
    // discovery (AppState.renamed — see apply_username_loss's doc comment). Before
    // this, a renamed user's existing long-polling /sync loop never saw anything
    // different: only an explicit GET /whoami or POST /login re-check ever consulted
    // the renamed map, so a client that just kept syncing could go arbitrarily long
    // without noticing its username was reassigned after losing a grow-set conflict.
    // Not a real Matrix field — there is no spec concept of a server-initiated
    // rename — so it rides on the same "clients ignore unknown top-level keys"
    // tolerance every unstable MSC field already depends on. The caller's token
    // still authenticates as the ORIGINAL identity regardless (tokens are not
    // re-signed, and already-sent events keep their original sender); this only
    // gives the client somewhere new to log in, it does not change what already
    // happened.
    let orig_localpart = &caller.0;
    let renamed_field = {
        let local = orig_localpart.strip_prefix('@')
            .and_then(|s| s.split(':').next())
            .unwrap_or(orig_localpart);
        state
            .renamed
            .lock()
            .ok()
            .and_then(|renamed| renamed.get(local).cloned())
    };

    let mut body = json!({
        "next_batch": next_batch,
        "rooms": {
            "join":   join_rooms,
            "invite": invite_rooms,
            "leave":  {}
        },
        "account_data":             { "events": global_account_data },
        "presence":                 { "events": [] },
        "to_device":                { "events": to_device_events },
        "device_lists":             { "changed": device_lists_changed, "left": [] },
        "device_one_time_keys_count": device_one_time_keys_count
    });
    if let Some(new_user_id) = renamed_field {
        body["org.mrgd.renamed"] = json!({ "user_id": new_user_id });
    }
    if let Some(rooms) = body["rooms"]["join"].as_object_mut() {
        for room in rooms.values_mut() {
            if let Some(events) = room["timeline"]["events"].as_array_mut() {
                state.echo_txn(events, &caller.0, &caller.1);
            }
        }
    }

    Ok(Json(body))
}

// ignored_users:start
//   purpose: Read the caller's m.ignored_user_list global account data. The spec
//            form is a map of MXID -> {}: its keys are the ignored senders. An
//            array of MXIDs is accepted leniently. Only a sender's timeline
//            events and invites are withheld; state events are still delivered.
//   input:  state — Arc<AppState>; user_id — authenticated caller's MXID
//   output: HashSet<String> of ignored sender MXIDs
//   sideEffects: none
// ignored_users:end
fn ignored_users(state: &Arc<AppState>, user_id: &str) -> HashSet<String> {
    let mut out = HashSet::new();
    for ev in state.account_data_global_events(user_id) {
        if ev.get("type").and_then(|v| v.as_str()) != Some("m.ignored_user_list") {
            continue;
        }
        let Some(users) = ev.get("content").and_then(|c| c.get("ignored_users")) else {
            continue;
        };
        if let Some(map) = users.as_object() {
            out.extend(map.keys().filter(|k| k.starts_with('@')).cloned());
        } else if let Some(arr) = users.as_array() {
            out.extend(arr.iter().filter_map(|v| v.as_str().map(str::to_string)));
        }
    }
    out
}

// event_from_ignored_user:start
//   purpose: Whether a sync event's sender is on the caller's ignore list.
//            The caller themselves is never treated as ignored: a stray
//            self-entry must not hide their own membership or messages.
//   input:  ev — client event value with a "sender" field; ignored — caller's
//           ignore set; caller — the caller's MXID
//   output: bool
//   sideEffects: none
// event_from_ignored_user:end
fn event_from_ignored_user(ev: &Value, ignored: &HashSet<String>, caller: &str) -> bool {
    ev.get("sender")
        .and_then(|v| v.as_str())
        .is_some_and(|s| s != caller && ignored.contains(s))
}

// trim_state_envelope:start
//   purpose: Trim redundant envelope fields of one state event of a
//            lazy-loading sync. room_id duplicates the rooms.join map key (the
//            client derives the room from the map) and unsigned carries no data
//            here. Matrix CS identity fields event_id, sender, state_key and
//            origin_server_ts plus type/content are untouched.
//   input:  ev — one serialized state event Value
//   output: none (mutates the event object in place)
//   sideEffects: removes room_id; empties an existing unsigned object
// trim_state_envelope:end
// START_TRIM_STATE_ENVELOPE
fn trim_state_envelope(ev: &mut Value) {
    let Some(obj) = ev.as_object_mut() else {
        return;
    };
    let _ = obj.remove("room_id");
    if let Some(u) = obj.get_mut("unsigned") {
        if let Some(m) = u.as_object_mut() {
            m.clear();
        }
    }
}
// END_TRIM_STATE_ENVELOPE

// lazy_room_state:start
//   purpose: The room state a lazy-loading sync carries. lazy_load_members
//            narrows m.room.member events ONLY (Matrix CS spec): every other
//            state event is delivered, so the client knows the room is
//            encrypted, who may do what and how it is joined. Member events
//            kept are those of the caller and of the timeline senders.
//   input:  state_events — current room state; caller — the caller's MXID;
//           senders — senders of the timeline events the client needs
//   output: Vec<Value> — client events with the trimmed envelope
//   sideEffects: none
// lazy_room_state:end
// START_LAZY_ROOM_STATE
fn lazy_room_state(state_events: &[StateEvent], caller: &str, senders: &HashSet<&str>) -> Vec<Value> {
    state_events
        .iter()
        .filter(|ev| {
            ev.event_type != "m.room.member"
                || ev.state_key == caller
                || senders.contains(ev.state_key.as_str())
        })
        .map(|ev| {
            let mut json = state_event_to_json(ev);
            trim_state_envelope(&mut json);
            json
        })
        .collect()
}
// END_LAZY_ROOM_STATE

// newest_messages:start
//   purpose: The newest `limit` message events of a timeline as served, without
//            rendering the older ones.
//   input:  state for redactions, room id, the room's entries, limit
//   output: Vec<Value>, oldest first
//   sideEffects: none
// newest_messages:end
// START_NEWEST_MESSAGES
pub(crate) fn newest_messages(
    state: &AppState,
    room_id: &str,
    entries: &[TimelineEntry],
    limit: usize,
) -> Vec<Value> {
    let mut newest: Vec<Value> = entries
        .iter()
        .rev()
        .filter(|e| e.state_key.is_none())
        .take(limit)
        .map(|e| state.apply_redaction(room_id, &e.to_json(room_id)))
        .collect();
    newest.reverse();
    newest
}
// END_NEWEST_MESSAGES

// event_senders:start
//   purpose: The distinct senders of a list of client events.
//   input:  events — client event Values
//   output: HashSet of sender MXIDs borrowed from the events
//   sideEffects: none
// event_senders:end
// START_EVENT_SENDERS
fn event_senders(events: &[Value]) -> HashSet<&str> {
    events
        .iter()
        .filter_map(|e| e.get("sender").and_then(Value::as_str))
        .collect()
}
// END_EVENT_SENDERS

// build_join_rooms:start
//   purpose: Build the rooms.join map for the sync response.
//            For each room: state events in state.events, message events in timeline.events.
//            If since_pos is Some(N), only include events with stream_pos > N.
//            State events from room_state are only included in initial sync (since_pos=None)
//            OR if they appear in room_timeline with pos > N (for state changes after join).
//            SECURITY: only includes a room if account_data_user is Some (authenticated)
//            AND that user's own m.room.member event in the room has membership=="join".
//            Previously this iterated EVERY room in the server unconditionally — any
//            caller, including a brand-new registration or a fully unauthenticated
//            request, got every other user's rooms back with full history. Reproduced
//            live: a freshly-registered account appeared already "joined" to 14
//            unrelated rooms via /sync. Fixed here; the mirror bug in
//            routes/sliding_sync.rs::build_rooms is fixed the same way.
//   input:  state — Arc<AppState>, since_pos — parsed since token,
//           account_data_user — the authenticated caller's user_id (None if
//           unauthenticated — returns an empty map), used both for the membership
//           check and to fill each room's account_data.events block (see
//           AppState::account_data_room_events)
//           sync_filter — parsed filter with room.timeline.limit and lazy_load_members
//           ignored — MXIDs on the caller's m.ignored_user_list; their events are withheld
//   output: Result<serde_json::Map<String, Value>, HsError>
//   sideEffects: acquires room_state, room_timeline mutexes
// build_join_rooms:end
fn build_join_rooms(
    state: &Arc<AppState>,
    since_pos: Option<u64>,
    until: u64,
    resumed: bool,
    account_data_user: Option<&str>,
    sync_filter: &SyncFilter,
    ignored: &HashSet<String>,
) -> Result<serde_json::Map<String, Value>, HsError> {
    let Some(caller_user_id) = account_data_user else {
        return Ok(serde_json::Map::new());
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

    // When dropped_head_count has to come from disk (RAM window AND timeline
    // cap active), the rooms lock must not be held across that read: a disk read
    // under it stalls every writer for its whole length. So in that one mode the
    // room ids are snapshotted and the guard released; the loop tolerates a room
    // disappearing between snapshot and use. Everywhere else the original lock
    // order (rooms → room_state → room_timeline) is kept for the whole function:
    // re-acquiring rooms while holding the timeline lock would invert it and
    // could deadlock against a writer that holds rooms and waits for the timeline.
    let disk_count = state.timeline_max_events > 0
        && state.roomlog_ram_window > 0
        && state.persist.data_dir.is_some();
    let room_ids: Vec<String> = rooms_guard.keys().cloned().collect();
    let rooms_guard = if disk_count {
        drop(rooms_guard);
        None
    } else {
        Some(rooms_guard)
    };

    let mut join_rooms = serde_json::Map::new();

    for room_id in &room_ids {
        let state_events = room_state_guard
            .get(room_id.as_str())
            .map(|v| v.as_slice())
            .unwrap_or(&[]);

        let caller_is_joined = state_events.iter().any(|ev| {
            ev.event_type == "m.room.member"
                && ev.state_key == caller_user_id
                && ev.content.get("membership").and_then(|v| v.as_str()) == Some("join")
        });
        // Scripting hook (DC++-style): a Lua on_room_visible(user, room) may
        // grant visibility into rooms this caller is NOT joined to (e.g. a
        // monitoring account). Membership is the default; this can only extend.
        // Observer accounts see every room as a participant.
        let visible = caller_is_joined
            || state.is_observer(caller_user_id)
            || state
                .scripting
                .on_room_visible(caller_user_id, room_id.as_str());
        if !visible {
            continue;
        }

        let timeline_entries = rt_guard
            .get(room_id.as_str())
            .map(|v| &v[..])
            .unwrap_or(&[]);
        // What arrived after next_batch was read belongs to the next response.
        let timeline_entries =
            &timeline_entries[..timeline_entries.partition_point(|e| e.pos < until)];

        let (timeline_events, state_json_events): (Vec<Value>, Vec<Value>) = match since_pos {
            None => {
                // Initial sync: message events from timeline (filter out state events),
                // capped to sync_filter.room_timeline_limit (default 10, per Matrix spec).
                // NOTE: with lazy_load_members the snapshot carries the whole
                // room state except the members nobody needs, and no timeline
                // at all (timeline.limited=true).
                let msgs =
                    newest_messages(&state, room_id, timeline_entries, sync_filter.room_timeline_limit);

                if sync_filter.lazy_load_members && !resumed {
                    // Members kept: the caller and the senders of the timeline
                    // that would have been returned. The snapshot itself carries
                    // no timeline: timeline.limited (set below) tells the client
                    // there is history to page through /messages.
                    let state_evs =
                        lazy_room_state(state_events, caller_user_id, &event_senders(&msgs));
                    (Vec::new(), state_evs)
                } else {
                    (msgs, state_events.iter().map(state_event_to_json).collect())
                }
            }
            Some(n) => {
                // Incremental sync: events with pos > n.
                // Split into state events (have state_key) and message events (no state_key).
                // Positions are minted under the timeline lock, so they ascend.
                let new_entries = &timeline_entries[timeline_entries.partition_point(|e| e.pos < n)..];

                let mut msgs: Vec<Value> = Vec::new();
                let mut state_evs: Vec<Value> = Vec::new();
                for entry in new_entries {
                    let ev = entry.to_json(room_id.as_str());
                    if entry.state_key.is_some() {
                        state_evs.push(ev);
                    } else {
                        msgs.push(state.apply_redaction(room_id, &ev));
                    }
                }

                // JOIN BACKFILL: if this sync carries the caller's own join
                // membership for the room, the room is NEW to them — every
                // message event sits below their since-token and `msgs` would
                // be empty, handing a newly-joined client an invisible empty
                // room until unrelated traffic arrives. Synapse sends the
                // recent timeline on join; mirror that by falling back to the
                // initial-sync message selection. room_timeline is already
                // retention-capped, so "all messages" is bounded by the same
                // cap an initial sync would return. Found live 2026-08-24
                // driving BareChat's real matrix-rust-sdk against this server.
                let joined_now = state_evs.iter().any(|ev| {
                    ev.get("type").and_then(Value::as_str) == Some("m.room.member")
                        && ev.get("state_key").and_then(Value::as_str) == Some(caller_user_id)
                        && ev.pointer("/content/membership").and_then(Value::as_str) == Some("join")
                });
                if joined_now && msgs.is_empty() {
                    msgs = timeline_entries
                        .iter()
                        .filter(|e| e.state_key.is_none())
                        .map(|e| {
                            let j = e.to_json(room_id.as_str());
                            state.apply_redaction(room_id, &j)
                        })
                        .collect();
                }
                // The same newly-joined room also needs its STATE: what was set
                // before the since-token (encryption, power levels, ...) is in
                // none of the new entries, and the client has never seen it.
                if joined_now {
                    state_evs = if sync_filter.lazy_load_members {
                        lazy_room_state(state_events, caller_user_id, &event_senders(&msgs))
                    } else {
                        state_events.iter().map(state_event_to_json).collect()
                    };
                } else if sync_filter.lazy_load_members {
                    // A lazy-loading client has been given no member it did
                    // not need yet: send those of the new timeline senders.
                    let mut senders = event_senders(&msgs);
                    senders.retain(|s| *s == caller_user_id || !ignored.contains(*s));
                    for ev in &state_evs {
                        if ev.get("type").and_then(Value::as_str) == Some("m.room.member") {
                            if let Some(sk) = ev.get("state_key").and_then(Value::as_str) {
                                senders.remove(sk);
                            }
                        }
                    }
                    let mut members: Vec<Value> = state_events
                        .iter()
                        .filter(|ev| {
                            ev.event_type == "m.room.member"
                                && senders.contains(ev.state_key.as_str())
                        })
                        .map(state_event_to_json)
                        .collect();
                    members.iter_mut().for_each(trim_state_envelope);
                    state_evs.append(&mut members);
                }
                (msgs, state_evs)
            }
        };

        // Messages a resumed client is not handed here, counted before the
        // ignored ones are taken out.
        let omitted = if resumed {
            let messages = timeline_entries.iter().filter(|e| e.state_key.is_none()).count();
            messages.saturating_sub(timeline_events.len())
        } else {
            0
        };

        // Ignored senders' TIMELINE events are withheld from /sync, initial and
        // incremental alike. Filter before the incremental "room has new events"
        // check so a room whose only new events are from ignored users is not
        // emitted as an empty room. State events are deliberately kept: the
        // Matrix ignore spec requires servers to still send state events from
        // ignored users, so the room name and power levels stay consistent.
        let timeline_events: Vec<Value> = timeline_events
            .into_iter()
            .filter(|ev| !event_from_ignored_user(ev, ignored, caller_user_id))
            .collect();

        let ephemeral_events = ephemeral_events_for_room(state, room_id, caller_user_id);
        let room_account_data: Vec<Value> = account_data_user
            .map(|uid| state.account_data_room_events(uid, room_id))
            .unwrap_or_default();

        // For incremental sync, only include rooms that have new timeline/state
        // events, a non-empty ephemeral block (typing/receipts are level-triggered,
        // not stream-position-gated, so a typing-only update must not be dropped
        // here), or any account_data/tags set for this room (also level-triggered,
        // same reasoning). For initial sync, include all rooms.
        if since_pos.is_some()
            && timeline_events.is_empty()
            && state_json_events.is_empty()
            && ephemeral_events.is_empty()
            && room_account_data.is_empty()
        {
            continue;
        }

        // ── The limited/prev_batch contract (.env.example, TIMELINE_MAX_EVENTS) ──
        // A timeline that the retention cap has already drained is NOT a complete
        // history, and the client must be able to tell that and to backfill. Both
        // signals used to be hardcoded ("limited": false, "prev_batch": ""), which
        // a live window measured: at 20016 events under a 20000 cap, /sync returned
        // 20000 events claiming the history was whole, and the 16 dropped oldest
        // were unreachable through /sync AND /rooms/{id}/messages.
        //
        // prev_batch addresses the boundary in the SAME list /messages paginates
        // over — the dropped head followed by the projection — so a client walking
        // backwards from it lands on the events sync could not show.
        let projection_first = timeline_events
            .first()
            .and_then(|ev| ev.get("event_id"))
            .and_then(|v| v.as_str());
        // The count must be the length of the SAME dropped head /messages builds.
        // With a RAM window active the in-memory log can undercount it (or report
        // zero for a trimmed timeline), so in disk mode dropped_head_count reads
        // the journal via off_executor without the rooms mutex. Otherwise the log
        // is complete in RAM and rooms_guard is still held, so walk it directly.
        let dropped_head_len = if state.timeline_max_events > 0 {
            if disk_count {
                state.dropped_head_count(room_id, projection_first)
            } else {
                rooms_guard
                    .as_ref()
                    .and_then(|rooms| rooms.get(room_id))
                    .map(|log| AppState::dropped_head_events_from(log, projection_first).len())
                    .unwrap_or(0)
            }
        } else {
            0
        };
        let trimmed = dropped_head_len > 0;
        // Where /messages goes on from: with a cap it pages over the dropped
        // head and the timeline, without one over the timeline alone.
        let before = if state.timeline_max_events > 0 { dropped_head_len } else { omitted };
        let prev_batch = if before > 0 {
            format!("t{before}")
        } else {
            String::new()
        };
        // The lazy initial snapshot returns no timeline events at all, so
        // it is always "limited": there is history the client has not been
        // given and must page through /messages. A trimmed timeline is limited
        // for the same reason in every other mode.
        let history_withheld = since_pos.is_none() && sync_filter.lazy_load_members;
        let limited = trimmed || history_withheld || omitted > 0;

        join_rooms.insert(
            room_id.clone(),
            json!({
                "timeline": {
                    "events":     timeline_events,
                    "limited":    limited,
                    "prev_batch": prev_batch
                },
                "state":     { "events": state_json_events },
                "ephemeral": { "events": ephemeral_events },
                "account_data": { "events": room_account_data }
            }),
        );
    }

    Ok(join_rooms)
}

// build_invite_rooms:start
//   purpose: Build the rooms.invite map for the sync response — rooms where
//            caller_user_id has a PENDING invite (membership=="invite") but has
//            not joined. Per spec this uses "stripped state" (a small, unsigned
//            subset of state events — just enough for a client to render an
//            invite: the spec's list — create, name, avatar, topic, join_rules,
//            canonical_alias, encryption — plus the member events of the invitee
//            (the invite itself) and of the inviter, not the full state/timeline
//            a joined member gets. State set by an ignored user stays (only the
//            invite they send is dropped). Previously hardcoded to {} — combined with build_join_rooms
//            having no membership filter at all, an invited-but-not-joined user
//            saw the room as already fully joined instead of a pending invite
//            (reproduced live via FluffyChat's invite flow).
//   input:  state — Arc<AppState>, caller_user_id — the authenticated caller's user_id,
//           ignored — MXIDs on the caller's m.ignored_user_list; invites from them are dropped
//   output: serde_json::Map<String, Value> — room_id -> {"invite_state":{"events":[...]}}
//   sideEffects: acquires room_state mutex
// build_invite_rooms:end
fn build_invite_rooms(
    state: &Arc<AppState>,
    caller_user_id: &str,
    ignored: &HashSet<String>,
) -> serde_json::Map<String, Value> {
    let mut invite_rooms = serde_json::Map::new();
    let Ok(room_state_guard) = state.room_state.lock() else {
        return invite_rooms;
    };

    for (room_id, state_events) in room_state_guard.iter() {
        let invite_event = state_events.iter().find(|ev| {
            ev.event_type == "m.room.member"
                && ev.state_key == caller_user_id
                && ev.content.get("membership").and_then(|v| v.as_str()) == Some("invite")
        });
        let Some(invite_event) = invite_event else {
            continue;
        };
        // An invite from an ignored user is not delivered at all (Matrix spec).
        if invite_event.sender != caller_user_id && ignored.contains(&invite_event.sender) {
            continue;
        }

        let stripped: Vec<Value> = state_events
            .iter()
            .filter(|ev| {
                matches!(
                    ev.event_type.as_str(),
                    "m.room.create"
                        | "m.room.name"
                        | "m.room.avatar"
                        | "m.room.topic"
                        | "m.room.join_rules"
                        | "m.room.canonical_alias"
                        | "m.room.encryption"
                ) || (ev.event_type == "m.room.member"
                    && (ev.state_key == caller_user_id || ev.state_key == invite_event.sender))
            })
            .map(state_event_to_json)
            .collect();

        invite_rooms.insert(
            room_id.clone(),
            json!({ "invite_state": { "events": stripped } }),
        );
    }

    invite_rooms
}

// ephemeral_events_for_room:start
//   purpose: Build the room's "ephemeral.events" array: an "m.typing" event when
//            anyone is currently (non-expired) typing, and an "m.receipt" event
//            when any read receipts have been recorded.  Both are computed fresh
//            on every call (ephemeral EDUs are level-triggered state, not part of
//            the stream_pos-ordered timeline) — cheap in-memory reads, no locks
//            held across the call boundary.
//   input:  state — Arc<AppState>; room_id; viewer — the syncing user
//   output: Vec<Value> — 0, 1, or 2 ephemeral ClientEvent-shaped JSON values
//   sideEffects: none (typing_user_ids prunes expired local entries as a side benefit)
// ephemeral_events_for_room:end
fn ephemeral_events_for_room(state: &Arc<AppState>, room_id: &str, viewer: &str) -> Vec<Value> {
    let mut events = Vec::new();

    let typing_ids = state.typing_user_ids(room_id);
    if !typing_ids.is_empty() {
        events.push(json!({
            "type":    "m.typing",
            "content": { "user_ids": typing_ids }
        }));
    }

    if let Some(content) = state.receipt_event_content(room_id, viewer) {
        events.push(json!({
            "type":    "m.receipt",
            "content": content
        }));
    }

    events
}

// drain_all_cluster:start
//   purpose: Run the full set of cluster-drain steps in the fixed order every
//            sync-style endpoint needs before building its response: room timeline
//            deltas, to-device gossip, ephemeral (typing/receipts) gossip, room-state
//            deltas, then device-list-change gossip. Unifies the ~4 previously
//            scattered call sites (routes/sync.rs and routes/sliding_sync.rs, each at
//            an initial-drain site and a post-long-poll-wakeup site) into one call.
//            Order matters and is preserved exactly as before: drain_cluster_state
//            must run before device_list_changes_since is read by callers (see
//            drain_cluster_state's own doc), so drain_device_list_gossip stays last.
//   input:  state — Arc<AppState> with cluster layer active
//   output: Result<(), HsError> — Err on the first drain step that fails; the
//           remaining steps are skipped (same short-circuiting `?` behaviour the
//           scattered call sites already had, since they ran sequentially with `?`).
//   sideEffects: see each individual drain_* fn's sideEffects; runs them in sequence
// drain_all_cluster:end
#[cfg(feature = "cluster")]
pub async fn drain_all_cluster(state: &Arc<AppState>) -> Result<(), HsError> {
    // cluster: drain incoming deltas for every known room before building the response.
    drain_cluster_deltas(state).await?;
    // cluster: drain any to-device gossip received from other nodes before this device's
    // queue is read — see routes/to_device.rs::drain_to_device_gossip.
    crate::routes::to_device::drain_to_device_gossip(state).await?;
    crate::routes::ephemeral::drain_cluster_ephemeral(state).await?;
    // cluster: drain any room-STATE deltas received from other nodes (createRoom /
    // membership / PUT state on a different node) — see routes/room_state.rs
    // drain_cluster_state. Must run before device_lists.changed is computed below
    // (users_sharing_room_with reads room_state).
    crate::catchup::drain_cluster_state(state).await?;
    // cluster: drain any device-list-change gossip received from other nodes (a
    // keys/upload, register, or deactivate that happened on a different node) — see
    // routes/keys.rs::drain_device_list_gossip.
    crate::routes::keys::drain_device_list_gossip(state).await?;
    Ok(())
}

// drain_cluster_deltas:start
//   purpose: For every room currently in the AppState, drain any pending CRDT delta
//            blobs from its ZenohCrdtSink and apply them to the local RoomLog WITH
//            signature verification (P1.1 internal-task — apply_delta_verified, not the
//            unverified apply_delta: this is the network receive path, so every
//            incoming PDU must carry a valid signature from a known signer_node AND
//            have sender's domain equal signer_node, or it is rejected).
//            After applying, assign fresh stream positions to any new event_ids not
//            yet in room_timeline, then notify waiters.  Rejected PDUs are counted
//            and logged (observ if enabled, else eprintln) but never enter the log.
//            internal-task: also persists the pdumeta.jsonl sidecar (sig/signer_node/prev_events/
//            depth) for each newly-accepted remote PDU, so THIS node's own restart later
//            replays it as verifiable rather than falling back to an unsigned Pdu.
//   input:  state — Arc<AppState> with cluster layer active
//   output: Result<(), HsError>
//   sideEffects: may mutate rooms in state via apply_delta_verified; acquires rooms
//                Mutex; appends to room_timeline + pdumeta sidecar; notifies waiters;
//                logs rejections
// drain_cluster_deltas:end
#[cfg(feature = "cluster")]
pub(crate) async fn drain_cluster_deltas(state: &Arc<AppState>) -> Result<(), HsError> {
    use crate::substrate::matrix_events::delta_from_bytes;

    // What is not taken stays in the inbox until the disk takes writes again.
    if state.flush_unwritten().is_err() {
        return Ok(());
    }

    let cluster = match &state.cluster {
        Some(c) => c,
        None => return Ok(()),
    };

    // Drain both locally-known rooms and rooms learned via the wildcard discovery
    // subscriber — the latter have a sink but no local `rooms` entry yet, so draining
    // only `state.rooms` would leave a discovered room permanently unapplied.
    let mut room_id_set: std::collections::HashSet<String> = {
        let guard = state
            .rooms
            .lock()
            .map_err(|e| HsError::Internal(e.to_string()))?;
        guard.keys().cloned().collect()
    };
    room_id_set.extend(cluster.list_room_ids());
    let room_ids: Vec<String> = room_id_set.into_iter().collect();

    let crdt_key = crate::state::ClusterState::crdt_key();
    let mut any_new = false;

    for room_id in &room_ids {
        let blobs = cluster
            .drain_both(room_id, crdt_key)
            .await
            .map_err(HsError::Internal)?;

        if blobs.is_empty() {
            continue;
        }

        // Collect known event_ids in room_timeline.
        // Apply deltas to local RoomLog — verified (P1.1 internal-task): every incoming PDU must
        // carry a valid signature from a known signer_node with sender domain ==
        // signer_node, or it is rejected and never enters the log.
        let new_pdus: Vec<crate::routes::sync::ClusterPdu>;
        {
            // The RoomLog is locked per delta: permitted_delta reads it too.
            let before: std::collections::HashSet<String> = state
                .rooms
                .lock()
                .map_err(|e| HsError::Internal(e.to_string()))?
                .get(room_id)
                .map(|log| log.ordered().iter().map(|p| p.event_id.clone()).collect())
                .unwrap_or_default();
            state.merge_point("snapshot");

            let mut total_accepted = 0usize;
            let mut total_rejected = 0usize;
            for bytes in &blobs {
                // Relay-sealed envelope: decrypt with room secret before parsing delta.
                let room_hash = state
                    .cluster
                    .as_ref()
                    .and_then(|c| c.room_hash_for(room_id))
                    .unwrap_or_else(|| "NONE".to_string());
                #[cfg(feature = "cluster")]
                let plain_bytes;
                #[cfg(feature = "cluster")]
                let bytes: &[u8] = if crate::relay::is_sealed_envelope(bytes) {
                    let Some(secret) = state.cluster.as_ref().and_then(|c| c.room_secret(room_id)) else {
                        mrgd_core::wall_eprintln!(
                            "[matrix-hs] merge.apply reason=no_room_secret room_id={room_id} room_hash={room_hash} bytes={}",
                            bytes.len()
                        );
                        total_rejected += 1;
                        continue;
                    };
                    match crate::relay::unseal(&secret, bytes) {
                        Ok(p) => { plain_bytes = p; &plain_bytes }
                        Err(_) => {
                            mrgd_core::wall_eprintln!(
                                "[matrix-hs] merge.apply reason=unseal_failed room_id={room_id} room_hash={room_hash} bytes={}",
                                bytes.len()
                            );
                            total_rejected += 1;
                            continue;
                        }
                    }
                } else {
                    bytes
                };
                #[cfg(not(feature = "cluster"))]
                let bytes: &[u8] = bytes;
                // Untrusted bytes straight off the Zenoh inbox, decoded before any
                // signature check — a blob that will not parse is counted as a
                // rejection and dropped, never allowed to abort this request.
                let Some(delta) = delta_from_bytes(bytes) else {
                    mrgd_core::wall_eprintln!(
                        "[matrix-hs] merge.apply reason=malformed_delta room_id={room_id} room_hash={room_hash} bytes={}",
                        bytes.len()
                    );
                    total_rejected += 1;
                    continue;
                };
                // Judged and added under one gate.
                let gate = state.room_gate(room_id);
                let _gate = gate.lock().unwrap_or_else(|e| e.into_inner());
                let delta = state.permitted_delta(room_id, &delta);
                let mut rooms = state.lock_rooms();
                let log = rooms.entry(room_id.clone()).or_default();
                log.set_ram_window(state.roomlog_ram_window);
                let (accepted, rejected) = log.apply_delta_verified(&delta, &state.key_store);
                if accepted > 0 || rejected > 0 {
                    mrgd_core::wall_eprintln!(
                        "[matrix-hs] merge.apply reason=apply room_id={room_id} room_hash={room_hash} accepted={accepted} rejected={rejected}"
                    );
                }
                total_accepted += accepted;
                total_rejected += rejected;
            }
            if total_rejected > 0 {
                if crate::substrate::observ::enabled() {
                    crate::substrate::observ::emit(
                        "pdu.verify_reject",
                        &[
                            ("room_id", room_id.as_str()),
                            ("accepted", &total_accepted.to_string()),
                            ("rejected", &total_rejected.to_string()),
                        ],
                    );
                } else {
                    mrgd_core::wall_eprintln!(
                        "[matrix-hs] drain_cluster_deltas room={room_id}: \
                         accepted={total_accepted} rejected={total_rejected} \
                         (rejected PDUs failed signature/sender-binding verification)"
                    );
                }
            }

            let mut rooms = state.lock_rooms();
            let after = rooms.entry(room_id.clone()).or_default().ordered();
            let timeline = state
                .room_timeline
                .lock()
                .map_err(|e| HsError::Internal(e.to_string()))?;
            let known = timeline.get(room_id.as_str());
            new_pdus = after
                .iter()
                .filter(|p| {
                    !before.contains(&p.event_id) && !known.is_some_and(|t| t.contains(&p.event_id))
                })
                .map(|p| ClusterPdu {
                    event_id: p.event_id.clone(),
                    kind: p.kind.clone(),
                    sender: p.sender.clone(),
                    room_id: p.room_id.clone(),
                    ts: p.ts,
                    content: p.content.clone(),
                    // internal-task: carried through so the persist_room_pdu_meta call below can
                    // write the sidecar for this REMOTE (verified) PDU — without this a
                    // restart of THIS node would replay it unsigned even though it
                    // arrived here with a valid signature.
                    sig: p.sig.clone(),
                    signer_node: p.signer_node.clone(),
                    prev_events: p.prev_events.clone(),
                    depth: p.depth,
                })
                .collect();
        }

        // Add new PDUs to room_timeline.
        // Redactions arriving here are collected and recorded AFTER the timeline lock
        // is dropped: read paths take room_timeline then redactions, so acquiring them
        // in the other order underneath this lock would risk a deadlock.
        let mut arrived_redactions: Vec<(String, Value)> = Vec::new();
        if !new_pdus.is_empty() {
            state.merge_point("append");
            let mut rt = state
                .room_timeline
                .lock()
                .map_err(|e| HsError::Internal(e.to_string()))?;
            let timeline_vec = rt.entry(room_id.clone()).or_default();
            for pdu in &new_pdus {
                // The other pass was here first: nothing of this one is written.
                if timeline_vec.has_message(&pdu.event_id) {
                    continue;
                }
                any_new = true;
                let pos = state.event_pos(&room_id, &pdu.event_id);
                let content_val: Value =
                    serde_json::from_slice(&pdu.content).unwrap_or_else(|_| json!({}));
                let mut ev = json!({
                    "event_id":         pdu.event_id,
                    "type":             pdu.kind,
                    "sender":           pdu.sender,
                    "room_id":          pdu.room_id,
                    "origin_server_ts": pdu.ts,
                    "content":          content_val
                });
                // A remote redaction names its target in content (that is all a Pdu
                // carries); this lifts it to the top level and tells us what to mask.
                if let Some(target) = AppState::redaction_target(&mut ev) {
                    arrived_redactions.push((target, ev.clone()));
                }
                // internal-task: persist the signed-PDU meta sidecar for this remote PDU too, so a
                // restart of THIS node replays it as verifiable, not unsigned.
                let _ = state.persist_room_pdu_meta(
                    &pdu.room_id,
                    &pdu.event_id,
                    &pdu.sig,
                    &pdu.signer_node,
                    &pdu.prev_events,
                    pdu.depth,
                    &pdu.content,
                );
                // Persist remote PDU to the room journal (best-effort), after its meta.
                let _ = state.persist_room_event(&pdu.room_id, &ev);
                let mut entry = mrgd_repl::state::TimelineEntry::from_json(ev);
                entry.pos = pos;
                timeline_vec.push(entry);
            }
            // Phase 1 GC: apply retention cap to the batch just appended.
            let cap = state.timeline_max_events;
            timeline_vec.trim_to(cap);
        }
        // Phase 1 GC: cap the RoomLog for the room we just merged into.
        state.collect_room_log(&room_id[..]);

        // Timeline lock released — safe to touch redactions now.
        let n_arrived_redactions = arrived_redactions.len();
        if n_arrived_redactions > 0 {
            eprintln!("[syncwake] cluster apply arrived_redactions={} any_new={}", n_arrived_redactions, any_new);
        }
        for (target, redaction_ev) in arrived_redactions {
            if let Err(e) = state.mark_redacted(&room_id, &target, redaction_ev) {
                mrgd_core::wall_eprintln!("[matrix-hs] remote redaction of {target}: {e}");
            }
        }
    }

    if any_new {
        eprintln!("[syncwake] notify_waiters any_new=true");
        state.notify.notify_waiters();
    }

    Ok(())
}

// ClusterPdu is a temporary struct to hold PDU data extracted while holding the rooms lock,
// before we release it to write to room_timeline.
// internal-task: sig/signer_node/prev_events/depth added so the caller can persist the pdumeta
// sidecar for verified remote PDUs (without these, a later restart of THIS node would
// replay a remote-but-verified PDU as unsigned).
#[cfg(feature = "cluster")]
struct ClusterPdu {
    event_id: String,
    kind: String,
    sender: String,
    room_id: String,
    ts: u64,
    content: Vec<u8>,
    sig: Vec<u8>,
    signer_node: String,
    prev_events: Vec<String>,
    depth: u64,
}

// pdu_to_client_event:start
//   purpose: Render a Pdu as a minimal Matrix ClientEvent JSON value.
//            content is parsed from Pdu.content bytes; if not valid JSON, wraps as
//            {"raw": "<hex>"} so the response is always valid JSON.
//   input:  pdu — reference to a Pdu from RoomLog.ordered()
//   output: serde_json::Value representing the Matrix client event
//   sideEffects: none
// pdu_to_client_event:end
#[allow(dead_code)]
fn pdu_to_client_event(pdu: &crate::substrate::matrix_events::Pdu) -> Value {
    let content: Value = serde_json::from_slice(&pdu.content)
        .unwrap_or_else(|_| json!({ "raw": hex_encode(&pdu.content) }));

    json!({
        "event_id":          pdu.event_id,
        "type":              pdu.kind,
        "sender":            pdu.sender,
        "room_id":           pdu.room_id,
        "origin_server_ts":  pdu.ts,
        "content":           content
    })
}

// hex_encode:start
//   purpose: Encode bytes as hex string (avoids extra dep just for error paths).
//   input:  bytes slice
//   output: hex-encoded String
//   sideEffects: none
// hex_encode:end
fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

// sync_filter_tests:start
//   purpose: Unit tests for SyncFilter parsing — no server, no network.
//   input:  JSON filter strings from client query param
//   output: asserts on parsed limit/lazy_load_members values
//   sideEffects: none
// sync_filter_tests:end
#[cfg(test)]
mod sync_filter_tests {
    use super::*;

    #[test]
    fn parse_no_filter_returns_defaults() {
        let f = SyncFilter::parse(None);
        assert_eq!(f.room_timeline_limit, 10);
        assert!(!f.lazy_load_members);
    }

    #[test]
    fn parse_empty_json_returns_defaults() {
        let f = SyncFilter::parse(Some("{}"));
        assert_eq!(f.room_timeline_limit, 10);
        assert!(!f.lazy_load_members);
    }

    #[test]
    fn parse_valid_limit() {
        let json = r#"{"room":{"timeline":{"limit":5}}}"#;
        let f = SyncFilter::parse(Some(json));
        assert_eq!(f.room_timeline_limit, 5);
    }

    #[test]
    fn parse_limit_zero_uses_default() {
        let json = r#"{"room":{"timeline":{"limit":0}}}"#;
        let f = SyncFilter::parse(Some(json));
        assert_eq!(f.room_timeline_limit, 10);
    }

    #[test]
    fn parse_lazy_load_members() {
        let json = r#"{"room":{"timeline":{"limit":3},"state":{"lazy_load_members":true}}}"#;
        let f = SyncFilter::parse(Some(json));
        assert_eq!(f.room_timeline_limit, 3);
        assert!(f.lazy_load_members);
    }

    #[test]
    fn parse_invalid_json_returns_defaults() {
        let f = SyncFilter::parse(Some("not json"));
        assert_eq!(f.room_timeline_limit, 10);
        assert!(!f.lazy_load_members);
    }
}

// compute_longpoll_wait_ms_tests:start
//   purpose: Unit tests for the long-poll budget calculation.
//            Verifies the wait timeout respects the 55s total budget (60s nginx - 5s margin),
//            the 30s cap, and the client-requested timeout.
//   input:  various elapsed_ms and timeout_ms combinations
//   output: asserts on computed wait_ms
//   sideEffects: none
// compute_longpoll_wait_ms_tests:end
#[cfg(test)]
mod compute_longpoll_wait_ms_tests {
    use super::compute_longpoll_wait_ms;

    #[test]
    fn zero_elapsed_full_budget() {
        // At start, full 55s budget available, capped at 30s
        assert_eq!(compute_longpoll_wait_ms(0, 30_000), 30_000);
        assert_eq!(compute_longpoll_wait_ms(0, 60_000), 30_000);
        assert_eq!(compute_longpoll_wait_ms(0, 10_000), 10_000);
    }

    #[test]
    fn partial_elapsed_reduces_budget() {
        // 10s elapsed, 45s remaining, capped at 30s
        assert_eq!(compute_longpoll_wait_ms(10_000, 30_000), 30_000);
        assert_eq!(compute_longpoll_wait_ms(10_000, 60_000), 30_000);
        // 10s elapsed, client asks for 20s
        assert_eq!(compute_longpoll_wait_ms(10_000, 20_000), 20_000);
    }

    #[test]
    fn high_elapsed_budget_exhausted() {
        // 55s elapsed, budget exhausted
        assert_eq!(compute_longpoll_wait_ms(55_000, 30_000), 0);
        assert_eq!(compute_longpoll_wait_ms(55_000, 60_000), 0);
        // 60s elapsed, budget exhausted (saturating_sub)
        assert_eq!(compute_longpoll_wait_ms(60_000, 30_000), 0);
    }

    #[test]
    fn client_timeout_lower_than_cap() {
        // Client asks for 5s, should get 5s regardless of budget (if budget > 5s)
        assert_eq!(compute_longpoll_wait_ms(0, 5_000), 5_000);
        assert_eq!(compute_longpoll_wait_ms(20_000, 5_000), 5_000);
        // But if budget < client timeout, budget wins
        assert_eq!(compute_longpoll_wait_ms(53_000, 5_000), 2_000);
    }

    #[test]
    fn budget_boundary_at_25s_elapsed() {
        // At 25s elapsed, 30s remaining = exactly the 30s cap
        assert_eq!(compute_longpoll_wait_ms(25_000, 30_000), 30_000);
        // At 26s elapsed, 29s remaining < 30s cap
        assert_eq!(compute_longpoll_wait_ms(26_000, 30_000), 29_000);
        assert_eq!(compute_longpoll_wait_ms(26_000, 60_000), 29_000);
    }
}
