// START_AI_HEADER
// MODULE: matrix-hs/src/routes/rooms.rs
// PURPOSE: POST /_matrix/client/v3/createRoom — create a new RoomLog in the store.
//          Stage 1: generates a deterministic room_id from the request alias or a
//          counter, inserts an empty RoomLog into AppState.rooms.
//          Stage 2: emits initial state events (m.room.create, m.room.member,
//          m.room.power_levels, m.room.name, m.room.topic), registers alias.
//          Stage 3: honors the request's `initial_state` array (see
//          apply_initial_state below) — each {type, state_key, content} entry is
//          applied as an additional room state event (e.g. m.room.encryption with
//          content {"algorithm":"m.megolm.v1.aes-sha2"}, needed for Element X E2EE),
//          replacing a same-(type, state_key) default if one was already queued.
//          State events go into room_state (NOT into RoomLog timeline).
//
//          Barrier wiring (cluster-wide alias uniqueness):
//            If AppState.barrier_store is Some(store) and room_alias_name is provided,
//            calls crate::substrate::barrier::claim() BEFORE the local alias insert, using
//            Policy::Optimistic and key "mx:alias:#<name>:<server>":
//              ClaimOutcome::Claimed       → register alias locally (provisional=false).
//              ClaimOutcome::Rejected      → 400 M_ROOM_IN_USE; room NOT created.
//              ClaimOutcome::Provisional   → register locally + mark provisional=true.
//              Err(_)                      → 500 M_UNKNOWN.
//            If barrier_store is None (single-node) → local alias uniqueness only,
//            all existing tests pass unchanged.
//            Reconcile loser handler in main.rs dispatches mx:alias: keys to
//            AppState::mark_alias_relinquished().
// DEPENDENCIES: axum, crate::substrate::matrix_events::RoomLog, AppState, crate::substrate::barrier
// PUBLIC_API: post_create_room
// END_AI_HEADER

use crate::{
    auth::{self, authenticate},
    error::HsError,
    state::{localpart, AppState, StateEvent},
};
use axum::{extract::State, http::HeaderMap, Json};
use crate::substrate::barrier::{self, ClaimOutcome, Fence, Policy};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;

// CreateRoomRequest:start
//   purpose: JSON body of POST /createRoom.
//   input:  JSON body
//   output: CreateRoomRequest
//   sideEffects: none
// CreateRoomRequest:end
#[derive(Debug, Deserialize, Default)]
pub struct CreateRoomRequest {
    pub room_alias_name: Option<String>,
    pub name: Option<String>,
    pub topic: Option<String>,
    pub preset: Option<String>,
    pub visibility: Option<String>,
    pub invite: Option<Vec<String>>,
    pub initial_state: Option<Vec<Value>>,
    /// Spec creation_content: extra keys merged into m.room.create — the
    /// minimal passthrough a space client needs ("type": "m.space").
    pub creation_content: Option<Value>,
    /// Spec: keys that replace those of the default power_levels.
    pub power_level_content_override: Option<Value>,
}

// make_state_event_id:start
//   purpose: Generate a deterministic event_id for a state event.
//            Hashes (event_type, room_id, state_key) into a fixed-width hex
//            string — opaque per the Matrix spec, with no truncation-induced
//            collision risk. The prior version built the ID by filtering and
//            TRUNCATING each component to 16 chars while still allowing ':'
//            and '@' through — for a state_key like a full MXID
//            ("@user:matrix.example.org", >16 chars after the domain's dots were
//            stripped) this produced a malformed, cut-mid-domain ID (e.g.
//            "$st_m_room_member_room_11_@debugtest2:mhub") that also carried a
//            real collision risk if two distinct state_keys shared the same
//            first-16-filtered-chars. Reproduced live: creating a room via
//            FluffyChat surfaced exactly this malformed ID for the creator's
//            own m.room.member event.
//   input:  event_type, room_id, state_key
//   output: String event_id starting with "$", fixed-width hex, opaque
//   sideEffects: none
// make_state_event_id:end
fn make_state_event_id(event_type: &str, room_id: &str, state_key: &str) -> String {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    event_type.hash(&mut hasher);
    room_id.hash(&mut hasher);
    state_key.hash(&mut hasher);
    format!("$st{:016x}", hasher.finish())
}

// post_create_room:start
//   purpose: Create a new named room in the in-memory event-store.
//            room_id = "!<alias>:<server>" if room_alias_name present, else
//            "!room_<seq>_<rand8>_<node>:<server>" — globally unique, so two nodes
//            creating their first room concurrently do not collide.
//            Idempotent: if room_id already exists,
//            returns the existing room_id without error (add-wins, Stage 1 simplification).
//            Stage 2: emits state events into room_state, registers alias.
//            Barrier path (cluster mode): if barrier_store is Some and room_alias_name is
//            provided, calls barrier::claim("mx:alias:#<name>:<server>", room_id, ...)
//            BEFORE the local alias insert:
//              Claimed      → register alias (provisional=false).
//              Rejected     → return 400 M_ROOM_IN_USE; room NOT created.
//              Provisional  → register + mark provisional=true.
//              Err(_)       → 500 M_UNKNOWN.
//            None barrier_store → local alias uniqueness only (all existing tests unchanged).
//   input:  State(AppState), headers, JSON body with optional room_alias_name
//   output: JSON {"room_id":"!<alias>:<server>"}
//   sideEffects: inserts RoomLog into AppState.rooms; inserts state events into room_state;
//                registers alias in aliases; may call barrier::claim on the barrier_store
// post_create_room:end
pub async fn post_create_room(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(body): Json<CreateRoomRequest>,
) -> Result<Json<Value>, HsError> {
    let server = &state.server_name;

    // Resolve caller from Authorization header — signed token required.
    let caller_user = authenticate(&headers, &state)?.0;

    let room_id = {
        let rooms = state
            .rooms
            .lock()
            .map_err(|e| HsError::Internal(e.to_string()))?;
        match body.room_alias_name.as_deref() {
            Some(alias) => format!("!{alias}:{server}"),
            None => {
                // Globally-unique room id: local sequence + random suffix + node slug.
                // The bare `!room_<len>` this replaces is a multi-master collision bug —
                // two nodes each creating their first room both mint `!room_0:<server>`,
                // and the CRDT merge then folds two unrelated rooms into one.
                let seq = rooms.len();
                let rnd = rand::random::<u32>();
                let node_id = std::env::var("MATRIX_HS_NODE_ID")
                    .unwrap_or_else(|_| state.server_name.clone());
                // Sanitise node_id into a Matrix-localpart-safe slug.
                let node_slug: String = node_id
                    .chars()
                    .filter(|c| c.is_alphanumeric() || *c == '-' || *c == '_')
                    .take(16)
                    .collect();
                format!("!room_{seq}_{rnd:08x}_{node_slug}:{server}")
            }
        }
    };

    // ── Barrier claim for alias uniqueness (BEFORE room creation) ─────────────
    // If barrier_store is Some and a room_alias_name is requested, claim the alias
    // cluster-wide.  On Rejected the room is NOT created and we return M_ROOM_IN_USE.
    // On None barrier_store (single-node), skip to local alias insert below.
    let alias_provisional_flag: bool;

    if body.room_alias_name.is_some() {
        if let Some(gate) = state.startup_gate.as_ref() {
            if let Err(retry_ms) = gate.check() {
                return Err(HsError::GateClosed(retry_ms));
            }
        }
    }

    // An alias that names another room is refused before anything is claimed or
    // written.
    if let Some(alias_name) = body.room_alias_name.as_deref() {
        let full_alias = format!("#{alias_name}:{server}");
        let aliases = state
            .aliases
            .lock()
            .map_err(|e| HsError::Internal(e.to_string()))?;
        if aliases.get(&full_alias).is_some_and(|held| *held != room_id) {
            return Err(HsError::RoomInUse(format!("room alias {full_alias} is already taken")));
        }
    }

    if let (Some(ref alias_name), Some(ref store)) = (
        body.room_alias_name.as_deref(),
        state.barrier_store.as_ref(),
    ) {
        let full_alias = format!("#{alias_name}:{server}");

        // Build a Fence: ts = wall-clock millis, node_id from env or server_name, epoch from uia_seq.
        let epoch = state.uia_seq.fetch_add(1, Ordering::Relaxed);
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let node_id =
            std::env::var("MATRIX_HS_NODE_ID").unwrap_or_else(|_| state.server_name.clone());

        let fence = Fence { epoch, ts, node_id };
        let claim_key = format!("mx:alias:{full_alias}");

        match barrier::claim(
            store.as_ref(),
            &claim_key,
            &room_id,
            fence,
            Policy::Optimistic,
        ) {
            Ok(ClaimOutcome::Claimed) => {
                alias_provisional_flag = false;
            }
            Ok(ClaimOutcome::Rejected { owner }) => {
                // Alias is taken by another room on another node.
                return Err(HsError::RoomInUse(format!(
                    "room alias {full_alias} is already taken (barrier owner: {owner})"
                )));
            }
            Ok(ClaimOutcome::Provisional { fence: pf }) => {
                // AP path: coordinator unreachable, optimistic grant.
                eprintln!(
                    "matrix-hs createRoom: provisional alias claim for {full_alias:?} \
                     room_id={room_id:?} (fence ts={} node={}); reconcile deferred on heal",
                    pf.ts, pf.node_id
                );
                alias_provisional_flag = true;
            }
            Err(e) => {
                return Err(HsError::Internal(format!("barrier store error: {e}")));
            }
        }
    } else {
        // Single-node or no alias: no barrier needed.
        alias_provisional_flag = false;
    }

    // Ensure rooms + room_state + room_timeline entries exist.
    state.ensure_room_state(&room_id);

    // Emit initial state events into room_state.  Real wall-clock base so the
    // creation burst dates correctly in clients; +0..+6 offsets preserve the
    // intra-burst ordering (create → member → name → …).
    // Hybrid clock, not the raw wall clock: these timestamps are the LWW ordering
    // key, and must be comparable with the ones later edits carry.
    let ts_base = state.hlc_now();

    let mut state_events: Vec<StateEvent> = Vec::new();

    // m.room.create — creation_content (spec) merges its extra keys in, so a
    // client creating a space gets "type": "m.space" on the create event.
    let mut create_content = json!({
        "creator":      caller_user.clone(),
        "room_version": "10"
    });
    if let Some(extra) = body.creation_content.as_ref().and_then(|v| v.as_object()) {
        // The creator is who asked, whatever the client writes here.
        for (k, v) in extra.iter().filter(|(k, _)| *k != "creator") {
            create_content[k] = v.clone();
        }
    }
    state_events.push(StateEvent {
        event_type: "m.room.create".to_string(),
        state_key: "".to_string(),
        sender: caller_user.clone(),
        content: create_content,
        event_id: make_state_event_id("m.room.create", &room_id, ""),
        room_id: room_id.clone(),
        origin_server_ts: ts_base,
    });

    // m.room.member (creator joins)
    state_events.push(StateEvent {
        event_type: "m.room.member".to_string(),
        state_key: caller_user.clone(),
        sender: caller_user.clone(),
        content: json!({
            "membership":  "join",
            "displayname": localpart(&caller_user)
        }),
        event_id: make_state_event_id("m.room.member", &room_id, &caller_user),
        room_id: room_id.clone(),
        origin_server_ts: ts_base + 1,
    });

    // m.room.power_levels
    state_events.push(StateEvent {
        event_type: "m.room.power_levels".to_string(),
        state_key: "".to_string(),
        sender: caller_user.clone(),
        content: initial_power_levels(&body, &caller_user),
        event_id: make_state_event_id("m.room.power_levels", &room_id, ""),
        room_id: room_id.clone(),
        origin_server_ts: ts_base + 2,
    });

    // m.room.join_rules — derived from the request's `preset` (Matrix-spec presets:
    // "public_chat" -> join_rule "public"; "private_chat" / "trusted_private_chat" ->
    // "invite"; no preset given -> "invite", matching the previous unconditional
    // default so existing callers that never send preset see no behavior change).
    // An explicit initial_state entry for m.room.join_rules still wins over this —
    // apply_initial_state below replaces same-(type,state_key) queued events.
    let default_join_rule = match body.preset.as_deref() {
        Some("public_chat") => "public",
        _ => "invite",
    };
    state_events.push(StateEvent {
        event_type: "m.room.join_rules".to_string(),
        state_key: "".to_string(),
        sender: caller_user.clone(),
        content: json!({ "join_rule": default_join_rule }),
        event_id: make_state_event_id("m.room.join_rules", &room_id, ""),
        room_id: room_id.clone(),
        origin_server_ts: ts_base + 3,
    });

    // m.room.history_visibility
    state_events.push(StateEvent {
        event_type: "m.room.history_visibility".to_string(),
        state_key: "".to_string(),
        sender: caller_user.clone(),
        content: json!({ "history_visibility": "shared" }),
        event_id: make_state_event_id("m.room.history_visibility", &room_id, ""),
        room_id: room_id.clone(),
        origin_server_ts: ts_base + 4,
    });

    // Optional: m.room.name
    if let Some(ref name) = body.name {
        state_events.push(StateEvent {
            event_type: "m.room.name".to_string(),
            state_key: "".to_string(),
            sender: caller_user.clone(),
            content: json!({ "name": name }),
            event_id: make_state_event_id("m.room.name", &room_id, ""),
            room_id: room_id.clone(),
            origin_server_ts: ts_base + 5,
        });
    }

    // Optional: m.room.topic
    if let Some(ref topic) = body.topic {
        state_events.push(StateEvent {
            event_type: "m.room.topic".to_string(),
            state_key: "".to_string(),
            sender: caller_user.clone(),
            content: json!({ "topic": topic }),
            event_id: make_state_event_id("m.room.topic", &room_id, ""),
            room_id: room_id.clone(),
            origin_server_ts: ts_base + 6,
        });
    }

    // apply_initial_state:start
    //   purpose: Honor the request's `initial_state` array — each entry
    //            {"type":..,"state_key":..,"content":{..}} is applied as an additional
    //            room state event, in request order, after the built-in defaults above.
    //            This is how Element X sets m.room.encryption at creation time
    //            (content {"algorithm":"m.megolm.v1.aes-sha2"}), and generally lets a
    //            client pre-seed any state event alongside create/member/power_levels/...
    //            If an entry's (type, state_key) matches one of the default events
    //            already queued above (e.g. a client-supplied m.room.name), the later
    //            entry wins — it replaces the earlier queued event, matching Matrix's
    //            "last one for a given (type, state_key) is authoritative" semantics.
    //            Malformed entries (missing/non-string "type", or non-object "content")
    //            are skipped rather than erroring the whole createRoom call.
    //   input:  body.initial_state — Option<Vec<Value>>
    //   output: state_events extended/overwritten in place
    //   sideEffects: none beyond mutating the local state_events Vec
    // apply_initial_state:end
    if let Some(ref initial_state) = body.initial_state {
        for (idx, entry) in initial_state.iter().enumerate() {
            let Some(ev_type) = entry.get("type").and_then(Value::as_str) else {
                continue;
            };
            if ev_type == "m.room.create" {
                return Err(HsError::Forbidden("m.room.create is the server's to write".to_string()));
            }
            let state_key = entry.get("state_key").and_then(Value::as_str).unwrap_or("");
            let content = entry.get("content").cloned().unwrap_or_else(|| json!({}));

            let new_ev = StateEvent {
                event_type: ev_type.to_string(),
                state_key: state_key.to_string(),
                sender: caller_user.clone(),
                content,
                event_id: make_state_event_id(ev_type, &room_id, state_key),
                room_id: room_id.clone(),
                origin_server_ts: ts_base + 7 + idx as u64,
            };

            // A client-supplied entry for a (type, state_key) already queued above
            // (e.g. overriding the default m.room.name) replaces it; matches Matrix's
            // "one current event per (type, state_key)" state model.
            if let Some(existing) = state_events
                .iter_mut()
                .find(|ev| ev.event_type == new_ev.event_type && ev.state_key == new_ev.state_key)
            {
                *existing = new_ev;
            } else {
                state_events.push(new_ev);
            }
        }
    }

    // Write state events into room_state and room_timeline; none for a room that
    // has state already.
    let events_to_publish = state
        .create_room_state(&room_id, &caller_user, state_events)
        .map_err(crate::routes::room_state::state_error)?;

    // A room that was there already takes nothing from this request. Its creator
    // may ask again (to finish an alias the disk did not take); nobody else may.
    let made_now = !events_to_publish.is_empty();
    if !made_now && !created_by(&state, &room_id, &caller_user)? {
        return Err(HsError::RoomInUse(format!("room {room_id} already exists")));
    }

    if made_now {
        // E3b selective replication: a freshly created room gets a per-room secret.
        let room_secret: Vec<u8> = (0..32).map(|_| rand::random::<u8>()).collect();
        {
            let mut rs = state.room_secrets.lock().map_err(|e| HsError::Internal(e.to_string()))?;
            rs.entry(room_id.clone()).or_insert_with(|| room_secret.clone());
        }
        // selective_secret_persist:start
        //   purpose: Persist the room secret beside the room journal (0600 sidecar), so a
        //            restart resubscribes the per-room key before the first catch-up pass
        //            (docs/selective-replication.md section 5).
        //   input:  state (data dir), room_id, secret
        //   output: none (best-effort; failure only logged)
        //   sideEffects: writes <data_dir>/rooms/<sanitized>.secret
        // selective_secret_persist:end
        if let Some(dir) = state.persist.data_dir.as_ref() {
            let path = dir.join("rooms").join(format!(
                "{}.secret",
                crate::persist::sanitize_filename(&room_id)
            ));
            if let Err(e) = std::fs::write(&path, &room_secret) {
                mrgd_core::wall_eprintln!("[matrix-hs] selective: secret sidecar for {room_id}: {e}");
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
            }
        }
        #[cfg(feature = "cluster")]
        if let Some(cluster) = state.cluster.as_ref() {
            cluster.set_room_secret(&room_id, room_secret.clone());
            // (в) populate the selective set (open the per-room sink) in the same flow as
            // createRoom, before any invite is published, so the invite member event is
            // stored/served on the new layout instead of being dropped by the gate.
            let _ = cluster.ensure_subscribed(&room_id).await;
        }
    }

    // Cluster: publish each initial state event over the room's ZenohCrdtSink so
    // other nodes converge on this room's create/member/power_levels/... state (see
    // routes/room_state.rs module header for the LWW design and its guarantees).
    #[cfg(feature = "cluster")]
    for ev in &events_to_publish {
        crate::routes::room_state::publish_state_event(&state, ev).await?;
    }

    // Honor the request's `invite` array: add an m.room.member(invite) event for
    // each listed user_id (mirrors POST .../invite's own add_member_state_event
    // call — same underlying membership write path, so these events cluster-
    // replicate and appear in /sync identically to a post-creation invite).
    // The creator is skipped even if listed (already joined via the
    // m.room.member event above).
    if let Some(invitees) = body.invite.as_ref().filter(|_| made_now) {
        for user_id in invitees {
            if user_id.trim().is_empty() || *user_id == caller_user {
                continue;
            }
            #[cfg_attr(not(feature = "cluster"), allow(unused_variables))]
            let ev = crate::routes::room_state::add_member_state_event(
                &state,
                &room_id,
                user_id,
                "invite",
                &caller_user,
                None,
            )?;
            #[cfg(feature = "cluster")]
            crate::routes::room_state::publish_state_event(&state, &ev).await?;
            #[cfg(feature = "cluster")]
            crate::node_invite::deliver_invite(&state, &ev, user_id);
        }
    }

    // Register alias if requested.
    if let Some(ref alias) = body.room_alias_name {
        let full_alias = format!("#{alias}:{server}");
        state
            .save_then(
                || state.persist_alias(&full_alias, &room_id),
                || state.aliases.lock().map(|mut aliases| aliases.insert(full_alias.clone(), room_id.clone())).map(|_| ()).map_err(|e| e.to_string()),
            )
            .and_then(|done| done)
            .map_err(HsError::Storage)?;
        // Track provisional flag so ReconcileDriver can relinquish on conflict.
        if alias_provisional_flag {
            if let Ok(mut prov) = state.alias_provisional.lock() {
                prov.insert(full_alias.clone());
            }
        }
    }

    state.notify.notify_waiters();

    Ok(Json(json!({ "room_id": room_id })))
}

// CONTRACT: Is `user` the creator of the room and still joined to it.
fn created_by(state: &AppState, room_id: &str, user: &str) -> Result<bool, HsError> {
    let rooms = state
        .room_state
        .lock()
        .map_err(|e| HsError::Internal(e.to_string()))?;
    let events = rooms.get(room_id).map(Vec::as_slice).unwrap_or(&[]);
    let created = events
        .iter()
        .any(|e| e.event_type == "m.room.create" && e.sender == user);
    let joined = events.iter().any(|e| {
        e.event_type == "m.room.member"
            && e.state_key == user
            && e.content.get("membership").and_then(Value::as_str) == Some("join")
    });
    Ok(created && joined)
}

// CONTRACT: The power_levels of a new room, the client's overrides on top. The
// creator has 100; in a trusted_private_chat the invited are its equals.
fn initial_power_levels(body: &CreateRoomRequest, creator: &str) -> Value {
    let mut users = serde_json::Map::new();
    if body.preset.as_deref() == Some("trusted_private_chat") {
        for user in body.invite.iter().flatten().filter(|u| !u.trim().is_empty()) {
            users.insert(user.clone(), json!(100));
        }
    }
    users.insert(creator.to_string(), json!(100));
    let mut levels = json!({
        "users": users, "users_default": 0, "events": {}, "events_default": 0,
        "state_default": 50, "ban": 50, "kick": 50, "redact": 50, "invite": 50
    });
    if let Some(Value::Object(given)) = &body.power_level_content_override {
        for (key, value) in given {
            levels[key] = value.clone();
        }
    }
    levels
}

// state_event_to_json:start
//   purpose: Render a StateEvent as a Matrix client event JSON value.
//   input:  ev — reference to StateEvent
//   output: serde_json::Value
//   sideEffects: none
// state_event_to_json:end
pub fn state_event_to_json(ev: &StateEvent) -> Value {
    json!({
        "event_id":          ev.event_id,
        "type":              ev.event_type,
        "state_key":         ev.state_key,
        "sender":            ev.sender,
        "room_id":           ev.room_id,
        "origin_server_ts":  ev.origin_server_ts,
        "content":           ev.content
    })
}
