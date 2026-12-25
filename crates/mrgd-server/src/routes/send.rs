// START_AI_HEADER
// MODULE: matrix-hs/src/routes/send.rs
// PURPOSE: PUT /_matrix/client/v3/rooms/{roomId}/send/{eventType}/{txnId}
//          Converts the request body into a Pdu and inserts it into the room's RoomLog.
//          This is the "push" half of the push/pull proof.
//
//          Pdu construction (P1.1 internal-task — signed, not Pdu::new):
//            sender     = verified access token subject (auth::verify_token; NOT a raw
//                         header heuristic — see resolve_sender)
//            kind       = eventType path param (e.g. "m.room.message")
//            content    = raw JSON body bytes
//            prev_events = event_ids of ordered() tail (last event in room's timeline)
//            depth      = prev_depth + 1
//            ts         = monotone counter (room event count * 1000, deterministic for tests)
//            event_id   = Pdu::compute_id(...) (inside Pdu::signed)
//            sig / signer_node = ed25519 signature via state.signer (NodeSigner) —
//                         every locally-created PDU is signed before it enters the
//                         RoomLog, so remote replicas can verify it via
//                         apply_delta_verified / Pdu::verify_sig instead of trusting a
//                         self-asserted sender.
//
//          Stage 2: after inserting to RoomLog, also increments stream_pos,
//          appends to room_timeline, and notifies long-poll waiters.
//
//          Returns {"event_id": "$..."} on success.
//
//          cluster feature: after inserting the PDU into the local RoomLog,
//          immediately publish an INCREMENTAL delta (just this one PDU) to the
//          ZenohCrdtSink for this room. This makes the new event visible to all
//          peer instances within one Zenoh gossip round-trip (~200 ms loopback);
//          the receiving side verifies the signature before accepting
//          (routes/sync.rs drain_cluster_deltas). A node that is actually behind
//          (was offline) does not rely on this live pub/sub path to catch up — it
//          backfills via the separate full-history queryable in main.rs
//          (merge_catchup_delta), so this path only ever needs to carry what
//          just changed, not the room's entire history.
//
//          Push notifications: after commit, calls routes::push::dispatch_push to
//          fan out a Push Gateway API notification to joined members' registered
//          pushers (routes/pushers.rs). dispatch_push does its filtering
//          synchronously (in-memory) and spawns the actual outbound HTTP POSTs, so
//          a slow/dead gateway never blocks this handler.
// DEPENDENCIES: axum, crate::substrate::matrix_events::Pdu, AppState, routes::push
// PUBLIC_API: put_send_event
// END_AI_HEADER

use crate::{
    auth::{self, authenticate},
    error::HsError,
    routes::room_state::require_joined_room,
    state::sent_txns::{journal_txn, TxnKey, TXN_KEY},
    state::AppState,
};
use axum::{
    extract::{Path, State},
    http::HeaderMap,
    Json,
};
use crate::substrate::matrix_events::Pdu;
use serde_json::{json, Value};
use std::sync::Arc;

// put_send_event:start
//   purpose: Accept a Matrix send-event request, build a Pdu from the path params and body,
//            insert it into the room's RoomLog via RoomLog.add(), and return the event_id.
//            Room is created lazily if it does not yet exist.
//            This is the CRDT "add" operation: idempotent, add-wins.
//            Also appends to room_timeline and notifies long-poll waiters.
//            cluster mode: publish a delta to the ZenohCrdtSink immediately after add so
//            remote peers receive the new PDU without waiting for a background tick.
//            A repeat of (user, device, room, event_type, txn_id) returns the
//            event_id of the first and writes nothing.
//   input:  room_id, event_type, txn_id (path params);
//           Authorization header (optional, "Bearer tok_<user>");
//           JSON body (raw event content)
//   output: JSON {"event_id":"$<hash>"}
//   sideEffects: inserts Pdu into AppState.rooms[room_id]; creates room if absent;
//                appends to room_timeline; notifies waiters;
//                (cluster) publishes CRDT delta to Zenoh
// put_send_event:end
pub async fn put_send_event(
    State(state): State<Arc<AppState>>,
    Path((room_id, event_type, txn_id)): Path<(String, String, String)>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<Json<Value>, HsError> {
    // Accept an alias in the {roomId} slot (some clients don't pre-resolve); resolve
    // to the canonical room_id BEFORE the lazy-create below, else we'd create a bogus
    // room keyed by the alias string.
    let room_id = state.resolve_room_id(&room_id);
    // Resolve sender from Authorization header — signed token required.
    let (sender, device_id) = authenticate(&headers, &state)?;
    // A repeated request is answered with the event it already made.
    let key = TxnKey {
        user_id: sender.clone(),
        device_id,
        room_id: room_id.clone(),
        scope: format!("send/{event_type}"),
        txn_id,
    };
    let _turn = state.sent.turn(&key).await;
    if let Some(event_id) = state.sent.find(&key) {
        return Ok(Json(json!({ "event_id": event_id })));
    }

    // A request must not bring a room into existence. This is the same defect class the
    // join routes were fixed for, and here it was worse: the PDU went into the room this
    // line had just fabricated (measured — status 200, room log created, one event in it).
    // room_is_known is reused rather than copied, so "known" means one thing in both
    // routes: local state events, a local RoomLog, or a room the cluster told us about.
    //
    // Membership used to be deliberately not checked here — "does this room exist" and "may
    // this user post in it" were called two questions, and the second was left to another
    // dispatch. That dispatch has come: a stranger's message went through with 200. Both
    // questions are now asked in one place, require_joined_room, which redact and the state
    // route call too, so all three routes cannot drift apart again.
    require_joined_room(&state, &room_id, &sender)?;

    // Ensure room exists (lazy create) — only ever reached for a room already known, and
    // now for a sender already joined in it.
    state.ensure_room(&room_id);

    // Dress the sender: a barechat/CS-API client that posts directly (not via the
    // journal bridge) still gets an m.room.member(join) with displayname=localpart
    // before its first message, idempotent per (user, room). One shared helper —
    // no copy (see runtime::hub::ensure_member_localpart).
    let hub = crate::hub_host::HubState::new(state.clone());
    runtime::hub::ensure_member_localpart(&hub, &room_id, &sender);

    // Insert PDU into local RoomLog; return event_id and (cluster) serialised delta.
    let (event_id, _client_event) = insert_pdu(
        &state,
        &room_id,
        sender,
        event_type,
        body.to_vec(),
        json!({ TXN_KEY: journal_txn(&key) }),
        None,
    )
    .await?;

    Ok(Json(json!({ "event_id": event_id })))
}

// insert_pdu:start
//   purpose: Lock the rooms map, build and insert a Pdu for the given room, then
//            append to room_timeline, persist the client event + signed-PDU meta
//            sidecar (internal-task — pdumeta.jsonl, so a post-restart replay can reconstruct a
//            verifiable Pdu), notify waiters, and (cluster mode) publish an
//            incremental delta (just this PDU) to the ZenohCrdtSink.  Returns the
//            new event_id and the full client-event JSON that was written to
//            room_timeline.
//            Extracts the lock+publish logic from put_send_event to keep cfg-gating clean.
//            pub(crate): also called by routes/redact.rs::put_redact_event to send the
//            m.room.redaction event through the SAME path as any other message event
//            (RoomLog insert, timeline append, persistence, push, cluster publish) —
//            redactions replicate exactly like ordinary messages.
//   input:  state, room_id, sender, event_type, content bytes,
//           extra_fields — a JSON object merged into the top level of the client
//           event after the standard fields are built (e.g. {"redacts": "$id"} for
//           m.room.redaction); pass json!({}) for no extra fields.
//   output: Result<(String, Value), HsError> — (new event_id, client_event JSON)
//   sideEffects: mutates AppState.rooms; appends to room_timeline; persists client event +
//                pdumeta; notifies; (cluster) publishes
// insert_pdu:end
// `pub` so the scenario probe bins (src/bin/*_probe.rs) can create signed local
// events the way the CS-API send route does — same primitive, same guarantees.
pub async fn insert_pdu(
    state: &Arc<AppState>,
    room_id: &str,
    sender: String,
    event_type: String,
    content: Vec<u8>,
    extra_fields: Value,
    origin_server_ts: Option<u64>,
) -> Result<(String, Value), HsError> {
    // Nothing is added while the disk takes nothing.
    state.flush_unwritten().map_err(HsError::Storage)?;
    // The transaction id is for the journal line only, not for readers.
    let mut extra_fields = extra_fields;
    let txn = extra_fields.as_object_mut().and_then(|m| m.remove(TXN_KEY));
    // Scope the mutex guard to before any await points.
    let event_id;
    let client_event: Value;
    // internal-task: captured BEFORE log.add(pdu) moves the Pdu, so we can persist the signed-PDU
    // meta sidecar (pdumeta.jsonl) after the lock is released — needed so a post-restart
    // replay can reconstruct a VERIFIABLE Pdu instead of an unsigned synthetic one.
    let pdu_sig: Vec<u8>;
    let pdu_signer_node: String;
    let pdu_prev_events: Vec<String>;
    let pdu_depth: u64;
    #[cfg(feature = "cluster")]
    let delta_bytes: Vec<u8>;

    {
        // Judged and added under one gate.
        let gate = state.room_gate(room_id);
        let _gate = gate.lock().unwrap_or_else(|e| e.into_inner());
        let parsed: Value = serde_json::from_slice(&content).unwrap_or(Value::Null);
        let target = mrgd_repl::state::redacted_id(&event_type, &parsed, &extra_fields);
        state
            .check_local_message(room_id, &sender, &event_type, target)
            .map_err(HsError::Forbidden)?;
        let mut rooms = state
            .rooms
            .lock()
            .map_err(|e| HsError::Internal(e.to_string()))?;
        let log = rooms
            .get_mut(room_id)
            .ok_or_else(|| HsError::RoomNotFound(room_id.to_string()))?;

        // Determine prev_events + depth from the current HEAD, not the tail of
        // ordered(). The ordered tail can lag the head by a whole catch-up gap
        // (out-of-order events wait for an ancestor), and a send chained to it
        // gets a depth far below the log's newest: the roomlog cap then collects
        // it as an old event and it never reaches room_log. head() is the deepest
        // held event, so depth stays parent + 1 and the new event sits at the top
        // of the depth ranking. An empty log starts above the GC watermark, never
        // at 0, so a collected room cannot silently swallow the first new event
        // (add() refuses anything at or below collected_depth).
        let (prev_events, depth) = match log.head() {
            Some((id, d)) => (vec![id], d.saturating_add(1)),
            None => {
                // Empty log: keep the historical depth 0 unless a watermark is
                // set, in which case 0 would be silently refused by add().
                let wm = log.collected_depth();
                (vec![], if wm == 0 { 0 } else { wm.saturating_add(1) })
            }
        };

        // Replayed journal lines carry the source ts from the hub journal so the
        // timeline keeps the original clock (the §9 slice by ts stays sound).
        // Live events (client sends) have no source ts and use the wall clock.
        let ts = origin_server_ts.unwrap_or_else(|| crate::state::now_ms());

        // Sign every locally-created PDU (P1.1 internal-task) — closes the self-asserted-sender
        // forgery gap.  sender's domain (part after the first ':') MUST equal
        // state.signer.node_id (== state.server_name) for Pdu::verify_sig's
        // sender-binding check to accept it; resolve_sender() always returns a MXID
        // homed on this server (see routes/send.rs resolve_sender / auth::verify_token),
        // so this invariant holds for every request that reaches this point.
        let pdu = Pdu::signed(
            room_id.to_string(),
            sender.clone(),
            event_type.clone(),
            content.clone(),
            prev_events,
            depth,
            ts,
            &state.signer,
        );
        event_id = pdu.event_id.clone();

        // Build the client event JSON before adding, while we still have the data.
        let content_val: Value = serde_json::from_slice(&content)
            .unwrap_or_else(|_| json!({"raw": format!("{:02x?}", &content)}));
        let mut client_event_val = json!({
            "event_id":         event_id,
            "type":             event_type,
            "sender":           sender,
            "room_id":          room_id,
            "origin_server_ts": ts,
            "content":          content_val
        });
        // Merge caller-supplied extra top-level fields (e.g. m.room.redaction's
        // "redacts") — no-op when extra_fields is an empty object.
        if let (Value::Object(extra_map), Some(obj)) =
            (extra_fields, client_event_val.as_object_mut())
        {
            for (k, v) in extra_map {
                obj.insert(k, v);
            }
        }
        client_event = client_event_val;

        // internal-task: capture the signed-PDU meta fields before the move into log.add(pdu).
        pdu_sig = pdu.sig.clone();
        pdu_signer_node = pdu.signer_node.clone();
        pdu_prev_events = pdu.prev_events.clone();
        pdu_depth = pdu.depth;

        // Publish only the PDU just added, not the whole room log. log.delta() would
        // serialise EVERY PDU the room has ever had, so publishing it on every send
        // costs O(total room history) bytes/CPU — O(n^2) over a room's lifetime.
        // Peers merge a single-PDU delta exactly like any other one via
        // apply_delta_verified, which has no notion of "this delta is complete"; a
        // node that's genuinely behind backfills via the full-history queryable
        // catch-up (main.rs merge_catchup_delta), not this live pub/sub path.
        #[cfg(feature = "cluster")]
        {
            delta_bytes = crate::substrate::matrix_events::delta_to_bytes(&crate::substrate::matrix_events::RoomLogDelta {
                pdus: vec![pdu.clone()],
                // Carry this room's GC watermark on every send, so peers adopt it
                // from ordinary traffic instead of waiting for a catch-up pass.
                collected_depth: log.gone_depth(),
            });
        }

        log.add(pdu);
    } // mutex released here

    // Phase 1 GC: apply the RoomLog cap now the rooms mutex is free. No-op unless
    // MATRIX_HS_ROOMLOG_MAX_EVENTS is set.
    state.collect_room_log(room_id);

    // Append to room_timeline and notify.
    let mut stored = client_event.clone();
    if let (Some(txn), Some(object)) = (txn, stored.as_object_mut()) {
        object.insert(TXN_KEY.to_string(), txn);
    }
    state.append_room_timeline(room_id, stored.clone());
    // internal-task: persist the signed-PDU meta sidecar FIRST. The journal line written by
    // persist_room_event below is the commit point: a crash between the two writes leaves
    // either both, or meta-without-journal (an orphan meta entry replay never consults and
    // compaction eventually drops), but NEVER a journal line without its meta — so replay can
    // never resurrect an unsigned synthetic PDU from a crash between the two records.
    let _ = state.persist_room_pdu_meta(
        room_id,
        &event_id,
        &pdu_sig,
        &pdu_signer_node,
        &pdu_prev_events,
        pdu_depth,
        &content,
    );
    // Persist: append the client event to the room journal (commit point, best-effort).
    let _ = state.persist_room_event(room_id, &stored);
    state.notify.notify_waiters();

    // Push notifications: fan out to joined members' registered pushers. This is a
    // synchronous, in-memory scan (no I/O) that spawns background tasks for the
    // actual gateway POSTs — see routes/push.rs::dispatch_push for the
    // non-blocking design and the minimal push-rule scope note.
    crate::routes::push::dispatch_push(
        state,
        room_id,
        &event_id,
        &event_type,
        &sender,
        client_event.get("content").unwrap_or(&Value::Null),
    );

    // cluster: publish the delta outside the lock so Zenoh's async runtime can run freely.
    #[cfg(feature = "cluster")]
    publish_delta(state, room_id, delta_bytes).await?;

    Ok((event_id, client_event))
}

// publish_delta:start
//   purpose: Publish a serialised RoomLog delta to the ZenohCrdtSink for `room_id`.
//            Called by insert_pdu after the mutex is released so Zenoh's async I/O
//            does not contend with the rooms lock.
//   input:  state, room_id, bytes — serialised delta from delta_to_bytes
//   output: Result<(), HsError>
//   sideEffects: opens Zenoh sinks lazily (first call per room); publishes to both layouts;
//            best-effort sealed deposit to the relay mailbox key <prefix>/r/<hash>/pdu
// publish_delta:end
#[cfg(feature = "cluster")]
async fn publish_delta(
    state: &Arc<AppState>,
    room_id: &str,
    bytes: Vec<u8>,
) -> Result<(), HsError> {
    let cluster = match &state.cluster {
        Some(c) => c,
        None => return Ok(()), // single-node mode even with feature compiled in
    };

    let key = crate::state::ClusterState::crdt_key();
    // dual_publish writes the old prefix (what an N-1 peer reads) and, behind the
    // default-on release-N flag, the new per-room key too; block_in_place lives inside it.
    cluster
        .dual_publish(room_id, key, bytes.clone())
        .await
        .map_err(HsError::Internal)?;

    // Relay deposit: the same delta, sealed under the room secret, put to
    // <prefix>/r/<hash>/pdu so a star relay can hold it for members it cannot
    // route to (docs/relay-mailbox.md): the relay stores it ACL-gated and replays
    // it to a member's catch-up GET. Best-effort by design — no relay, no route,
    // or an unsealable write must never turn a stored send into a failed one.
    if let Some(secret) = cluster.room_secret(room_id) {
        deposit_to_relay(cluster, room_id, &secret, &bytes).await;
    }

    Ok(())
}

// deposit_to_relay:start
//   purpose: Put one sealed envelope to the relay mailbox key <prefix>/r/<hash>/pdu, for
//            both the timeline delta (key "pdu") and the room STATE delta (key "state"):
//            a state PDU (m.room.member, m.room.name, ...) that never reaches the relay
//            store leaves a member who catches up from the relay with an incomplete
//            room (the join membership PDU missing, exactly the DISC mismatch
//            measured in the win500 window). Sealing is per payload; the envelope
//            carries no room_id and the relay cannot read it. Best-effort: every
//            failure is logged and never turns a stored send into a failed one.
//   input:  cluster, room_id, secret (room secret = sealing key source), payload bytes
//   output: none
//   sideEffects: one Zenoh put per call; appends to the relay store if a relay is up
// deposit_to_relay:end
#[cfg(feature = "cluster")]
pub(crate) async fn deposit_to_relay(
    cluster: &std::sync::Arc<crate::state::ClusterState>,
    room_id: &str,
    secret: &[u8],
    bytes: &[u8],
) {
    let Some(pdu_key) = cluster.selective_pdu_key(room_id) else {
        return;
    };
    static RELAY_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let seq = RELAY_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    match crate::relay::seal(secret, room_id, seq, ts, ts, bytes) {
        Ok(envelope) => {
            let session = cluster.session();
            let si = zenoh::sample::SourceInfo::new(session.id(), seq as u32);
            let put = tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(async move {
                    session
                        .put(&pdu_key, envelope)
                        .source_info(si)
                        .congestion_control(zenoh::qos::CongestionControl::Block)
                        .await
                })
            });
            if let Err(e) = put {
                mrgd_core::wall_eprintln!("[matrix-hs] relay deposit put for {room_id}: {e}");
            }
        }
        Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] relay deposit seal for {room_id}: {e}"),
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::hub_host::HubState;
    use runtime::hub::HubHost;

    fn state_with_cap(cap: usize) -> Arc<AppState> {
        AppState::with_server_name_and_caps("hubtest".to_string(), 0, cap, 0, 0)
    }

    fn seed(state: &Arc<AppState>, room: &str, depth: u64, prev: Vec<String>, body: &str) -> String {
        let pdu = Pdu::signed(
            room.to_string(),
            "@seed:hubtest".to_string(),
            "m.room.message".to_string(),
            format!("{{\"body\":\"{body}\"}}").into_bytes(),
            prev,
            depth,
            1000 + depth,
            &state.signer,
        );
        let id = pdu.event_id.clone();
        state
            .lock_rooms()
            .entry(room.to_string())
            .or_default()
            .add(pdu);
        id
    }

    // test:send_roomlog_survives_watermark_on_empty_log:start
    //   purpose: A room whose log was fully collected (watermark set, nothing
    //            held) must still accept a local send: depth 0 is refused by
    //            RoomLog::add as "already collected", so the event silently
    //            never reaches room_log while the route still answers 200.
    //   input:  AppState with an empty room, collected_depth 50, prod send path.
    //   output: the sent event is in HubState::room_log and its depth is 51.
    // test:send_roomlog_survives_watermark_on_empty_log:end
    #[tokio::test]
    async fn send_roomlog_survives_watermark_on_empty_log() {
        let state = state_with_cap(0);
        let room = "!hub-wm:hubtest";
        state.ensure_room(room);
        {
            let mut rooms = state.lock_rooms();
            rooms.get_mut(room).expect("room").collect_below(50);
        }
        let (id, _) = insert_pdu(
            &state,
            room,
            "@op:hubtest".to_string(),
            "m.reaction".to_string(),
            br#"{"m.relates_to":{"event_id":"$t","key":"ok"}}"#.to_vec(),
            json!({}),
            None,
        )
        .await
        .expect("send");
        let depth = state
            .lock_rooms()
            .get(room)
            .expect("room")
            .delta()
            .pdus
            .iter()
            .find(|p| p.event_id == id)
            .map(|p| p.depth);
        assert_eq!(depth, Some(51), "send must start above the watermark, not at 0");
        let hub = HubState::new(state.clone());
        assert!(
            hub.room_log(room)
                .expect("room log")
                .iter()
                .any(|e| e.event_id == id),
            "the sent event must be visible to room_log readers"
        );
    }

    #[tokio::test]
    async fn send_after_the_deepest_possible_event_does_not_overflow() {
        let state = state_with_cap(0);
        let room = "!hub-deep:hubtest";
        state.ensure_room(room);
        state.lock_rooms().get_mut(room).expect("room").add(crate::substrate::matrix_events::Pdu::new(
            room.to_string(),
            "@u:hubtest".to_string(),
            "m.room.message".to_string(),
            b"{}".to_vec(),
            vec![],
            u64::MAX,
            1,
        ));
        insert_pdu(&state, room, "@op:hubtest".to_string(), "m.reaction".to_string(), b"{}".to_vec(), json!({}), None)
            .await
            .expect("send");
    }

    // test:send_roomlog_chains_from_head_not_ordered_tail:start
    //   purpose: During catch-up the ordered tail lags the deepest held event.
    //            A send must extend the HEAD: chained to the tail it gets a low
    //            depth and the roomlog cap collects it as an old event in the
    //            same send, so neither room_log nor any projection sees it.
    //   input:  cap 5; reachable chain at depths 10..=14; ten deferred events at
    //           depths 100..=109; prod send path.
    //   output: the sent event has depth 110 and survives collect_room_log.
    // test:send_roomlog_chains_from_head_not_ordered_tail:end
    #[tokio::test]
    async fn send_roomlog_chains_from_head_not_ordered_tail() {
        let state = state_with_cap(5);
        let room = "!hub-gap:hubtest";
        state.ensure_room(room);
        let mut prev = Vec::new();
        for d in 10..=14u64 {
            prev = vec![seed(&state, room, d, prev, &format!("m{d}"))];
        }
        for d in 100..=109u64 {
            seed(&state, room, d, vec!["$not-yet-here".to_string()], "deep");
        }
        let (id, _) = insert_pdu(
            &state,
            room,
            "@op:hubtest".to_string(),
            "m.room.message".to_string(),
            br#"{"body":"after-gap"}"#.to_vec(),
            json!({}),
            None,
        )
        .await
        .expect("send");
        let rooms = state.lock_rooms();
        let log = rooms.get(room).expect("room");
        let depth = log
            .delta()
            .pdus
            .iter()
            .find(|p| p.event_id == id)
            .map(|p| p.depth);
        assert_eq!(depth, Some(110), "depth must extend the head (109), not the ordered tail (14)");
        assert!(
            log.contains_event_id(&id),
            "the send must not be collected as an old event in the same turn"
        );
    }
}
