// START_AI_HEADER
// MODULE: src/catchup.rs
// PURPOSE: Cluster catch-up: the history/state queryables that serve peers, the
//          catch-up pass that asks peers, the startup mesh wait and Full pass, and
//          the mid-life re-query loop. Moved out of the bin target so lib tests can
//          drive the same code the binary runs.
// PUBLIC_API: catchup_pass, room_fingerprints, merge_catchup_delta, merge_state_catchup,
//             serve_queryables, QueryableGuard, CatchupConfig, wait_for_mesh,
//             startup_pass, spawn_requery_loop, RequeryLoop
// END_AI_HEADER

use crate::persist::compact_room_pdumeta;
use crate::state::ClusterState;
use crate::substrate::matrix_events::{delta_from_bytes, delta_to_bytes};
use crate::AppState;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

    // room_fingerprints:start
    //   purpose: Snapshot how much each room holds right now — events in its RoomLog,
    //            state events, timeline entries. A room whose triple moved since the
    //            previous completed pass is the only kind worth asking a peer about.
    //   input:  state
    //   output: (room_id, RoomFingerprint) for every room this node knows, from any of
    //            the three collections (a room may exist in state or timeline only)
    //   sideEffects: takes the three locks briefly, in order, and clones room ids
    // room_fingerprints:end
    pub fn room_fingerprints(
        state: &std::sync::Arc<AppState>,
    ) -> Vec<(String, crate::requery_backoff::RoomFingerprint)> {
        use crate::requery_backoff::RoomFingerprint;
        let events: std::collections::HashMap<String, usize> = state
            .rooms
            .lock()
            .map(|m| m.iter().map(|(k, l)| (k.clone(), l.len())).collect())
            .unwrap_or_default();
        let st: std::collections::HashMap<String, usize> = state
            .room_state
            .lock()
            .map(|m| m.iter().map(|(k, v)| (k.clone(), v.len())).collect())
            .unwrap_or_default();
        let tl: std::collections::HashMap<String, usize> = state
            .room_timeline
            .lock()
            .map(|m| m.iter().map(|(k, v)| (k.clone(), v.len())).collect())
            .unwrap_or_default();
        let mut out: Vec<(String, RoomFingerprint)> = Vec::new();
        for (room, ev) in &events {
            out.push((
                room.clone(),
                RoomFingerprint {
                    events: *ev,
                    state: st.get(room).copied().unwrap_or(0),
                    timeline: tl.get(room).copied().unwrap_or(0),
                },
            ));
        }
        for (room, n) in &st {
            if !events.contains_key(room) {
                out.push((
                    room.clone(),
                    RoomFingerprint {
                        events: 0,
                        state: *n,
                        timeline: tl.get(room).copied().unwrap_or(0),
                    },
                ));
            }
        }
        for (room, n) in &tl {
            if !events.contains_key(room) && !st.contains_key(room) {
                out.push((
                    room.clone(),
                    RoomFingerprint { events: 0, state: 0, timeline: *n },
                ));
            }
        }
        out
    }

// catchup_pass:start
//   purpose: One full catch-up round. Asks every peer for every room it has, over
//            both channels ("<prefix>/*/history" and "<prefix>/*/state"), and merges
//            whatever comes back. Each reply carries its room_id in its own key, so
//            a room this node has never heard of identifies itself.
//
//            Idempotent, which is what makes it safe to repeat on a live node:
//            merge_catchup_delta only appends PDUs absent from the RoomLog, so a
//            second pass adds nothing to a retention-capped timeline, and
//            merge_state_catchup resolves by LWW, so a state event that does not win
//            is skipped. Repeat cost is bandwidth, not duplicate events.
//
//   input:  state; session — Zenoh session to query over; prefix — cluster key
//           prefix; data_dir — persistence directory or None; timeout — per-receive
//           budget; label — how this pass names itself in log lines
//   output: the set of room_ids that answered. A room answering does not mean it
//           changed — a pass over already-converged rooms returns them all and
//           merges nothing.
//   sideEffects: two Zenoh queries; mutates RoomLogs, room_timeline and room_state;
//                may append to journals; logs per-room merge results
// catchup_pass:end
#[cfg(feature = "cluster")]
pub async fn catchup_pass(
    state: &Arc<AppState>,
    session: &zenoh::Session,
    prefix: &str,
    data_dir: Option<&std::path::Path>,
    timeout: Duration,
    label: &str,
    stats: &mut crate::requery_backoff::CatchupStats,
    scope: &crate::requery_backoff::PassScope,
) -> std::collections::HashSet<String> {
    let mut converged: std::collections::HashSet<String> = std::collections::HashSet::new();
    let label = format!("{label} [{}]", scope.label());

    // sweep-alloc: one measurement window == exactly one catchup_pass (one sweep cycle).
    crate::sweep_alloc::reset();

    // History.
    let hist_keys = crate::requery_backoff::query_keys(prefix, "history", scope);
    for hist_key in &hist_keys {
    crate::sweep_alloc::add(crate::sweep_alloc::Site::CatchupQueries, 1);
    match session.get(hist_key).timeout(timeout).await {
        Ok(replies) => {
            while let Ok(Ok(reply)) = tokio::time::timeout(timeout, replies.recv_async()).await {
                let sample = match reply.result() {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("[matrix-hs] {label}: reply error: {e}");
                        continue;
                    }
                };
                let reply_key = sample.key_expr().as_str().to_string();
                crate::sweep_alloc::add(
                    crate::sweep_alloc::Site::ReplyKeyString,
                    reply_key.len() as u64,
                );
                crate::sweep_alloc::count_reply();
                let Some(room_id) = ClusterState::room_from_key(&reply_key, prefix, "history")
                else {
                    eprintln!("[matrix-hs] {label}: unexpected reply key {reply_key}");
                    continue;
                };
                let bytes = sample.payload().to_bytes();
                crate::sweep_alloc::add(
                    crate::sweep_alloc::Site::PayloadBytes,
                    bytes.len() as u64,
                );
                // A reply we cannot parse is dropped rather than trusted: this is a
                // peer's payload, and delta_from_bytes runs before any signature is
                // checked. The empty-room sentinel (4 zero bytes) parses fine and
                // falls out at the is_empty() check below.
                let Some(delta) = delta_from_bytes(&bytes) else {
                    eprintln!(
                        "[matrix-hs] {label}: malformed delta on {reply_key} ({} bytes), skipped",
                        bytes.len()
                    );
                    continue;
                };
                if delta.pdus.is_empty() {
                    continue;
                }
                // May be a room this node has never heard of: merge_catchup_delta
                // creates the RoomLog and room state for it.
                merge_catchup_delta(state, &room_id, &delta, data_dir, stats);
                crate::sweep_alloc::add(
                    crate::sweep_alloc::Site::ConvergedRoomId,
                    room_id.len() as u64,
                );
                crate::sweep_alloc::count_room();
                converged.insert(room_id.to_string());
            }
        }
        Err(e) => eprintln!("[matrix-hs] {label}: GET {hist_key}: {e}"),
    }
    }

    // State (Phase 1 P1.1).
    let state_keys = crate::requery_backoff::query_keys(prefix, "state", scope);
    for state_key in &state_keys {
    crate::sweep_alloc::add(crate::sweep_alloc::Site::CatchupQueries, 1);
    match session.get(state_key).timeout(timeout).await {
        Ok(replies) => {
            while let Ok(Ok(reply)) = tokio::time::timeout(timeout, replies.recv_async()).await {
                let sample = match reply.result() {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!("[matrix-hs] {label} (state): reply error: {e}");
                        continue;
                    }
                };
                let reply_key = sample.key_expr().as_str().to_string();
                crate::sweep_alloc::add(
                    crate::sweep_alloc::Site::ReplyKeyString,
                    reply_key.len() as u64,
                );
                crate::sweep_alloc::count_reply();
                let Some(room_id) = ClusterState::room_from_key(&reply_key, prefix, "state") else {
                    eprintln!("[matrix-hs] {label} (state): unexpected reply key {reply_key}");
                    continue;
                };
                let bytes = sample.payload().to_bytes();
                crate::sweep_alloc::add(
                    crate::sweep_alloc::Site::PayloadBytes,
                    bytes.len() as u64,
                );
                if bytes.is_empty() {
                    continue;
                }
                match serde_json::from_slice::<crate::routes::room_state::StateCatchupMsg>(&bytes) {
                    Ok(msg) => {
                        merge_state_catchup(state, &room_id, msg);
                        crate::sweep_alloc::add(
                    crate::sweep_alloc::Site::ConvergedRoomId,
                    room_id.len() as u64,
                );
                crate::sweep_alloc::count_room();
                converged.insert(room_id.to_string());
                    }
                    Err(e) => {
                        eprintln!("[matrix-hs] {label} (state): parse for {room_id}: {e}")
                    }
                }
            }
        }
        Err(e) => eprintln!("[matrix-hs] {label} (state): GET {state_key}: {e}"),
    }
    }

    eprintln!("{}", crate::sweep_alloc::format_summary(&label));
    converged
}

// merge_catchup_delta:start
//   purpose: Merge a RoomLogDelta received from a history catch-up query into the
//            local AppState: updates the RoomLog, room_timeline, and (if persistence
//            is enabled) appends new events to the on-disk journal.
//            Only events with event_ids not already in room_timeline are added.
//            Idempotent: calling with the same delta twice is a no-op.
//            P1.1 internal-task: this is a network receive path (a peer's history queryable
//            reply) so the merge uses apply_delta_verified, not apply_delta — every
//            PDU must carry a valid signature from a known signer_node with matching
//            sender-domain binding, or it is rejected and excluded from both the
//            RoomLog AND room_timeline/persistence (a rejected PDU must never surface
//            to clients even via the catch-up path).
//            internal-task: also persists the pdumeta.jsonl sidecar (sig/signer_node/prev_events/
//            depth) for each merged PDU, and keeps it compacted alongside the client-event
//            journal, so a LATER restart of this node replays these catch-up PDUs as
//            verifiable rather than falling back to an unsigned synthetic Pdu.
//   input:  state    — Arc<AppState>;
//           room_id  — the room these PDUs belong to;
//           delta    — RoomLogDelta received from a peer history queryable;
//           data_dir — optional data directory for persistence (None = no-op persist)
//   output: none (errors printed to stderr)
//   sideEffects: mutates state.rooms (verified), room_timeline; may append to room
//                journal + pdumeta sidecar; logs rejected count (observ if enabled,
//                else eprintln)
// merge_catchup_delta:end
#[cfg(feature = "cluster")]
pub fn merge_catchup_delta(
    state: &std::sync::Arc<AppState>,
    room_id: &str,
    delta: &crate::substrate::matrix_events::RoomLogDelta,
    data_dir: Option<&std::path::Path>,
    stats: &mut crate::requery_backoff::CatchupStats,
) {
    use std::sync::atomic::Ordering;

    // Ensure room structures exist.
    state.ensure_room_state(room_id);

    // Candidates first: the PDUs of this delta that the local log does not hold YET.
    // Membership is answered by the log's own grow-only map (O(1)), so the steady-state
    // sweep — where the peer re-sends what we already have — allocates nothing at all here,
    // and `known_ids` below is never even consulted.
    let candidates: Vec<&crate::substrate::matrix_events::Pdu> = {
        state
            .lock_rooms()
            .get(room_id)
            .map(|log| {
                delta
                    .pdus
                    .iter()
                    .filter(|p| !log.contains_event_id(&p.event_id))
                    .collect()
            })
            .unwrap_or_else(|| delta.pdus.iter().collect())
    };
    crate::sweep_alloc::add(
        crate::sweep_alloc::Site::CandidateRefs,
        (candidates.len() * std::mem::size_of::<&crate::substrate::matrix_events::Pdu>()) as u64,
    );

    // known_ids is only needed for candidates, so build it lazily and only then.
    let mut known_ids_built: Option<std::collections::HashSet<String>> = None;

    // Merge PDUs into RoomLog (verified — P1.1 internal-task) and collect the new, ACCEPTED ones
    // (not previously known AND actually present in the log after verification — a
    // rejected PDU must never surface to room_timeline/persistence).
    let (new_pdus, rejected): (Vec<&crate::substrate::matrix_events::Pdu>, usize) = {
        let rejected_count = {
            let mut rooms = state.lock_rooms();
            let log = rooms.entry(room_id.to_string()).or_default();
            let (_accepted, rejected) = log.apply_delta_verified(delta, &state.key_store);
            rejected
        };

        // Re-check presence AFTER verification: a PDU that failed signature/sender-binding
        // is in neither the log nor the timeline and must not surface.
        let new_pdus: Vec<&crate::substrate::matrix_events::Pdu> = {
            let r = state.lock_rooms();
            {
                let present: Vec<&crate::substrate::matrix_events::Pdu> = candidates
                    .iter()
                    .copied()
                    .filter(|p| {
                        r.get(room_id)
                            .map(|log| log.contains_event_id(&p.event_id))
                            .unwrap_or(false)
                    })
                    .collect();
                if present.is_empty() {
                    present
                } else {
                    // Only now is the timeline-side id set worth building: it exists to keep
                    // an event that the timeline already holds out of the timeline again.
                    let known: std::collections::HashSet<String> = match state.room_timeline.lock() {
                        Ok(rt) => rt
                            .get(room_id)
                            .map(|v| {
                                v.iter()
                                    .filter_map(|(_, ev)| {
                                        ev.get("event_id")
                                            .and_then(|id| id.as_str())
                                            .map(|s| s.to_string())
                                    })
                                    .collect()
                            })
                            .unwrap_or_default(),
                        Err(e) => {
                            eprintln!("[matrix-hs] catch-up merge: timeline lock (known): {e}");
                            return;
                        }
                    };
                    crate::sweep_alloc::add_str_set(
                        crate::sweep_alloc::Site::KnownIds,
                        known.len() as u64,
                        known.iter().map(|s| s.len() as u64).sum::<u64>(),
                    );
                    known_ids_built = Some(known);
                    let known = known_ids_built.as_ref().expect("just built");
                    present
                        .into_iter()
                        .filter(|p| !known.contains(&p.event_id))
                        .collect()
                }
            }
        };
        (new_pdus, rejected_count)
    };
    stats.rejected += rejected;
    stats.applied += new_pdus.len();

    if rejected > 0 {
        if crate::substrate::observ::enabled() {
            crate::substrate::observ::emit(
                "pdu.verify_reject",
                &[
                    ("room_id", room_id),
                    ("path", "catchup"),
                    ("rejected", &rejected.to_string()),
                ],
            );
        } else {
            eprintln!(
                "[matrix-hs] catch-up merge room={room_id}: rejected={rejected} PDU(s) \
                 failed signature/sender-binding verification"
            );
        }
    }

    if new_pdus.is_empty() {
        return;
    }

    // Add new PDUs to room_timeline and optionally persist them.
    let mut rt = match state.room_timeline.lock() {
        Ok(g) => g,
        Err(e) => {
            eprintln!("[matrix-hs] catch-up merge: timeline lock (write): {e}");
            return;
        }
    };
    let timeline_vec = rt.entry(room_id.to_string()).or_default();

    // Redactions are recorded after this lock is dropped — read paths take
    // room_timeline then redactions, so taking them the other way round here could
    // deadlock.
    let mut arrived_redactions: Vec<(String, serde_json::Value)> = Vec::new();

    for pdu in &new_pdus {
        let pos = state.stream_pos.fetch_add(1, Ordering::SeqCst);
        crate::sweep_alloc::add(
            crate::sweep_alloc::Site::JsonContentParse,
            pdu.content.len() as u64,
        );
        let content_val: serde_json::Value =
            serde_json::from_slice(&pdu.content).unwrap_or_else(|_| serde_json::json!({}));
        let mut ev = serde_json::json!({
            "event_id":         pdu.event_id,
            "type":             pdu.kind,
            "sender":           pdu.sender,
            "room_id":          pdu.room_id,
            "origin_server_ts": pdu.ts,
            "content":          content_val
        });
        // A caught-up redaction names its target in content; lift it and remember it.
        if let Some(target) = AppState::redaction_target(&mut ev) {
            arrived_redactions.push((target, ev.clone()));
        }
        // Persist new event to journal (best-effort).
        state.persist_room_event(room_id, &ev);
        // internal-task: persist the signed-PDU meta sidecar for this catch-up PDU too, so a
        // later restart of THIS node replays it as verifiable rather than falling back
        // to an unsigned synthetic Pdu.
        state.persist_room_pdu_meta(
            room_id,
            &pdu.event_id,
            &pdu.sig,
            &pdu.signer_node,
            &pdu.prev_events,
            pdu.depth,
            &pdu.content,
        );
        timeline_vec.push((pos, ev));
    }

    // Phase 1 GC: apply retention cap to the batch just appended.
    let cap = state.timeline_max_events;
    if cap > 0 && timeline_vec.len() > cap {
        timeline_vec.drain(0..timeline_vec.len() - cap);
    }

    // Notify any waiters (long-poll sync).
    state.notify.notify_waiters();

    // If we added events, compact the room journal so the newly-merged events
    // are deduplicated on disk immediately.
    if let Some(dir) = data_dir {
        let events: Vec<serde_json::Value> =
            timeline_vec.iter().map(|(_, ev)| ev.clone()).collect();
        // Journal length at the moment of the snapshot (timeline lock still held:
        // a local send inserts into the timeline BEFORE it journals, so any event
        // missing from `events` journals past this offset). compact_room_at keeps
        // everything past it.
        let snapshot_len = crate::persist::journal_len(dir, room_id);
        drop(rt); // release lock before compact_room
        crate::persist::compact_room_at(dir, room_id, &events, snapshot_len);
        // internal-task: keep the pdumeta sidecar in sync with the compacted timeline.
        let ids_kept: std::collections::HashSet<String> = events
            .iter()
            .filter_map(|ev| {
                ev.get("event_id")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
            })
            .collect();
        compact_room_pdumeta(dir, room_id, &ids_kept);
    } else {
        drop(rt);
    }

    // Phase 1 GC: cap the RoomLog after a catch-up merge too — a node that has been
    // away can otherwise pull back far more history than its cap allows.
    state.collect_room_log(room_id);

    // Timeline lock released — safe to take the redactions lock now.
    for (target, redaction_ev) in arrived_redactions {
        if let Err(e) = state.mark_redacted(&target, redaction_ev) {
            eprintln!("[matrix-hs] caught-up redaction of {target}: {e}");
        }
    }
}

// merge_state_catchup:start
//   purpose: Merge state events received from a state catch-up query into the
//            local AppState via apply_remote_state_event (LWW convergence).
//            Phase 1 P1.1: network receive path for late-joining/offline nodes
//            to recover current state of rooms missed while disconnected.
//   input:  state — Arc<AppState>; room_id — room id; msg — StateCatchupMsg
//   output: none (errors printed to stderr)
//   sideEffects: mutates room_state (via apply_remote_state_event); logs counts
// merge_state_catchup:end
#[cfg(feature = "cluster")]
pub fn merge_state_catchup(
    state: &std::sync::Arc<AppState>,
    room_id: &str,
    msg: crate::routes::room_state::StateCatchupMsg,
) {
    let mut applied = 0usize;
    let mut skipped = 0usize;

    for ev in msg.into_events() {
        match state.apply_remote_state_event(ev) {
            Ok(true) => applied += 1,
            Ok(false) => skipped += 1,
            Err(e) => eprintln!("[matrix-hs] state catch-up error for {room_id}: {e}"),
        }
    }

    if applied > 0 || skipped > 0 {
        eprintln!("[matrix-hs] state catch-up for {room_id}: applied {applied}, skipped {skipped}");
    }
}

// serve_queryables:start
//   purpose: Declare the two catch-up queryables that serve peers:
//              "<prefix>/*/history" -> a room's RoomLog delta (binary, same wire
//                                      format as CRDT delta pub/sub)
//              "<prefix>/*/state"   -> its current state as a StateCatchupMsg
//            ONE queryable each, wildcard over the room segment, answering from
//            whatever this node knows AT QUERY TIME. Declared allowed_origin(Remote)
//            so a shared session never answers this node's own catch-up queries.
//   output: QueryableGuard holding both queryables and their serving tasks; dropping
//           it undeclares them and aborts the tasks. The Option is the first declare
//           error; the guard then holds whatever was declared before it.
// serve_queryables:end
pub async fn serve_queryables(
    state: &Arc<AppState>,
    session: &zenoh::Session,
    prefix: &str,
) -> (QueryableGuard, Option<String>) {
    let qsession = session;
    let prefix = prefix.to_string();
    let mut guard = QueryableGuard { held: Vec::new(), tasks: Vec::new() };

    // History queryable.
    {
        let hist_wild = format!("{prefix}/*/history");
        let qable = match qsession
            .clone()
            .declare_queryable(&hist_wild)
            .allowed_origin(zenoh::sample::Locality::Remote)
            .await
        {
            Ok(q) => q,
            Err(e) => {
                return (guard, Some(format!("declare_queryable({hist_wild}): {e}")));
            }
        };
        let handler = qable.handler().clone();
        let state_clone = state.clone();
        let prefix_clone = prefix.clone();
        let qable_task = tokio::spawn(async move {
            while let Ok(query) = handler.recv_async().await {
                let known: Vec<String> = state_clone.lock_rooms().keys().cloned().collect();
                let wanted = ClusterState::rooms_for_query(
                    query.key_expr().as_str(),
                    &prefix_clone,
                    "history",
                    known,
                );
                for room_id in wanted {
                    let delta_bytes: Vec<u8> = state_clone
                        .lock_rooms()
                        .get(&room_id)
                        .map(|log| delta_to_bytes(&log.delta_signed()))
                        .unwrap_or_default();
                    // A known room with no events still replies, with an empty
                    // delta (0 PDUs = 4 zero bytes).
                    let payload = if delta_bytes.is_empty() {
                        vec![0u8; 4]
                    } else {
                        delta_bytes
                    };
                    let reply_key = format!(
                        "{prefix_clone}/{}/history",
                        crate::substrate::keyexpr::encode_segment(&room_id)
                    );
                    let _ = query.reply(&reply_key, payload).await;
                }
            }
        });
        guard.held.push(Box::new(qable));
        guard.tasks.push(qable_task);
    }

    // State queryable (Phase 1 P1.1).
    {
        let state_wild = format!("{prefix}/*/state");
        let qable_state = match qsession
            .clone()
            .declare_queryable(&state_wild)
            .allowed_origin(zenoh::sample::Locality::Remote)
            .await
        {
            Ok(q) => q,
            Err(e) => {
                return (guard, Some(format!("declare_queryable({state_wild}): {e}")));
            }
        };
        let handler_state = qable_state.handler().clone();
        let state_clone = state.clone();
        let prefix_clone = prefix.clone();
        let qable_state_task = tokio::spawn(async move {
            while let Ok(query) = handler_state.recv_async().await {
                let known: Vec<String> = match state_clone.room_state.lock() {
                    Ok(rs) => rs.keys().cloned().collect(),
                    Err(e) => {
                        eprintln!("[matrix-hs] state queryable: room_state lock: {e}");
                        continue;
                    }
                };
                let wanted = ClusterState::rooms_for_query(
                    query.key_expr().as_str(),
                    &prefix_clone,
                    "state",
                    known,
                );
                for room_id in wanted {
                    let state_bytes: Vec<u8> = match state_clone.room_state.lock() {
                        Ok(rs) => match rs.get(&room_id) {
                            Some(events) => {
                                let msg: crate::routes::room_state::StateCatchupMsg =
                                    events.into();
                                serde_json::to_vec(&msg).unwrap_or_default()
                            }
                            None => Vec::new(),
                        },
                        Err(e) => {
                            eprintln!("[matrix-hs] state queryable: room_state lock: {e}");
                            continue;
                        }
                    };
                    let reply_key = format!(
                        "{prefix_clone}/{}/state",
                        crate::substrate::keyexpr::encode_segment(&room_id)
                    );
                    let _ = query.reply(&reply_key, state_bytes).await;
                }
            }
        });
        guard.held.push(Box::new(qable_state));
        guard.tasks.push(qable_state_task);
    }

    (guard, None)
}

// QueryableGuard:start
//   purpose: Keeps the catch-up queryables and their serving tasks alive. Dropping it
//            aborts the tasks and undeclares the queryables.
// QueryableGuard:end
pub struct QueryableGuard {
    held: Vec<Box<dyn std::any::Any + Send>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for QueryableGuard {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
        self.held.clear();
    }
}

// CatchupConfig:start
//   purpose: Timing knobs of the startup wait and the re-query loop.
//   fields: peer_wait / key_wait — startup deadlines (peer_wait 0 disables the wait);
//           interval — period of the clock-driven wildcard pass (0 = clock off);
//           settle — ceiling on waiting for a new peer's key; poll — loop tick;
//           timeout — per-receive budget of a pass.
// CatchupConfig:end
#[derive(Clone, Copy, Debug)]
pub struct CatchupConfig {
    pub peer_wait: Duration,
    pub key_wait: Duration,
    pub interval: Duration,
    pub settle: Duration,
    pub poll: Duration,
    pub timeout: Duration,
}

impl CatchupConfig {
    // Reads MATRIX_HS_CATCHUP_PEER_WAIT_MS (3000), MATRIX_HS_CATCHUP_KEY_WAIT_MS (12000),
    // MATRIX_HS_CATCHUP_INTERVAL_SECS (300), MATRIX_HS_CATCHUP_SETTLE_MS (6000).
    // poll is 5 s and timeout 2 s.
    pub fn from_env() -> Self {
        let peer_wait_ms = std::env::var("MATRIX_HS_CATCHUP_PEER_WAIT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(3000);
        let key_wait_ms = std::env::var("MATRIX_HS_CATCHUP_KEY_WAIT_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(12000);
        let backstop_secs = std::env::var("MATRIX_HS_CATCHUP_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(300);
        let settle_ms = std::env::var("MATRIX_HS_CATCHUP_SETTLE_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(6000);
        CatchupConfig {
            peer_wait: Duration::from_millis(peer_wait_ms),
            key_wait: Duration::from_millis(key_wait_ms),
            interval: Duration::from_secs(backstop_secs),
            settle: Duration::from_millis(settle_ms),
            poll: Duration::from_secs(5),
            timeout: Duration::from_secs(2),
        }
    }
}


// wait_for_mesh:start
//   purpose: Startup wait before the first catch-up pass; returns when a peer and a
//            peer signing key are present, or a deadline passes (logged).
//   input:  explicit_connect — true when MATRIX_HS_ZENOH_CONNECT names a peer by
//           configuration, which lengthens the no-peer deadline.
// wait_for_mesh:end
pub async fn wait_for_mesh(
    state: &Arc<AppState>,
    catchup_session: &zenoh::Session,
    server_name: &str,
    cfg: &CatchupConfig,
    explicit_connect: bool,
) {
    let peer_wait_ms = cfg.peer_wait.as_millis() as u64;
    let key_wait_ms = cfg.key_wait.as_millis() as u64;
    // Peer discovery is asynchronous, and catch-up is the one thing that cannot
    // simply be retried later — it runs once, at startup. On a cold start the
    // session normally has no peers for the first moment, so a GET issued right
    // away matches no queryable anywhere and comes back empty: catch-up would
    // report success having converged nothing. Wait for the mesh before asking.
    //
    // Two things must be true before asking, not one:
    //   a) a peer is connected, otherwise the GET matches nothing;
    //   b) we hold that peer's signing key, because caught-up PDUs are verified
    //      against key_store (apply_delta_verified). The key is announced over
    //      the same mesh and lands asynchronously — query before it arrives and
    //      catch-up recovers the ROOM but rejects every EVENT in it, which reads
    //      in the log as a forgery warning rather than as a race.
    //
    // The two conditions get different deadlines, because they fail differently.
    //   - No peer at all is the ordinary single-node case. Notice it quickly and
    //     stop waiting: there is nothing to catch up from.
    //     (MATRIX_HS_CATCHUP_PEER_WAIT_MS, default 3 s; 0 disables the wait.)
    //   - A peer whose key has not arrived yet is a slow start, not an absence.
    //     Key announcements re-publish on a 5 s interval and we joined after the
    //     peer's first publish, so this legitimately takes longer than one tick;
    //     anything under ~10 s would time out every time.
    //     (MATRIX_HS_CATCHUP_KEY_WAIT_MS, default 12 s.)
    // An explicit CONNECT means a peer exists by configuration: a link that comes
    // up after 3 s is a slow link, and starting empty makes join answer 404 until
    // the background pass. Wait for it as long as for the key.
    let no_peer_wait_ms = crate::requery_backoff::startup_no_peer_deadline_ms(
        explicit_connect,
        peer_wait_ms,
        key_wait_ms,
    );
    if peer_wait_ms > 0 {
        let started = tokio::time::Instant::now();
        let mut peers_seen = false;
        loop {
            if !peers_seen && catchup_session.info().peers_zid().await.count() > 0 {
                peers_seen = true;
            }
            // Any node_id other than our own means a peer key has landed.
            let have_peer_key = state
                .key_store
                .snapshot()
                .keys()
                .any(|k| k.as_str() != server_name);
            if peers_seen && have_peer_key {
                // Connected and trusted; give queryable declarations a moment to
                // propagate before querying them.
                tokio::time::sleep(Duration::from_millis(200)).await;
                break;
            }
            let waited = started.elapsed().as_millis() as u64;
            if !peers_seen && waited >= no_peer_wait_ms {
                println!(
                    "cluster mode: no Zenoh peers after {no_peer_wait_ms} ms — \
                     nothing to catch up from"
                );
                break;
            }
            if peers_seen && waited >= key_wait_ms {
                println!(
                    "cluster mode: peers found but no peer signing key after \
                     {key_wait_ms} ms — history catch-up will reject their events"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

// startup_pass:start
//   purpose: Wait for the mesh, then one Full catch-up pass. The caller marks
//            catch-up done (startup gate) afterwards.
// startup_pass:end
pub async fn startup_pass(
    state: &Arc<AppState>,
    catchup_session: &zenoh::Session,
    prefix: &str,
    data_dir: Option<&Path>,
    server_name: &str,
    cfg: &CatchupConfig,
    explicit_connect: bool,
) -> std::collections::HashSet<String> {
    wait_for_mesh(state, catchup_session, server_name, cfg, explicit_connect).await;

    let mut startup_stats = crate::requery_backoff::CatchupStats::default();
    let converged = catchup_pass(
        state,
        catchup_session,
        prefix,
        data_dir,
        cfg.timeout,
        "startup catch-up",
        &mut startup_stats,
    // Startup asks for everything on purpose: it is the one moment where
    // the set of rooms is genuinely unknown to us, and it runs once.
    &crate::requery_backoff::PassScope::Full,
    )
    .await;
    if !converged.is_empty() {
        println!(
            "cluster mode: catch-up complete for {} rooms",
            converged.len()
        );
    }
    converged
}

// RequeryLoop:start
//   purpose: Handle on the background re-query task. abort() stops the loop;
//            dropping the handle detaches it (the task keeps running).
// RequeryLoop:end
pub struct RequeryLoop {
    handle: tokio::task::JoinHandle<()>,
}

impl RequeryLoop {
    pub fn abort(&self) {
        self.handle.abort();
    }
    pub fn is_finished(&self) -> bool {
        self.handle.is_finished()
    }
}

// spawn_requery_loop:start
//   purpose: Mid-life re-query loop.
//   ── Mid-life re-query ─────────────────────────────────────────────────
//   Everything above happens once, at startup. A node that is already UP
//   when a partition heals has no reason to ask again: it resumes seeing
//   The pass is level-triggered on two things, both of them still here:
//   - when the peer set GROWS, because a peer (re)appearing is what a
//   healed partition looks like from this side. That pass is a wildcard: a
//   peer we did not know of can be holding rooms we never heard of;
//   - and on a slow timer, because a link can drop samples without the
//   transport ever going away, and no peer event fires. That pass asks
//   only the rooms whose fingerprint moved, and asks nothing at all when
//   none of them did.
//   - and every MATRIX_HS_CATCHUP_INTERVAL_SECS (default 300 s) a wildcard
//   fires on the clock, whatever the dirty set says and whether or not any
//   pass ran in between. That clock is the fix for the order of events the
//   two triggers above both miss: the startup pass runs before the peer's
//   handshake lands, so the peer is already in the loop's baseline (no
//   `peer_grew`), and a node with no local write has no dirty room (no
//   targeted pass) — the node then never discovers a room that has been on
//   the peer all along. A counter of executed passes cannot cover that; a
//   clock advances on its own. The pass is cheap (an idle wildcard answered
//   rooms=0 replies=0 in the run log), which is what buys the trade.
//   Repeating is safe because a pass is idempotent — see catchup_pass.
// spawn_requery_loop:end
pub fn spawn_requery_loop(
    state: Arc<AppState>,
    session: zenoh::Session,
    prefix: String,
    data_dir: Option<PathBuf>,
    server_name: String,
    cfg: CatchupConfig,
) -> RequeryLoop {
    let state_bg = state;
    let session_bg = session;
    let prefix_bg = prefix;
    let dir_bg = data_dir;
    let backstop_secs = cfg.interval.as_secs();
    let settle_ms = cfg.settle.as_millis() as u64;
    let poll = cfg.poll;
    let catchup_timeout = cfg.timeout;
    let server_name_bg = server_name;
    let bg_task = tokio::spawn(async move {
        let mut seen_peers: std::collections::HashSet<_> =
            session_bg.info().peers_zid().await.collect();
    // Re-query backoff: a peer whose PDUs are systematically rejected
    // (TOFU key mismatch, bad signature) must not cost a full-history
    // re-query every MATRIX_HS_CATCHUP_INTERVAL_SECS forever.
    let mut backoff =
crate::requery_backoff::RequeryBackoff::new(backstop_secs);
    let mut stats = crate::requery_backoff::CatchupStats::default();
    // Explicit-room passes. The scope is decided on EVERY poll, not only when a
    // timer happened to fire: "ask nothing" is one of the three answers, and it
    // has to be reachable to exist. The planner owns the clocks, so their
    // arithmetic is a unit test rather than a thing to read and hope.
    let mut dirty_tracker = crate::requery_backoff::DirtyTracker::default();
    // Baseline before the first poll: the startup pass has just filled the
    // state, so without this every room would look dirty on the first poll.
    let _ = dirty_tracker.update(room_fingerprints(&state_bg));
    // The clock that owns the periodic full pass. Zero switches it off: a node then
    // asks for everything only when a peer appears. It used to be
    // `if backstop_secs == 0 { CATCHUP_FULL_MIN_INTERVAL_SECS }`, i.e. asking for 0
    // kept a 300 s timer running — the setting could not express "off", and the
    // timer was the one thing that could still find a room the startup pass missed.
    let full_interval = Duration::from_secs(backstop_secs);
    let mut planner = crate::requery_backoff::PassPlanner::new(full_interval);
    loop {
tokio::time::sleep(poll).await;

let peers: std::collections::HashSet<_> =
    session_bg.info().peers_zid().await.collect();
let grew = peers.difference(&seen_peers).next().is_some();
seen_peers = peers;

// Sampled every poll, because "moved since the last completed pass" is
// the question — not "moved since the last poll".
let dirty = dirty_tracker.update(room_fingerprints(&state_bg));
let plan = planner.plan(crate::requery_backoff::PollTick {
    poll,
    peer_grew: grew,
    backstop_delay: Duration::from_secs(backoff.delay_secs()),
    dirty: &dirty,
});

let label = if grew {
    "re-query (peer appeared)"
} else {
    "re-query (periodic)"
};

if !plan.execute {
    // Nothing moved and no discovery pass is due: issue no query at all.
    // The line prints once per interval, marked [skip], so a report can
    // tell "asked nothing" from "asked and got nothing".
    if plan.report_skip {
        // reset_and_format, not format_summary: the counters still hold the
        // last executed pass, and a [skip] line that prints them describes a
        // pass that never happened.
        eprintln!(
            "{}",
            crate::sweep_alloc::reset_and_format(&format!("{label} [skip]"))
        );
        planner.note_reported();
    }
    continue;
}

if grew && settle_ms > 0 {
    // A peer that just appeared may not have announced its
    // signing key yet (5 s republish interval). Querying before
    // it does would reject every PDU it sends back.
    // Wait for the key, not for the clock: settle_ms is a ceiling. If a
    // peer key is already held (re-appearing peer) only the short pause for
    // queryable declarations remains.
    let t0 = tokio::time::Instant::now();
    loop {
        let have_peer_key = state_bg
            .key_store
            .snapshot()
            .keys()
            .any(|k| k.as_str() != server_name_bg.as_str());
        if have_peer_key || t0.elapsed().as_millis() as u64 >= settle_ms {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
}

stats.reset();
let converged = catchup_pass(
    &state_bg,
    &session_bg,
    &prefix_bg,
    dir_bg.as_deref(),
    catchup_timeout,
    label,
    &mut stats,
    &plan.scope,
)
.await;
backoff.note_pass(stats);
planner.note_executed(plan.full_due);
// Re-baseline: the pass just changed what we hold, so "moved since the
// last pass" must be measured against what the pass left behind. Without
// this, every room looks dirty right after a full pass.
let _ = dirty_tracker.update(room_fingerprints(&state_bg));
if backoff.delay_secs() > backstop_secs {
    println!(
        "cluster mode: {label}: systematic reject, next re-query in {} s",
        backoff.delay_secs()
    );
}
if !converged.is_empty() {
    println!(
        "cluster mode: {label}: {} room(s) answered",
        converged.len()
    );
}
    }
    });
    RequeryLoop { handle: bg_task }
}
