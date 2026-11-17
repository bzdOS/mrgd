use crate::cluster_env;
use mrgd::persist::compact_room_pdumeta;
use mrgd::state::ClusterState;
use mrgd::substrate::matrix_events::delta_from_bytes;
use mrgd::AppState;
use std::sync::Arc;
use std::time::Duration;

// open_cluster_session:start
//   purpose: Open a sibling Zenoh session using the same MATRIX_HS_ZENOH_CONNECT /
//            MATRIX_HS_ZENOH_LISTEN configuration as the main cluster session.
//            The catch-up queryables and the startup catch-up queries each need a
//            session, and the main one was consumed into ClusterState.
//   input:  none (reads MATRIX_HS_ZENOH_CONNECT / MATRIX_HS_ZENOH_LISTEN)
//   output: Result<zenoh::Session, String> — Err carries the Zenoh error as text
//   sideEffects: opens a Zenoh session (caller is responsible for keeping it alive)
// open_cluster_session:end
#[cfg(feature = "cluster")]
pub(crate) async fn open_cluster_session() -> Result<zenoh::Session, String> {
    let to_json5 = |s: &str| -> String {
        let quoted: Vec<String> = s.split(',').map(|e| format!("\"{}\"", e.trim())).collect();
        format!("[{}]", quoted.join(","))
    };
    let mut cfg = zenoh::Config::default();
    if let Ok(c) = std::env::var("MATRIX_HS_ZENOH_CONNECT") {
        let _ = cfg.insert_json5("connect/endpoints", &to_json5(&c));
    }
    let env = cluster_env::ClusterEnv::from_process_env();
    let _ = cfg.insert_json5("listen/endpoints", &env.listen_endpoints_json5());
    for (k, v) in env.scouting_config() {
        cfg.insert_json5(k, &v)
            .map_err(|e| format!("zenoh scouting config {k}: {e}"))?;
    }
    zenoh::open(cfg).await.map_err(|e| e.to_string())
}

    // room_fingerprints:start
    //   purpose: Snapshot how much each room holds right now — events in its RoomLog,
    //            state events, timeline entries. A room whose triple moved since the
    //            previous completed pass is the only kind worth asking a peer about.
    //   input:  state
    //   output: (room_id, RoomFingerprint) for every room this node knows, from any of
    //            the three collections (a room may exist in state or timeline only)
    //   sideEffects: takes the three locks briefly, in order, and clones room ids
    // room_fingerprints:end
    pub(crate) fn room_fingerprints(
        state: &std::sync::Arc<AppState>,
    ) -> Vec<(String, mrgd::requery_backoff::RoomFingerprint)> {
        use mrgd::requery_backoff::RoomFingerprint;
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
pub(crate) async fn catchup_pass(
    state: &Arc<AppState>,
    session: &zenoh::Session,
    prefix: &str,
    data_dir: Option<&std::path::Path>,
    timeout: Duration,
    label: &str,
    stats: &mut mrgd::requery_backoff::CatchupStats,
    scope: &mrgd::requery_backoff::PassScope,
) -> std::collections::HashSet<String> {
    let mut converged: std::collections::HashSet<String> = std::collections::HashSet::new();
    let label = format!("{label} [{}]", scope.label());

    // sweep-alloc: one measurement window == exactly one catchup_pass (one sweep cycle).
    mrgd::sweep_alloc::reset();

    // History.
    let hist_keys = mrgd::requery_backoff::query_keys(prefix, "history", scope);
    for hist_key in &hist_keys {
    mrgd::sweep_alloc::add(mrgd::sweep_alloc::Site::CatchupQueries, 1);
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
                mrgd::sweep_alloc::add(
                    mrgd::sweep_alloc::Site::ReplyKeyString,
                    reply_key.len() as u64,
                );
                mrgd::sweep_alloc::count_reply();
                let Some(room_id) = ClusterState::room_from_key(&reply_key, prefix, "history")
                else {
                    eprintln!("[matrix-hs] {label}: unexpected reply key {reply_key}");
                    continue;
                };
                let bytes = sample.payload().to_bytes();
                mrgd::sweep_alloc::add(
                    mrgd::sweep_alloc::Site::PayloadBytes,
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
                mrgd::sweep_alloc::add(
                    mrgd::sweep_alloc::Site::ConvergedRoomId,
                    room_id.len() as u64,
                );
                mrgd::sweep_alloc::count_room();
                converged.insert(room_id.to_string());
            }
        }
        Err(e) => eprintln!("[matrix-hs] {label}: GET {hist_key}: {e}"),
    }
    }

    // State (Phase 1 P1.1).
    let state_keys = mrgd::requery_backoff::query_keys(prefix, "state", scope);
    for state_key in &state_keys {
    mrgd::sweep_alloc::add(mrgd::sweep_alloc::Site::CatchupQueries, 1);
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
                mrgd::sweep_alloc::add(
                    mrgd::sweep_alloc::Site::ReplyKeyString,
                    reply_key.len() as u64,
                );
                mrgd::sweep_alloc::count_reply();
                let Some(room_id) = ClusterState::room_from_key(&reply_key, prefix, "state") else {
                    eprintln!("[matrix-hs] {label} (state): unexpected reply key {reply_key}");
                    continue;
                };
                let bytes = sample.payload().to_bytes();
                mrgd::sweep_alloc::add(
                    mrgd::sweep_alloc::Site::PayloadBytes,
                    bytes.len() as u64,
                );
                if bytes.is_empty() {
                    continue;
                }
                match serde_json::from_slice::<mrgd::routes::room_state::StateCatchupMsg>(&bytes) {
                    Ok(msg) => {
                        merge_state_catchup(state, &room_id, msg);
                        mrgd::sweep_alloc::add(
                    mrgd::sweep_alloc::Site::ConvergedRoomId,
                    room_id.len() as u64,
                );
                mrgd::sweep_alloc::count_room();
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

    eprintln!("{}", mrgd::sweep_alloc::format_summary(&label));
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
pub(crate) fn merge_catchup_delta(
    state: &std::sync::Arc<AppState>,
    room_id: &str,
    delta: &mrgd::substrate::matrix_events::RoomLogDelta,
    data_dir: Option<&std::path::Path>,
    stats: &mut mrgd::requery_backoff::CatchupStats,
) {
    use std::sync::atomic::Ordering;

    // Ensure room structures exist.
    state.ensure_room_state(room_id);

    // Candidates first: the PDUs of this delta that the local log does not hold YET.
    // Membership is answered by the log's own grow-only map (O(1)), so the steady-state
    // sweep — where the peer re-sends what we already have — allocates nothing at all here,
    // and `known_ids` below is never even consulted.
    let candidates: Vec<&mrgd::substrate::matrix_events::Pdu> = {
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
    mrgd::sweep_alloc::add(
        mrgd::sweep_alloc::Site::CandidateRefs,
        (candidates.len() * std::mem::size_of::<&mrgd::substrate::matrix_events::Pdu>()) as u64,
    );

    // known_ids is only needed for candidates, so build it lazily and only then.
    let mut known_ids_built: Option<std::collections::HashSet<String>> = None;

    // Merge PDUs into RoomLog (verified — P1.1 internal-task) and collect the new, ACCEPTED ones
    // (not previously known AND actually present in the log after verification — a
    // rejected PDU must never surface to room_timeline/persistence).
    let (new_pdus, rejected): (Vec<&mrgd::substrate::matrix_events::Pdu>, usize) = {
        let rejected_count = {
            let mut rooms = state.lock_rooms();
            let log = rooms.entry(room_id.to_string()).or_default();
            let (_accepted, rejected) = log.apply_delta_verified(delta, &state.key_store);
            rejected
        };

        // Re-check presence AFTER verification: a PDU that failed signature/sender-binding
        // is in neither the log nor the timeline and must not surface.
        let new_pdus: Vec<&mrgd::substrate::matrix_events::Pdu> = {
            let r = state.lock_rooms();
            {
                let present: Vec<&mrgd::substrate::matrix_events::Pdu> = candidates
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
                    mrgd::sweep_alloc::add_str_set(
                        mrgd::sweep_alloc::Site::KnownIds,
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
        if mrgd::substrate::observ::enabled() {
            mrgd::substrate::observ::emit(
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
        mrgd::sweep_alloc::add(
            mrgd::sweep_alloc::Site::JsonContentParse,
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
        let snapshot_len = mrgd::persist::journal_len(dir, room_id);
        drop(rt); // release lock before compact_room
        mrgd::persist::compact_room_at(dir, room_id, &events, snapshot_len);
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
pub(crate) fn merge_state_catchup(
    state: &std::sync::Arc<AppState>,
    room_id: &str,
    msg: mrgd::routes::room_state::StateCatchupMsg,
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
