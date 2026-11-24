// START_AI_HEADER
// MODULE: src/catchup.rs
// PURPOSE: Cluster catch-up: the history/state queryables that serve peers, the
//          catch-up pass that asks peers, the startup mesh wait and Full pass, and
//          the mid-life re-query loop. Moved out of the bin target so lib tests can
//          drive the same code the binary runs.
// PUBLIC_API: catchup_pass, room_fingerprints, merge_catchup_delta, merge_state_catchup,
//             serve_queryables, QueryableGuard, CatchupConfig, wait_for_mesh,
//             startup_pass, spawn_requery_loop, RequeryLoop, DiscoveryReady,
//             announce_presence, announce_when_ready, drive_fronts, presence_key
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
    max_response_bytes: usize,
) -> std::collections::HashSet<String> {
    let mut converged: std::collections::HashSet<String> = std::collections::HashSet::new();
    let label = format!("{label} [{}]", scope.label());

    // sweep-alloc: one measurement window == exactly one catchup_pass (one sweep cycle).
    crate::sweep_alloc::reset();

    // This node's set: one (room_id, hash) pair per room it may ask about. A local member
    // or a pending invite puts the room in the set (design section 4); an empty hash marks
    // a set room that carries no secret and is therefore still asked on the legacy leaves
    // (release N migration, section 8).
    //
    // The enumeration must not stop at the fingerprinted rooms: a room this node has just
    // been invited to has a secret and nothing else yet — no RoomLog, no state, no
    // timeline — and it is exactly the room whose catch-up is supposed to fill them.
    // Secret-only rooms (selective_room_ids) and persisted pending invites are therefore
    // part of the list; selective_in_set below then drops a replayed secret whose room has
    // neither a member nor an invite (restart, design section 5).
    let mut known: Vec<String> = room_fingerprints(state)
        .into_iter()
        .map(|(room_id, _)| room_id)
        .collect();
    if let Some(cluster) = state.cluster.as_ref() {
        known.extend(cluster.selective_room_ids());
    }
    if let Ok(pending) = state.pending_invites.lock() {
        known.extend(pending.keys().cloned());
    }
    known.sort();
    known.dedup();
    let set: Vec<(String, String)> = known
        .into_iter()
        .filter(|room_id| crate::routes::room_state::selective_in_set(state, room_id))
        .map(|room_id| {
            let hash = state
                .cluster
                .as_ref()
                .and_then(|c| c.room_hash_for(&room_id))
                .unwrap_or_default();
            (room_id, hash)
        })
        .collect();

    // History (legacy leaves — only set rooms without a secret reach this branch).
    let hist_keys = crate::requery_backoff::query_keys(prefix, "history", scope, &set);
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
                let key_hash = crate::substrate::keyexpr::room_hash_from_key(&reply_key, prefix, "history")
                    .or_else(|| crate::substrate::keyexpr::room_hash_from_key(&reply_key, prefix, "pdu"))
                    .map(|h| h.to_string());
                let Some(room_id) = key_hash
                    .as_ref()
                    .and_then(|h| state.cluster.as_ref().and_then(|c| c.room_id_for_hash(h)))
                    .or_else(|| ClusterState::room_from_key(&reply_key, prefix, "history"))
                else {
                    eprintln!("[matrix-hs] {label}: unexpected or unowned reply key {reply_key}");
                    continue;
                };
                let bytes = sample.payload().to_bytes();
                crate::sweep_alloc::add(
                    crate::sweep_alloc::Site::PayloadBytes,
                    bytes.len() as u64,
                );
                if catchup_oversized_refusal(&bytes, max_response_bytes).is_some() {
                    let reason = if bytes == CATCHUP_OVERSIZED_MARKER {
                        "explicit oversized marker".to_string()
                    } else {
                        format!("{} bytes > limit {max_response_bytes}", bytes.len())
                    };
                    eprintln!(
                        "[matrix-hs] {label}: oversized catch-up history response on {reply_key} ({reason}), refused"
                    );
                    continue;
                }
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
                if let Some(kh) = key_hash.as_deref() {
                    if let Some(cluster) = state.cluster.as_ref() {
                        if let Some(secret) = cluster.room_secret(&room_id) {
                            let mut bad = false;
                            for pdu in &delta.pdus {
                                let expected = crate::substrate::keyexpr::room_hash(&secret, &pdu.room_id);
                                if expected != kh {
                                    cluster.note_hash_mismatch_drop(kh, &pdu.room_id);
                                    bad = true;
                                    break;
                                }
                            }
                            if bad { continue; }
                        }
                    }
                }
                // May be a room this node has never heard of: merge_catchup_delta
                // creates the RoomLog and room state for it — but only when the room
                // is in this node's selective set; otherwise the delta is dropped, not
                // stored (docs/selective-replication.md section 8 step 2).
                if crate::routes::room_state::selective_in_set(state, &room_id) {
                    merge_catchup_delta(state, &room_id, &delta, data_dir, stats);
                    crate::sweep_alloc::add(
                        crate::sweep_alloc::Site::ConvergedRoomId,
                        room_id.len() as u64,
                    );
                    crate::sweep_alloc::count_room();
                    converged.insert(room_id.to_string());
                } else {
                    eprintln!("[matrix-hs] selective drop: pdu for out-of-set room {room_id}");
                }
            }
        }
        Err(e) => eprintln!("[matrix-hs] {label}: GET {hist_key}: {e}"),
    }
    }

    // State (Phase 1 P1.1) — same legacy leaves, same rule.
    let state_keys = crate::requery_backoff::query_keys(prefix, "state", scope, &set);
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
                let key_hash = crate::substrate::keyexpr::room_hash_from_key(&reply_key, prefix, "state")
                    .or_else(|| crate::substrate::keyexpr::room_hash_from_key(&reply_key, prefix, "catchup"))
                    .map(|h| h.to_string());
                let Some(room_id) = key_hash
                    .as_ref()
                    .and_then(|h| state.cluster.as_ref().and_then(|c| c.room_id_for_hash(h)))
                    .or_else(|| ClusterState::room_from_key(&reply_key, prefix, "state"))
                else {
                    eprintln!("[matrix-hs] {label} (state): unexpected or unowned reply key {reply_key}");
                    continue;
                };
                let bytes = sample.payload().to_bytes();
                crate::sweep_alloc::add(
                    crate::sweep_alloc::Site::PayloadBytes,
                    bytes.len() as u64,
                );
                if catchup_oversized_refusal(&bytes, max_response_bytes).is_some() {
                    let reason = if bytes == CATCHUP_OVERSIZED_MARKER {
                        "explicit oversized marker".to_string()
                    } else {
                        format!("{} bytes > limit {max_response_bytes}", bytes.len())
                    };
                    eprintln!(
                        "[matrix-hs] {label}: oversized catch-up state response on {reply_key} ({reason}), refused"
                    );
                    continue;
                }
                if bytes.is_empty() {
                    continue;
                }
                match serde_json::from_slice::<crate::routes::room_state::StateCatchupMsg>(&bytes) {
                    Ok(msg) => {
                        let events = msg.into_events();
                        if let Some(kh) = key_hash.as_deref() {
                            if let Some(cluster) = state.cluster.as_ref() {
                                if let Some(secret) = cluster.room_secret(&room_id) {
                                    if let Some(bad_ev) = events.iter().find(|ev| {
                                        crate::substrate::keyexpr::room_hash(&secret, &ev.room_id) != kh
                                    }) {
                                        cluster.note_hash_mismatch_drop(kh, &bad_ev.room_id);
                                        continue;
                                    }
                                }
                            }
                        }
                        merge_state_catchup(state, &room_id, crate::routes::room_state::StateCatchupMsg::from_events(events));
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

    // New-layout catch-up: one concrete GET per set room whose hash this node knows —
    // "<prefix>/r/<room_hash>/catchup", never a wildcard (design sections 3, 7).
    // Consolidation must be off: both reply kinds ride this ONE key, and zenoh's default
    // (AUTO) keeps only the last sample per key, which silently swallows the history reply
    // behind the state reply. Design section 3 says the payload tells them apart, so every
    // sample has to arrive.
    let cu_keys = crate::requery_backoff::query_keys(prefix, "catchup", scope, &set);
    for cu_key in &cu_keys {
    crate::sweep_alloc::add(crate::sweep_alloc::Site::CatchupQueries, 1);
    match session
        .get(cu_key)
        .consolidation(zenoh::query::ConsolidationMode::None)
        .timeout(timeout)
        .await
    {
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
                // The KEY carries the hash, and the hash must be one this node knows: a
                // reply outside its own table is dropped and logged, never turned into a
                // room. This is the isolation property of design section 7.
                let Some((key_hash, _leaf)) =
                    crate::substrate::keyexpr::room_hash_from_any_r_key(&reply_key, prefix)
                else {
                    eprintln!("[matrix-hs] {label}: catch-up reply on a foreign key {reply_key}");
                    continue;
                };
                let key_hash = key_hash.to_string();
                let Some(room_id) = state
                    .cluster
                    .as_ref()
                    .and_then(|c| c.room_id_for_hash(&key_hash))
                else {
                    eprintln!(
                        "[matrix-hs] {label}: drop catch-up reply for unknown room hash {key_hash}"
                    );
                    continue;
                };
                let bytes = sample.payload().to_bytes();
                crate::sweep_alloc::add(
                    crate::sweep_alloc::Site::PayloadBytes,
                    bytes.len() as u64,
                );
                if catchup_oversized_refusal(&bytes, max_response_bytes).is_some() {
                    let reason = if bytes == CATCHUP_OVERSIZED_MARKER {
                        "explicit oversized marker".to_string()
                    } else {
                        format!("{} bytes > limit {max_response_bytes}", bytes.len())
                    };
                    eprintln!(
                        "[matrix-hs] {label}: oversized catch-up response on {reply_key} ({reason}), refused"
                    );
                    continue;
                }
                if bytes.is_empty() {
                    continue;
                }
                // Relay catchup payload: length-prefixed sealed envelopes.
                #[cfg(feature = "cluster")]
                if crate::relay::looks_like_relay_catchup(&bytes) {
                    if let Some(secret) = state.cluster.as_ref().and_then(|c| c.room_secret(&room_id)) {
                        let envs = crate::relay::decode_relay_catchup(&bytes);
                        let mut pdus = Vec::new();
                        for env in envs {
                            if let Ok(env_bytes) = env.encode() {
                                if let Ok(plain) = crate::relay::unseal(&secret, &env_bytes) {
                                    if let Some(delta) = delta_from_bytes(&plain) {
                                        pdus.extend(delta.pdus);
                                    }
                                }
                            }
                        }
                        if !pdus.is_empty() {
                            let delta = crate::substrate::matrix_events::RoomLogDelta { pdus, collected_depth: 0 };
                            if crate::routes::room_state::selective_in_set(state, &room_id) {
                                merge_catchup_delta(state, &room_id, &delta, data_dir, stats);
                                crate::sweep_alloc::add(crate::sweep_alloc::Site::ConvergedRoomId, room_id.len() as u64);
                                crate::sweep_alloc::count_room();
                                converged.insert(room_id);
                            }
                        }
                    }
                    continue;
                }
                // The payload, not the key, says which reply this is (design section 3):
                // a state reply is JSON, a history reply a length-prefixed binary delta,
                // and each fails to parse as the other. Same merge rules as the legacy
                // leaves below: D1 hash check first, then the selective store gate.
                if let Some(delta) = delta_from_bytes(&bytes) {
                    if delta.pdus.is_empty() {
                        continue;
                    }
                    if let Some(cluster) = state.cluster.as_ref() {
                        if let Some(secret) = cluster.room_secret(&room_id) {
                            let mut bad = false;
                            for pdu in &delta.pdus {
                                let expected =
                                    crate::substrate::keyexpr::room_hash(&secret, &pdu.room_id);
                                if expected != key_hash {
                                    cluster.note_hash_mismatch_drop(&key_hash, &pdu.room_id);
                                    bad = true;
                                    break;
                                }
                            }
                            if bad {
                                continue;
                            }
                        }
                    }
                    if crate::routes::room_state::selective_in_set(state, &room_id) {
                        merge_catchup_delta(state, &room_id, &delta, data_dir, stats);
                        crate::sweep_alloc::add(
                            crate::sweep_alloc::Site::ConvergedRoomId,
                            room_id.len() as u64,
                        );
                        crate::sweep_alloc::count_room();
                        converged.insert(room_id);
                    } else {
                        eprintln!("[matrix-hs] selective drop: pdu for out-of-set room {room_id}");
                    }
                } else if let Ok(msg) = serde_json::from_slice::<
                    crate::routes::room_state::StateCatchupMsg,
                >(&bytes)
                {
                    let events = msg.into_events();
                    if let Some(cluster) = state.cluster.as_ref() {
                        if let Some(secret) = cluster.room_secret(&room_id) {
                            if let Some(bad_ev) = events.iter().find(|ev| {
                                crate::substrate::keyexpr::room_hash(&secret, &ev.room_id)
                                    != key_hash
                            }) {
                                cluster.note_hash_mismatch_drop(&key_hash, &bad_ev.room_id);
                                continue;
                            }
                        }
                    }
                    merge_state_catchup(
                        state,
                        &room_id,
                        crate::routes::room_state::StateCatchupMsg::from_events(events),
                    );
                    crate::sweep_alloc::add(
                        crate::sweep_alloc::Site::ConvergedRoomId,
                        room_id.len() as u64,
                    );
                    crate::sweep_alloc::count_room();
                    converged.insert(room_id);
                } else {
                    eprintln!(
                        "[matrix-hs] {label}: malformed catch-up reply on {reply_key} ({} bytes), skipped",
                        bytes.len()
                    );
                }
            }
        }
        Err(e) => eprintln!("[matrix-hs] {label}: GET {cu_key}: {e}"),
    }
    }

    eprintln!("{}", crate::sweep_alloc::format_summary(&label));
    converged
}

// catchup_room:start
//   purpose: One concrete catch-up for a single room of this node's set — the query a join
//            and a received invite run before anything is published (design sections 5, 7).
//            Same keys and the same reply rules as catchup_pass: the new-layout
//            "<prefix>/r/<hash>/catchup" when this node knows the hash, else the legacy
//            leaves for a set room without a secret, with unknown hashes dropped and logged.
//   input:  state; session; prefix; data_dir; room_id; timeout — silence budget for this
//           room's key; label; max_response_bytes
//   output: the set of room_ids that answered (the room itself when it did)
//   sideEffects: one or three Zenoh queries; merges reply payloads into RoomLog,
//                room_timeline and room_state; logs the pass summary
// catchup_room:end
#[cfg(feature = "cluster")]
pub async fn catchup_room(
    state: &Arc<AppState>,
    session: &zenoh::Session,
    prefix: &str,
    data_dir: Option<&Path>,
    room_id: &str,
    timeout: Duration,
    label: &str,
    max_response_bytes: usize,
) -> std::collections::HashSet<String> {
    let mut stats = crate::requery_backoff::CatchupStats::default();
    catchup_pass(
        state,
        session,
        prefix,
        data_dir,
        timeout,
        label,
        &mut stats,
        &crate::requery_backoff::PassScope::Targeted(vec![room_id.to_string()]),
        max_response_bytes,
    )
    .await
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
    // selective_store_gate:start
    //   purpose: Store replicated state only for rooms in this node's selective
    //            set. A batch carrying an invite for a local user promotes the
    //            room into the set first (recording the secret it carries); any
    //            other batch for an out-of-set room is dropped, not stored, so a
    //            node with no membership keeps zero bytes of the room
    //            (docs/selective-replication.md section 8 step 2).
    //   input:  state, room_id, msg
    //   output: none (drops print one line and return)
    //   sideEffects: may record the room secret via selective_note_invite
    // selective_store_gate:end
    if !crate::routes::room_state::selective_in_set(state, room_id) {
        let events = msg.into_events();
        let mut promoted = false;
        for ev in &events {
            if ev.event_type == "m.room.member"
                && ev.content.get("membership").and_then(|m| m.as_str()) == Some("invite")
                && crate::routes::room_state::is_local_user(state, &ev.state_key)
            {
                if let Some(sec_b64) =
                    ev.content.get("room_secret").and_then(|s| s.as_str())
                {
                    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
                    if let Ok(secret) = URL_SAFE_NO_PAD.decode(sec_b64) {
                        if crate::routes::room_state::selective_note_invite(
                            state,
                            room_id,
                            &secret,
                            &ev.state_key,
                        ) {
                            promoted = true;
                        }
                    }
                }
                break;
            }
        }
        if !promoted {
            eprintln!("[matrix-hs] selective drop: state for out-of-set room {room_id}");
            return;
        }
        merge_state_catchup(
            state,
            room_id,
            crate::routes::room_state::StateCatchupMsg::from_events(events),
        );
        return;
    }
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
    max_response_bytes: usize,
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
        let state_weak = Arc::downgrade(state);
        let prefix_clone = prefix.clone();
        let qable_task = tokio::spawn(async move {
            while let Ok(query) = handler.recv_async().await {
                // Strong reference only for this one query; a dead state ends the task.
                let Some(state_clone) = state_weak.upgrade() else { return };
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
                    if let Some(marker) = catchup_oversized_refusal(&payload, max_response_bytes) {
                        eprintln!(
                            "[matrix-hs] catch-up history query for {room_id}: response {} bytes exceeds limit {max_response_bytes}, refusing with explicit marker",
                            payload.len()
                        );
                        let _ = query.reply(&reply_key, marker).await;
                    } else {
                        let _ = query.reply(&reply_key, payload).await;
                    }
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
        let state_weak = Arc::downgrade(state);
        let prefix_clone = prefix.clone();
        let qable_state_task = tokio::spawn(async move {
            while let Ok(query) = handler_state.recv_async().await {
                // Strong reference only for this one query; a dead state ends the task.
                let Some(state_clone) = state_weak.upgrade() else { return };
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
                    if let Some(marker) = catchup_oversized_refusal(&state_bytes, max_response_bytes) {
                        eprintln!(
                            "[matrix-hs] catch-up state query for {room_id}: response {} bytes exceeds limit {max_response_bytes}, refusing with explicit marker",
                            state_bytes.len()
                        );
                        let _ = query.reply(&reply_key, marker).await;
                    } else {
                        let _ = query.reply(&reply_key, state_bytes).await;
                    }
                }
            }
        });
        guard.held.push(Box::new(qable_state));
        guard.tasks.push(qable_state_task);
    }

    // New-layout catch-up queryable: "<prefix>/r/*/catchup" (design sections 3, 4, 7).
    // It answers only rooms of this node's set whose hash this node knows — a hash
    // outside its own table answers nothing, which is what makes a non-member node
    // silent on the wire (section 10.3). Both reply kinds ride this one key and are
    // told apart by the payload, not by the key.
    {
        let catchup_wild = format!("{prefix}/r/*/catchup");
        let qable_catchup = match qsession
            .clone()
            .declare_queryable(&catchup_wild)
            .allowed_origin(zenoh::sample::Locality::Remote)
            .await
        {
            Ok(q) => q,
            Err(e) => {
                return (guard, Some(format!("declare_queryable({catchup_wild}): {e}")));
            }
        };
        let handler = qable_catchup.handler().clone();
        let state_weak = Arc::downgrade(state);
        let prefix_clone = prefix.clone();
        let qable_catchup_task = tokio::spawn(async move {
            while let Ok(query) = handler.recv_async().await {
                let Some(state_clone) = state_weak.upgrade() else { return };
                let qkey = query.key_expr().as_str().to_string();
                let wanted: Vec<(String, String)> =
                    match crate::substrate::keyexpr::room_hash_from_any_r_key(&qkey, &prefix_clone)
                    {
                        Some((hash, _)) => match state_clone
                            .cluster
                            .as_ref()
                            .and_then(|c| c.room_id_for_hash(hash))
                        {
                            Some(room_id) => vec![(room_id, hash.to_string())],
                            None => Vec::new(),
                        },
                        // Wildcard over the room segment: every set room whose hash is known.
                        None => state_clone
                            .cluster
                            .as_ref()
                            .map(|c| {
                                c.selective_room_ids()
                                    .into_iter()
                                    .filter_map(|r| c.room_hash_for(&r).map(|h| (r, h)))
                                    .collect()
                            })
                            .unwrap_or_default(),
                    };
                for (room_id, hash) in wanted {
                    if !crate::routes::room_state::selective_in_set(&state_clone, &room_id) {
                        continue;
                    }
                    let reply_key = format!("{prefix_clone}/r/{hash}/catchup");
                    let delta: Vec<u8> = state_clone
                        .lock_rooms()
                        .get(&room_id)
                        .map(|log| delta_to_bytes(&log.delta_signed()))
                        .unwrap_or_default();
                    // A known room with no events still replies: the 4-byte zero delta
                    // sentinel (WIRE 7.1).
                    let payload = if delta.is_empty() { vec![0u8; 4] } else { delta };
                    if let Some(marker) = catchup_oversized_refusal(&payload, max_response_bytes) {
                        eprintln!(
                            "[matrix-hs] catch-up history query for {room_id}: response {} bytes exceeds limit {max_response_bytes}, refusing with explicit marker",
                            payload.len()
                        );
                        let _ = query.reply(&reply_key, marker).await;
                    } else {
                        let _ = query.reply(&reply_key, payload).await;
                    }
                    let state_bytes: Vec<u8> = match state_clone.room_state.lock() {
                        Ok(rs) => rs
                            .get(&room_id)
                            .map(|events| {
                                let msg: crate::routes::room_state::StateCatchupMsg = events.into();
                                serde_json::to_vec(&msg).unwrap_or_default()
                            })
                            .unwrap_or_default(),
                        Err(_) => Vec::new(),
                    };
                    if state_bytes.is_empty() {
                        continue;
                    }
                    if let Some(marker) =
                        catchup_oversized_refusal(&state_bytes, max_response_bytes)
                    {
                        eprintln!(
                            "[matrix-hs] catch-up state query for {room_id}: response {} bytes exceeds limit {max_response_bytes}, refusing with explicit marker",
                            state_bytes.len()
                        );
                        let _ = query.reply(&reply_key, marker).await;
                    } else {
                        let _ = query.reply(&reply_key, state_bytes).await;
                    }
                }
            }
        });
        guard.held.push(Box::new(qable_catchup));
        guard.tasks.push(qable_catchup_task);
    }

    // Per-node invite subscriber (design section 6): this node's own
    // "<prefix>/n/<node_id_hash>/invite" is declared during phase 1, before the HTTP
    // server accepts anything, so a signed invite reaches a node that holds no
    // subscription for the room — the point of the per-node key. Declared inside the
    // task so the subscriber borrows the session the task owns (start_discovery's shape);
    // aborting the task undeclares it.
    if let Some(own_key) = state
        .cluster
        .as_ref()
        .and_then(|c| c.own_node_invite_key())
    {
        let invite_session = qsession.clone();
        let state_weak = Arc::downgrade(state);
        let prefix_clone = prefix.clone();
        let invite_task = tokio::spawn(async move {
            let subscriber = match invite_session.declare_subscriber(&own_key).await {
                Ok(sub) => sub,
                Err(e) => {
                    eprintln!("[matrix-hs] startup: declare_subscriber({own_key}): {e}");
                    return;
                }
            };
            while let Ok(sample) = subscriber.recv_async().await {
                let Some(state_clone) = state_weak.upgrade() else { return };
                let bytes = sample.payload().to_bytes().to_vec();
                let key = sample.key_expr().as_str().to_string();
                crate::node_invite::handle_invite_sample(&state_clone, &prefix_clone, &key, bytes)
                    .await;
            }
        });
        guard.tasks.push(invite_task);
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
//   purpose: Timing knobs of the startup wait and the re-query loop, plus the
//            response-size cap for catch-up replies.
//   fields: peer_wait / key_wait — startup deadlines (peer_wait 0 disables the wait);
//           interval — period of the clock-driven safety-net pass (default 300 s, 0 = off);
//           settle — ceiling on waiting for a new peer's key; poll — loop tick;
//           timeout — per-receive budget of a pass;
//           max_response_bytes — upper bound for one catch-up reply body (history or
//           state). 0 disables the limit. Oversized replies are refused explicitly
//           (marker/error), never silently truncated.
// CatchupConfig:end
#[derive(Clone, Copy, Debug)]
pub struct CatchupConfig {
    pub peer_wait: Duration,
    pub key_wait: Duration,
    pub interval: Duration,
    pub settle: Duration,
    pub poll: Duration,
    pub timeout: Duration,
    pub max_response_bytes: usize,
}

pub use crate::catchup_policy::{
    catchup_oversized_refusal, CATCHUP_MAX_RESPONSE_BYTES_DEFAULT, CATCHUP_OVERSIZED_MARKER,
};

impl CatchupConfig {
    // Reads MATRIX_HS_CATCHUP_PEER_WAIT_MS (3000), MATRIX_HS_CATCHUP_KEY_WAIT_MS (12000),
    // MATRIX_HS_CATCHUP_INTERVAL_SECS (300; 0 turns the clock safety-net pass off),
    // MATRIX_HS_CATCHUP_SETTLE_MS (6000), MATRIX_HS_CATCHUP_MAX_BYTES (4 MiB; 0 disables).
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
        let max_response_bytes = std::env::var("MATRIX_HS_CATCHUP_MAX_BYTES")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(CATCHUP_MAX_RESPONSE_BYTES_DEFAULT);
        CatchupConfig {
            peer_wait: Duration::from_millis(peer_wait_ms),
            key_wait: Duration::from_millis(key_wait_ms),
            interval: Duration::from_secs(backstop_secs),
            settle: Duration::from_millis(settle_ms),
            poll: Duration::from_secs(5),
            timeout: Duration::from_secs(2),
            max_response_bytes,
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
        cfg.max_response_bytes,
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

// DiscoveryReady:start
//   purpose: Clone-able view of "the discovery subscription is up". False until
//            declare_subscriber has succeeded; stays false when it failed.
// DiscoveryReady:end
#[derive(Clone, Debug)]
pub struct DiscoveryReady {
    rx: tokio::sync::watch::Receiver<bool>,
}

impl DiscoveryReady {
    /// A fresh pair: the sender flips the flag, the DiscoveryReady observes it.
    pub fn channel() -> (tokio::sync::watch::Sender<bool>, DiscoveryReady) {
        let (tx, rx) = tokio::sync::watch::channel(false);
        (tx, DiscoveryReady { rx })
    }

    /// A DiscoveryReady that can never become ready (no discovery was started).
    pub fn never() -> DiscoveryReady {
        let (_tx, ready) = Self::channel();
        ready
    }

    pub fn is_ready(&self) -> bool {
        *self.rx.borrow()
    }

    /// Resolves when the flag is true, or when the declaring side is gone without
    /// having set it. Returns the flag, so a caller can tell the two apart.
    pub async fn wait(&self) -> bool {
        let mut rx = self.rx.clone();
        let res = rx.wait_for(|v| *v).await.is_ok();
        res
    }

    /// Outcome of the subscriber declaration: Ok sets the flag; Err logs and leaves it
    /// false. Never panics.
    pub fn settle<T, E: std::fmt::Display>(
        tx: &tokio::sync::watch::Sender<bool>,
        declared: Result<T, E>,
    ) -> Option<T> {
        match declared {
            Ok(v) => {
                tx.send_replace(true);
                Some(v)
            }
            Err(e) => {
                eprintln!("[matrix-hs] discovery subscriber declare failed: {e}");
                None
            }
        }
    }
}

// PRESENCE_SEGMENT: the liveliness key is "<prefix>/_peer/<zid>". Only the session id
// goes into it: no path, address or machine data.
const PRESENCE_SEGMENT: &str = "_peer";

pub fn presence_key(prefix: &str, zid: &str) -> String {
    format!("{prefix}/{PRESENCE_SEGMENT}/{zid}")
}

// announce_when_ready:start
//   purpose: Declare the presence token only once the discovery subscription and the
//            queryables are both up. If the queryables are not up, or the subscription
//            is not ready within `wait` (or its declaration failed), nothing is declared
//            and the node runs as before; the fallback peer poll still covers it.
//   input:  ready, queryables_up, wait, declare (called at most once, only when allowed)
//   output: the declared value, or None
// announce_when_ready:end
pub async fn announce_when_ready<T, Fut>(
    ready: &DiscoveryReady,
    queryables_up: bool,
    wait: Duration,
    declare: impl FnOnce() -> Fut,
) -> Option<T>
where
    Fut: std::future::Future<Output = Result<T, String>>,
{
    if !queryables_up {
        eprintln!("[matrix-hs] presence token not declared: queryables are not up");
        return None;
    }
    match tokio::time::timeout(wait, ready.wait()).await {
        Ok(true) => {}
        Ok(false) => {
            eprintln!("[matrix-hs] presence token not declared: discovery subscription failed");
            return None;
        }
        Err(_) => {
            eprintln!(
                "[matrix-hs] presence token not declared: discovery not ready after {} ms",
                wait.as_millis()
            );
            return None;
        }
    }
    match declare().await {
        Ok(v) => Some(v),
        Err(e) => {
            eprintln!("[matrix-hs] presence token declare failed: {e}");
            None
        }
    }
}

// announce_presence:start
//   purpose: Real-session wrapper of announce_when_ready: declares the liveliness token
//            "<prefix>/_peer/<own zid>". The caller keeps the token alive for the
//            process lifetime.
// announce_presence:end
pub async fn announce_presence(
    session: &zenoh::Session,
    prefix: &str,
    ready: &DiscoveryReady,
    queryables_up: bool,
    wait: Duration,
) -> Option<zenoh::liveliness::LivelinessToken> {
    let key = presence_key(prefix, &session.zid().to_string());
    announce_when_ready(ready, queryables_up, wait, || async {
        session
            .liveliness()
            .declare_token(key)
            .await
            .map_err(|e| e.to_string())
    })
    .await
}

/// One discovery event for the limiter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrontEvent {
    Put(String),
    /// First/any presence token of a zid; the limiter decides first vs repeat.
    Token(String),
    Delete(String),
}

// drive_fronts:start
//   purpose: Event loop around FrontLimiter. Sleeps on the channel alone while idle;
//            a timer exists only while the limiter holds a pending pass (debounce or
//            window release). `run` performs one pass for the given peers and reports
//            its stats, which feed the x8 backoff on the per-peer window.
//   output: returns when the channel closes
// drive_fronts:end
pub async fn drive_fronts<F, Fut>(
    mut rx: tokio::sync::mpsc::UnboundedReceiver<FrontEvent>,
    mut limiter: crate::requery_backoff::FrontLimiter,
    mut run: F,
) where
    F: FnMut(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = crate::requery_backoff::CatchupStats>,
{
    let start = tokio::time::Instant::now();
    let mut backoff =
        crate::requery_backoff::RequeryBackoff::new(crate::requery_backoff::FRONT_PEER_WINDOW_SECS);
    loop {
        let wake = limiter.next_wake(start.elapsed());
        tokio::select! {
            ev = rx.recv() => match ev {
                None => return,
                Some(FrontEvent::Put(p)) => { limiter.front(&p, start.elapsed()); }
                Some(FrontEvent::Token(p)) => { limiter.token_front(&p, start.elapsed()); }
                Some(FrontEvent::Delete(p)) => limiter.gone(&p),
            },
            _ = async {
                match wake {
                    Some(d) => tokio::time::sleep(d).await,
                    None => std::future::pending::<()>().await,
                }
            } => {}
        }
        if let Some(peers) = limiter.due(start.elapsed()) {
            let stats = run(peers).await;
            backoff.note_pass(stats);
            limiter.set_multiple(backoff.delay_secs() / crate::requery_backoff::FRONT_PEER_WINDOW_SECS);
        }
    }
}

// RequeryLoop:start
//   purpose: Handle on the background catch-up tasks. abort() stops them;
//            dropping the handle detaches them (they keep running).
// RequeryLoop:end
pub struct RequeryLoop {
    handles: Vec<tokio::task::JoinHandle<()>>,
}

impl RequeryLoop {
    pub fn abort(&self) {
        for h in &self.handles {
            h.abort();
        }
    }
    pub fn is_finished(&self) -> bool {
        self.handles.iter().all(|h| h.is_finished())
    }
}

/// Wait (bounded by settle_ms) for a peer signing key: a peer that just appeared may not
/// have announced it yet, and querying before it does would reject every PDU it sends.
async fn settle_for_peer_key(state: &Arc<AppState>, server_name: &str, settle_ms: u64) {
    if settle_ms == 0 {
        return;
    }
    let t0 = tokio::time::Instant::now();
    loop {
        let have_peer_key = state
            .key_store
            .snapshot()
            .keys()
            .any(|k| k.as_str() != server_name);
        if have_peer_key || t0.elapsed().as_millis() as u64 >= settle_ms {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
}

// spawn_requery_loop:start
//   purpose: Mid-life catch-up, triggered by the discovery front.
//   A peer appearing is what a healed partition looks like from this side, and it is the
//   only thing that starts a Full pass now. Two sources feed one FrontLimiter:
//   - the liveliness subscription on "<prefix>/_peer/*" with history (put = front,
//     delete = forget; our own token is ignored). Peers of this build announce themselves;
//   - the fallback poll of peers_zid (every cfg.poll), which is what covers a peer of an
//     older build that declares no token. Both name a peer by its zid, so a new peer seen
//     by both is one front and the second is an echo.
//   The limiter spaces passes (1 s debounce, 30 s per peer, 6 per minute, one deferred
//   pass per peer) and owns the only timer, which exists only while a pass is pending.
//   A clock-driven safety-net pass runs every MATRIX_HS_CATCHUP_INTERVAL_SECS (default 300 s;
//   0 turns it off). It goes through pass_lock with its own planner and backoff and does not
//   spend the front limiter's quota.
//   The same poll still plans passes for rooms whose fingerprint moved; with nothing
//   moved it asks nothing. Repeating is safe because a pass is idempotent.
// spawn_requery_loop:end
pub fn spawn_requery_loop(
    state: Arc<AppState>,
    session: zenoh::Session,
    prefix: String,
    data_dir: Option<PathBuf>,
    server_name: String,
    cfg: CatchupConfig,
) -> RequeryLoop {
    // The tasks below hold only a Weak reference: a strong one would keep the state (and
    // with it the handle that owns these tasks) alive forever. Each pass upgrades for its
    // own duration; a dead Weak ends the task quietly.
    let state = Arc::downgrade(&state);
    let backstop_secs = cfg.interval.as_secs();
    let settle_ms = cfg.settle.as_millis() as u64;
    let poll = cfg.poll;
    let catchup_timeout = cfg.timeout;
    // One pass at a time: sweep_alloc counters are a single measurement window.
    let pass_lock = Arc::new(tokio::sync::Mutex::new(()));
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<FrontEvent>();
    let own_zid = session.zid().to_string();
    let mut handles = Vec::new();

    // Front-driven passes.
    {
        let (state, session, prefix, dir, server_name, pass_lock) = (
            state.clone(),
            session.clone(),
            prefix.clone(),
            data_dir.clone(),
            server_name.clone(),
            pass_lock.clone(),
        );
        let mut limiter = crate::requery_backoff::FrontLimiter::new();
        handles.push(tokio::spawn(async move {
            for z in session.info().peers_zid().await {
                limiter.mark_seen(&z.to_string());
            }
            drive_fronts(rx, limiter, move |peers: Vec<String>| {
                let (state, session, prefix, dir, server_name, pass_lock) = (
                    state.clone(),
                    session.clone(),
                    prefix.clone(),
                    dir.clone(),
                    server_name.clone(),
                    pass_lock.clone(),
                );
                async move {
                    let _g = pass_lock.lock().await;
                    let Some(state) = state.upgrade() else {
                        return crate::requery_backoff::CatchupStats::default();
                    };
                    settle_for_peer_key(&state, &server_name, settle_ms).await;
                    let mut stats = crate::requery_backoff::CatchupStats::default();
                    let converged = catchup_pass(
                        &state,
                        &session,
                        &prefix,
                        dir.as_deref(),
                        catchup_timeout,
                        "re-query (peer appeared)",
                        &mut stats,
                        &crate::requery_backoff::PassScope::Full,
                        cfg.max_response_bytes,
                    )
                    .await;
                    if stats.is_systematic_reject() {
                        println!(
                            "cluster mode: re-query: systematic reject from {} peer(s), backing off",
                            peers.len()
                        );
                    }
                    if !converged.is_empty() {
                        println!(
                            "cluster mode: re-query (peer appeared): {} room(s) answered",
                            converged.len()
                        );
                    }
                    stats
                }
            })
            .await;
        }));
    }

    // Liveliness subscription with history.
    {
        let (session, prefix, tx, own_zid) =
            (session.clone(), prefix.clone(), tx.clone(), own_zid.clone());
        handles.push(tokio::spawn(async move {
            let wild = presence_key(&prefix, "*");
            let sub = match session.liveliness().declare_subscriber(&wild).history(true).await {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("[matrix-hs] presence subscriber declare failed: {e}; fallback poll only");
                    return;
                }
            };
            let head = presence_key(&prefix, "");
            while let Ok(sample) = sub.recv_async().await {
                let key = sample.key_expr().as_str();
                let Some(zid) = key.strip_prefix(&head) else { continue };
                if zid.is_empty() || zid == own_zid {
                    continue;
                }
                let ev = match sample.kind() {
                    zenoh::sample::SampleKind::Put => FrontEvent::Token(zid.to_string()),
                    zenoh::sample::SampleKind::Delete => FrontEvent::Delete(zid.to_string()),
                };
                if tx.send(ev).is_err() {
                    return;
                }
            }
        }));
    }

    // Fallback peer poll (older-build peers) and dirty-room passes.
    {
        let (state_bg, session_bg, prefix_bg, dir_bg, server_name_bg) =
            (state, session, prefix, data_dir, server_name);
        handles.push(tokio::spawn(async move {
            let mut seen: std::collections::HashSet<String> = session_bg
                .info()
                .peers_zid()
                .await
                .map(|z| z.to_string())
                .collect();
            let _ = &server_name_bg;
            let mut backoff = crate::requery_backoff::RequeryBackoff::new(backstop_secs);
            let mut stats = crate::requery_backoff::CatchupStats::default();
            let mut dirty_tracker = crate::requery_backoff::DirtyTracker::default();
            // Baseline: the startup pass has just filled the state.
            match state_bg.upgrade() {
                Some(st) => {
                    let _ = dirty_tracker.update(room_fingerprints(&st));
                }
                None => return,
            }
            // Default 300 s: the safety-net pass is on; zero turns the clock trigger off.
            let mut planner =
                crate::requery_backoff::PassPlanner::new(Duration::from_secs(backstop_secs));
            loop {
                tokio::time::sleep(poll).await;
                let Some(state_strong) = state_bg.upgrade() else { return };
                let state_bg = &state_strong;
                // State-inbox drain: live "state" samples sit in the room sinks' inboxes
                // until a client /sync drains them (routes/sync.rs). A node no client is
                // syncing against would otherwise never apply a peer's state event — and
                // the event convergence needs can be exactly one no catch-up reply can
                // carry: the state projection serves only the current value per
                // state_key (a membership that was superseded, e.g. leave, is gone from
                // it), and a node outside the set answers nothing at all. Drain here so
                // convergence does not depend on a client being connected.
                if let Err(e) = crate::routes::room_state::drain_cluster_state(state_bg).await {
                    eprintln!("[matrix-hs] state inbox drain: {e}");
                }
                let now: std::collections::HashSet<String> = session_bg
                    .info()
                    .peers_zid()
                    .await
                    .map(|z| z.to_string())
                    .collect();
                for z in now.difference(&seen) {
                    let _ = tx.send(FrontEvent::Put(z.clone()));
                }
                for z in seen.difference(&now) {
                    let _ = tx.send(FrontEvent::Delete(z.clone()));
                }
                seen = now;

                let dirty = dirty_tracker.update(room_fingerprints(&state_bg));
                let plan = planner.plan(crate::requery_backoff::PollTick {
                    poll,
                    peer_grew: false,
                    backstop_delay: Duration::from_secs(if backstop_secs == 0 {
                        0
                    } else {
                        backoff.delay_secs()
                    }),
                    dirty: &dirty,
                });
                let label = "re-query (periodic)";
                if !plan.execute {
                    if plan.report_skip {
                        eprintln!(
                            "{}",
                            crate::sweep_alloc::reset_and_format(&format!("{label} [skip]"))
                        );
                        planner.note_reported();
                    }
                    continue;
                }
                let _g = pass_lock.lock().await;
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
                    cfg.max_response_bytes,
                )
                .await;
                backoff.note_pass(stats);
                planner.note_executed(plan.full_due);
                let _ = dirty_tracker.update(room_fingerprints(&state_bg));
                if backstop_secs > 0 && backoff.delay_secs() > backstop_secs {
                    println!(
                        "cluster mode: {label}: systematic reject, next re-query in {} s",
                        backoff.delay_secs()
                    );
                }
                if !converged.is_empty() {
                    println!("cluster mode: {label}: {} room(s) answered", converged.len());
                }
            }
        }));
    }
    RequeryLoop { handles }
}

#[cfg(test)]
mod front_tests {
    use super::*;
    use crate::requery_backoff::CatchupStats;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn put(tx: &tokio::sync::mpsc::UnboundedSender<FrontEvent>, p: &str) {
        tx.send(FrontEvent::Put(p.to_string())).unwrap();
    }
    fn del(tx: &tokio::sync::mpsc::UnboundedSender<FrontEvent>, p: &str) {
        tx.send(FrontEvent::Delete(p.to_string())).unwrap();
    }

    /// Spawn the driver with a counting pass; returns (tx, counter, pass times, join).
    fn rig(
        stats: CatchupStats,
    ) -> (
        tokio::sync::mpsc::UnboundedSender<FrontEvent>,
        Arc<AtomicUsize>,
        Arc<std::sync::Mutex<Vec<u64>>>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let n = Arc::new(AtomicUsize::new(0));
        let times = Arc::new(std::sync::Mutex::new(Vec::new()));
        let start = tokio::time::Instant::now();
        let (n2, t2) = (n.clone(), times.clone());
        tokio::spawn(drive_fronts(
            rx,
            crate::requery_backoff::FrontLimiter::new(),
            move |_p| {
                n2.fetch_add(1, Ordering::SeqCst);
                t2.lock().unwrap().push(start.elapsed().as_secs());
                async move { stats }
            },
        ));
        (tx, n, times)
    }

    async fn run_for(secs: u64) {
        for _ in 0..secs {
            tokio::time::advance(Duration::from_secs(1)).await;
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn silence_runs_no_pass_in_ten_simulated_minutes() {
        let (_tx, n, _t) = rig(CatchupStats::default());
        run_for(600).await;
        assert_eq!(n.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn flap_gives_one_pass() {
        let (tx, n, _t) = rig(CatchupStats::default());
        for _ in 0..10 {
            put(&tx, "a");
            del(&tx, "a");
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(50)).await;
        }
        run_for(20).await;
        assert_eq!(n.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn storm_is_bounded() {
        let (tx, n, t) = rig(CatchupStats::default());
        for i in 0..600u32 {
            let p = format!("p{}", i % 40);
            put(&tx, &p);
            del(&tx, &p);
            tokio::task::yield_now().await;
            tokio::time::advance(Duration::from_millis(200)).await;
        }
        run_for(5).await;
        let times = t.lock().unwrap().clone();
        assert!(n.load(Ordering::SeqCst) >= 1);
        for w in times.windows(crate::requery_backoff::FRONT_CAP + 1) {
            assert!(w[crate::requery_backoff::FRONT_CAP] - w[0] >= 59, "more than 6 passes in a minute: {times:?}");
        }
        assert!(times.len() <= 18, "two minutes of storm gave {} passes", times.len());
    }

    #[tokio::test(start_paused = true)]
    async fn rejecting_peer_backs_off_by_eight() {
        let (tx, _n, t) = rig(CatchupStats { applied: 0, rejected: 1 });
        // The peer flaps every 10 s for ~25 minutes; every pass rejects everything.
        for _ in 0..150 {
            put(&tx, "a");
            run_for(1).await;
            del(&tx, "a");
            run_for(9).await;
        }
        let times = t.lock().unwrap().clone();
        let gaps: Vec<i64> = times.windows(2).map(|w| w[1] as i64 - w[0] as i64).collect();
        // Window after each rejecting pass: 60, 120, 240 s, then held at 30 s x 8.
        let want = [60i64, 120, 240, 240, 240];
        assert!(gaps.len() >= want.len(), "gaps {gaps:?}");
        for (g, w) in gaps.iter().zip(want) {
            assert!((g - w).abs() <= 10, "gaps {gaps:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_failure_logs_and_stays_false() {
        let (tx, ready) = DiscoveryReady::channel();
        let r: Option<()> = DiscoveryReady::settle(&tx, Err::<(), _>("boom".to_string()));
        assert!(r.is_none());
        assert!(!ready.is_ready());
        drop(tx);
        assert!(!ready.wait().await, "declarer gone without success: not ready");
        assert!(!DiscoveryReady::never().is_ready());
    }

    #[tokio::test(start_paused = true)]
    async fn discovery_success_sets_true() {
        let (tx, ready) = DiscoveryReady::channel();
        let r = DiscoveryReady::settle(&tx, Ok::<_, String>(7));
        assert_eq!(r, Some(7));
        assert!(ready.is_ready() && ready.clone().wait().await);
    }

    #[tokio::test(start_paused = true)]
    async fn token_is_declared_only_after_subscription_and_queryables() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mk = |c: Arc<AtomicUsize>| {
            move || {
                c.fetch_add(1, Ordering::SeqCst);
                async { Ok::<_, String>(()) }
            }
        };
        // Subscription never comes up: timeout, no declaration.
        let (_tx, ready) = DiscoveryReady::channel();
        let r = announce_when_ready(&ready, true, Duration::from_secs(5), mk(calls.clone())).await;
        assert!(r.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        // Queryables not up: no declaration even though the subscription is ready.
        let (tx2, ready2) = DiscoveryReady::channel();
        tx2.send_replace(true);
        let r = announce_when_ready(&ready2, false, Duration::from_secs(5), mk(calls.clone())).await;
        assert!(r.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        // Subscription failed (declarer dropped): no declaration.
        let (tx3, ready3) = DiscoveryReady::channel();
        drop(tx3);
        let r = announce_when_ready(&ready3, true, Duration::from_secs(5), mk(calls.clone())).await;
        assert!(r.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        // Subscription comes up later: declared exactly once, and only after it.
        let (tx4, ready4) = DiscoveryReady::channel();
        let c4 = calls.clone();
        let h = tokio::spawn(async move {
            announce_when_ready(&ready4, true, Duration::from_secs(5), mk(c4)).await
        });
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert_eq!(calls.load(Ordering::SeqCst), 0, "not before the subscription is up");
        tx4.send_replace(true);
        assert!(h.await.unwrap().is_some());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn interval_defaults_to_300_seconds() {
        // No other test reads or sets this variable, so clearing it is race-free.
        std::env::remove_var("MATRIX_HS_CATCHUP_INTERVAL_SECS");
        assert_eq!(CatchupConfig::from_env().interval, Duration::from_secs(300));
    }

    #[test]
    fn presence_key_carries_only_the_zid() {
        assert_eq!(presence_key("mrgd/matrix/room", "abc123"), "mrgd/matrix/room/_peer/abc123");
    }
}
