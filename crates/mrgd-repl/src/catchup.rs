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

use crate::error::HsError;
use crate::state::{ClusterState, StateDeltaMsg, StateEvent};
use crate::substrate::matrix_events::{delta_from_bytes, delta_to_bytes};
use crate::AppState;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

// Upper bound on pages fetched for ONE state key in one pass: a peer that keeps
// answering "more" cannot hold the pass forever. 64 pages at the default 4 MiB cap
// is far above any real room projection.
#[cfg(feature = "cluster")]
const STATE_CATCHUP_MAX_PAGES: usize = 64;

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

// merge_catchup_reply:start
//   purpose: Merge one reply payload from a catch-up query into local state. One key
//            (<prefix>/r/<hash>/catchup) serves three payload kinds, told apart by the
//            payload and not by the key (design section 3): length-prefixed sealed relay
//            envelopes, a signed history delta, or a JSON state projection
//            (StateCatchupMsg). Every kind is merged here so that no caller can drop
//            one silently: before this, the history loop parsed the state projection as
//            a delta, failed, and logged "malformed delta ... skipped" while a join
//            membership PDU never reached room_state.
//   input:  state; room_id; key_hash — the room hash the reply key named, when known;
//           bytes — one reply payload; data_dir; stats; label and reply_key (logs only)
//   output: Merged when something was applied, Empty when the payload was recognised
//           but carried nothing this node could store, Unrecognised when no kind parsed
//   sideEffects: may merge into RoomLog, room_timeline and room_state
// merge_catchup_reply:end
#[cfg(feature = "cluster")]
enum CatchupReplyOutcome {
    /// A payload was merged and carried no further page.
    Merged,
    /// A state page was merged and names the cursor of the next one.
    MergedMore(crate::state::StateCatchupCursor),
    /// A payload was recognised but carried nothing this node could store.
    Empty,
    /// No known payload kind parsed.
    Unrecognised,
}

#[cfg(feature = "cluster")]
impl CatchupReplyOutcome {
    fn merged(&self) -> bool {
        matches!(self, CatchupReplyOutcome::Merged | CatchupReplyOutcome::MergedMore(_))
    }

    fn next(&self) -> Option<&crate::state::StateCatchupCursor> {
        match self {
            CatchupReplyOutcome::MergedMore(c) => Some(c),
            _ => None,
        }
    }
}

// state_events_from_plain:start
//   purpose: Recognise every state payload a peer or the relay can hand us on one
//            unsealed reply: the state queryable's full projection (StateCatchupMsg,
//            {"events":[...]}) and the per-event state delta publish_state_event
//            deposits into the relay mailbox (bare StateDeltaMsg). The relay branch
//            used to know only the first shape, while the relay stores only the
//            second: each deposited membership envelope unsealed and was then
//            silently dropped, so a join never reached room_state from the relay.
//   input:  plain — unsealed reply payload bytes
//   output: the state events it carries (empty when it is neither shape)
//   sideEffects: none
// state_events_from_plain:end
#[cfg(feature = "cluster")]
fn state_events_from_plain(plain: &[u8]) -> Vec<crate::state::StateEvent> {
    use crate::state::StateCatchupMsg;
    if let Ok(msg) = serde_json::from_slice::<StateCatchupMsg>(plain) {
        return msg.into_events();
    }
    crate::state::state_event_from_wire(plain)
        .into_iter()
        .collect()
}

#[cfg(feature = "cluster")]
fn merge_catchup_reply(
    state: &std::sync::Arc<AppState>,
    room_id: &str,
    key_hash: Option<&str>,
    bytes: &[u8],
    data_dir: Option<&Path>,
    stats: &mut crate::requery_backoff::CatchupStats,
    label: &str,
    reply_key: &str,
) -> CatchupReplyOutcome {
    use crate::state::StateCatchupMsg;
    use crate::substrate::matrix_events::RoomLogDelta;

    // Relay catch-up payload: length-prefixed sealed envelopes.
    if crate::relay::looks_like_relay_catchup(bytes) {
        if let Some(secret) = state.cluster.as_ref().and_then(|c| c.room_secret(room_id)) {
            let mut pdus = Vec::new();
            let mut state_events = Vec::new();
            for env in crate::relay::decode_relay_catchup(bytes) {
                if let Ok(env_bytes) = env.encode() {
                    if let Ok(plain) = crate::relay::unseal(&secret, &env_bytes) {
                        if let Some(delta) = delta_from_bytes(&plain) {
                            pdus.extend(delta.pdus);
                        } else {
                            // A state delta sealed into the same relay mailbox: written
                            // by publish_state_event exactly like a timeline delta, and
                            // it is the only copy a member behind the relay gets.
                            state_events.extend(state_events_from_plain(&plain));
                        }
                    }
                }
            }
            if !state_events.is_empty() {
                let (sa, ss, sd) =
                    merge_state_catchup(state, room_id, StateCatchupMsg::from_events(state_events));
                stats.state_applied += sa;
                stats.state_skipped += ss;
                stats.state_denied += sd;
                crate::sweep_alloc::add(
                    crate::sweep_alloc::Site::ConvergedRoomId,
                    room_id.len() as u64,
                );
                crate::sweep_alloc::count_room();
                if pdus.is_empty() {
                    return CatchupReplyOutcome::Merged;
                }
            }
            if !pdus.is_empty() && crate::state::selective_in_set(state, room_id) {
                merge_catchup_delta(
                    state,
                    room_id,
                    &RoomLogDelta { pdus, collected_depth: 0 },
                    data_dir,
                    stats,
                );
                crate::sweep_alloc::add(
                    crate::sweep_alloc::Site::ConvergedRoomId,
                    room_id.len() as u64,
                );
                crate::sweep_alloc::count_room();
                return CatchupReplyOutcome::Merged;
            }
        }
        return CatchupReplyOutcome::Empty;
    }

    // The payload, not the key, says which reply this is (design section 3): a state
    // reply is JSON, a history reply a length-prefixed binary delta, and each fails to
    // parse as the other. D1 hash check first, then the selective store gate.
    if let Some(delta) = delta_from_bytes(bytes) {
        if delta.pdus.is_empty() {
            return CatchupReplyOutcome::Empty;
        }
        if let (Some(kh), Some(cluster)) = (key_hash, state.cluster.as_ref()) {
            if let Some(secret) = cluster.room_secret(room_id) {
                if let Some(bad) = delta.pdus.iter().find(|pdu| {
                    crate::substrate::keyexpr::room_hash(&secret, &pdu.room_id) != kh
                }) {
                    cluster.note_hash_mismatch_drop(kh, &bad.room_id);
                    return CatchupReplyOutcome::Empty;
                }
            }
        }
        // If the room was learned via wildcard (room_from_key), promote it first
        // if the delta carries an invite for a local user with a room_secret.
        let mut in_set = crate::state::selective_in_set(state, room_id);
        if !in_set {
            in_set = try_promote_room_from_pdu_delta(state, room_id, &delta);
        }
        if !in_set {
            mrgd_core::wall_eprintln!("[matrix-hs] selective drop: pdu for out-of-set room {room_id}");
            return CatchupReplyOutcome::Empty;
        }
        merge_catchup_delta(state, room_id, &delta, data_dir, stats);
        crate::sweep_alloc::add(
            crate::sweep_alloc::Site::ConvergedRoomId,
            room_id.len() as u64,
        );
        crate::sweep_alloc::count_room();
        CatchupReplyOutcome::Merged
    } else if let Ok(msg) = serde_json::from_slice::<StateCatchupMsg>(bytes) {
        // A paged projection names the cursor to resume after; the merge itself
        // stays exactly the LWW snapshot merge (paging is transport, not semantics).
        let next = msg.next().cloned();
        let events = msg.into_events();
        mrgd_core::wall_eprintln!(
            "[matrix-hs] {label}: state reply on {reply_key}: {} event(s), {} bytes, more={}",
            events.len(),
            bytes.len(),
            next.is_some()
        );
        if let (Some(kh), Some(cluster)) = (key_hash, state.cluster.as_ref()) {
            if let Some(secret) = cluster.room_secret(room_id) {
                if let Some(bad_ev) = events.iter().find(|ev| {
                    crate::substrate::keyexpr::room_hash(&secret, &ev.room_id) != kh
                }) {
                    cluster.note_hash_mismatch_drop(kh, &bad_ev.room_id);
                    return CatchupReplyOutcome::Empty;
                }
            }
        }
        let (sa, ss, sd) =
            merge_state_catchup(state, room_id, StateCatchupMsg::from_events(events));
        stats.state_applied += sa;
        stats.state_skipped += ss;
        stats.state_denied += sd;
        crate::sweep_alloc::add(
            crate::sweep_alloc::Site::ConvergedRoomId,
            room_id.len() as u64,
        );
        crate::sweep_alloc::count_room();
        match next {
            Some(next) => CatchupReplyOutcome::MergedMore(next),
            None => CatchupReplyOutcome::Merged,
        }
    } else {
        mrgd_core::wall_eprintln!(
            "[matrix-hs] {label}: malformed catch-up reply on {reply_key} ({} bytes), skipped",
            bytes.len()
        );
        CatchupReplyOutcome::Unrecognised
    }
}

// state_catchup_page:start
//   purpose: Cut one deterministic page out of a room's current state projection,
//            so a projection larger than max_response_bytes can travel in several
//            replies instead of being refused whole (the oversized marker used to
//            leave the room permanently behind on the querier).
//            Slots are ordered by (event_type, state_key); a page starts strictly
//            after the cursor it was asked with. A single slot that does not fit
//            the cap on its own can never be transported: it is skipped with a
//            loud line and the cursor moves past it, rather than stalling the whole
//            room forever on one event.
//   input:  events - the room's current projection; after - cursor of the previous
//           page (None starts at the beginning); max_bytes - one reply's cap
//           (0 disables the cap: one page with everything)
//   output: StateCatchupMsg with this page and, when more slots follow, its last
//           event's cursor
//   sideEffects: none
// state_catchup_page:end
#[cfg(feature = "cluster")]
pub fn state_catchup_page(
    events: &[StateEvent],
    after: Option<&crate::state::StateCatchupCursor>,
    max_bytes: usize,
) -> crate::state::StateCatchupMsg {
    use crate::state::StateCatchupCursor;
    // Fixed envelope around the per-event JSON: {"events":[ ... ]} plus the
    // optional ,"next":{...}. The per-event sizes and the cursor are counted below.
    const ENVELOPE: usize = 12;
    const NEXT_FIELD: usize = 8;
    let event_len = |ev: &StateEvent| -> usize {
        serde_json::to_vec(&StateDeltaMsg::from(ev))
            .map(|b| b.len())
            .unwrap_or(0)
    };

    let mut sorted: Vec<&StateEvent> = events.iter().collect();
    sorted.sort_by(|a, b| {
        (a.event_type.as_str(), a.state_key.as_str())
            .cmp(&(b.event_type.as_str(), b.state_key.as_str()))
    });
    if let Some(c) = after {
        sorted.retain(|e| {
            (e.event_type.as_str(), e.state_key.as_str())
                > (c.event_type.as_str(), c.state_key.as_str())
        });
    }

    // A slot can only ever travel alone in a minimal page: skip the ones that do
    // not fit even then, with a loud line, so one huge event cannot stall the room.
    let mut page: Vec<StateEvent> = Vec::new();
    let mut sizes: Vec<usize> = Vec::new();
    let mut used = 0usize;
    let fill = if max_bytes == 0 {
        usize::MAX
    } else {
        max_bytes.saturating_sub(ENVELOPE + NEXT_FIELD + 64)
    };
    for ev in &sorted {
        let size = event_len(ev);
        // Worst case for this slot alone: the envelope plus its own cursor (it may
        // be followed by more slots). A slot that cannot fit even then is skipped.
        let cursor_len = serde_json::to_vec(&StateCatchupCursor {
            event_type: ev.event_type.clone(),
            state_key: ev.state_key.clone(),
        })
        .map(|b| b.len())
        .unwrap_or(0);
        if max_bytes > 0 && size + ENVELOPE + NEXT_FIELD + cursor_len > max_bytes {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] state catch-up: slot {} ({:?}) in {} is {size} bytes, over the {max_bytes}-byte cap, skipped",
                ev.event_type, ev.state_key, ev.room_id
            );
            continue;
        }
        // +1 for the comma between events.
        if !page.is_empty() && used.saturating_add(size + 1) > fill {
            break;
        }
        used += size;
        page.push((*ev).clone());
        sizes.push(size);
    }

    // Exact fit: the estimate above reserves a fixed margin; if the real envelope
    // (long cursor strings included) still exceeds the cap, drop the tail.
    loop {
        let next = page.last().and_then(|last| {
            let last_key = (last.event_type.as_str(), last.state_key.as_str());
            sorted
                .iter()
                .any(|e| (e.event_type.as_str(), e.state_key.as_str()) > last_key)
                .then(|| StateCatchupCursor {
                    event_type: last.event_type.clone(),
                    state_key: last.state_key.clone(),
                })
        });
        let cursor = next
            .as_ref()
            .and_then(|c| serde_json::to_vec(c).ok())
            .map(|b| b.len() + NEXT_FIELD)
            .unwrap_or(0);
        let total =
            ENVELOPE + sizes.iter().sum::<usize>() + page.len().saturating_sub(1) + cursor;
        if max_bytes == 0 || total <= max_bytes || page.len() <= 1 {
            return crate::state::StateCatchupMsg::from_page(page, next);
        }
        page.pop();
        sizes.pop();
    }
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
//           budget; label — how this pass names itself in log lines; progress_log —
//           throttle of the progress line for full rounds, or None to always print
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
    progress_log: Option<&mut crate::requery_backoff::FullRoundLogThrottle>,
    max_response_bytes: usize,
) -> std::collections::HashSet<String> {
    let mut converged: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut answered: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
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
    //
    // A targeted pass asks only the rooms it names, so it starts from those names:
    // enumerating the whole set to filter it away again was the idle pass's cost (a
    // pending-invite catch-up of one room walked all rooms first). The full pass still
    // enumerates everything, which is how a never-seen room is found.
    // targeted_set_shortcut:start
    //   purpose: Build the set a pass may ask about: the named rooms for Targeted,
    //            the whole node set for Full.
    //   input:  state, scope
    //   output: sorted, deduplicated room ids
    //   sideEffects: takes the room/state/timeline locks (Full only)
    // targeted_set_shortcut:end
    let mut known: Vec<String> = match scope {
        crate::requery_backoff::PassScope::Targeted(names) => names.clone(),
        _ => {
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
            known
        }
    };
    known.sort();
    known.dedup();
    let set: Vec<(String, String)> = known
        .into_iter()
        .filter(|room_id| crate::state::selective_in_set(state, room_id))
        .map(|room_id| {
            let hash = state
                .cluster
                .as_ref()
                .and_then(|c| c.room_hash_for(&room_id))
                .unwrap_or_default();
            (room_id, hash)
        })
        .collect();

    // Selective pull: ask only the rooms this node may hold — its own set (local
    // member, secret-only room, pending invite) filtered by selective_in_set. The
    // Full pass no longer adds the wildcard leaves: those pull every room on every
    // node, which is the isolation break; a never-seen room still enters the set via
    // the targeted catch-up path (invite / 404) and is then asked by its own key.
    let hist_keys = crate::requery_backoff::query_keys(prefix, "history", scope, &set);
    for hist_key in &hist_keys {
    crate::sweep_alloc::add(crate::sweep_alloc::Site::CatchupQueries, 1);
    // Consolidation must be off: the catch-up key serves more than one reply kind
    // (history delta, state projection, relay envelopes) and zenoh's default (AUTO)
    // keeps only the last sample per key, silently swallowing the others. Same rule
    // as the new-layout loop below.
    match session
        .get(hist_key)
        .consolidation(zenoh::query::ConsolidationMode::None)
        .timeout(timeout)
        .await
    {
        Ok(replies) => {
            while let Ok(Ok(reply)) = tokio::time::timeout(timeout, replies.recv_async()).await {
                let sample = match reply.result() {
                    Ok(s) => s,
                    Err(e) => {
                        mrgd_core::wall_eprintln!("[matrix-hs] {label}: reply error: {e}");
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
                    .or_else(|| crate::substrate::keyexpr::room_hash_from_key(&reply_key, prefix, "catchup"))
                    .map(|h| h.to_string());
                let Some(room_id) = key_hash
                    .as_ref()
                    .and_then(|h| state.cluster.as_ref().and_then(|c| c.room_id_for_hash(h)))
                    .or_else(|| ClusterState::room_from_key(&reply_key, prefix, "history"))
                else {
                    mrgd_core::wall_eprintln!("[matrix-hs] {label}: unexpected or unowned reply key {reply_key}");
                    continue;
                };
                *answered.entry(room_id.clone()).or_insert(0) += 1;
                let bytes = sample.payload().to_bytes();
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] {label}: reply on {reply_key}: {} bytes",
                    bytes.len()
                );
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
                    mrgd_core::wall_eprintln!(
                        "[matrix-hs] {label}: oversized catch-up history response on {reply_key} ({reason}), refused"
                    );
                    continue;
                }
                // A reply we cannot parse is dropped rather than trusted: this is a
                // peer's payload, and delta_from_bytes runs before any signature is
                // checked. The empty-room sentinel (4 zero bytes) parses fine and
                // falls out at the is_empty() check inside the helper.
                //
                // This key serves every reply kind (relay envelopes, history delta,
                // state projection), so the helper above decides by PAYLOAD, never by
                // key. Before that, a state projection was parsed as a delta, failed,
                // and was logged "malformed delta ... skipped": a join membership PDU
                // never reached room_state on this node.
                #[cfg(feature = "cluster")]
                {
                    let out = merge_catchup_reply(
                        state,
                        &room_id,
                        key_hash.as_deref(),
                        &bytes,
                        data_dir,
                        stats,
                        &label,
                        &reply_key,
                    );
                    if out.merged() {
                        converged.insert(room_id.to_string());
                    }
                }
            }
        }
        Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] {label}: GET {hist_key}: {e}"),
    }
    }

    // State (Phase 1 P1.1) — same legacy leaves, same rule. A projection larger
    // than max_response_bytes travels as several pages: the reply names the cursor
    // of its last slot and we ask again with that cursor as the GET payload, until
    // a reply carries none. Bounded, so a peer that keeps answering "more" cannot
    // hold the pass forever.
    let state_keys = crate::requery_backoff::query_keys(prefix, "state", scope, &set);
    for state_key in &state_keys {
    // state_catchup_page_loop:start
    //   purpose: Ask one state key page by page until the projection is complete.
    //            Each page is merged by the ordinary LWW snapshot merge; the cursor
    //            only decides WHICH slots the next reply carries.
    //   input:  state_key; timeout; max_response_bytes
    //   output: none (merges and logs page by page)
    //   sideEffects: several Zenoh GETs, merges into room_state
    // state_catchup_page_loop:end
    let mut cursor: Option<crate::state::StateCatchupCursor> = None;
    for page_no in 0..STATE_CATCHUP_MAX_PAGES {
    crate::sweep_alloc::add(crate::sweep_alloc::Site::CatchupQueries, 1);
    let mut get = session.get(state_key).timeout(timeout);
    if let Some(c) = cursor.as_ref() {
        match serde_json::to_vec(c) {
            Ok(payload) => get = get.payload(payload),
            Err(e) => {
                mrgd_core::wall_eprintln!("[matrix-hs] {label} (state): cursor encode: {e}");
                break;
            }
        }
    }
    let mut next: Option<crate::state::StateCatchupCursor> = None;
    match get.await {
        Ok(replies) => {
            while let Ok(Ok(reply)) = tokio::time::timeout(timeout, replies.recv_async()).await {
                let sample = match reply.result() {
                    Ok(s) => s,
                    Err(e) => {
                        mrgd_core::wall_eprintln!("[matrix-hs] {label} (state): reply error: {e}");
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
                    mrgd_core::wall_eprintln!("[matrix-hs] {label} (state): unexpected or unowned reply key {reply_key}");
                    continue;
                };
                let bytes = sample.payload().to_bytes();
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] {label}: reply on {reply_key}: {} bytes",
                    bytes.len()
                );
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
                    mrgd_core::wall_eprintln!(
                        "[matrix-hs] {label}: oversized catch-up state response on {reply_key} ({reason}), refused"
                    );
                    continue;
                }
                if bytes.is_empty() {
                    continue;
                }
                // One key, several reply kinds: decide by PAYLOAD, not by key, exactly
                // as the history loop above does. Parsing every reply as a state
                // projection turned the WIRE 7.1 empty sentinel (4 zero bytes, sent by
                // a peer that does not know the room yet) into a per-pass loop:
                // "(state): parse for <room>: expected value at line 1 column 1".
                #[cfg(feature = "cluster")]
                {
                    let out = merge_catchup_reply(
                        state,
                        &room_id,
                        key_hash.as_deref(),
                        &bytes,
                        data_dir,
                        stats,
                        &label,
                        &reply_key,
                    );
                    if out.merged() {
                        converged.insert(room_id.to_string());
                    }
                    if let Some(n) = out.next() {
                        let advance = next.as_ref().map_or(true, |cur| {
                            (n.event_type.as_str(), n.state_key.as_str())
                                > (cur.event_type.as_str(), cur.state_key.as_str())
                        });
                        if advance {
                            next = Some(n.clone());
                        }
                    }
                }
            }
        }
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] {label} (state): GET {state_key}: {e}");
            break;
        }
    }
    match next {
        Some(n) => cursor = Some(n),
        None => break,
    }
    if page_no + 1 == STATE_CATCHUP_MAX_PAGES {
        mrgd_core::wall_eprintln!(
            "[matrix-hs] {label} (state): {STATE_CATCHUP_MAX_PAGES} pages on {state_key}, stopping"
        );
    }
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
                        mrgd_core::wall_eprintln!("[matrix-hs] {label}: reply error: {e}");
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
                    mrgd_core::wall_eprintln!("[matrix-hs] {label}: catch-up reply on a foreign key {reply_key}");
                    continue;
                };
                let key_hash = key_hash.to_string();
                let Some(room_id) = state
                    .cluster
                    .as_ref()
                    .and_then(|c| c.room_id_for_hash(&key_hash))
                else {
                    mrgd_core::wall_eprintln!(
                        "[matrix-hs] {label}: drop catch-up reply for unknown room hash {key_hash}"
                    );
                    continue;
                };
                *answered.entry(room_id.clone()).or_insert(0) += 1;
                let bytes = sample.payload().to_bytes();
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] {label}: reply on {reply_key}: {} bytes",
                    bytes.len()
                );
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
                    mrgd_core::wall_eprintln!(
                        "[matrix-hs] {label}: oversized catch-up response on {reply_key} ({reason}), refused"
                    );
                    continue;
                }
                if bytes.is_empty() {
                    continue;
                }
                // One key, several reply kinds: the helper decides by payload.
                #[cfg(feature = "cluster")]
                {
                    let out = merge_catchup_reply(
                        state,
                        &room_id,
                        Some(&key_hash),
                        &bytes,
                        data_dir,
                        stats,
                        &label,
                        &reply_key,
                    );
                    if out.merged() {
                        converged.insert(room_id);
                    }
                }
            }
        }
        Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] {label}: GET {cu_key}: {e}"),
    }
    }

    if let Some(line) = crate::sweep_alloc::format_summary_if_worth_it(&label) {
        eprintln!("{line}");
    }
    // Per-room replication progress: what was asked, what answered and what merged.
    // Printed every pass so a pair that stays linked for hours without a room moving
    // is visible in the node log alone, without turning on the full DBG stream.
    if !set.is_empty() {
        let mut asked_total = 0usize;
        let mut parts: Vec<String> = Vec::new();
        for (room_id, hash) in &set {
            let one = vec![(room_id.clone(), hash.clone())];
            let asked: usize = ["history", "state", "catchup"]
                .iter()
                .map(|leaf| crate::requery_backoff::query_keys(prefix, leaf, scope, &one).len())
                .sum();
            asked_total += asked;
            let ans = answered.get(room_id).copied().unwrap_or(0);
            let merged = usize::from(converged.contains(room_id));
            if ans > 0 || merged > 0 {
                parts.push(format!(
                    "{room_id}:asked={asked}/answered={ans}/merged={merged}"
                ));
            }
        }
        let answered_total = answered.values().sum::<usize>();
        let merged_total = converged.len();
        let round = crate::requery_backoff::RoundAggregate {
            rooms: set.len(),
            asked: asked_total,
            answered: answered_total,
            merged: merged_total,
        };
        stats.rooms = round.rooms;
        stats.asked = round.asked;
        stats.answered = round.answered;
        stats.merged = round.merged;
        // A full round that asked keys but moved nothing repeats for hours under
        // host pressure: its line is throttled and the held-back aggregate rides on
        // the next one. A round with progress prints every time.
        let printed = match progress_log {
            Some(throttle) if matches!(scope, crate::requery_backoff::PassScope::Full) => {
                throttle.allow(round)
            }
            _ => Some(round),
        };
        if let Some(agg) = printed {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] replic progress [{label}]: rooms={} asked={} answered={} merged={} {}",
                agg.rooms,
                agg.asked,
                agg.answered,
                agg.merged,
                if agg == round {
                    parts.join(" ")
                } else {
                    String::new()
                }
            );
        }
    }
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
        None,
        max_response_bytes,
    )
    .await
}

// try_promote_room_from_pdu_delta:start
//   purpose: Check if a PDU delta contains an invite for a local user with a
//            room_secret, and if so, promote the room into the selective set by
//            recording the secret. This mirrors the promotion logic in
//            merge_state_catchup for state events, but operates on PDU deltas
//            from history catch-up.
//   input:  state — Arc<AppState>; room_id — the room the delta is for;
//           delta — RoomLogDelta received from a peer history queryable
//   output: bool — true if the room was promoted (secret recorded)
//   sideEffects: may persist the room secret and mutate cluster maps
// try_promote_room_from_pdu_delta:end
#[cfg(feature = "cluster")]
fn try_promote_room_from_pdu_delta(
    state: &std::sync::Arc<AppState>,
    room_id: &str,
    delta: &crate::substrate::matrix_events::RoomLogDelta,
) -> bool {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;

    for pdu in &delta.pdus {
        if pdu.kind != "m.room.member" || pdu.room_id != room_id {
            continue;
        }
        let content_val: serde_json::Value = match serde_json::from_slice(&pdu.content) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let membership = content_val
            .get("membership")
            .and_then(|m| m.as_str());
        if membership != Some("invite") {
            continue;
        }
        let invited_user = match content_val.get("state_key").and_then(|k| k.as_str()) {
            Some(k) => k,
            None => continue,
        };
        if !crate::state::is_local_user(state, invited_user) {
            continue;
        }
        let Some(sec_b64) = content_val.get("room_secret").and_then(|s| s.as_str()) else {
            continue;
        };
        let Ok(secret) = URL_SAFE_NO_PAD.decode(sec_b64) else {
            continue;
        };
        if secret.len() != 32 {
            continue;
        }
        if crate::state::selective_note_invite(state, room_id, &secret, invited_user) {
            return true;
        }
    }
    false
}

// CONTRACT: What of a merge may join the timeline: events whose ancestors are
// all here, oldest first. `held_back` are earlier ones the merge may have freed.
fn in_causal_order<'a>(
    state: &AppState,
    room_id: &str,
    new: Vec<&'a crate::substrate::matrix_events::Pdu>,
    held_back: &'a [crate::substrate::matrix_events::Pdu],
) -> Vec<&'a crate::substrate::matrix_events::Pdu> {
    if new.is_empty() && held_back.is_empty() {
        return new;
    }
    let mut pool = new;
    let rooms = state.lock_rooms();
    let Some(log) = rooms.get(room_id) else {
        return pool;
    };
    if !held_back.is_empty() {
        let rt = state.room_timeline.lock().ok();
        let known = rt.as_ref().and_then(|rt| rt.get(room_id));
        pool.extend(
            held_back.iter().filter(|p| !known.is_some_and(|t| t.contains(&p.event_id))),
        );
    }
    if !log.missing_prevs().is_empty() {
        let shown: std::collections::HashSet<&str> =
            log.ordered().iter().map(|p| p.event_id.as_str()).collect();
        pool.retain(|p| shown.contains(p.event_id.as_str()));
    }
    pool.sort_by_key(|p| (p.depth, p.ts, &p.event_id));
    pool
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
//   sideEffects: mutates state.rooms (verified), room_timeline and room_state (verified
//                membership PDUs are projected through the LWW state applier); may append
//                to room journal + pdumeta sidecar; logs rejected count (observ if enabled,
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

    // Not taken is not held: the next pass asks for it again.
    if state.flush_unwritten().is_err() {
        return;
    }

    // Ensure room structures exist.
    state.ensure_room_state(room_id);

    // Judged and added under one gate, let go once the log has them.
    let room_gate = state.room_gate(room_id);
    let gate = room_gate.lock().unwrap_or_else(|e| e.into_inner());
    let permitted = state.permitted_delta(room_id, delta);
    let delta: &crate::substrate::matrix_events::RoomLogDelta = &permitted;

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

    // Events held here but hidden until an ancestor comes: if this delta brings
    // it, they become new to the timeline together with it.
    let held_back: Vec<crate::substrate::matrix_events::Pdu> = match state.lock_rooms().get(room_id) {
        Some(log) if !log.missing_prevs().is_empty() => {
            let shown: std::collections::HashSet<&str> =
                log.ordered().iter().map(|p| p.event_id.as_str()).collect();
            log.delta_signed()
                .pdus
                .into_iter()
                .filter(|p| !shown.contains(p.event_id.as_str()))
                .collect()
        }
        _ => Vec::new(),
    };

    // Merge PDUs into RoomLog (verified — P1.1 internal-task) and collect the new, ACCEPTED ones
    // (not previously known AND actually present in the log after verification — a
    // rejected PDU must never surface to room_timeline/persistence).
    let (new_pdus, rejected): (Vec<&crate::substrate::matrix_events::Pdu>, usize) = {
        let rejected_count = {
            let mut rooms = state.lock_rooms();
            let log = rooms.entry(room_id.to_string()).or_default();
            log.set_ram_window(state.roomlog_ram_window);
            let (_accepted, rejected) = log.apply_delta_verified(delta, &state.key_store);
            rejected
        };
        drop(gate);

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
                                    .map(|e| e.event_id.to_string())
                                    .collect()
                            })
                            .unwrap_or_default(),
                        Err(e) => {
                            mrgd_core::wall_eprintln!("[matrix-hs] catch-up merge: timeline lock (known): {e}");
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
            mrgd_core::wall_eprintln!(
                "[matrix-hs] catch-up merge room={room_id}: rejected={rejected} PDU(s) \
                 failed signature/sender-binding verification"
            );
        }
    }

    // A verified membership PDU is a state event as well as a timeline event. Merging
    // it only into the RoomLog left room_state on the old invite forever: the live
    // state sample has no replay after a warm restart, and the state queryable serves
    // only the local projection, which was never updated. Project the accepted PDUs
    // through the same LWW applier the state channel uses.
    // project_caught_up_state:start
    //   purpose: Apply verified membership PDUs from a catch-up delta to room_state
    //   input:  state, room_id, accepted PDU references
    //   output: none (applications and errors are logged)
    //   sideEffects: may replace a (m.room.member, state_key) slot via LWW
    // project_caught_up_state:end
    {
        let accepted: Vec<&crate::substrate::matrix_events::Pdu> = delta
            .pdus
            .iter()
            .filter(|pdu| {
                state
                    .lock_rooms()
                    .get(room_id)
                    .is_some_and(|log| log.contains_event_id(&pdu.event_id))
            })
            .collect();
        if std::env::var("MATRIX_HS_DBG").is_ok() {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] DBG merge {room_id}: pdus={} accepted={}",
                delta.pdus.len(),
                accepted.len()
            );
        }
        for pdu in accepted {
            if std::env::var("MATRIX_HS_DBG").is_ok() {
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] DBG accepted pdu kind={} id={} ts={} sender={}",
                    pdu.kind, pdu.event_id, pdu.ts, pdu.sender
                );
            }
            if pdu.kind != "m.room.member" {
                continue;
            }
            let Ok(content) = serde_json::from_slice::<serde_json::Value>(&pdu.content) else {
                continue;
            };
            if !matches!(
                content.get("membership").and_then(|m| m.as_str()),
                Some("join" | "invite" | "leave" | "ban")
            ) {
                continue;
            }
            let state_key = content
                .get("state_key")
                .and_then(|k| k.as_str())
                .map(str::to_string)
                .unwrap_or_else(|| pdu.sender.clone());
            let ev = crate::state::StateEvent {
                event_type: pdu.kind.clone(),
                state_key,
                sender: pdu.sender.clone(),
                content,
                event_id: pdu.event_id.clone(),
                room_id: pdu.room_id.clone(),
                origin_server_ts: pdu.ts,
            };
            let ev_type = ev.event_type.clone();
            let ev_key = ev.state_key.clone();
            match state.apply_caught_up_state(ev) {
                Ok(true) => mrgd_core::wall_eprintln!(
                    "[matrix-hs] catch-up state projection: applied {ev_type}/{ev_key} in {room_id}"
                ),
                Ok(false) => {}
                Err(e) => mrgd_core::wall_eprintln!(
                    "[matrix-hs] catch-up state projection: {ev_type}/{ev_key} in {room_id}: {e}"
                ),
            }
        }
    }

    let new_pdus = in_causal_order(state, room_id, new_pdus, &held_back);

    if new_pdus.is_empty() {
        return;
    }

    // Add new PDUs to room_timeline and optionally persist them.
    state.merge_point("append");
    let mut rt = match state.room_timeline.lock() {
        Ok(g) => g,
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] catch-up merge: timeline lock (write): {e}");
            return;
        }
    };
    let timeline_vec = rt.entry(room_id.to_string()).or_default();

    // Redactions are recorded after this lock is dropped — read paths take
    // room_timeline then redactions, so taking them the other way round here could
    // deadlock.
    let mut arrived_redactions: Vec<(String, serde_json::Value)> = Vec::new();

    let mut appended = false;
    for pdu in &new_pdus {
        // The other pass was here first: nothing of this one is written.
        if timeline_vec.has_message(&pdu.event_id) {
            continue;
        }
        appended = true;
        let pos = state.event_pos(room_id, &pdu.event_id);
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
        // internal-task: persist the signed-PDU meta sidecar for this catch-up PDU too, so a
        // later restart of THIS node replays it as verifiable rather than falling back
        // to an unsigned synthetic Pdu.
        let _ = state.persist_room_pdu_meta(
            room_id,
            &pdu.event_id,
            &pdu.sig,
            &pdu.signer_node,
            &pdu.prev_events,
            pdu.depth,
            &pdu.content,
        );
        // Persist new event to journal (best-effort), after its meta.
        let _ = state.persist_room_event(room_id, &ev);
        let mut entry = crate::state::TimelineEntry::from_json(ev);
        entry.pos = pos;
        timeline_vec.push(entry);
    }

    // Phase 1 GC: apply retention cap to the batch just appended.
    let cap = state.timeline_max_events;
    timeline_vec.trim_to(cap);

    // Notify any waiters (long-poll sync).
    if appended {
        state.notify.notify_waiters();
    }

    drop(rt);

    // The new events are already appended above; drop the duplicate lines on disk
    // right away. The journal is the input: the timeline is capped.
    if let Some(dir) = data_dir {
        crate::persist::compact_room_journal(dir, room_id);
    }

    // Phase 1 GC: cap the RoomLog after a catch-up merge too — a node that has been
    // away can otherwise pull back far more history than its cap allows.
    state.collect_room_log(room_id);

    // Timeline lock released — safe to take the redactions lock now.
    for (target, redaction_ev) in arrived_redactions {
        if let Err(e) = state.mark_redacted(room_id, &target, redaction_ev) {
            mrgd_core::wall_eprintln!("[matrix-hs] caught-up redaction of {target}: {e}");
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
    msg: crate::state::StateCatchupMsg,
) -> (usize, usize, usize) {
    let mut events = msg.into_events();
    // A state event joins only the room whose channel it came by.
    let foreign = events.len();
    events.retain(|ev| ev.room_id == room_id);
    if events.len() < foreign {
        mrgd_core::wall_eprintln!("[matrix-hs] DENY {} state event(s) of other rooms in {room_id}", foreign - events.len());
    }
    // selective_store_gate:start
    //   purpose: Store replicated state only for rooms in this node's selective
    //            set. A batch carrying an invite for a local user promotes the
    //            room into the set first (recording the secret it carries); any
    //            other batch for an out-of-set room is dropped, not stored, so a
    //            node with no membership keeps zero bytes of the room
    //            (docs/selective-replication.md section 8 step 2). Pure wire
    //            discovery does not promote: isolation requires that a node hold no
    //            rooms without its own users.
    //   input:  state, room_id, msg
    //   output: none (drops print one line and return)
    //   sideEffects: may record the room secret via selective_note_invite
    // selective_store_gate:end
    if !crate::state::selective_in_set(state, room_id) {
        let mut promoted = false;
        for ev in &events {
            if ev.event_type == "m.room.member"
                && ev.content.get("membership").and_then(|m| m.as_str()) == Some("invite")
                && crate::state::is_local_user(state, &ev.state_key)
            {
                if let Some(sec_b64) =
                    ev.content.get("room_secret").and_then(|s| s.as_str())
                {
                    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
                    if let Ok(secret) = URL_SAFE_NO_PAD.decode(sec_b64) {
                        if crate::state::selective_note_invite(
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
            mrgd_core::wall_eprintln!("[matrix-hs] selective drop: state for out-of-set room {room_id}");
            return (0, 0, 0);
        }
        return merge_state_catchup(
            state,
            room_id,
            crate::state::StateCatchupMsg::from_events(events.clone()),
        );
    }
    let mut applied = 0usize;
    let mut skipped = 0usize;
    let mut denied = 0usize;

    for ev in events {
        mrgd_core::wall_eprintln!(
            "[matrix-hs] state catch-up candidate room={room_id} {}/{} ts={} id={}",
            ev.event_type, ev.state_key, ev.origin_server_ts, ev.event_id
        );
        match state.apply_caught_up_state(ev) {
            Ok(true) => applied += 1,
            Ok(false) => skipped += 1,
            Err(e) => {
                denied += 1;
                mrgd_core::wall_eprintln!("[matrix-hs] state catch-up error for {room_id}: {e}");
            }
        }
    }

    mrgd_core::wall_eprintln!(
        "[matrix-hs] state catch-up for {room_id}: applied {applied}, skipped {skipped}, denied {denied}"
    );
    (applied, skipped, denied)
}

// resolve_targeted_room:start
//   purpose: Resolve one concrete new-layout query hash ("<prefix>/r/<hash>/...") to its
//            room for the catch-up/state queryables, and re-register the hash in the
//            cluster table on a miss. drop_if_unreferenced removes the ClusterState
//            secret/hash mapping when a node briefly holds no local member or pending
//            invite, but the AppState secret map (create/invite/persist) keeps the
//            secret; without the re-register the queryable answers a targeted query with
//            only the empty 4-byte sentinel and the querier counts replies=0.
//   input:  state — AppState; hash — the 26-char room hash from the query key
//   output: Some((room_id, hash)) when this node holds a matching secret; None otherwise
//   sideEffects: on a recovered miss, re-inserts the room secret and hash into ClusterState
// resolve_targeted_room:end
fn resolve_targeted_room(state: &AppState, hash: &str) -> Option<(String, String)> {
    let cluster = state.cluster.as_ref()?;
    if let Some(room_id) = cluster.room_id_for_hash(hash) {
        return Some((room_id, hash.to_string()));
    }
    let recovered = {
        let secrets = state.room_secrets.lock().ok()?;
        let mut hit: Option<(String, Vec<u8>)> = None;
        for (room_id, secret) in secrets.iter() {
            if crate::substrate::keyexpr::room_hash(secret.as_slice(), room_id.as_str()) == hash {
                hit = Some((room_id.clone(), secret.clone()));
                break;
            }
        }
        hit
    };
    if let Some((room_id, secret)) = recovered {
        cluster.set_room_secret(&room_id, secret);
        return Some((room_id, hash.to_string()));
    }
    None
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
                if wanted.is_empty() {
                    let _ = query.reply(query.key_expr().as_str(), vec![0u8; 4]).await;
                }
                for room_id in wanted {
                    let room_id_for_disk = room_id.clone();
                    let delta_bytes: Vec<u8> = if state_clone.roomlog_ram_window > 0 {
                        if let Some(dir) = state_clone.persist.data_dir.clone() {
                            crate::persist::off_executor(move || {
                                let delta = crate::persist::read_room_journal_delta(&dir, &room_id_for_disk);
                                delta_to_bytes(&delta)
                            })
                        } else {
                            Vec::new()
                        }
                    } else {
                        state_clone
                            .lock_rooms()
                            .get(&room_id)
                            .map(|log| delta_to_bytes(&log.delta_signed()))
                            .unwrap_or_default()
                    };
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
                        mrgd_core::wall_eprintln!(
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
                        mrgd_core::wall_eprintln!("[matrix-hs] state queryable: room_state lock: {e}");
                        continue;
                    }
                };
                let wanted = ClusterState::rooms_for_query(
                    query.key_expr().as_str(),
                    &prefix_clone,
                    "state",
                    known,
                );
                if wanted.is_empty() {
                    let _ = query.reply(query.key_expr().as_str(), vec![0u8; 4]).await;
                }
                // A paged request names the cursor of the last slot it holds;
                // a plain request (or an old peer) starts at the beginning.
                let cursor: Option<crate::state::StateCatchupCursor> = query
                    .payload()
                    .and_then(|p| serde_json::from_slice(&p.to_bytes()).ok());
                for room_id in wanted {
                    let state_bytes: Vec<u8> = match state_clone.room_state.lock() {
                        Ok(rs) => match rs.get(&room_id) {
                            Some(events) => {
                                let msg = state_catchup_page(
                                    events,
                                    cursor.as_ref(),
                                    max_response_bytes,
                                );
                                serde_json::to_vec(&msg).unwrap_or_default()
                            }
                            None => Vec::new(),
                        },
                        Err(e) => {
                            mrgd_core::wall_eprintln!("[matrix-hs] state queryable: room_state lock: {e}");
                            continue;
                        }
                    };
                    let reply_key = format!(
                        "{prefix_clone}/{}/state",
                        crate::substrate::keyexpr::encode_segment(&room_id)
                    );
                    if let Some(marker) = catchup_oversized_refusal(&state_bytes, max_response_bytes) {
                        mrgd_core::wall_eprintln!(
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

    // New-layout state queryable: "<prefix>/r/*/state". The legacy wildcard above
    // cannot answer a selective room's state query: that room is asked on its hash key,
    // and a missed membership state sample would otherwise have no catch-up path at all.
    // Answers only the room named by the hash in the key, from this node's room_state.
    // serve_queryables_selective_state:start
    //   purpose: Serve current room state for new-layout targeted catch-up queries
    //            "<prefix>/r/<hash>/state" and the wildcard "<prefix>/r/*/state".
    //   input:  query, session state, prefix, max_response_bytes
    //   output: replies with StateCatchupMsg bytes (or a 4-byte empty sentinel)
    //   sideEffects: none beyond the replies; no room is created by a query
    // serve_queryables_selective_state:end
    {
        let state_r_wild = format!("{prefix}/r/*/state");
        let qable_state_r = match qsession
            .clone()
            .declare_queryable(&state_r_wild)
            .allowed_origin(zenoh::sample::Locality::Remote)
            .await
        {
            Ok(q) => q,
            Err(e) => {
                return (guard, Some(format!("declare_queryable({state_r_wild}): {e}")));
            }
        };
        let handler_state_r = qable_state_r.handler().clone();
        let state_weak = Arc::downgrade(state);
        let prefix_clone = prefix.clone();
        let qable_state_r_task = tokio::spawn(async move {
            while let Ok(query) = handler_state_r.recv_async().await {
                let Some(state_clone) = state_weak.upgrade() else { return };
                let qkey = query.key_expr().as_str().to_string();
                let wanted: Vec<(String, String)> =
                    match crate::substrate::keyexpr::room_hash_from_any_r_key(&qkey, &prefix_clone)
                    {
                        Some((hash, _)) => resolve_targeted_room(&state_clone, hash)
                            .map(|(room_id, h)| vec![(room_id, h)])
                            .unwrap_or_default(),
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
                if wanted.is_empty() {
                    let _ = query.reply(query.key_expr().as_str(), vec![0u8; 4]).await;
                }
                let cursor: Option<crate::state::StateCatchupCursor> = query
                    .payload()
                    .and_then(|p| serde_json::from_slice(&p.to_bytes()).ok());
                for (room_id, hash) in wanted {
                    if !crate::state::selective_in_set(&state_clone, &room_id) {
                        continue;
                    }
                    let state_bytes: Vec<u8> = match state_clone.room_state.lock() {
                        Ok(rs) => rs
                            .get(&room_id)
                            .map(|events| {
                                let msg = state_catchup_page(
                                    events,
                                    cursor.as_ref(),
                                    max_response_bytes,
                                );
                                serde_json::to_vec(&msg).unwrap_or_default()
                            })
                            .unwrap_or_default(),
                        Err(_) => Vec::new(),
                    };
                    let reply_key = format!("{prefix_clone}/r/{hash}/state");
                    if let Some(marker) =
                        catchup_oversized_refusal(&state_bytes, max_response_bytes)
                    {
                        mrgd_core::wall_eprintln!(
                            "[matrix-hs] new-layout state catch-up query for {room_id}: response {} bytes exceeds limit {max_response_bytes}, refusing",
                            state_bytes.len()
                        );
                        let _ = query.reply(&reply_key, marker).await;
                    } else {
                        let _ = query.reply(&reply_key, state_bytes).await;
                    }
                }
            }
        });
        guard.held.push(Box::new(qable_state_r));
        guard.tasks.push(qable_state_r_task);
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
                if std::env::var("MATRIX_HS_DBG").is_ok() {
                    eprintln!("[qable_catchup] REGISTER node key={catchup_wild} FAILED: {e}");
                }
                return (guard, Some(format!("declare_queryable({catchup_wild}): {e}")));
            }
        };
        if std::env::var("MATRIX_HS_DBG").is_ok() {
            eprintln!("[qable_catchup] REGISTER node key={catchup_wild} ok");
        }
        let handler = qable_catchup.handler().clone();
        let state_weak = Arc::downgrade(state);
        let prefix_clone = prefix.clone();
        let qable_catchup_task = tokio::spawn(async move {
            while let Ok(query) = handler.recv_async().await {
                let Some(state_clone) = state_weak.upgrade() else { return };
                let qkey = query.key_expr().as_str().to_string();
                if std::env::var("MATRIX_HS_DBG").is_ok() {
                    eprintln!("[qable_catchup] NODE query key={qkey}");
                }
                let wanted: Vec<(String, String)> =
                    match crate::substrate::keyexpr::room_hash_from_any_r_key(&qkey, &prefix_clone)
                    {
                        Some((hash, _)) => resolve_targeted_room(&state_clone, hash)
                            .map(|(room_id, h)| vec![(room_id, h)])
                            .unwrap_or_default(),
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
                if wanted.is_empty() {
                    if std::env::var("MATRIX_HS_DBG").is_ok() {
                        eprintln!("[qable_catchup] NODE wanted=0 key={qkey} (sentinel reply)");
                    }
                    let _ = query.reply(query.key_expr().as_str(), vec![0u8; 4]).await;
                }
                for (room_id, hash) in wanted {
                    if !crate::state::selective_in_set(&state_clone, &room_id) {
                        if std::env::var("MATRIX_HS_DBG").is_ok() {
                            eprintln!("[qable_catchup] NODE skip out-of-set room={room_id} key={qkey}");
                        }
                        continue;
                    }
                    let reply_key = format!("{prefix_clone}/r/{hash}/catchup");
                    if std::env::var("MATRIX_HS_DBG").is_ok() {
                        eprintln!("[qable_catchup] NODE served key={qkey} room={room_id} hash={hash} (delta then state on this reply)");
                    }
                    let room_id_for_disk = room_id.clone();
                    let delta: Vec<u8> = if state_clone.roomlog_ram_window > 0 {
                        if let Some(dir) = state_clone.persist.data_dir.clone() {
                            crate::persist::off_executor(move || {
                                let delta = crate::persist::read_room_journal_delta(&dir, &room_id_for_disk);
                                delta_to_bytes(&delta)
                            })
                        } else {
                            Vec::new()
                        }
                    } else {
                        state_clone
                            .lock_rooms()
                            .get(&room_id)
                            .map(|log| delta_to_bytes(&log.delta_signed()))
                            .unwrap_or_default()
                    };
                    // A known room with no events still replies: the 4-byte zero delta
                    // sentinel (WIRE 7.1).
                    let payload = if delta.is_empty() { vec![0u8; 4] } else { delta };
                    if std::env::var("MATRIX_HS_DBG").is_ok() {
                        mrgd_core::wall_eprintln!(
                            "[matrix-hs] DBG serve catchup {room_id}: delta={} state_pending",
                            payload.len()
                        );
                    }
                    if let Some(marker) = catchup_oversized_refusal(&payload, max_response_bytes) {
                        mrgd_core::wall_eprintln!(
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
                                let msg: crate::state::StateCatchupMsg = events.into();
                                serde_json::to_vec(&msg).unwrap_or_default()
                            })
                            .unwrap_or_default(),
                        Err(_) => Vec::new(),
                    };
                    if std::env::var("MATRIX_HS_DBG").is_ok() {
                        mrgd_core::wall_eprintln!(
                            "[matrix-hs] DBG serve catchup {room_id}: state={} bytes",
                            state_bytes.len()
                        );
                    }
                    if state_bytes.is_empty() {
                        continue;
                    }
                    if let Some(marker) =
                        catchup_oversized_refusal(&state_bytes, max_response_bytes)
                    {
                        mrgd_core::wall_eprintln!(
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
        .and_then(|c| c.own_node_invite_wildcard())
    {
        let invite_session = qsession.clone();
        let state_weak = Arc::downgrade(state);
        let prefix_clone = prefix.clone();
        let invite_task = tokio::spawn(async move {
            let subscriber = match invite_session.declare_subscriber(&own_key).await {
                Ok(sub) => sub,
                Err(e) => {
                    mrgd_core::wall_eprintln!("[matrix-hs] startup: declare_subscriber({own_key}): {e}");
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
            .unwrap_or(30000);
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
    //     A peer re-announces its key when it sees us join (or answers our announce),
    //     and both sides poll the peer set on a 5 s tick, so this legitimately takes
    //     longer than one tick; anything under ~10 s would time out every time.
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
                mrgd_core::wall_println!(
                    "cluster mode: no Zenoh peers after {no_peer_wait_ms} ms — \
                     nothing to catch up from"
                );
                break;
            }
            if peers_seen && waited >= key_wait_ms {
                mrgd_core::wall_println!(
                    "cluster mode: peers found but no peer signing key after \
                     {key_wait_ms} ms — history catch-up will reject their events"
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

// startup_invite_discovery:start
//   purpose: Startup pass over an empty set: fetch THIS node's concrete invite key
//            (<prefix>/n/<own hash>/invite) and feed every reply through the same
//            handler as a live invite sample. The mesh key is publish-only and Zenoh
//            pub/sub has no replay, so a node that started after the inviter's puts
//            missed its invite (the probe findings: wildcard GETs answer 0 replies
//            through a star relay). The relay's invite mailbox replays the stored
//            signed samples, which is what a fresh node needs to leave M_NOT_FOUND.
//   input:  state; session; prefix; data_dir; server_name — kept for the shared
//           startup signature; cfg — timeouts.
//   output: (accepted_invites, scanned_replies); accepted rooms are recorded as
//           pending invites, subscribed and caught up by the handler itself.
//   sideEffects: one Zenoh concrete GET; the handler may write pending_invites.json,
//                open room subscribers and merge catch-up state.
// startup_invite_discovery:end
#[cfg(feature = "cluster")]
pub async fn startup_invite_discovery(
    state: &Arc<AppState>,
    session: &zenoh::Session,
    prefix: &str,
    data_dir: Option<&Path>,
    server_name: &str,
    cfg: &CatchupConfig,
) -> (usize, usize) {
    let _ = (data_dir, server_name);
    let Some(own_key) = state
        .cluster
        .as_ref()
        .and_then(|c| c.own_node_invite_key())
    else {
        return (0, 0);
    };
    let Ok(replies) = session.get(&own_key).timeout(cfg.timeout).await else {
        mrgd_core::wall_eprintln!("[matrix-hs] startup invite discovery: GET {own_key} failed");
        return (0, 0);
    };
    let mut n_replies = 0usize;
    let mut n_accepted = 0usize;
    while let Ok(Ok(reply)) = tokio::time::timeout(cfg.timeout, replies.recv_async()).await {
        let Ok(sample) = reply.result() else { continue };
        n_replies += 1;
        let bytes = sample.payload().to_bytes();
        if bytes.is_empty() {
            continue;
        }
        let key = sample.key_expr().as_str().to_string();
        if crate::node_invite::handle_invite_sample(state, prefix, &key, bytes.to_vec()).await {
            n_accepted += 1;
        }
    }
    mrgd_core::wall_eprintln!(
        "[matrix-hs] startup invite discovery: scanned {n_replies} invite replies, accepted {n_accepted}"
    );
    (n_accepted, n_replies)
}

// startup_invite_discovery_retry:start
//   purpose: Bounded retries of the startup invite-key fetch for a fresh node whose
//            single pass ran before the relay link existed (observed on the stand: the
//            sweep-alloc line and the zero-reply discovery line both precede
//            "handshake ok", so invites held only by the relay mailbox were missed and
//            join answered M_NOT_FOUND). Runs after the first peer is seen: up to
//            `attempts` concrete GETs of this node's invite key, `interval` apart,
//            stopping at the first attempt that accepts an invite.
//   input:  state — Weak, held strong only for one attempt; session; prefix; data_dir;
//           server_name; cfg — timeouts; attempts — total tries; interval — sleep between
//           tries; shutdown — ends the retry (and its sleep) as soon as the cluster goes.
//   output: (accepted, scanned) totals over all attempts.
//   sideEffects: up to `attempts` Zenoh concrete GETs; may record pending invites, open
//                sinks and merge state for discovered rooms.
// startup_invite_discovery_retry:end
#[cfg(feature = "cluster")]
pub async fn startup_invite_discovery_retry(
    state: &std::sync::Weak<AppState>,
    session: &zenoh::Session,
    prefix: &str,
    data_dir: Option<&Path>,
    server_name: &str,
    cfg: &CatchupConfig,
    attempts: usize,
    interval: Duration,
    mut shutdown: tokio::sync::watch::Receiver<()>,
) -> (usize, usize) {
    let mut accepted = 0usize;
    let mut scanned = 0usize;
    for attempt in 1..=attempts {
        // Upgraded for one attempt only: a strong reference kept across the sleep
        // below would keep the cluster state alive, and with it this very task,
        // so the state's drop could never abort us.
        let Some(state) = state.upgrade() else { break };
        let (a, s) =
            startup_invite_discovery(&state, session, prefix, data_dir, server_name, cfg).await;
        drop(state);
        accepted += a;
        scanned += s;
        if a > 0 {
            break;
        }
        if attempt < attempts {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] startup invite discovery: retry {attempt}/{attempts} accepted 0, rescanning in {}s",
                interval.as_secs()
            );
            // Sleep only while the cluster lives: a shutdown mid-sleep ends the retry
            // instead of leaving a timer pending into the runtime teardown.
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = shutdown.changed() => break,
            }
        }
    }
    (accepted, scanned)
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
        None,
        cfg.max_response_bytes,
    )
    .await;
    if !converged.is_empty() {
        mrgd_core::wall_println!(
            "cluster mode: catch-up complete for {} rooms",
            converged.len()
        );
    } else {
        // Startup invite discovery: a fresh node whose set is empty fetches its own
        // invite key — the relay mailbox replays signed invite samples that the live
        // per-node subscription may have missed (Zenoh pub/sub has no replay).
        let peers = catchup_session.info().peers_zid().await.count();
        if peers > 0 {
            startup_invite_discovery(
                state,
                catchup_session,
                prefix,
                data_dir,
                server_name,
                cfg,
            )
            .await;
        }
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
                mrgd_core::wall_eprintln!("[matrix-hs] discovery subscriber declare failed: {e}");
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
        mrgd_core::wall_eprintln!("[matrix-hs] presence token not declared: queryables are not up");
        return None;
    }
    match tokio::time::timeout(wait, ready.wait()).await {
        Ok(true) => {}
        Ok(false) => {
            mrgd_core::wall_eprintln!("[matrix-hs] presence token not declared: discovery subscription failed");
            return None;
        }
        Err(_) => {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] presence token not declared: discovery not ready after {} ms",
                wait.as_millis()
            );
            return None;
        }
    }
    match declare().await {
        Ok(v) => Some(v),
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] presence token declare failed: {e}");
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
    // Relay deposit announces, as room hashes: filled by the subscriber below, drained
    // by the poll loop into dirty-room hints.
    let (hint_tx, mut hint_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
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
                        None,
                        cfg.max_response_bytes,
                    )
                    .await;
                    if stats.is_systematic_reject() {
                        mrgd_core::wall_println!(
                            "cluster mode: re-query: systematic reject from {} peer(s), backing off",
                            peers.len()
                        );
                    }
                    if !converged.is_empty() {
                        mrgd_core::wall_println!(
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
                    mrgd_core::wall_eprintln!("[matrix-hs] presence subscriber declare failed: {e}; fallback poll only");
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

    // catchup_announce_hints:start
    //   purpose: The relay publishes an empty sample on <prefix>/r/<hash>/announce after
    //            an accepted deposit. Map the opaque hash back to a room of this node's
    //            set and hand it to the poll loop as a dirty hint, so the existing
    //            targeted re-query drains the new state within one poll instead of
    //            waiting for the periodic safety net. A hash this node cannot map is not
    //            its room and is dropped.
    //   input:  session, prefix
    //   output: JoinHandle feeding hint_tx
    //   sideEffects: declares one subscriber <prefix>/r/*/announce
    // catchup_announce_hints:end
    {
        let (session, prefix, hint_tx) = (session.clone(), prefix.clone(), hint_tx.clone());
        handles.push(tokio::spawn(async move {
            let wild = format!("{prefix}/r/*/announce");
            let sub = match session.declare_subscriber(&wild).await {
                Ok(s) => s,
                Err(e) => {
                    mrgd_core::wall_eprintln!("[matrix-hs] announce subscriber declare failed: {e}; dirty hints off");
                    return;
                }
            };
            while let Ok(sample) = sub.recv_async().await {
                let key = sample.key_expr().as_str();
                let Some((hash, _tail)) =
                    crate::substrate::keyexpr::room_hash_from_any_r_key(key, &prefix)
                else {
                    continue;
                };
                if hint_tx.send(hash.to_string()).is_err() {
                    return;
                }
            }
        }));
    }

    // Pending-invite catch-up: its own deferred task with its own interval. It
    // used to run inside the per-poll cluster drain, so an unconverged invite could
    // cost a catch-up pass on every second of the loop. The per-room backoff in
    // room_state still paces each room; this task only decides how often the scan
    // happens.
    // invite_drain_task:start
    //   purpose: Run drain_pending_invite_catchup on a slow fixed interval, apart
    //            from the 1 s poll loop.
    //   input:  state (Weak)
    //   output: JoinHandle
    //   sideEffects: none of its own; the drain may subscribe and merge state
    // invite_drain_task:end
    {
        let state = state.clone();
        handles.push(tokio::spawn(async move {
            const INVITE_DRAIN: Duration = Duration::from_secs(30);
            loop {
                tokio::time::sleep(INVITE_DRAIN).await;
                let Some(st) = state.upgrade() else { return };
                drain_pending_invite_catchup(&st).await;
            }
        }));
    }

    // Fallback peer poll (older-build peers) and dirty-room passes.
    {
        let (state_bg, session_bg, prefix_bg, dir_bg, server_name_bg, mut hint_rx) =
            (state, session, prefix, data_dir, server_name, hint_rx);
        handles.push(tokio::spawn(async move {
            let mut seen: std::collections::HashSet<String> = session_bg
                .info()
                .peers_zid()
                .await
                .map(|z| z.to_string())
                .collect();
            let _ = &server_name_bg;
            let mut backoff = crate::requery_backoff::FullRoundBackoff::new(backstop_secs);
            // Its own instance: a targeted round says nothing about the full
            // round's pacing, and the other way round.
            // targeted_backoff:start
            //   purpose: Pace targeted passes by what they move, as the full round
            //            already is: a round that asked keys and got no answer and no
            //            merge against an unreachable peer must not repeat every poll.
            //            Any answer or merge clears it; a peer appearing still runs its
            //            immediate full pass.
            //   input:  each executed targeted round
            //   output: the instant before which no targeted pass runs
            //   sideEffects: none
            // targeted_backoff:end
            let mut targeted_backoff =
                crate::requery_backoff::FullRoundBackoff::new(backstop_secs);
            let mut targeted_ready = std::time::Instant::now();
            let mut progress_log = crate::requery_backoff::FullRoundLogThrottle::new();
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
                if let Err(e) = drain_cluster_state(state_bg).await {
                    mrgd_core::wall_eprintln!("[matrix-hs] state inbox drain: {e}");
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

                // Relay announce hints: rooms whose hash the relay just reported a
                // deposit for. Mapped through the local hash->room table; a hash we
                // cannot map is not ours. Merged with the fingerprint-dirty set so the
                // planner's Targeted scope drains them in this same poll.
                let mut announced: Vec<String> = Vec::new();
                while let Ok(hash) = hint_rx.try_recv() {
                    if let Some(room) = state_bg
                        .cluster
                        .as_ref()
                        .and_then(|c| c.room_id_for_hash(&hash))
                    {
                        if !announced.contains(&room) {
                            announced.push(room);
                        }
                    }
                }
                let dirty = crate::requery_backoff::merge_dirty_hints(
                    dirty_tracker.update(room_fingerprints(&state_bg)),
                    announced,
                );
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
                    // 751-RQ skip line throttled like the sweep-alloc skip line:
                    // a skip is the quiet branch, it must not log on every poll.
                    if plan.report_skip {
                        eprintln!(
                            "{}",
                            crate::sweep_alloc::reset_and_format(&format!("{label} [skip]"))
                        );
                        eprintln!(
                            "[751-RQ] node={server_name_bg} round=skip full_due={} dirty={}",
                            plan.full_due,
                            dirty.len()
                        );
                        planner.note_reported();
                    }
                    continue;
                }
                // A targeted round that moved nothing holds the next one back: the
                // dirty rooms stay dirty (the tracker keeps them), so nothing is lost
                // and the retry runs when the backoff is due.
                if matches!(plan.scope, crate::requery_backoff::PassScope::Targeted(_))
                    && std::time::Instant::now() < targeted_ready
                {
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
                    Some(&mut progress_log),
                    cfg.max_response_bytes,
                )
                .await;
                let round = stats.round();
                // 751-RQ: one line per executed pass with what the pass actually moved.
                // A full round with zero progress obeys the same throttle as its
                // progress line: both lines print, or neither does.
                if !plan.full_due || !round.is_zero_progress() || progress_log.printed() {
                    eprintln!(
                        "[751-RQ] node={server_name_bg} round=exec full_due={} rooms_answered={} applied={} rejected={}",
                        plan.full_due,
                        converged.len(),
                        stats.applied,
                        stats.rejected
                    );
                }
                // Only a full round says something about the peer's usefulness: a
                // targeted pass asks about rooms that moved locally. It says it to
                // its own backoff, which only holds when the round moved nothing.
                if plan.full_due {
                    backoff.note_round(round);
                } else {
                    targeted_backoff.note_round(round);
                    // No answer and no merge: the peer did not serve this round.
                    // Hold the next targeted pass; anything that comes back
                    // (answered / merged) clears the hold.
                    targeted_ready = if round.answered == 0 && round.merged == 0 {
                        std::time::Instant::now()
                            + Duration::from_secs(targeted_backoff.delay_secs())
                    } else {
                        std::time::Instant::now()
                    };
                }
                planner.note_executed(plan.full_due);
                let _ = dirty_tracker.update(room_fingerprints(&state_bg));
                if backstop_secs > 0 && backoff.delay_secs() > backstop_secs {
                    mrgd_core::wall_println!(
                        "cluster mode: {label}: no progress in full re-query, next in {} s",
                        backoff.delay_secs()
                    );
                }
                if !converged.is_empty() {
                    mrgd_core::wall_println!("cluster mode: {label}: {} room(s) answered", converged.len());
                }
            }
        }));
    }
    RequeryLoop { handles }
}

// drain_invite_backoff:start
//   purpose: Per-room idle detector for the drain pending-invite targeted
//            catch-up. A room whose invite reason never converges would otherwise
//            be queried on every poll, printing a sweep-alloc summary with
//            rooms=0 replies=0 each time. The entry counts consecutive empty
//            passes and stretches the interval exponentially; any progress or a
//            changed reason resets it.
//   input:  fails — consecutive empty passes; reason — (pending, invite-member)
//   output: backoff entry with the next due time
//   sideEffects: none (pure data, stored in the static map below)
// drain_invite_backoff:end
#[cfg(feature = "cluster")]
struct DrainInviteBackoffEntry {
    fails: u32,
    next_due: std::time::Instant,
    last_pending: bool,
    last_invite_member: bool,
}

// drain_invite_delay_secs:start
//   purpose: Exponential backoff for an unconverged invite room: base 60 s,
//            doubling per consecutive empty pass, capped at 1800 s.
//   input:  fails — consecutive empty passes so far
//   output: delay in seconds before the next targeted catch-up
//   sideEffects: none
// drain_invite_delay_secs:end
#[cfg(feature = "cluster")]
fn drain_invite_delay_secs(fails: u32) -> u64 {
    const BASE_SECS: u64 = 60;
    const MAX_SECS: u64 = 1800;
    let shift = fails.min(5);
    BASE_SECS.saturating_mul(1u64 << shift).min(MAX_SECS)
}

// drain_invite_backoff_map:start
//   purpose: Live backoff table for drain pending-invite rooms, keyed by room id.
//   input:  none
//   output: process-wide map (empty on first use)
//   sideEffects: one allocation on first call, then locked mutation per drain pass
// drain_invite_backoff_map:end
#[cfg(feature = "cluster")]
fn drain_invite_backoff_map(
) -> &'static mrgd_core::sync::Mutex<std::collections::HashMap<String, DrainInviteBackoffEntry>> {
    static MAP: std::sync::OnceLock<
        mrgd_core::sync::Mutex<std::collections::HashMap<String, DrainInviteBackoffEntry>>,
    > = std::sync::OnceLock::new();
    MAP.get_or_init(|| mrgd_core::sync::Mutex::new(std::collections::HashMap::new()))
}

// drain_cluster_state:start
//   purpose: For every room currently known locally (state.rooms — mirrors
//            routes/sync.rs::drain_cluster_deltas' room enumeration), drain any
//            pending "state" blobs from its ZenohCrdtSink and merge each into
//            room_state via AppState::apply_remote_state_event (LWW by
//            (origin_server_ts, event_id) per (event_type, state_key) — see module
//            header for the full convergence design and what it does NOT guarantee).
//            Called from routes/sync.rs and routes/sliding_sync.rs alongside
//            drain_cluster_deltas / drain_to_device_gossip / drain_cluster_ephemeral /
//            drain_device_list_gossip, so state convergence runs on the same cadence
//            as the room timeline. Malformed blobs (should not happen — only this
//            module ever publishes on the "state" key) are skipped rather than
//            treated as a hard error, so one bad message cannot fail a live /sync call.
//   input:  state — Arc<AppState> with cluster layer active
//   output: Result<(), HsError>
//   sideEffects: may mutate room_state / room_timeline / stream_pos (via
//                apply_remote_state_event); calls state.notify.notify_waiters() once if
//                any delta was actually applied (batched, not per-delta). The
//                pending-invite catch-up is NOT here: it is its own deferred task,
//                drain_pending_invite_catchup.
// drain_cluster_state:end
#[cfg(feature = "cluster")]
pub async fn drain_cluster_state(state: &Arc<AppState>) -> Result<(), HsError> {
    // What is not taken stays in the inbox until the disk takes writes again.
    if state.flush_unwritten().is_err() {
        return Ok(());
    }

    let cluster = match &state.cluster {
        Some(c) => c,
        None => return Ok(()),
    };

    // Same union as drain_cluster_deltas: rooms learned only via the wildcard discovery
    // subscriber have a sink but no `rooms` entry, and draining just `state.rooms` would
    // leave them without membership/name/power_levels. That gap is not hypothetical —
    // a room created on a peer with no message sent yet publishes on the state channel
    // ONLY, so without this union such a room would never converge here at all.
    let mut room_id_set: std::collections::HashSet<String> = {
        let guard = state
            .rooms
            .lock()
            .map_err(|e| HsError::Internal(e.to_string()))?;
        guard.keys().cloned().collect()
    };
    room_id_set.extend(cluster.list_room_ids());
    let room_ids: Vec<String> = room_id_set.into_iter().collect();

    let state_key = crate::state::ClusterState::state_crdt_key();
    let mut any_applied = false;

    for room_id in &room_ids {
        let blobs = cluster
            .drain_both(room_id, state_key)
            .await
            .map_err(HsError::Internal)?;

        for bytes in blobs {
            let msg: StateDeltaMsg = match serde_json::from_slice(&bytes) {
                Ok(m) => m,
                Err(_) => continue, // malformed sample — skip, never panic on network input
            };
            let ev: StateEvent = msg.into();
            if ev.room_id != *room_id {
                mrgd_core::wall_eprintln!("[matrix-hs] DENY state event of another room in {room_id}");
                continue;
            }
            if state
                .apply_remote_state_event(ev)
                .map_err(HsError::Internal)?
            {
                any_applied = true;
            }
        }
    }

    if any_applied {
        state.notify.notify_waiters();
    }

    Ok(())
}

// drain_pending_invite_catchup:start
//   purpose: Recover a peer's newer membership state PDU that pub/sub missed for a
//            room this node was invited to (it was not subscribed when the PDU was
//            published, and the state channel has no replay), so the invite can
//            converge to join without waiting for another write. Also covers this
//            node as inviter: an invite member event it still holds for some user
//            whose join was published by another node. Runs from its own deferred
//            task with its own interval (spawn_requery_loop) instead of the 1 s
//            cluster drain: an unconverged invite must not cost a catch-up pass on
//            every poll. Only rooms this node holds a secret for can be subscribed
//            at all, so a room without one is skipped instead of printing
//            "no room secret" every pass.
//   input:  state
//   output: none
//   sideEffects: may open subscriptions, run targeted catch-up passes and merge
//                remote state into room_state (never publishes); mutates the
//                per-room invite backoff map
// drain_pending_invite_catchup:end
#[cfg(feature = "cluster")]
pub(crate) async fn drain_pending_invite_catchup(state: &Arc<AppState>) {
    let Some(cluster) = state.cluster.as_ref() else {
        return;
    };
    let mut room_id_set: std::collections::HashSet<String> = {
        let guard = match state.rooms.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        guard.keys().cloned().collect()
    };
    room_id_set.extend(cluster.list_room_ids());
    for room_id in &room_id_set {
        let has_secret = cluster.room_in_selective_set(room_id);
        if !has_secret {
            continue;
        }
        let has_pending = crate::node_invite::has_local_pending_invite(state, room_id);
        let has_invite_member = state
            .room_state
            .lock()
            .ok()
            .and_then(|rs| {
                rs.get(room_id).map(|evs| {
                    evs.iter().any(|ev| {
                        ev.event_type == "m.room.member"
                            && ev.content.get("membership").and_then(|m| m.as_str())
                                == Some("invite")
                    })
                })
            })
            .unwrap_or(false);
        if !(has_pending || has_invite_member) {
            continue;
        }
        // Idle detector: an unconverged invite room must not be queried on
        // every scan — that is the rooms=0 replies=0 spam. Skip silently until
        // the per-room backoff is due; reset on reason change.
        let now = std::time::Instant::now();
        let due = match drain_invite_backoff_map().lock() {
            Ok(guard) => match guard.get(room_id) {
                Some(e)
                    if e.last_pending == has_pending
                        && e.last_invite_member == has_invite_member =>
                {
                    now >= e.next_due
                }
                _ => true,
            },
            Err(_) => true,
        };
        if !due {
            continue;
        }
        // Subscribe first, query second, so nothing falls in the gap.
        // drain_subscribe_quiet_no_secret:start
        //   purpose: The no-secret refusal is known and actionable by nobody, yet it
        //            printed one line per drain tick. Keep it off the log; every
        //            OTHER Err from ensure_subscribed prints exactly as before.
        //   input:  cluster, room_id
        //   output: ()
        //   sideEffects: may open a subscription (ensure_subscribed unchanged)
        // drain_subscribe_quiet_no_secret:end
        if let Err(e) = cluster.ensure_subscribed(room_id).await {
            let no_secret = e == format!("no room secret for {room_id}");
            if !no_secret {
                mrgd_core::wall_eprintln!("[matrix-hs] drain subscribe {room_id}: {e}");
            }
        }
        let session = cluster.session();
        let prefix = cluster.key_prefix().to_string();
        let data_dir = state.persist.data_dir.as_deref();
        let cfg = cluster.catchup_config();
        let converged = crate::catchup::catchup_room(
            state,
            &session,
            &prefix,
            data_dir,
            room_id,
            cfg.timeout,
            "drain pending-invite state catch-up",
            cfg.max_response_bytes,
        )
        .await;
        // Progress (a peer answered) clears the backoff; an empty pass
        // stretches it. A changed reason starts over.
        let reset = !converged.is_empty();
        if let Ok(mut guard) = drain_invite_backoff_map().lock() {
            if reset {
                guard.remove(room_id);
            } else {
                let fails = guard
                    .get(room_id)
                    .map(|e| {
                        if e.last_pending == has_pending
                            && e.last_invite_member == has_invite_member
                        {
                            e.fails.saturating_add(1)
                        } else {
                            0
                        }
                    })
                    .unwrap_or(0);
                let delay = drain_invite_delay_secs(fails);
                guard.insert(
                    room_id.clone(),
                    DrainInviteBackoffEntry {
                        fails,
                        next_due: now + std::time::Duration::from_secs(delay),
                        last_pending: has_pending,
                        last_invite_member: has_invite_member,
                    },
                );
            }
        }
        let _ = converged;
    }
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
        Arc<mrgd_core::sync::Mutex<Vec<u64>>>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let n = Arc::new(AtomicUsize::new(0));
        let times = Arc::new(mrgd_core::sync::Mutex::new(Vec::new()));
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
        let (tx, _n, t) = rig(CatchupStats { applied: 0, rejected: 1, ..Default::default() });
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

    // One key serves several reply kinds: a state projection must be merged, not
    // dropped as a malformed history delta (the "malformed delta ... skipped" loop
    // that left a join membership PDU out of room_state).
    #[test]
    fn catchup_reply_state_json_is_merged_not_dropped() {
        use crate::state::StateCatchupMsg;
        use crate::state::StateEvent;

        let state = AppState::new();
        let room_id = "!catchup-mixed:localhost";
        state.ensure_room_state(room_id);
        let join = StateEvent {
            event_type: "m.room.member".to_string(),
            state_key: "@bob:localhost".to_string(),
            sender: "@bob:localhost".to_string(),
            content: serde_json::json!({"membership": "join"}),
            event_id: "$join-1".to_string(),
            room_id: room_id.to_string(),
            origin_server_ts: 5000,
        };
        let bytes = serde_json::to_vec(&StateCatchupMsg::from_events(vec![join])).unwrap();
        assert!(delta_from_bytes(&bytes).is_none(), "precondition: not a history delta");

        let mut stats = CatchupStats::default();
        let out = merge_catchup_reply(
            &state,
            room_id,
            None,
            &bytes,
            None,
            &mut stats,
            "test",
            &format!("{}/{room_id}/catchup", "p"),
        );
        assert!(matches!(out, CatchupReplyOutcome::Merged), "state reply must merge");
        let rs = state.room_state.lock().unwrap();
        let got = rs.get(room_id).expect("room_state after merge");
        assert!(
            got.iter().any(|ev| ev.event_type == "m.room.member"
                && ev.state_key == "@bob:localhost"
                && ev.content.get("membership").and_then(|m| m.as_str()) == Some("join")),
            "the join membership must be in room_state, got {got:?}"
        );
    }

    // The relay mailbox carries a per-event state delta (publish_state_event seals a
    // bare StateDeltaMsg), not a StateCatchupMsg wrapper. Only the wrapper was
    // recognised on the relay branch, so an unsealed membership envelope was dropped
    // as unparseable and the member stayed at invite. Pin the exact producer bytes.
    #[test]
    fn relay_state_delta_payload_is_recognised() {
        use crate::state::StateEvent;

        let room_id = "!relay-state:localhost";
        let join = StateEvent {
            event_type: "m.room.member".to_string(),
            state_key: "@bob:localhost".to_string(),
            sender: "@bob:localhost".to_string(),
            content: serde_json::json!({"membership": "join"}),
            event_id: "$join-relay-1".to_string(),
            room_id: room_id.to_string(),
            origin_server_ts: 5000,
        };
        let plain =
            crate::state::state_delta_wire(&join).expect("state delta wire");
        assert!(
            delta_from_bytes(&plain).is_none(),
            "precondition: a state delta is not a history delta"
        );

        let events = state_events_from_plain(&plain);
        assert_eq!(events.len(), 1, "one state delta is one event");
        assert_eq!(events[0].event_type, "m.room.member");
        assert_eq!(events[0].state_key, "@bob:localhost");
        assert_eq!(
            events[0].content.get("membership").and_then(|m| m.as_str()),
            Some("join"),
            "the join membership must survive the relay wire round trip"
        );
    }

    // The WIRE 7.1 empty sentinel (4 zero bytes) is a recognised EMPTY reply, not a
    // malformed state projection: the legacy state loop used to parse it directly and
    // log "expected value at line 1 column 1" on every pass while a pending invite
    // waited for the peer to learn the room.
    #[test]
    fn catchup_reply_empty_sentinel_is_empty_not_a_parse_error() {        let state = AppState::new();
        let room_id = "!catchup-sentinel:localhost";
        state.ensure_room_state(room_id);
        let mut stats = CatchupStats::default();
        let out = merge_catchup_reply(
            &state,
            room_id,
            None,
            &[0u8; 4],
            None,
            &mut stats,
            "test",
            &format!("{}/{room_id}/state", "p"),
        );
        assert!(
            matches!(out, CatchupReplyOutcome::Empty),
            "the 4-byte sentinel is an empty reply, not an unrecognised payload"
        );
        assert!(
            state
                .room_state
                .lock()
                .unwrap()
                .get(room_id)
                .map_or(true, |evs| evs.is_empty()),
            "an empty sentinel must not add state"
        );
    }

    // The page builder is the transport of the LWW snapshot: every slot exactly
    // once, every page under the cap, and the cursor chain terminates.
    #[test]
    fn state_catchup_page_covers_every_slot_within_the_cap() {
        use crate::state::StateCatchupMsg;
        use crate::state::StateEvent;

        let room_id = "!paged:localhost";
        let events: Vec<StateEvent> = (0..25)
            .map(|i| StateEvent {
                event_type: "m.room.fixture".to_string(),
                state_key: format!("k{i:02}"),
                sender: "@alice:localhost".to_string(),
                content: serde_json::json!({"pad": "x".repeat(100), "i": i}),
                event_id: format!("$slot-{i:02}"),
                room_id: room_id.to_string(),
                origin_server_ts: 1000 + i as u64,
            })
            .collect();
        let cap = 1024usize;
        let full = serde_json::to_vec(&StateCatchupMsg::from_events(events.clone())).unwrap();
        assert!(full.len() > cap, "precondition: {} B > cap {cap}", full.len());

        let mut after: Option<crate::state::StateCatchupCursor> = None;
        let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
        let mut pages = 0usize;
        loop {
            let msg = state_catchup_page(&events, after.as_ref(), cap);
            let bytes = serde_json::to_vec(&msg).unwrap();
            assert!(bytes.len() <= cap, "page {pages} is {} B > cap {cap}", bytes.len());
            let next = msg.next().cloned();
            for ev in msg.into_events() {
                assert!(
                    seen.insert(ev.event_id.clone()),
                    "slot delivered twice: {}",
                    ev.event_id
                );
            }
            pages += 1;
            match next {
                Some(c) => after = Some(c),
                None => break,
            }
            assert!(pages < 100, "cursor chain does not terminate");
        }
        assert_eq!(seen.len(), events.len(), "every slot must arrive");
        assert!(pages >= 2, "the projection must need more than one page, got {pages}");
    }

    #[test]
    fn catchup_reply_garbage_is_unrecognised() {
        let state = AppState::new();
        let room_id = "!catchup-garbage:localhost";
        state.ensure_room_state(room_id);
        let mut stats = CatchupStats::default();
        let out = merge_catchup_reply(
            &state,
            room_id,
            None,
            b"not a delta and not json",
            None,
            &mut stats,
            "test",
            &format!("{}/{room_id}/catchup", "p"),
        );
        assert!(matches!(out, CatchupReplyOutcome::Unrecognised));
    }
}
