use super::*;

// roomlog_gc_slack:start
//   purpose: How many events past the roomlog cap a room may grow before
//            collect_room_log runs a collection (10% of the cap, at least 1).
//   input:  cap — roomlog_max_events (> 0)
//   output: usize — the slack in events
//   sideEffects: none
// roomlog_gc_slack:end
pub(crate) fn roomlog_gc_slack(cap: usize) -> usize {
    (cap / 10).max(1)
}

// roomlog_max_events_from_env:start
//   purpose: Read the RoomLog GC cap from MATRIX_HS_ROOMLOG_MAX_EVENTS. Default
//            10_000 keeps public installs bounded out of the box; set 0 to disable
//            (unlimited, original behaviour) or any positive value to override.
//            Kept separate from the timeline cap because they bound different things
//            and have different risks: trimming the timeline only shortens what
//            clients can scroll back to and is reversible from the log, whereas
//            collecting the log discards events permanently and cluster-wide.
//   input:  none
//   output: usize
//   sideEffects: reads an environment variable
// roomlog_max_events_from_env:end
pub(crate) fn roomlog_max_events_from_env() -> usize {
    std::env::var("MATRIX_HS_ROOMLOG_MAX_EVENTS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10_000)
}

// roomlog_ram_window_from_env:start
//   purpose: Read the RoomLog RAM window from MATRIX_HS_ROOMLOG_RAM_WINDOW.
//            0 (default) = as now (whole RoomLog resident in RAM, no trimming).
//            When > 0, only the newest N PDUs of a room stay resident in RAM; older
//            PDUs remain in the on-disk journal/pdumeta (the CRDT set is logically
//            complete there) and are read back from disk when a client or peer
//            requests history beyond the window. This is a REVERSIBLE RAM trim, NOT
//            garbage collection: it does NOT raise collected_depth, does NOT delete
//            anything on disk, and a restart restores the full set (then trims).
//   input:  none
//   output: usize
//   sideEffects: reads an environment variable
// roomlog_ram_window_from_env:end
pub(crate) fn roomlog_ram_window_from_env() -> usize {
    std::env::var("MATRIX_HS_ROOMLOG_RAM_WINDOW")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

// redactions_max_entries_from_env:start
//   purpose: Read the redactions map GC cap from MATRIX_HS_REDACTIONS_MAX_ENTRIES.
//            0 (default) = unlimited. When > 0, mark_redacted evicts excess
//            entries when the map grows past it, bounding memory used by the
//            in-memory redaction record map (leak candidate #3).
//   input:  none
//   output: usize
//   sideEffects: reads an environment variable
// redactions_max_entries_from_env:end
pub(crate) fn redactions_max_entries_from_env() -> usize {
    std::env::var("MATRIX_HS_REDACTIONS_MAX_ENTRIES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

impl AppState {
    // AppState::collect_room_log:start
    //   purpose: Apply the RoomLog GC cap to one room: keep roughly the newest
    //            `roomlog_max_events` events and collect everything older, raising the
    //            room's depth watermark so no peer can put them back.
    //
    //            "Roughly" because the cut is by depth, not by count: events sharing a
    //            depth (concurrent branches) are collected together, so a run may drop
    //            a few more than strictly necessary. Cutting mid-depth would be worse —
    //            it would leave a partial generation whose siblings could still return.
    //
    //            No-op when the cap is 0 (the default) or the log is under it, so this
    //            is cheap enough to call after every insert.
    //
    //            IRREVERSIBLE and CLUSTER-WIDE: the watermark propagates on the next
    //            delta and every peer adopts it. This is deletion, not trimming — a
    //            client can no longer page back past it anywhere in the cluster.
    //
    //            Hysteresis: a run starts only once the log is more than
    //            roomlog_gc_slack(cap) events past the cap. A room sitting exactly at
    //            its cap used to collect ONE event per send, and every collection
    //            rewrites the journal and pdumeta files (write, fdatasync, rename), so
    //            each send cost a full-file rewrite; concurrent senders queued behind
    //            that work until no tokio worker was left to answer HTTP (2026-11-15,
    //            stand data copy, d43dbee). Now the rewrite happens once per ~10% of
    //            the cap and takes the log back down to the cap.
    //   input:  room_id
    //   output: number of events collected (0 if the cap is off or not yet exceeded
    //           by more than the slack)
    //   sideEffects: removes PDUs from the room's RoomLog; raises its watermark
    // AppState::collect_room_log:end
    pub fn collect_room_log(&self, room_id: &str) -> usize {
        let cap = self.roomlog_max_events;
        if cap > 0 && self.room_log_depth(room_id) <= cap + roomlog_gc_slack(cap) {
            return 0;
        }
        self.collect_room_log_to(room_id, cap)
    }

    // AppState::collect_room_log_to:start
    //   purpose: collect_room_log with the cap passed in rather than read from config.
    //            Exists so the collection path can be exercised without setting a
    //            process-global environment variable, which parallel tests cannot do
    //            safely. Production calls it through collect_room_log.
    //
    //            RULE for events ordered() leaves out (a prev_event that is neither
    //            present nor below the watermark, i.e. a forward reference): the
    //            collection works on the log as the log IS, not on the linearisation.
    //            Every held event counts toward the cap and is ranked by its own depth;
    //            ones at or below the cut are collected together with everything else
    //            (they sit under the new watermark, so they could never come back
    //            anyway); ones above the cut SURVIVE, in memory and in the journal and
    //            pdumeta files, so a forward reference whose parent arrives later is
    //            still there to be ordered. The survivor set handed to the disk prune
    //            is therefore taken from the log itself, never from ordered(): using
    //            ordered() there would have erased the deferred events from disk.
    //            Because the decision is made on the same count the hysteresis test in
    //            collect_room_log reads (log.len()), a run always brings log.len() down
    //            to about the cap and cannot be re-triggered by deferred events.
    //   input:  room_id; cap — how many events to keep (0 disables collection)
    //   output: number of events collected
    //   sideEffects: as collect_room_log; the journal/pdumeta/marker rewrite runs
    //                under persist::off_executor, so on a multi-thread runtime it
    //                occupies a blocking thread, not an HTTP worker
    // AppState::collect_room_log_to:end
    pub fn collect_room_log_to(&self, room_id: &str, cap: usize) -> usize {
        if cap == 0 {
            return 0;
        }
        let mut rooms = self.lock_rooms();
        let Some(log) = rooms.get_mut(room_id) else {
            return 0;
        };
        // Cut below the depth of the newest event we intend to drop. The rank is over
        // every held event; len() > cap guarantees the index is in range.
        let Some(cut) = log.depth_cut_keeping(cap) else {
            return 0;
        };
        let dropped = log.collect_below(cut);
        if dropped == 0 {
            return 0;
        }
        let survivors: std::collections::HashSet<String> = log.event_ids();
        drop(rooms);

        // Persist the decision and shrink the journal to match. Memory is bounded by
        // the watermark alone; disk needs the journal rewritten, and a restart needs
        // the marker or replay would undo the whole thing.
        //
        // The three calls rewrite whole files (journal, pdumeta) with fsync and rename,
        // and in a room that sits at its cap this runs after EVERY send. They are
        // plain blocking fs work called from an axum handler, so they go through
        // off_executor: otherwise N concurrent senders park N tokio workers in the
        // filesystem and the node stops answering HTTP altogether.
        if let Some(dir) = self.persist.data_dir.clone() {
            crate::persist::off_executor(|| {
                crate::persist::persist_room_gc(&dir, room_id, cut);
                crate::persist::prune_room_journal(&dir, room_id, &survivors, cut);
                crate::persist::compact_room_pdumeta_above(&dir, room_id, &survivors, cut);
            });
        }
        dropped
    }

    // AppState::lock_rooms:start
    //   purpose: Take the rooms mutex, surviving poison. A panic in any handler that
    //            holds the lock marks a std Mutex poisoned for good, and every later
    //            `lock().expect(..)` then panics too: one bad room would turn the whole
    //            node into M_UNKNOWN. The map is a set of grow-only RoomLogs whose
    //            mutations are single inserts/retains, so a half-finished critical
    //            section cannot leave an invariant broken that a reader could trip
    //            over; the right response is to log once, clear the flag and carry on.
    //   input:  none
    //   output: the MutexGuard over the rooms map (never fails)
    //   sideEffects: on poison, writes one stderr line and clears the poison flag
    // AppState::lock_rooms:end
    pub fn lock_rooms(&self) -> std::sync::MutexGuard<'_, HashMap<String, RoomLog>> {
        match self.rooms.lock() {
            Ok(g) => g,
            Err(poisoned) => {
                eprintln!(
                    "matrix-hs: rooms mutex was poisoned by a panic in another handler; \
                     recovering and continuing"
                );
                self.rooms.clear_poison();
                poisoned.into_inner()
            }
        }
    }

    // AppState::room_log_depth:start
    //   purpose: How many events the room's RoomLog holds right now. This is the
    //            UNTRIMMED depth: room_timeline may hold fewer because
    //            timeline_max_events drained the oldest, and the difference is
    //            exactly the tail a client has to backfill.
    //   input:  room_id
    //   output: number of PDUs in the RoomLog (0 if the room or log is absent)
    //   sideEffects: none (locks rooms, then releases)
    // AppState::room_log_depth:end
    pub fn room_log_depth(&self, room_id: &str) -> usize {
        let rooms = self.lock_rooms();
        rooms.get(room_id).map(|log| log.len()).unwrap_or(0)
    }

    // AppState::dropped_head_events:start
    //   purpose: Rebuild the client-event JSON for the OLDEST events that the
    //            timeline cap already drained, so /rooms/{id}/messages can serve
    //            them and a client holding sync's prev_batch can backfill the
    //            hole. The RoomLog keeps them (only roomlog_max_events deletes,
    //            and that is irreversible by design), so the data is present —
    //            it was simply unreachable, because /messages paginated over the
    //            already-trimmed projection and told the client nothing.
    //
    //            A Pdu carries the request body as raw JSON bytes (see
    //            routes/send.rs PDU construction: kind = event type, content =
    //            raw body, ts = wall-clock ms), which is everything the client
    //            event JSON needs, so the reconstruction is exact rather than
    //            approximate.
    //
    //            State events (m.room.* membership and the room's own state) are
    //            skipped: /sync delivers them under state.events, not the timeline,
    //            and /messages has always filtered them out.
    //   input:  room_id, stop_at_event_id — walk stops at this event (the projection's
    //            oldest); None walks the whole log. Returns the non-state events BEFORE it.
    //   output: Vec of client-event JSON values, chronological
    //   sideEffects: none (locks rooms, then releases)
    // AppState::dropped_head_events:end
    pub fn dropped_head_events(
        &self,
        room_id: &str,
        stop_at_event_id: Option<&str>,
    ) -> Vec<serde_json::Value> {
        // When a RAM window is active, older events may have been trimmed from the
        // in-memory RoomLog but still live in the on-disk journal. Read them from
        // disk (off the rooms mutex) so /messages can still serve full history.
        if self.roomlog_ram_window > 0 {
            if let Some(dir) = self.persist.data_dir.clone() {
                return crate::persist::off_executor(|| {
                    crate::persist::read_room_journal_messages_before(&dir, room_id, stop_at_event_id)
                });
            }
        }
        let rooms = self.lock_rooms();
        let Some(log) = rooms.get(room_id) else {
            return Vec::new();
        };
        Self::dropped_head_events_from(log, stop_at_event_id)
    }

    // AppState::dropped_head_count:start
    //   purpose: How many message events the timeline cap has drained for a room
    //            — the length of the dropped head that /messages prepends to the
    //            projection. /sync's prev_batch is a position in that same list,
    //            so it must use this count, not the RAM log's idea of it.
    //
    //            With a RAM window active the in-memory log no longer holds events
    //            older than the window: walking it can undercount, and when the
    //            projection's oldest event is still resident the walk stops at
    //            once and reports ZERO dropped events for a trimmed timeline. The
    //            on-disk journal still has the full history, so the count is read
    //            from there via off_executor, WITHOUT the rooms mutex.
    //   input:  room_id, stop_at_event_id — the projection's oldest event id (or
    //            None when the projection is empty, i.e. everything is dropped)
    //   output: number of message events before the stop id
    //   sideEffects: reads disk when window > 0; otherwise locks rooms briefly
    // AppState::dropped_head_count:end
    pub fn dropped_head_count(&self, room_id: &str, stop_at_event_id: Option<&str>) -> usize {
        if self.roomlog_ram_window > 0 {
            if let Some(dir) = self.persist.data_dir.clone() {
                return crate::persist::off_executor(|| {
                    crate::persist::count_room_journal_messages_before(
                        &dir,
                        room_id,
                        stop_at_event_id,
                    )
                });
            }
        }
        let rooms = self.lock_rooms();
        rooms
            .get(room_id)
            .map(|log| Self::dropped_head_events_from(log, stop_at_event_id).len())
            .unwrap_or(0)
    }

    // AppState::dropped_head_events_from:start
    //   purpose: The same walk, but over a RoomLog the caller ALREADY holds locked.
    //            Re-locking state.rooms from a caller that holds it would self-deadlock
    //            (std::sync::Mutex is not reentrant) and hang the request forever
    //            instead of failing, so paths that already hold the guard use this
    //            variant: /messages through dropped_head_events, and /sync through
    //            dropped_head_count when no RAM window is active.
    //   input:  log — &RoomLog already under the caller's guard
    //            stop_at_event_id — walk stops at this event (the projection's oldest)
    //   output: Vec of client-event JSON values, chronological
    //   sideEffects: none
    // AppState::dropped_head_events_from:end
    pub fn dropped_head_events_from(
        log: &crate::substrate::matrix_events::RoomLog,
        stop_at_event_id: Option<&str>,
    ) -> Vec<serde_json::Value> {
        let mut out = Vec::new();
        for pdu in log.ordered() {
            // The projection's OLDEST event is where the tail begins: everything
            // before it in the log is what the cap already dropped. Bounding the
            // walk by that event — rather than by a count — is what keeps this
            // from returning the projection's own events a second time, which is
            // what made the first attempt build a duplicated /messages page.
            if stop_at_event_id == Some(pdu.event_id.as_str()) {
                break;
            }
            if pdu.kind.starts_with("m.room.") && !pdu.kind.starts_with("m.room.message") {
                continue;
            }
            let content = serde_json::from_slice::<serde_json::Value>(&pdu.content)
                .unwrap_or(serde_json::Value::Null);
            out.push(serde_json::json!({
                "type": pdu.kind,
                "event_id": pdu.event_id,
                "sender": pdu.sender,
                "room_id": pdu.room_id,
                "origin_server_ts": pdu.ts,
                "content": content,
            }));
        }
        // ordered() is a topological linearisation, not a clock: concurrent
        // branches and replayed hub lines interleave, and /messages pages are
        // specified reverse-chronological (dir=b), so an unsorted head makes
        // "the newest in this page" jump around between requests. Sort by
        // (ts, event_id) here; the caller appends the newer timeline projection
        // after this, and the count (dropped_head_count) is unchanged.
        out.sort_by(|a, b| {
            let ka = (
                a.get("origin_server_ts").and_then(|v| v.as_u64()).unwrap_or(0),
                a.get("event_id").and_then(|v| v.as_str()).unwrap_or(""),
            );
            let kb = (
                b.get("origin_server_ts").and_then(|v| v.as_u64()).unwrap_or(0),
                b.get("event_id").and_then(|v| v.as_str()).unwrap_or(""),
            );
            ka.cmp(&kb)
        });
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::substrate::matrix_events::Pdu;

    #[test]
    fn roomlog_cap_reached() {
        let room_id = "!roomlog-cap:localhost";
        let state = AppState::with_server_name_and_caps("localhost".to_string(), 0, 5, 0, 0);
        let mut prev: Vec<String> = Vec::new();
        for i in 0..7u64 {
            let pdu = Pdu::new(
                room_id.to_string(),
                "@u:localhost".to_string(),
                "m.room.message".to_string(),
                format!("{{\"body\":\"m{i}\"}}").into_bytes(),
                prev.clone(),
                i,
                i,
            );
            prev = vec![pdu.event_id.clone()];
            state
                .lock_rooms()
                .entry(room_id.to_string())
                .or_default()
                .add(pdu);
            state.collect_room_log(room_id);
        }

        let rooms = state.lock_rooms();
        let log = rooms.get(room_id).expect("room log");
        assert!(
            log.len() <= 5,
            "roomlog cap must keep at most 5 events, got {}",
            log.len()
        );
        let ordered = log.ordered();
        assert!(!ordered.is_empty(), "roomlog should not be empty");
        let newest = &ordered.last().expect("last").event_id;
        assert!(log.contains_event_id(newest), "newest event should remain");
    }
}
