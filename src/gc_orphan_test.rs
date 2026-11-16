// START_AI_HEADER
// MODULE: matrix-hs/src/gc_orphan_test.rs
// PURPOSE: Regression tests for the room-log GC panic found on the stand: a room whose
//          log held more events than the cap, but where ordered() returned fewer
//          because some events reference ancestors that are not present, made
//          collect_room_log_to index `depths[len - cap - 1]` with the ordered() length
//          and underflow usize. The panic fired under the rooms mutex, which poisoned
//          it and turned every later request into an error.
//
//          Pinned here:
//            1. a log over the cap with deferred (ancestor-less) events collects
//               without panicking, brings the log down to the cap, and keeps the
//               deferred events that sit above the cut;
//            2. the cut is total over every relation of log size, ordered size and cap;
//            3. a collected room does not trigger another collection (hysteresis);
//            4. a panic while the rooms lock is held no longer poisons it for good.
// DEPENDENCIES: crate::{AppState, substrate::matrix_events::{Pdu, RoomLog}}
// END_AI_HEADER

#[cfg(test)]
mod tests {
    use crate::substrate::matrix_events::{Pdu, RoomLog};
    use crate::AppState;

    const ROOM: &str = "!orphan:localhost";

    fn pdu(depth: u64, prev: Vec<String>, tag: &str) -> Pdu {
        Pdu::new(
            ROOM.to_string(),
            "@u:localhost".to_string(),
            "m.room.message".to_string(),
            format!("{{\"body\":\"{tag}{depth}\"}}").into_bytes(),
            prev,
            depth,
            depth,
        )
    }

    /// A connected chain of `chain` events at depths 1..=chain, plus `orphans` events
    /// at depths starting at `orphan_base`, each pointing at a parent nobody holds.
    fn log_with_orphans(chain: u64, orphans: u64, orphan_base: u64) -> RoomLog {
        let mut log = RoomLog::new();
        let mut prev: Vec<String> = Vec::new();
        for d in 1..=chain {
            let p = pdu(d, prev.clone(), "c");
            prev = vec![p.event_id.clone()];
            log.add(p);
        }
        for i in 0..orphans {
            log.add(pdu(orphan_base + i, vec![format!("$absent{i}")], "o"));
        }
        log
    }

    // gc_orphan:over_cap_with_deferred_events_collects:start
    //   purpose: The defect itself. 30 linked events + 20 deferred ones = 50 held,
    //            cap 40: ordered() sees 30, so the old index 30 - 40 - 1 underflowed.
    //   input:  that log, collect_room_log_to(room, 40)
    //   output: no panic; log shrinks to <= cap; the deferred events (deeper than the
    //           cut) are all still held, so their parents can still arrive
    //   sideEffects: none
    // gc_orphan:over_cap_with_deferred_events_collects:end
    #[test]
    fn over_cap_with_deferred_events_collects() {
        let state = AppState::new();
        let log = log_with_orphans(30, 20, 100);
        assert!(log.ordered().len() < log.len(), "precondition: some events are deferred");
        state.rooms.lock().unwrap().insert(ROOM.to_string(), log);

        let dropped = state.collect_room_log_to(ROOM, 40);
        assert_eq!(dropped, 10);
        let rooms = state.rooms.lock().unwrap();
        let log = rooms.get(ROOM).unwrap();
        assert!(log.len() <= 40, "log must be down to the cap, got {}", log.len());
        assert_eq!(log.len(), 40);
        for i in 0..20 {
            let id = pdu(100 + i, vec![format!("$absent{i}")], "o").event_id;
            assert!(log.contains_event_id(&id), "deferred event {i} above the cut must survive");
        }
    }

    // gc_orphan:cut_is_total:start
    //   purpose: No relation of log size, ordered size and cap may panic or cut when
    //            there is nothing to cut.
    //   input:  chain 0..8 x orphans 0..8 x cap 0..20, orphans both below and above
    //   output: depth_cut_keeping never panics; None iff len <= cap; otherwise
    //           collect_below(cut) leaves at most cap + ties events
    //   sideEffects: none
    // gc_orphan:cut_is_total:end
    #[test]
    fn cut_is_total() {
        for chain in 0..8u64 {
            for orphans in 0..8u64 {
                for base in [1u64, 100] {
                    for cap in 0..20usize {
                        let mut log = log_with_orphans(chain, orphans, base);
                        let n = log.len();
                        match log.depth_cut_keeping(cap) {
                            None => assert!(n <= cap),
                            Some(cut) => {
                                assert!(n > cap);
                                log.collect_below(cut);
                                assert!(log.len() <= cap, "n={n} cap={cap} left={}", log.len());
                            }
                        }
                    }
                }
            }
        }
    }

    // gc_orphan:no_recollect_after_run:start
    //   purpose: Deferred events must not keep a room above the hysteresis threshold:
    //            after one run the room is at the cap and the next call is a no-op.
    //   input:  over-cap log with deferred events, collect twice
    //   output: second run returns 0
    //   sideEffects: none
    // gc_orphan:no_recollect_after_run:end
    #[test]
    fn no_recollect_after_run() {
        let state = AppState::new();
        state
            .rooms
            .lock()
            .unwrap()
            .insert(ROOM.to_string(), log_with_orphans(30, 20, 100));
        assert!(state.collect_room_log_to(ROOM, 40) > 0);
        assert_eq!(state.collect_room_log_to(ROOM, 40), 0);
        assert_eq!(state.room_log_depth(ROOM), 40);
    }

    // gc_orphan:poisoned_rooms_lock_recovers:start
    //   purpose: A panic while the rooms lock is held must not make the node
    //            permanently unusable: lock_rooms recovers and later calls work.
    //   input:  a thread panics holding the lock, then ensure_room / room_log_depth
    //   output: no panic, the data written before the panic is still visible
    //   sideEffects: none
    // gc_orphan:poisoned_rooms_lock_recovers:end
    #[test]
    fn poisoned_rooms_lock_recovers() {
        let state = AppState::new();
        state.ensure_room(ROOM);
        let s2 = state.clone();
        let r = std::thread::spawn(move || {
            let _g = s2.rooms.lock().unwrap();
            panic!("simulated handler panic under the rooms lock");
        })
        .join();
        assert!(r.is_err());
        assert!(state.rooms.is_poisoned(), "precondition: the lock is poisoned");

        state.ensure_room("!other:localhost");
        assert_eq!(state.room_log_depth(ROOM), 0);
        assert!(state.lock_rooms().contains_key(ROOM));
        assert!(!state.rooms.is_poisoned(), "poison flag is cleared after recovery");
    }
}
