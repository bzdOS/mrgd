use super::*;

impl AppState {
    // AppState::apply_remote_state_event:start
    //   purpose: Merge one remote room-state event into local room_state using
    //            Last-Writer-Wins keyed by (room_id, event_type, state_key), with a
    //            DETERMINISTIC tiebreak on (origin_server_ts, event_id) — mirrors the
    //            (ts, node_id) tiebreak pattern in crate::substrate::barrier::reconcile and the
    //            (ts, node) ordering in crate::substrate::crdt::LwwRegister::set, adapted here to
    //            (ts, event_id) since state events (not nodes) are the units being
    //            compared. See routes/room_state.rs module header for the full
    //            cross-node state-replication design and its explicit non-guarantees
    //            (no auth-chain state resolution, no power-level enforcement).
    //            Idempotent: redelivering the SAME event_id is a no-op (the tuple
    //            compare is strict '>', never '>=', so an identical resend never
    //            re-beats itself). Commutative/order-independent: two nodes applying
    //            the same set of concurrent writes, in ANY order, converge to the
    //            same winner because the comparison is a pure function of each
    //            candidate's own (ts, event_id) — never of arrival order or which
    //            node is doing the comparing.
    //   input:  ev — the remote StateEvent to (possibly) apply
    //   output: Ok(true) if `ev` became the new winner for its (event_type,state_key)
    //           slot (applied — room_state/room_timeline mutated); Ok(false) if an
    //           existing entry already wins (no-op, both content and the underlying
    //           maps are left untouched); Err(String) on mutex poison
    //   sideEffects: on Ok(true): ensures rooms/room_state/room_timeline entries exist
    //                for ev.room_id (ensure_room_state); replaces the
    //                (event_type,state_key) entry in room_state; appends a new
    //                room_timeline entry at a freshly minted stream_pos (so
    //                incremental /sync and sliding-sync observe the change); persists
    //                the event to the room journal (best-effort, no-op unless
    //                MATRIX_HS_DATA_DIR is set). Does NOT call notify.notify_waiters()
    //                — batched by the caller (drain_cluster_state) after processing
    //                all pending deltas.
    // AppState::apply_remote_state_event:end
    // AppState::may_set_state:start
    //   purpose: Receive-side authorisation for a remote state write: per the room's
    //            CURRENT power_levels, is this sender allowed to set this state?
    //
    //            Without it, LWW alone decides, and "whoever wrote last wins" means
    //            any node can rewrite any membership or any power_levels in any room
    //            it can reach — the single largest hole in sharing a room with a
    //            second operator. This closes it without adopting Matrix state
    //            resolution v2: it is a check against current state, not an
    //            auth-chain walk, and it does not attempt to re-resolve conflicts.
    //
    //            Deliberately NOT enforced:
    //              - join_rules / invite state (a join is allowed on membership
    //                grounds here; who may join at all is a separate gate this
    //                server has never had),
    //              - per-transition membership rules (kick vs ban vs invite all use
    //                the ordinary state level rather than their own),
    //              - the full old-vs-new comparison Matrix does on power_levels.
    //
    //   input:  current — the room's existing state events; ev — the incoming event
    //   output: true if the write is allowed
    //   sideEffects: none (pure — takes no locks, so callers may hold room_state)
    // AppState::may_set_state:end
    // AppState::hlc_now:start
    //   purpose: Next hybrid-logical-clock value, in milliseconds — the timestamp put
    //            on state events and therefore the LWW ordering key.
    //
    //            Replaces two things that were not clocks. Room state writes used
    //            `stream_pos * 1000`, a node-LOCAL event counter: two nodes' values
    //            were not comparable at all, a busier node won every race regardless
    //            of when anything happened, and because createRoom used the wall clock
    //            (~1.7e12) while later edits used the counter (~1e4), an edit could
    //            never beat the room's own creation state on a peer — a rename applied
    //            locally and silently lost everywhere else.
    //
    //            max(wall, last+1) keeps it monotonic and never behind real time, and
    //            hlc_observe pushes it past anything a peer has sent, so "later"
    //            follows causality rather than clock quality.
    //   input:  none
    //   output: a strictly increasing millisecond value
    //   sideEffects: advances self.hlc
    // AppState::hlc_now:end
    pub fn hlc_now(&self) -> u64 {
        use std::sync::atomic::Ordering;
        let wall = now_ms();
        loop {
            let last = self.hlc.load(Ordering::SeqCst);
            let next = wall.max(last + 1);
            if self
                .hlc
                .compare_exchange(last, next, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return next;
            }
        }
    }

    // AppState::hlc_observe:start
    //   purpose: Take a peer's timestamp into account so our next one is later. This
    //            is the half that makes the clock hybrid rather than merely local.
    //
    //            Bounded on purpose: a value more than HLC_MAX_DRIFT_MS ahead of our
    //            wall clock is ignored rather than adopted. Without that bound one
    //            node with a badly wrong clock — a dead RTC reading year 2099 — would
    //            drag every node's timestamps with it, permanently, and nothing later
    //            could ever win an LWW race again.
    //   input:  remote — origin_server_ts from a peer's state event
    //   output: none
    //   sideEffects: may advance self.hlc
    // AppState::hlc_observe:end
    pub fn hlc_observe(&self, remote: u64) {
        use std::sync::atomic::Ordering;
        let wall = now_ms();
        if remote > wall.saturating_add(HLC_MAX_DRIFT_MS) {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] hlc: ignoring peer timestamp {remote}, more than \
                 {HLC_MAX_DRIFT_MS} ms ahead of local time {wall} — a peer clock this \
                 far out would otherwise freeze ordering for everyone"
            );
            return;
        }
        self.hlc.fetch_max(remote, Ordering::SeqCst);
    }

    pub fn may_set_state(current: &[StateEvent], ev: &StateEvent) -> bool {
        let Some(pl) = current
            .iter()
            .find(|e| e.event_type == "m.room.power_levels" && e.state_key.is_empty())
        else {
            // No power_levels known for this room yet, so there is nothing to judge
            // against. Refusing here would make rooms unreplicable — a room's own
            // power_levels event would be the first thing turned away.
            return true;
        };
        let c = &pl.content;
        let level_of = |user: &str| -> i64 {
            c.get("users")
                .and_then(|u| u.get(user))
                .and_then(|v| v.as_i64())
                .or_else(|| c.get("users_default").and_then(|v| v.as_i64()))
                .unwrap_or(0)
        };
        let sender_level = level_of(&ev.sender);

        // Managing your OWN membership is self-service. Without this a remote join
        // could never land: a joining user sits at users_default (0), far under
        // state_default (50). Acting on someone ELSE's membership falls through to
        // the ordinary check below.
        if ev.event_type == "m.room.member" && ev.state_key == ev.sender {
            return true;
        }

        let required = c
            .get("events")
            .and_then(|e| e.get(&ev.event_type))
            .and_then(|v| v.as_i64())
            .or_else(|| c.get("state_default").and_then(|v| v.as_i64()))
            .unwrap_or(50);
        if sender_level < required {
            return false;
        }

        // Escalation. The level check above only stops a low-power sender from
        // editing state; this is what stops one from promoting itself first and then
        // editing everything legitimately.
        if ev.event_type == "m.room.power_levels" && ev.state_key.is_empty() {
            let grants_above_self = ev
                .content
                .get("users")
                .and_then(|u| u.as_object())
                .map(|users| {
                    users
                        .values()
                        .any(|lvl| lvl.as_i64().unwrap_or(0) > sender_level)
                })
                .unwrap_or(false);
            let default_above_self = ev
                .content
                .get("users_default")
                .and_then(|v| v.as_i64())
                .is_some_and(|d| d > sender_level);
            if grants_above_self || default_above_self {
                return false;
            }
        }

        true
    }

    // CONTRACT: Apply a remote room-state event by LWW on (origin_server_ts, event_id); observes the peer clock first. Full contract: the AppState::apply_remote_state_event block above (before may_set_state).
    pub fn apply_remote_state_event(&self, ev: StateEvent) -> Result<bool, String> {
        // A set-aside room takes no state: neither a seed nor a peer's.
        // Nor does a room take anything while the disk takes nothing.
        if self.room_set_aside(&ev.room_id) || self.flush_unwritten().is_err() {
            return Ok(false);
        }
        self.ensure_room_state(&ev.room_id);
        // Learn from the peer's clock before anything else, so our next write is
        // ordered after theirs even if our own wall clock lags.
        self.hlc_observe(ev.origin_server_ts);

        let winner_json = {
            let mut rs = self.room_state.lock().map_err(|e| e.to_string())?;
            let room_vec = rs.entry(ev.room_id.clone()).or_default();

            // Authorise BEFORE the LWW compare. Winning on timestamp is not
            // permission: a node that may not set this state must not set it however
            // recent its clock claims to be.
            if !Self::may_set_state(room_vec, &ev) {
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] DENY state {} (state_key {:?}) in {} from {}: \
                     insufficient power level",
                    ev.event_type, ev.state_key, ev.room_id, ev.sender
                );
                return Ok(false);
            }

            // Deterministic one-winner-per-slot: compare against the greatest
            // (ts, event_id) already stored, not merely the first entry. If two
            // own join events for the same user/room both landed here, the
            // single maximum wins on every node regardless of insertion order;
            // retain() below then removes every loser, leaving exactly one.
            // A's own stored duplicate of the incoming event, if any: an entry whose
            // event_id matches incoming's. A re-delivery of an event A already holds
            // is idempotent and never re-beats itself.
            let existing = room_vec
                .iter()
                .filter(|e| e.event_type == ev.event_type && e.state_key == ev.state_key)
                .max_by(|a, b| {
                    (a.origin_server_ts, &a.event_id).cmp(&(b.origin_server_ts, &b.event_id))
                });
            if let Some(cur) = existing {
                if cur.event_id != ev.event_id && std::env::var("MATRIX_HS_DBG").is_ok() {
                    mrgd_core::wall_eprintln!(
                        "[matrix-hs] DBG lww {}/{} room={}: new ts={} id={} vs cur ts={} id={}",
                        ev.event_type,
                        ev.state_key,
                        ev.room_id,
                        ev.origin_server_ts,
                        ev.event_id,
                        cur.origin_server_ts,
                        cur.event_id
                    );
                }
            }
            // One rule, shared with the journal replay: duplicate no-op, join over
            // invite, else the greater (ts, event_id).
            let beats = super::state_event_beats(existing, &ev);

            if !beats {
                return Ok(false);
            }

            room_vec.retain(|e| !(e.event_type == ev.event_type && e.state_key == ev.state_key));
            room_vec.push(ev.clone());

            json!({
                "event_id":         ev.event_id.clone(),
                "type":             ev.event_type.clone(),
                "state_key":        ev.state_key.clone(),
                "sender":           ev.sender.clone(),
                "room_id":          ev.room_id.clone(),
                "origin_server_ts": ev.origin_server_ts,
                "content":          ev.content.clone()
            })
        };

        {
            // Timeline BEFORE journal: visible no later than it is durable.
            self.append_room_timeline(&ev.room_id, winner_json.clone());
            let _ = self.persist_room_event(&ev.room_id, &winner_json); // queued
        }

        Ok(true)
    }
}

#[cfg(test)]
mod state_event_beats_test {
    use crate::state::{state_event_beats, StateEvent};

    fn ev(id: &str, ts: u64, membership: &str) -> StateEvent {
        StateEvent {
            event_type: "m.room.member".to_string(),
            state_key: "@u:x".to_string(),
            sender: "@u:x".to_string(),
            content: serde_json::json!({ "membership": membership }),
            event_id: id.to_string(),
            room_id: "!r:x".to_string(),
            origin_server_ts: ts,
        }
    }

    #[test]
    fn winner_is_order_independent() {
        let events = [ev("$a", 10, "join"), ev("$b", 30, "join"), ev("$c", 20, "join")];
        for perm in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
            let mut winner: Option<StateEvent> = None;
            for i in perm {
                if state_event_beats(winner.as_ref(), &events[i]) {
                    winner = Some(events[i].clone());
                }
            }
            assert_eq!(winner.expect("a winner").event_id, "$b");
        }
    }

    #[test]
    fn join_supersedes_invite_and_duplicate_is_noop() {
        let invite_new = ev("$i", 99, "invite");
        let invite_old = ev("$i2", 5, "invite");
        let join = ev("$j", 10, "join");
        // A join supersedes an invite even when the invite's timestamp is higher.
        assert!(state_event_beats(Some(&invite_new), &join));
        // Otherwise plain LWW: a later invite wins, an older one loses.
        assert!(state_event_beats(Some(&join), &invite_new));
        assert!(!state_event_beats(Some(&join), &invite_old));
        assert!(!state_event_beats(Some(&join), &join.clone()));
    }
}
