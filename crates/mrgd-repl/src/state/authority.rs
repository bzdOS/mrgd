// START_AI_HEADER
// MODULE: crates/mrgd-repl/src/state/authority.rs
// PURPOSE: Who may change what in a room, and the one way a state event is
//          written: judged and applied under one lock, for local requests and
//          for peers alike. The rules are the Matrix power levels and
//          membership rules.
// INTENT: A peer's state carries no history of the room, so where the past
//         cannot be known (a room still arriving; in a snapshot, a user never
//         seen here) the event is taken; what is known here to forbid it,
//         forbids it.
// DEPENDENCIES: state (AppState, StateEvent), serde_json
// PUBLIC_API: Source, StateError, check_state, check_message, level_of,
//             AppState::{write_state, create_room_state, check_local_message,
//             permitted_delta, sender_of}
// END_AI_HEADER

use super::*;
use crate::substrate::matrix_events::{Pdu, RoomLogDelta};
use std::borrow::Cow;

// The identity the hub bridge writes its own rooms with; no client can register it.
pub const BRIDGE_LOCALPART: &str = "hubd";

/// Where a state event comes from.
#[derive(Clone, Copy)]
pub enum Source {
    /// A request of a user of this node; `invited`: an invite is recorded here.
    Client { invited: bool },
    /// Another node.
    Peer,
    /// The hub bridge of this node, which admits whom it likes into the rooms
    /// it made.
    Host,
    /// Another node's current state, asked for to catch up: the invite a join
    /// stood on has been replaced by the join itself.
    Snapshot,
}

#[derive(Debug)]
pub enum StateError {
    Denied(String),
    Internal(String),
}

fn is_bridge(user: &str) -> bool {
    user.strip_prefix('@').and_then(|s| s.split(':').next()) == Some(BRIDGE_LOCALPART)
}

fn slot<'a>(room: &'a [StateEvent], kind: &str, key: &str) -> Option<&'a StateEvent> {
    room.iter()
        .filter(|e| e.event_type == kind && e.state_key == key)
        .max_by(|a, b| (a.origin_server_ts, &a.event_id).cmp(&(b.origin_server_ts, &b.event_id)))
}

fn creator(room: &[StateEvent]) -> Option<&str> {
    slot(room, "m.room.create", "").map(|e| e.sender.as_str())
}

fn levels(room: &[StateEvent]) -> Option<&Value> {
    slot(room, "m.room.power_levels", "").map(|e| &e.content)
}

fn int(content: Option<&Value>, field: &str) -> Option<i64> {
    content?.get(field)?.as_i64()
}

fn entry(content: Option<&Value>, map: &str, key: &str) -> Option<i64> {
    int(content?.get(map), key)
}

// CONTRACT: The default of a power_levels field the event does not carry.
fn default_of(field: &str) -> i64 {
    match field {
        "state_default" | "ban" | "kick" | "redact" => 50,
        _ => 0,
    }
}

fn threshold(room: &[StateEvent], field: &str) -> i64 {
    int(levels(room), field).unwrap_or_else(|| default_of(field))
}

// CONTRACT: The user's power level: by power_levels, and without one the
// creator has 100 and everyone else 0.
pub fn level_of(room: &[StateEvent], user: &str) -> i64 {
    match levels(room) {
        Some(c) => entry(Some(c), "users", user)
            .or_else(|| int(Some(c), "users_default"))
            .unwrap_or(0),
        None if creator(room) == Some(user) => 100,
        None => 0,
    }
}

fn membership<'a>(room: &'a [StateEvent], user: &str) -> Option<&'a str> {
    slot(room, "m.room.member", user).and_then(|e| e.content.get("membership")?.as_str())
}

fn deny(why: impl Into<String>) -> Result<(), String> {
    Err(why.into())
}

fn need(have: i64, wanted: i64, what: &str) -> Result<(), String> {
    if have >= wanted {
        Ok(())
    } else {
        deny(format!(
            "{what} needs power level {wanted}, the sender has {have}"
        ))
    }
}

// CONTRACT: May `ev` be written over `room`? Err names the rule. The event that
// already holds its slot passes (a repeated delivery).
pub fn check_state(room: &[StateEvent], ev: &StateEvent, source: Source) -> Result<(), String> {
    let client = matches!(source, Source::Client { .. });
    if slot(room, &ev.event_type, &ev.state_key).is_some_and(|e| e.event_id == ev.event_id) {
        return Ok(());
    }
    if ev.event_type == "m.room.create" {
        return if client || creator(room).is_some() {
            deny("m.room.create is written once, when the room is created")
        } else {
            Ok(())
        };
    }
    // A room that is still arriving from a peer has nothing to judge against.
    let arriving = !client && creator(room).is_none() && levels(room).is_none();
    if ev.event_type == "m.room.member" {
        return check_member(room, ev, source, arriving);
    }
    if arriving {
        return Ok(());
    }
    if client && ev.state_key.starts_with('@') && ev.state_key != ev.sender {
        return deny("a state key that is a user id belongs to that user");
    }
    let have = level_of(room, &ev.sender);
    let wanted = entry(levels(room), "events", &ev.event_type)
        .unwrap_or_else(|| threshold(room, "state_default"));
    need(have, wanted, &ev.event_type)?;
    if ev.event_type == "m.room.power_levels" && ev.state_key.is_empty() {
        check_levels_change(levels(room), &ev.content, &ev.sender, have)?;
    }
    Ok(())
}

fn check_member(
    room: &[StateEvent],
    ev: &StateEvent,
    source: Source,
    arriving: bool,
) -> Result<(), String> {
    let client = matches!(source, Source::Client { .. });
    let (sender, target) = (ev.sender.as_str(), ev.state_key.as_str());
    let now = membership(room, target);
    let next = ev
        .content
        .get("membership")
        .and_then(Value::as_str)
        .unwrap_or("");
    let own = sender == target;
    let bridge = creator(room) == Some(sender) && is_bridge(sender);
    let have = level_of(room, sender);
    let over = level_of(room, target);
    // What one user does to another: in the room (as far as this node can tell)
    // and strong enough.
    let acts = |wanted: &str| -> Result<(), String> {
        if arriving {
            return Ok(());
        }
        if client && membership(room, sender) != Some("join") {
            return deny(format!("{sender} is not in the room"));
        }
        need(have, threshold(room, wanted), wanted)
    };
    let outranks = || -> Result<(), String> {
        if arriving || have > over {
            Ok(())
        } else {
            deny(format!("{sender} does not outrank {target}"))
        }
    };
    match next {
        "join" if now == Some("ban") => deny(format!("{target} is banned")),
        // The bridge seeds the operators of its own rooms as joined.
        "join" if !own && (bridge || arriving) => Ok(()),
        "join" if !own => deny("only the user joins itself"),
        "join" => {
            let public = slot(room, "m.room.join_rules", "").is_some_and(|e| {
                e.content.get("join_rule").and_then(Value::as_str) == Some("public")
            });
            let first = creator(room) == Some(target) && now.is_none();
            let unknown = matches!(source, Source::Snapshot) && now.is_none();
            let hosted = matches!(source, Source::Host) && creator(room).is_some_and(is_bridge);
            // The first events of a room come in any order.
            let early = !client && creator(room).is_none();
            let invited = matches!(source, Source::Client { invited: true });
            let admitted = matches!(now, Some("join" | "invite")) || invited;
            if admitted || public || first || bridge || hosted || unknown || early {
                Ok(())
            } else {
                deny("the room is closed and there is no invite")
            }
        }
        "invite" if matches!(now, Some("join" | "ban")) => {
            deny(format!("{target} cannot be invited: {}", now.unwrap_or("")))
        }
        "invite" => acts("invite"),
        "leave" if own && now == Some("ban") => deny(format!("{target} is banned")),
        "leave" if own => Ok(()),
        "leave" => {
            acts(if now == Some("ban") { "ban" } else { "kick" })?;
            outranks()
        }
        "ban" => {
            acts("ban")?;
            outranks()
        }
        _ => deny(format!("unknown membership {next:?}")),
    }
}

// CONTRACT: A new power_levels content against the old one: nothing is raised
// above the sender's level, and nothing that stands above it (for another user:
// at it) is changed or removed.
fn check_levels_change(
    old: Option<&Value>,
    new: &Value,
    sender: &str,
    have: i64,
) -> Result<(), String> {
    let new = Some(new);
    let keys = |map: &str| -> std::collections::BTreeSet<String> {
        [old, new]
            .iter()
            .filter_map(|c| c.and_then(|c| c.get(map)).and_then(Value::as_object))
            .flat_map(|m| m.keys().cloned())
            .collect()
    };
    let raw = |c: Option<&Value>, path: &[&str]| -> Option<Value> {
        path.iter().try_fold(c?, |v, k| v.get(*k)).cloned()
    };
    for field in [
        "users_default",
        "events_default",
        "state_default",
        "ban",
        "kick",
        "redact",
        "invite",
    ] {
        if raw(old, &[field]) == raw(new, &[field]) {
            continue;
        }
        for side in [old, new] {
            if int(side, field).unwrap_or_else(|| default_of(field)) > have {
                return deny(format!(
                    "{field} stands or would stand above the sender's level"
                ));
            }
        }
    }
    for map in ["users", "events", "notifications"] {
        for key in keys(map) {
            if raw(old, &[map, &key]) == raw(new, &[map, &key]) {
                continue;
            }
            if raw(new, &[map, &key]).is_some() && entry(new, map, &key).is_none() {
                return deny(format!("{map}.{key} is not a number"));
            }
            let was = entry(old, map, &key);
            let other_equal = map == "users" && key != sender && was == Some(have);
            if was.is_some_and(|v| v > have) || other_equal {
                return deny(format!("{map}.{key} is not the sender's to change"));
            }
            if entry(new, map, &key).is_some_and(|v| v > have) {
                return deny(format!("{map}.{key} would be above the sender's level"));
            }
        }
    }
    Ok(())
}

// CONTRACT: May `sender` send an event of this kind? `redacts`: for a redaction,
// who sent its target (None inside: not held here).
pub fn check_message(
    room: &[StateEvent],
    sender: &str,
    kind: &str,
    redacts: Option<Option<&str>>,
) -> Result<(), String> {
    let have = level_of(room, sender);
    let wanted =
        entry(levels(room), "events", kind).unwrap_or_else(|| threshold(room, "events_default"));
    need(have, wanted, kind)?;
    match redacts {
        Some(author) if author != Some(sender) => {
            need(have, threshold(room, "redact"), "redacting another's event")
        }
        _ => Ok(()),
    }
}

// CONTRACT: The event id a redaction of this content and these extra fields names.
pub fn redacted_id<'a>(kind: &str, content: &'a Value, extra: &'a Value) -> Option<&'a str> {
    if kind != "m.room.redaction" {
        return None;
    }
    extra
        .get("redacts")
        .or_else(|| content.get("redacts"))?
        .as_str()
}

impl AppState {
    // CONTRACT: The gate of a room. Lock it before judging a change and keep it
    // until the change is in; take it before any other lock of the state.
    pub fn room_gate(&self, room_id: &str) -> Arc<Mutex<()>> {
        let mut gates = self.room_gates.lock().unwrap_or_else(|e| e.into_inner());
        gates.entry(room_id.to_string()).or_default().clone()
    }

    // CONTRACT: `read` sees the room's state as it is, without a copy of it; it
    // must take no other lock of the state.
    fn with_state<T>(&self, room_id: &str, read: impl FnOnce(&[StateEvent]) -> T) -> T {
        let rooms = self.room_state.lock().unwrap_or_else(|e| e.into_inner());
        read(rooms.get(room_id).map_or(&[], Vec::as_slice))
    }

    // CONTRACT: The sender of an event held here, from the timeline or the RoomLog.
    pub fn sender_of(&self, room_id: &str, event_id: &str) -> Option<String> {
        let shown = self.room_timeline.lock().ok().and_then(|rt| {
            let entry = rt
                .get(room_id)?
                .iter()
                .find(|e| e.event_id.as_ref() == event_id)?;
            Some(entry.sender.to_string())
        });
        shown.or_else(|| {
            let rooms = self.lock_rooms();
            let log = rooms.get(room_id)?;
            log.ordered()
                .into_iter()
                .find(|p| p.event_id == event_id)
                .map(|p| p.sender.clone())
        })
    }

    // CONTRACT: One state event of a local request or of a peer: judged and
    // written under the room gate. Err: nothing changed.
    pub fn write_state(&self, ev: &StateEvent, source: Source) -> Result<(), StateError> {
        let gate = self.room_gate(&ev.room_id);
        let _gate = gate.lock().unwrap_or_else(|e| e.into_inner());
        self.with_state(&ev.room_id, |room| check_state(room, ev, source))
            .map_err(StateError::Denied)?;
        self.commit_state(ev).map_err(StateError::Internal)
    }

    // CONTRACT: The first events of a new room, all or none; nothing when the
    // room has state already. The creator's own events pass; what they say of
    // other users is judged like any later request.
    pub fn create_room_state(
        &self,
        room_id: &str,
        creator: &str,
        events: Vec<StateEvent>,
    ) -> Result<Vec<StateEvent>, StateError> {
        let gate = self.room_gate(room_id);
        let _gate = gate.lock().unwrap_or_else(|e| e.into_inner());
        if self.with_state(room_id, |room| !room.is_empty()) {
            return Ok(Vec::new());
        }
        let mut so_far: Vec<StateEvent> = Vec::new();
        for ev in &events {
            if ev.event_type == "m.room.member" && ev.state_key != creator {
                check_state(&so_far, ev, Source::Client { invited: false })
                    .map_err(StateError::Denied)?;
            }
            so_far.push(ev.clone());
        }
        for ev in &events {
            self.commit_state(ev).map_err(StateError::Internal)?;
        }
        Ok(events)
    }

    // The only writer of room_state and of state lines; the caller holds the gate
    // and has judged the event.
    pub(super) fn commit_state(&self, ev: &StateEvent) -> Result<(), String> {
        let line = json!({
            "event_id":         ev.event_id,
            "type":             ev.event_type,
            "state_key":        ev.state_key,
            "sender":           ev.sender,
            "room_id":          ev.room_id,
            "origin_server_ts": ev.origin_server_ts,
            "content":          ev.content
        });
        {
            let mut rs = self.room_state.lock().map_err(|e| e.to_string())?;
            let room_vec = rs.entry(ev.room_id.clone()).or_default();
            room_vec.retain(|e| !(e.event_type == ev.event_type && e.state_key == ev.state_key));
            room_vec.push(ev.clone());
        }
        // Timeline BEFORE journal: visible no later than it is durable.
        self.append_room_timeline(&ev.room_id, line.clone());
        let _ = self.persist_room_event(&ev.room_id, &line);
        Ok(())
    }

    // CONTRACT: check_message for a local event, against the room as it is. The
    // caller holds the room gate until the event is in.
    pub fn check_local_message(
        &self,
        room_id: &str,
        sender: &str,
        kind: &str,
        redacts: Option<&str>,
    ) -> Result<(), String> {
        let author = redacts.map(|target| self.sender_of(room_id, target));
        let redacts = author.as_ref().map(Option::as_deref);
        self.with_state(room_id, |room| check_message(room, sender, kind, redacts))
    }

    // CONTRACT: A peer's delta for `room_id` without the events of other rooms
    // and those their senders had no right to. Events older than the current
    // power levels were judged by the ones they were sent under, so history
    // stays.
    pub fn permitted_delta<'a>(
        &self,
        room_id: &str,
        delta: &'a RoomLogDelta,
    ) -> Cow<'a, RoomLogDelta> {
        // An event is signed for one room and joins no other.
        let mut delta = Cow::Borrowed(delta);
        let foreign = delta.pdus.iter().filter(|p| p.room_id != room_id).count();
        if foreign > 0 {
            mrgd_core::wall_eprintln!("[matrix-hs] DENY {foreign} event(s) of other rooms in {room_id}");
            delta.to_mut().pdus.retain(|p| p.room_id == room_id);
        }
        let state = self.with_state(room_id, <[StateEvent]>::to_vec);
        if creator(&state).is_none() && levels(&state).is_none() {
            return delta;
        }
        let since = slot(&state, "m.room.power_levels", "").map_or(0, |e| e.origin_server_ts);
        let allowed = |pdu: &Pdu| -> bool {
            if pdu.ts < since {
                return true;
            }
            let content: Value = serde_json::from_slice(&pdu.content).unwrap_or(Value::Null);
            let target = redacted_id(&pdu.kind, &content, &Value::Null);
            let author = target.map(|id| {
                let here = delta
                    .pdus
                    .iter()
                    .find(|p| p.event_id == id)
                    .map(|p| p.sender.clone());
                here.or_else(|| self.sender_of(room_id, id))
            });
            let redacts = author.as_ref().map(Option::as_deref);
            check_message(&state, &pdu.sender, &pdu.kind, redacts)
                .inspect_err(|why| {
                    mrgd_core::wall_eprintln!(
                        "[matrix-hs] DENY event {} in {room_id}: {why}",
                        pdu.event_id
                    )
                })
                .is_ok()
        };
        let kept: Vec<bool> = delta.pdus.iter().map(allowed).collect();
        if kept.iter().any(|k| !*k) {
            let mut verdicts = kept.into_iter();
            delta.to_mut().pdus.retain(|_| verdicts.next().unwrap_or(false));
        }
        delta
    }
}
