// START_AI_HEADER
// MODULE: crates/mrgd-repl/src/changes.rs
// PURPOSE: What a client is told beside the timeline (who is typing, read
//          receipts, a user's settings, tags and read marker) has a place in
//          the sync stream too. A change takes a position and wakes those who
//          wait, so an answer that carries nothing else still moves the token,
//          and an answer carries what changed since the token and not the whole
//          again. Positions are not stored: after a restart each is new, and a
//          client is given all of it once.
// DEPENDENCIES: crate::state::AppState, crate::stream_log
// PUBLIC_API: Change, Changes, AppState::{note_change, changed_since}
// END_AI_HEADER

use std::collections::HashMap;

use mrgd_core::sync::Mutex;

use crate::state::AppState;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Change {
    Typing,
    Receipts,
    /// Account data, room tags and the fully-read marker.
    Settings,
}

/// (what, room, user) -> the position of its last change. No user: for all who
/// are in the room; no room: the user's own, of no room.
#[derive(Default)]
pub struct Changes {
    at: Mutex<HashMap<(Change, String, String), u64>>,
}

impl AppState {
    // AppState::note_change:start
    //   purpose: Give a change that has been made its place in the stream.
    //            Call it after the change can be read.
    //   input:  what; room_id, or "" for a user's own of no room; user_id whose
    //           alone it is, or "" when all in the room are told
    //   output: none
    //   sideEffects: takes a position and wakes everyone waiting
    // AppState::note_change:end
    pub fn note_change(&self, what: Change, room_id: &str, user_id: &str) {
        {
            // Taken under the lock: who reads the stream past it finds it here.
            let mut at = self.changes.at.lock().unwrap_or_else(|e| e.into_inner());
            let pos = self.take_pos();
            at.insert((what, room_id.to_string(), user_id.to_string()), pos);
        }
        self.notify.notify_waiters();
    }

    // CONTRACT: Whether `viewer` has something of this kind to be told of in the
    // room ("" for their own of no room) after position `since`; None: all.
    pub fn changed_since(&self, what: Change, room_id: &str, viewer: &str, since: Option<u64>) -> bool {
        let Some(since) = since else {
            return true;
        };
        let at = self.changes.at.lock().unwrap_or_else(|e| e.into_inner());
        ["", viewer].iter().any(|user| {
            at.get(&(what, room_id.to_string(), user.to_string())).is_some_and(|&pos| pos >= since)
        })
    }
}
