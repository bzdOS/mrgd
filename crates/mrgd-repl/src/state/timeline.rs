// START_AI_HEADER
// MODULE: crates/mrgd-repl/src/state/timeline.rs
// PURPOSE: One room's timeline in memory: the entries in stream order and the
//          set of their event ids, so that asking whether an event is already
//          there, adding one and dropping the oldest cost the same whatever the
//          length of the room. Readers see a plain slice.
// DEPENDENCIES: std, state::TimelineEntry
// PUBLIC_API: RoomTimeline
// END_AI_HEADER

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::Arc;

use super::TimelineEntry;

/// Entries dropped from the front stay allocated until they are this fraction
/// of the live ones, so that one append at the cap does not move the whole room.
const DEAD_FRACTION: usize = 8;

// RoomTimeline:start
//   purpose: The entries and their index, changed only through push and
//            trim_to so the two cannot disagree. An id is counted, not merely
//            present: the merge paths push without asking.
//   input:  none
//   output: an empty timeline
//   sideEffects: none
// RoomTimeline:end
#[derive(Default)]
pub struct RoomTimeline {
    entries: Vec<TimelineEntry>,
    dead: usize,
    ids: HashMap<Arc<str>, u32>,
}

impl Deref for RoomTimeline {
    type Target = [TimelineEntry];

    fn deref(&self) -> &[TimelineEntry] {
        &self.entries[self.dead..]
    }
}

impl<'a> IntoIterator for &'a RoomTimeline {
    type Item = &'a TimelineEntry;
    type IntoIter = std::slice::Iter<'a, TimelineEntry>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl crate::state::AppState {
    // CONTRACT: Tell merge_hook that a replication pass has reached `at`.
    pub fn merge_point(&self, at: &str) {
        if let Some(hook) = self.merge_hook.get() {
            hook(at);
        }
    }
}

impl RoomTimeline {
    pub fn contains(&self, event_id: &str) -> bool {
        self.ids.contains_key(event_id)
    }

    // CONTRACT: Is this event here already as a message (not as the state line
    // of the same id)? Two passes of replication can bring one event at once:
    // the one that holds the timeline's lock second finds it and appends nothing.
    pub fn has_message(&self, event_id: &str) -> bool {
        self.contains(event_id)
            && self
                .entries
                .iter()
                .any(|e| e.event_id.as_ref() == event_id && e.state_key.is_none())
    }

    pub fn push(&mut self, entry: TimelineEntry) {
        *self.ids.entry(entry.event_id.clone()).or_insert(0) += 1;
        self.entries.push(entry);
    }

    // CONTRACT: Restore the ascending order of positions, which a replay in
    // journal order need not keep.
    pub fn sort_by_pos(&mut self) {
        self.entries[self.dead..].sort_by_key(|e| e.pos);
    }

    // RoomTimeline::trim_to:start
    //   purpose: Keep the newest `cap` entries; 0 keeps all.
    //   input:  cap
    //   output: none
    //   sideEffects: drops the oldest entries from the slice and the index
    // RoomTimeline::trim_to:end
    pub fn trim_to(&mut self, cap: usize) {
        if cap == 0 || self.len() <= cap {
            return;
        }
        let drop_until = self.entries.len() - cap;
        for entry in &mut self.entries[self.dead..drop_until] {
            entry.content = serde_json::Value::Null;
            entry.extra = None;
            if let Some(count) = self.ids.get_mut(&*entry.event_id) {
                *count -= 1;
                if *count == 0 {
                    self.ids.remove(&*entry.event_id);
                }
            }
        }
        self.dead = drop_until;
        if self.dead > cap / DEAD_FRACTION {
            self.entries.drain(..self.dead);
            self.dead = 0;
        }
    }

    /// Entries the allocation has room for, for the memory gauges.
    pub fn capacity(&self) -> usize {
        self.entries.capacity()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, pos: u64) -> TimelineEntry {
        let mut e = TimelineEntry::from_json(serde_json::json!({"event_id": id, "content": {}}));
        e.pos = pos;
        e
    }

    // Order and duplicate answers at a cap are those of a list cut from the front.
    #[test]
    fn a_capped_timeline_is_the_newest_tail_and_forgets_what_it_dropped() {
        for cap in [1usize, 3, 40] {
            let mut t = RoomTimeline::default();
            let mut model: Vec<String> = Vec::new();
            for i in 0..200u64 {
                // Every seventh is a second copy, as the merge paths may push.
                let id = format!("$e{}", if i % 7 == 6 { i - 1 } else { i });
                t.push(entry(&id, i));
                model.push(id);
                t.trim_to(cap);
                if model.len() > cap {
                    model.remove(0);
                }
                let got: Vec<&str> = t.iter().map(|e| &*e.event_id).collect();
                assert_eq!(got, model, "cap {cap} at {i}");
                for seen in 0..=i {
                    let id = format!("$e{seen}");
                    assert_eq!(t.contains(&id), model.contains(&id), "cap {cap}, {id} at {i}");
                }
            }
        }
    }
}
