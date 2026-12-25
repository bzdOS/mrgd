// START_AI_HEADER
// MODULE: src/map_gauges.rs
// PURPOSE: ONE retained-bytes walk per resident AppState map, shared by the SIGUSR2
//          memprobe line (src/memprobe.rs) and the heap-survey profile
//          (src/heap_survey.rs). Both consumers sum the same rows: a second formula
//          would print a second number for one memory, and the difference between
//          the two gauges would be read as a change that never happened.
//          The walks are estimates by design (they count the bytes the data holds,
//          not the allocator's rounding); the survey's RSS line is the real bound.
// DEPENDENCIES: mrgd (state::AppState, state::StateEvent, state::TimelineEntry,
//               substrate::matrix_events::{Pdu, RoomLog}), serde_json, std
// PUBLIC_API: MapRow, totals, timeline_rows, roomlog_rows, room_state_rows,
//             redaction_rows, to_device_queue_len, value_bytes
// END_AI_HEADER

use mrgd::state::{AppState, StateEvent, TimelineEntry};
use mrgd::substrate::matrix_events::{Pdu, RoomLog};
use serde_json::Value;

/// One row of a map walk: the map key, the entries it holds, and the bytes they
/// retain. `len` counts entries (timeline events, PDUs, state events, redaction
/// records), not map keys, so summing rows gives the count a table prints.
pub struct MapRow {
    /// The map key. The survey's per-room table reads it; the allocator probe
    /// only sums rows, so a build carrying the probe alone does not.
    #[allow(dead_code)]
    pub key: String,
    pub len: usize,
    pub bytes: usize,
}

// totals:start
//   purpose: Sum a map walk into the (entries, retained bytes) pair every consumer
//            prints, so the probe and the survey add up identical rows.
//   input:  rows
//   output: (sum of len, sum of bytes)
//   sideEffects: none
// totals:end
pub fn totals(rows: &[MapRow]) -> (usize, usize) {
    rows.iter().fold((0, 0), |(n, b), r| (n + r.len, b + r.bytes))
}

// value_bytes:start
//   purpose: Estimate the heap a `serde_json::Value` retains, walking it recursively.
//            Numbers (u64/f64) and bools are inline in the enum (0 heap). A string is a
//            `Box<str>` (heap = len). An array is a `Vec<Value>` (heap = capacity *
//            size_of::<Value>() for the inline slots, plus each element's own heap). An
//            object is a `BTreeMap<String, Value>` (heap per entry = key String bytes +
//            inline Value slot + a per-entry node-overhead estimate + the value's heap).
//            An ESTIMATE by design: it counts the bytes the data holds, not the allocator
//            rounding or the BTreeMap's internal spare; the measured RSS line beside it is
//            the real bound, and their difference is reported as alloc-overhead.
//   input:  v — the value to size
//   output: usize — estimated retained bytes
//   sideEffects: none
// value_bytes:end
pub fn value_bytes(v: &Value) -> usize {
    // Per-entry BTreeMap node overhead. BTreeMap batches entries in nodes, so this is a
    // deliberately conservative per-key constant, not a byte-exact figure.
    const NODE: usize = 32;
    match v {
        Value::Null | Value::Bool(_) | Value::Number(_) => 0,
        Value::String(s) => s.len(),
        Value::Array(a) => {
            a.capacity() * std::mem::size_of::<Value>() + a.iter().map(value_bytes).sum::<usize>()
        }
        Value::Object(m) => m
            .iter()
            .map(|(k, val)| k.capacity() + std::mem::size_of::<Value>() + NODE + value_bytes(val))
            .sum(),
    }
}

// timeline_room:start
//   purpose: Entries and retained bytes of one room's timeline vector: the vector's
//            inline slots (capacity * entry size) plus each entry's own heap (content,
//            the extra field map, event id, and the interned type/sender/state-key
//            strings, whose bytes live in the shared intern cache, not per entry).
//   input:  entries
//   output: (entries, bytes)
//   sideEffects: none
// timeline_room:end
fn timeline_room(entries: &[TimelineEntry], capacity: usize) -> (usize, usize) {
    let elem_size = entries.first().map(|e| std::mem::size_of_val(e)).unwrap_or(0);
    let mut bytes = capacity * elem_size;
    for e in entries.iter() {
        bytes += value_bytes(&e.content)
            + e.extra
                .as_ref()
                .map(|m| {
                    m.iter()
                        .map(|(k, v)| k.capacity() + value_bytes(v))
                        .sum::<usize>()
                })
                .unwrap_or(0)
            + e.event_id.len()
            + e.event_type.len()
            + e.sender.len()
            + e.state_key.as_ref().map(|s| s.len()).unwrap_or(0);
    }
    (entries.len(), bytes)
}

// timeline_rows:start
//   purpose: One row per room for room_timeline.
//   input:  state
//   output: Vec<MapRow>, key = room id
//   sideEffects: locks room_timeline for the walk
// timeline_rows:end
pub fn timeline_rows(state: &AppState) -> Vec<MapRow> {
    let Ok(rt) = state.room_timeline.lock() else {
        return Vec::new();
    };
    rt.iter()
        .map(|(room, entries)| {
            let (len, bytes) = timeline_room(entries, entries.capacity());
            MapRow {
                key: room.clone(),
                len,
                bytes,
            }
        })
        .collect()
}

// roomlog_room:start
//   purpose: PDUs and retained bytes of one RoomLog. RoomLog.events is private;
//            delta() materialises the held PDUs, which is what must be sized. The
//            clone is per room and dropped with the row, never the whole map.
//   input:  log
//   output: (pdus, bytes)
//   sideEffects: allocates one delta clone of the room's PDUs
// roomlog_room:end
fn roomlog_room(log: &RoomLog) -> (usize, usize) {
    let d = log.delta();
    let mut bytes = d.pdus.len() * std::mem::size_of::<Pdu>();
    for p in d.pdus.iter() {
        bytes += p.event_id.capacity()
            + p.room_id.capacity()
            + p.sender.capacity()
            + p.kind.capacity()
            + p.content.len()
            + p.sig.len()
            + p.signer_node.capacity()
            + p.prev_events.iter().map(|s| s.capacity()).sum::<usize>();
    }
    (d.pdus.len(), bytes)
}

// roomlog_rows:start
//   purpose: One row per room for the RoomLog map. Re-locks per room so the transient
//            delta clone stays bounded to one room.
//   input:  state
//   output: Vec<MapRow>, key = room id
//   sideEffects: locks the rooms map once per room; clones each room's PDUs
// roomlog_rows:end
pub fn roomlog_rows(state: &AppState) -> Vec<MapRow> {
    let rooms = state.lock_rooms();
    let ids: Vec<String> = rooms.keys().cloned().collect();
    drop(rooms);
    let mut rows = Vec::with_capacity(ids.len());
    for id in ids {
        let rooms = state.lock_rooms();
        if let Some(log) = rooms.get(&id) {
            let (len, bytes) = roomlog_room(log);
            rows.push(MapRow {
                key: id,
                len,
                bytes,
            });
        }
    }
    rows
}

// room_state_room:start
//   purpose: Entries and retained bytes of one room's state-event vector: inline
//            slots plus each event's string buffers and content heap.
//   input:  entries
//   output: (entries, bytes)
//   sideEffects: none
// room_state_room:end
fn room_state_room(entries: &[StateEvent], capacity: usize) -> (usize, usize) {
    let mut bytes = capacity * std::mem::size_of::<StateEvent>();
    for e in entries.iter() {
        bytes += e.event_type.capacity()
            + e.state_key.capacity()
            + e.sender.capacity()
            + e.event_id.capacity()
            + e.room_id.capacity()
            + value_bytes(&e.content);
    }
    (entries.len(), bytes)
}

// room_state_rows:start
//   purpose: One row per room for room_state.
//   input:  state
//   output: Vec<MapRow>, key = room id
//   sideEffects: locks room_state for the walk
// room_state_rows:end
pub fn room_state_rows(state: &AppState) -> Vec<MapRow> {
    let Ok(rs) = state.room_state.lock() else {
        return Vec::new();
    };
    rs.iter()
        .map(|(room, entries)| {
            let (len, bytes) = room_state_room(entries, entries.capacity());
            MapRow {
                key: room.clone(),
                len,
                bytes,
            }
        })
        .collect()
}

// redaction_rows:start
//   purpose: One row per redaction record: the target event id key plus the stored
//            redaction event JSON. The +32 is the map's per-entry slot estimate, the
//            same constant the survey has always printed for this map.
//   input:  state
//   output: Vec<MapRow>, key = redacted (target) event id, len = 1 per record
//   sideEffects: locks redactions for the walk
// redaction_rows:end
pub fn redaction_rows(state: &AppState) -> Vec<MapRow> {
    let Ok(rd) = state.redactions.lock() else {
        return Vec::new();
    };
    rd.iter()
        .map(|((room, target), event)| MapRow {
            key: target.clone(),
            len: 1,
            bytes: room.capacity() + target.capacity() + value_bytes(event) + 32,
        })
        .collect()
}

// to_device_queue_len:start
//   purpose: Undelivered to-device messages held by the queue (sum over users).
//   input:  state
//   output: usize
//   sideEffects: locks to_device_queue briefly
// to_device_queue_len:end
pub fn to_device_queue_len(state: &AppState) -> usize {
    state
        .to_device
        .to_device_queue
        .lock()
        .map(|g| g.values().map(|v| v.len()).sum())
        .unwrap_or(0)
}
