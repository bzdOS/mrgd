// START_AI_HEADER
// MODULE: tests/all/room_timeline_budget_test.rs
// PURPOSE: The per-event budget of the room_timeline projection (the /sync
//          read model): 64 hub-shaped events appended through the real
//          AppState::append_room_timeline, each serialized as /sync serves it
//          (TimelineEntry::to_json with the room id re-attached), average bytes
//          per event checked against a constant derived from the live-memory
//          razbor. Catches a record that grows without bound (a body kept twice,
//          an uncapped field) before it reaches a soak.
// DEPENDENCIES: mrgd lib (state::AppState), serde_json
// PUBLIC_API: room_timeline_record_stays_within_the_per_event_budget
// END_AI_HEADER

use mrgd::state::AppState;
use serde_json::{json, Value};

// ROOM_TIMELINE_BYTES_PER_EVENT_BUDGET:start
//   purpose: The average serialized bytes one room_timeline record may take,
//            measured the way /sync serves it. Provenance: heap-survey N=64 of
//            the live-mirror profile (razbor p1238/p1234): room_timeline
//            266.9 MB over 128536 events = 2177 B of retained memory per event.
//            Serialized bytes are a lower bound of retained memory for a JSON
//            event, so a record over this budget is over the measured holder
//            too. The fixture below runs at the same caps (timeline 500) and the
//            same N=64 sample size.
//   input:  none
//   output: usize
//   sideEffects: none
// ROOM_TIMELINE_BYTES_PER_EVENT_BUDGET:end
const ROOM_TIMELINE_BYTES_PER_EVENT_BUDGET: usize = 2177;

// hub_event:start
//   purpose: One hub-shaped client event of the budget sample: a message with
//            the recorded body cap, a member event, a name and a topic, cycling
//            so the sample holds the mix a hub room's projection sees.
//   input:  i — sample index (0..64)
//   output: a full client-event JSON value (event_id/type/sender/room_id/ts/content)
//   sideEffects: none
// hub_event:end
fn hub_event(i: usize) -> Value {
    let room = "!hub-budget:hubd";
    let sender = "@hub:hubd";
    let (event_type, state_key, content) = match i % 8 {
        0 => ("m.room.topic", Some(""), json!({ "topic": "x".repeat(300) })),
        1 => ("m.room.member", Some(sender), json!({ "membership": "join", "displayname": "hub" })),
        2 => ("m.room.name", Some(""), json!({ "name": format!("hub room {i}") })),
        _ => (
            "m.room.message",
            None,
            json!({ "msgtype": "m.text", "body": "y".repeat(20 + (i * 37) % 600) }),
        ),
    };
    let mut ev = json!({
        "event_id": format!("$budget-{i}"),
        "type": event_type,
        "sender": sender,
        "room_id": room,
        "origin_server_ts": 1_700_000_000_000u64 + i as u64,
        "content": content,
    });
    if let Some(sk) = state_key {
        ev["state_key"] = json!(sk);
    }
    ev
}

// test:room_timeline_record_stays_within_the_per_event_budget:start
//   purpose: N=64 events through the real append path; the serialized size of
//            each stored record, averaged, is at most the per-event budget.
//   input:  none (in-memory state)
//   output: per_event <= ROOM_TIMELINE_BYTES_PER_EVENT_BUDGET with the measured
//           average, total and sample size in the failure message
//   sideEffects: in-memory state only
// test:room_timeline_record_stays_within_the_per_event_budget:end
#[test]
fn room_timeline_record_stays_within_the_per_event_budget() {
    // It changes what the process shares, so it runs in one of its own.
    if !test_dir::alone(module_path!(), "room_timeline_record_stays_within_the_per_event_budget") {
        return;
    }
    // The razbor's cap: with 500 slots the 64-event sample is never trimmed. This
    // test binary holds one test, so the process-wide env read at construction is
    // deterministic.
    std::env::set_var("MATRIX_HS_TIMELINE_MAX_EVENTS", "500");
    let state = AppState::with_server_name("hubtest".to_string());
    let room = "!hub-budget:hubd";
    for i in 0..64 {
        state.append_room_timeline(room, hub_event(i));
    }

    let timeline = state.room_timeline.lock().expect("room_timeline");
    let entries = timeline.get(room).expect("the room's projection");
    assert_eq!(entries.len(), 64, "N=64 sample: nothing may be trimmed at cap 500");
    let total: usize = entries
        .iter()
        .map(|e| serde_json::to_vec(&e.to_json(room)).expect("serialize a record").len())
        .sum();
    let per_event = total / entries.len();
    assert!(
        per_event <= ROOM_TIMELINE_BYTES_PER_EVENT_BUDGET,
        "room_timeline record averaged {per_event} B per event over {} events ({total} B total), \
         over the {ROOM_TIMELINE_BYTES_PER_EVENT_BUDGET} B budget",
        entries.len()
    );
}
