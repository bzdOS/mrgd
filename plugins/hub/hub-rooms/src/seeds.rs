// START_AI_HEADER
// MODULE: plugins/hub/hub-rooms/src/seeds.rs
// PURPOSE: The deterministic seed bursts the projection applies when a hub
//          room is first materialised: project, owner and fleet-space rooms.
//          Byte-identical on every node for the same key (fixed sender, ts 0,
//          sha256 ids over the room id), so concurrent seeding converges to
//          an LWW tie. Pure builders; the host sink stores what they return.
// DEPENDENCIES: hub-contract (StateEvent, identity, seed,
//               cards_matrix), serde_json
// PUBLIC_API: project_state_events, owner_state_events, space_state_events
// END_AI_HEADER

use hub_contract::StateEvent;
use hub_contract::cards_matrix::CONTENT_KEY as HUB_CONTENT_KEY;
use hub_contract::identity::{
    fleet_space_room_id, hub_event_id, owner_room_id, project_room_id,
};
use hub_contract::seed::{history_visibility_content, join_rule_content};
use serde_json::{json, Value};

/// The synthetic user hub events are sent by (same as the queue bridge).
pub const HUB_USER: &str = "@hubd:hubd";

fn json_bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_default()
}

fn state_event(room_id: &str, event_type: &str, state_key: &str, content: Value) -> StateEvent {
    StateEvent {
        event_type: event_type.to_string(),
        state_key: state_key.to_string(),
        sender: HUB_USER.to_string(),
        content: json_bytes(&content),
        event_id: hub_event_id(room_id, event_type, state_key),
        room_id: room_id.to_string(),
        origin_server_ts: 0,
    }
}

// project_state_events:start
//   purpose: Seed burst for one project room. Two deliberate deltas from the
//            hub room: history_visibility=shared (an invited operator must see
//            the journal history, not just "since I joined") and no
//            harden_room pass (it would downgrade history to `joined`).
//   input:  project slug
//   output: the seed burst
//   sideEffects: none
// project_state_events:end
pub fn project_state_events(slug: &str) -> Vec<StateEvent> {
    let room_id = project_room_id(slug, "hubd");
    vec![
        state_event(
            &room_id,
            "m.room.create",
            "",
            json!({
                "creator": HUB_USER,
                "room_version": "10",
                HUB_CONTENT_KEY: { "kind": "hub-project", "project": slug }
            }),
        ),
        state_event(
            &room_id,
            "m.room.member",
            HUB_USER,
            json!({ "membership": "join", "displayname": "hubd project journal" }),
        ),
        state_event(
            &room_id,
            "m.room.power_levels",
            "",
            json!({
                "users": { HUB_USER: 100 },
                "users_default": 0,
                "state_default": 50,
                "events_default": 0,
                "ban": 50, "kick": 50, "redact": 50, "invite": 50
            }),
        ),
        state_event(&room_id, "m.room.join_rules", "", join_rule_content()),
        state_event(
            &room_id,
            "m.room.history_visibility",
            "",
            history_visibility_content(),
        ),
    ]
}

// owner_state_events:start
//   purpose: Seed burst of the owner decisions room. Same shape as
//            project_state_events: invite rule, shared history, no harden pass.
//   input:  none
//   output: the seed burst
//   sideEffects: none
// owner_state_events:end
pub fn owner_state_events() -> Vec<StateEvent> {
    let room_id = owner_room_id("hubd");
    vec![
        state_event(
            &room_id,
            "m.room.create",
            "",
            json!({
                "creator": HUB_USER,
                "room_version": "10",
                HUB_CONTENT_KEY: { "kind": "hub-owner" }
            }),
        ),
        state_event(
            &room_id,
            "m.room.member",
            HUB_USER,
            json!({ "membership": "join", "displayname": "hubd owner journal" }),
        ),
        state_event(
            &room_id,
            "m.room.power_levels",
            "",
            json!({
                "users": { HUB_USER: 100 },
                "users_default": 0,
                "state_default": 50,
                "events_default": 0,
                "ban": 50, "kick": 50, "redact": 50, "invite": 50
            }),
        ),
        state_event(&room_id, "m.room.join_rules", "", join_rule_content()),
        state_event(
            &room_id,
            "m.room.history_visibility",
            "",
            history_visibility_content(),
        ),
    ]
}

// space_state_events:start
//   purpose: Seed burst of the fleet space room. The m.room.create content
//            carries "type": "m.space" (the spec's space marker a client
//            reads) plus the vendor kind tag; the rest mirrors the project
//            seed so seeding stays convergent.
//   input:  none
//   output: the seed burst
//   sideEffects: none
// space_state_events:end
pub fn space_state_events() -> Vec<StateEvent> {
    let room_id = fleet_space_room_id("hubd");
    vec![
        state_event(
            &room_id,
            "m.room.create",
            "",
            json!({
                "creator": HUB_USER,
                "room_version": "10",
                "type": "m.space",
                HUB_CONTENT_KEY: { "kind": "hub-space" }
            }),
        ),
        state_event(
            &room_id,
            "m.room.member",
            HUB_USER,
            json!({ "membership": "join", "displayname": "hubd space" }),
        ),
        state_event(
            &room_id,
            "m.room.power_levels",
            "",
            json!({
                "users": { HUB_USER: 100 },
                "users_default": 0,
                "state_default": 50,
                "events_default": 0,
                "ban": 50, "kick": 50, "redact": 50, "invite": 50
            }),
        ),
        state_event(&room_id, "m.room.join_rules", "", join_rule_content()),
        state_event(
            &room_id,
            "m.room.history_visibility",
            "",
            history_visibility_content(),
        ),
    ]
}
