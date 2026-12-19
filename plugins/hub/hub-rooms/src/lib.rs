// START_AI_HEADER
// MODULE: plugins/hub/hub-rooms/src/lib.rs
// PURPOSE: The hub plugin's projection policy. The shared contract (card data
//          format, room identity, fixed face, seed values, throttle,
//          timestamps, the RoomSink/HubProjection traits) lives in
//          crates/hub-contract; this package holds the decisions: how a room
//          is dressed, the ensure_* drivers over a host sink, the projection
//          implementation the runtime calls, and the semantic hub state model.
//          Side effects never happen here: the host implements RoomSink.
// DEPENDENCIES: hub-contract (re-exported below), serde, serde_json
// PUBLIC_API: the contract modules re-exported unchanged plus ProjectFace,
//             Avatar, project_face, project_avatar, ensure_project_room,
//             ensure_project_avatar, ensure_owner_room, ensure_fleet_space,
//             HubRoomsProjection, build_hub_state, HubState, HubStateInput
// END_AI_HEADER

pub use hub_contract::{card, cards_matrix, face, identity, projection, seed, throttle, timestamps};
pub use hub_contract::{HubProjection, RoomSink};

pub mod dressing;
pub mod effects;
pub mod plugin_projection;
pub mod seeds;
pub mod state;

pub use card::{task_root_key, PROJECT_CONTENT_KEY, TASK_ROOT_KIND};
pub use state::{build_hub_state, HubState, HubStateInput};
pub use dressing::{project_avatar, project_face, Avatar, ProjectFace};
pub use effects::{
    ensure_fleet_space, ensure_owner_room, ensure_project_avatar, ensure_project_room,
};
pub use identity::{
    fleet_space_room_id, legacy_project_alias, owner_alias, owner_room_id, project_alias,
    project_alias_in, project_room_id, space_alias, PROJECT_ROOM_PREFIX,
};
pub use plugin_projection::HubRoomsProjection;
pub use seed::{
    history_visibility_content, join_rule_content, HISTORY_VISIBILITY, JOIN_RULE,
    OPERATOR_MEMBERSHIP,
};
pub use throttle::{NoticeThrottle, NOTICE_GAP_MS_DEFAULT};
pub use timestamps::{journal_line_ts, parse_timestamp_ms};
