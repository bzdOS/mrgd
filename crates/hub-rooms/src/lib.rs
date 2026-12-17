// START_AI_HEADER
// MODULE: crates/hub-rooms/src/lib.rs
// PURPOSE: Pure policy for hubd hub rooms, shared by the replication server and
//          a chat-client core so a hub shown through either path looks the same
//          and is recognised as the same room (canonical alias #proj-<slug>).
//          Four independent pieces, all I/O-free:
//            identity   — deterministic room ids and the canonical #proj alias;
//            dressing   — the human face of a room (name, topic, avatar kind);
//            seed       — the join-rule/history seed values;
//            throttle   — at most one service notice per room per minute;
//            timestamps — the source stamp of one journal line.
//          Side effects never happen here: callers implement the RoomSink trait
//          and the ensure_* drivers decide WHAT to dress, not HOW to store it.
// DEPENDENCIES: serde_json
// PUBLIC_API: PROJECT_ROOM_PREFIX, project_alias, project_alias_in,
//             legacy_project_alias, project_room_id, fleet_space_room_id,
//             owner_room_id, space_alias, owner_alias, ProjectFace, Avatar,
//             project_face, project_avatar, JOIN_RULE, HISTORY_VISIBILITY,
//             OPERATOR_MEMBERSHIP, join_rule_content,
//             history_visibility_content, NoticeThrottle, journal_line_ts,
//             parse_timestamp_ms, RoomSink, ensure_project_room,
//             ensure_project_avatar, ensure_owner_room, ensure_fleet_space
// END_AI_HEADER

pub mod card;
pub mod cards_matrix;
pub mod dressing;
pub mod effects;
pub mod identity;
pub mod seed;
pub mod state;
pub mod throttle;
pub mod timestamps;

pub use card::{task_root_key, PROJECT_CONTENT_KEY, TASK_ROOT_KIND};
pub use state::{build_hub_state, HubState, HubStateInput};
pub use dressing::{
    project_avatar, project_face, Avatar, ProjectFace, FLEET_SPACE_ALIAS, FLEET_SPACE_NAME,
    FLEET_SPACE_TOPIC, OWNER_AVATAR_KIND, OWNER_ROOM_NAME, OWNER_ROOM_TOPIC, PROJECT_AVATAR_KIND,
    SPACE_AVATAR_KIND,
};
pub use effects::{
    ensure_fleet_space, ensure_owner_room, ensure_project_avatar, ensure_project_room, RoomSink,
};
pub use identity::{
    fleet_space_room_id, legacy_project_alias, owner_alias, owner_room_id, project_alias,
    project_alias_in, project_room_id, space_alias, PROJECT_ROOM_PREFIX,
};
pub use seed::{
    history_visibility_content, join_rule_content, HISTORY_VISIBILITY, JOIN_RULE,
    OPERATOR_MEMBERSHIP,
};
pub use throttle::{NoticeThrottle, NOTICE_GAP_MS_DEFAULT};
pub use timestamps::{journal_line_ts, parse_timestamp_ms};
