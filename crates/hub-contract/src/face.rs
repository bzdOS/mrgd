// START_AI_HEADER
// MODULE: crates/hub-contract/src/face.rs
// PURPOSE: The fixed face vocabulary of the hub rooms the plugin and the host
//          both name: display names, topics, directory alias local parts and
//          avatar kinds. Pure constants; the policy that decides when to use
//          them stays in the plugin.
// DEPENDENCIES: none
// PUBLIC_API: FLEET_SPACE_NAME, FLEET_SPACE_TOPIC, FLEET_SPACE_ALIAS,
//             OWNER_ROOM_NAME, OWNER_ROOM_TOPIC, PROJECT_AVATAR_KIND,
//             OWNER_AVATAR_KIND, SPACE_AVATAR_KIND
// END_AI_HEADER

/// Display name of the fleet space room (the Matrix space aggregating every
/// project/resource/owner room).
pub const FLEET_SPACE_NAME: &str = "Флот";

/// Topic of the fleet space room.
pub const FLEET_SPACE_TOPIC: &str = "Комнаты проектов и ресурсов флота";

/// Directory alias local part of the fleet space room.
pub const FLEET_SPACE_ALIAS: &str = "Флот";

/// Display name of the owner decisions room.
pub const OWNER_ROOM_NAME: &str = "Владелец · решения";

/// Topic of the owner decisions room (mirrors the owner-topics boundary).
pub const OWNER_ROOM_TOPIC: &str = "Деньги, железо, релиз, граница безопасности";

/// Avatar kind of a project room.
pub const PROJECT_AVATAR_KIND: &str = "project";

/// Avatar kind of the owner decisions room.
pub const OWNER_AVATAR_KIND: &str = "owner";

/// Avatar kind of the fleet space room.
pub const SPACE_AVATAR_KIND: &str = "space";
