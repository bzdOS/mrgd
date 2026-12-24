// START_AI_HEADER
// MODULE: crates/hub-contract/src/projection.rs
// PURPOSE: The two traits of the hub projection seam. RoomSink is what the
//          policy may ask of the host: every side effect (state store, alias
//          directory, media, invites, logging) is the host's, and the plugin
//          only decides WHAT to dress and in what order. HubProjection is the
//          plugin side the runtime calls by name: the room-dressing drivers
//          plus the deterministic seed bursts. Neither trait stores anything.
// DEPENDENCIES: bus (StateEvent), std
// PUBLIC_API: RoomSink, HubProjection
// END_AI_HEADER

use bus::StateEvent;

/// Everything a room-dressing decision needs from the host. All methods are
/// read/write on the host; the plugin never stores anything itself.
pub trait RoomSink {
    /// Make sure the room exists in the local store.
    fn ensure_room_state(&self, room_id: &str);
    /// Whether the room already carries m.room.create (idempotent seed guard).
    fn room_has_create(&self, room_id: &str) -> bool;
    /// Whether the room exists (used to avoid seeding a stray space child).
    fn room_exists(&self, room_id: &str) -> bool;
    /// Card text for a project slug. None means "no hub dir configured" (leave
    /// the name/topic untouched); Some("") means the dir exists but the card is
    /// missing/empty (dress with the slug fallback).
    fn project_card(&self, slug: &str) -> Option<String>;
    /// Seed a room with the plugin's deterministic burst (and persist the
    /// room's replication secret once); the host decides how to store each.
    fn seed_room(&self, room_id: &str, events: Vec<StateEvent>);
    /// Upsert m.room.name.
    fn upsert_name(&self, room_id: &str, name: &str);
    /// Upsert m.room.topic.
    fn upsert_topic(&self, room_id: &str, topic: &str);
    /// Ensure m.room.avatar for (kind, name).
    fn ensure_avatar(&self, room_id: &str, kind: &str, name: &str);
    /// Ensure hubd's own member face in the room.
    fn bridge_member_face(&self, room_id: &str);
    /// Invite the configured operators with the given membership.
    fn invite_operators(&self, room_id: &str, membership: &str);
    /// Register a managed directory alias.
    fn register_alias(&self, alias: &str, room_id: &str);
    /// Upsert m.room.canonical_alias.
    fn set_canonical_alias(&self, room_id: &str, alias: &str);
    /// Set the standard m.lowpriority room tag.
    fn set_lowpriority(&self, room_id: &str);
    /// Link a child room under the space (m.space.child + mirror parent).
    fn link_space_child(&self, space_id: &str, child_id: &str);
}

/// The plugin side of the seam: what the runtime calls by name instead of
/// knowing any projection rule. Implemented by the hub plugin package.
pub trait HubProjection: Send + Sync {
    /// Find-or-seed one project room and keep its face up to date.
    fn ensure_project_room(
        &self,
        sink: &dyn RoomSink,
        slug: &str,
        room_id_override: Option<&str>,
        server_name: &str,
        domain: &str,
    ) -> String;
    /// Top up the avatar of an existing project room.
    fn ensure_project_avatar(&self, sink: &dyn RoomSink, slug: &str, room_id: &str);
    /// Find-or-seed the owner decisions room and keep its fixed face.
    fn ensure_owner_room(&self, sink: &dyn RoomSink, domain: &str) -> String;
    /// Find-or-seed the fleet space room and keep the space graph closed.
    fn ensure_fleet_space(
        &self,
        sink: &dyn RoomSink,
        children: &[String],
        server_name: &str,
        domain: &str,
    ) -> String;
    /// Seed burst for one project room.
    fn project_state_events(&self, slug: &str) -> Vec<StateEvent>;
    /// Seed burst of the owner decisions room.
    fn owner_state_events(&self) -> Vec<StateEvent>;
    /// Seed burst of the fleet space room.
    fn space_state_events(&self) -> Vec<StateEvent>;
}
