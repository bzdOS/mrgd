// START_AI_HEADER
// MODULE: crates/hub-rooms/src/effects.rs
// PURPOSE: The room-dressing decisions as drivers over a tiny sink trait. The
//          crate decides WHAT each hub room must look like and in what order
//          (seed, name/topic, avatar, operators, aliases, canonical alias,
//          space links); the caller implements RoomSink and owns every side
//          effect (state store, alias directory, media, invites, logging). The
//          server and a chat-client core therefore share one implementation of
//          the policy and only differ in the sink.
// DEPENDENCIES: std
// PUBLIC_API: RoomSink, ensure_project_room, ensure_project_avatar,
//             ensure_owner_room, ensure_fleet_space
// END_AI_HEADER

use std::collections::HashSet;

use crate::dressing::{
    project_avatar, project_face, FLEET_SPACE_NAME, FLEET_SPACE_TOPIC, OWNER_AVATAR_KIND,
    OWNER_ROOM_NAME, OWNER_ROOM_TOPIC, SPACE_AVATAR_KIND,
};
use crate::identity::{
    fleet_space_room_id, legacy_project_alias, owner_alias, owner_room_id, project_alias_in,
    project_room_id, space_alias,
};
use crate::seed::OPERATOR_MEMBERSHIP;

/// Everything a room-dressing decision needs from the host: a state store, a
/// card source and the effect primitives. All methods are read/write on the
/// host; the crate never stores anything itself.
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
    /// Seed the project room's state burst.
    fn seed_project_room(&self, room_id: &str, slug: &str);
    /// Seed the owner decisions room's state burst.
    fn seed_owner_room(&self, room_id: &str);
    /// Seed the fleet space room's state burst.
    fn seed_fleet_space(&self, room_id: &str);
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

// ensure_project_room:start
//   purpose: Find-or-seed one project room and keep its face up to date:
//            identity = #proj-<slug>, name/topic from the card (slug fallback),
//            kind-coloured avatar, operators joined on seed, the legacy and
//            canonical aliases registered, canonical_alias state on the
//            synthetic domain, low-priority tag. Idempotent.
//   input:  sink, slug, optional room_id override (renamed slug registry),
//           the node's server name, the synthetic domain
//   output: the room id
//   sideEffects: delegated to the sink
// ensure_project_room:end
pub fn ensure_project_room<S: RoomSink>(
    sink: &S,
    slug: &str,
    room_id_override: Option<&str>,
    server_name: &str,
    domain: &str,
) -> String {
    let room_id = room_id_override
        .map(str::to_string)
        .unwrap_or_else(|| project_room_id(slug, domain));
    sink.ensure_room_state(&room_id);
    if !sink.room_has_create(&room_id) {
        sink.seed_project_room(&room_id, slug);
    }
    let card = sink.project_card(slug);
    let face = project_face(slug, card.as_deref());
    if card.is_some() {
        sink.upsert_name(&room_id, &face.name);
        sink.upsert_topic(&room_id, &face.topic);
    }
    let avatar = project_avatar(&face.name);
    sink.ensure_avatar(&room_id, avatar.kind, &avatar.name);
    // 399: operators hold a project room from the first seed write — no manual
    // /join, the window shows the room immediately.
    sink.invite_operators(&room_id, OPERATOR_MEMBERSHIP);
    sink.register_alias(&legacy_project_alias(slug, server_name), &room_id);
    // Directory aliases under the canonical #proj-<slug> form: the node's own
    // server name and the synthetic domain both resolve locally.
    sink.register_alias(&project_alias_in(slug, server_name), &room_id);
    sink.register_alias(&project_alias_in(slug, domain), &room_id);
    // The state-level canonical alias uses the synthetic domain (same
    // convention as room ids and mxc URIs) so the event content is identical on
    // every node and never flips between node names under LWW.
    sink.set_canonical_alias(&room_id, &project_alias_in(slug, domain));
    sink.set_lowpriority(&room_id);
    room_id
}

// ensure_project_avatar:start
//   purpose: Top up the avatar of an EXISTING project room that the live pass
//            does not visit (its card aged out or its slug left the registry):
//            liveness gates creating a room and inviting operators, not the
//            face of a room already in the store. No name/topic rewrite and no
//            invite here; the sink's content compare keeps the write
//            idempotent.
//   input:  sink, project slug, existing room id
//   output: none
//   sideEffects: delegated (may write one avatar event + one media entry)
// ensure_project_avatar:end
pub fn ensure_project_avatar<S: RoomSink>(sink: &S, slug: &str, room_id: &str) {
    let card = sink.project_card(slug);
    let face = project_face(slug, card.as_deref());
    let avatar = project_avatar(&face.name);
    sink.ensure_avatar(room_id, avatar.kind, &avatar.name);
}

// ensure_owner_room:start
//   purpose: Find-or-seed the owner decisions room and keep its fixed face up to
//            date: name/topic, owner-coloured avatar, hubd's member face,
//            operators joined, directory aliases and canonical alias on the
//            synthetic domain, low-priority tag.
//   input:  sink, the synthetic domain
//   output: the room id
//   sideEffects: delegated to the sink
// ensure_owner_room:end
pub fn ensure_owner_room<S: RoomSink>(sink: &S, domain: &str) -> String {
    let room_id = owner_room_id(domain);
    sink.ensure_room_state(&room_id);
    if !sink.room_has_create(&room_id) {
        sink.seed_owner_room(&room_id);
    }
    sink.upsert_name(&room_id, OWNER_ROOM_NAME);
    sink.upsert_topic(&room_id, OWNER_ROOM_TOPIC);
    sink.ensure_avatar(&room_id, OWNER_AVATAR_KIND, OWNER_ROOM_NAME);
    // hubd's face in the owner room, so a seed member created without an avatar
    // gets the retrofitted one.
    sink.bridge_member_face(&room_id);
    sink.invite_operators(&room_id, OPERATOR_MEMBERSHIP);
    sink.register_alias(&owner_alias(domain), &room_id);
    sink.set_canonical_alias(&room_id, &owner_alias(domain));
    sink.set_lowpriority(&room_id);
    room_id
}

// ensure_fleet_space:start
//   purpose: Find-or-seed the fleet space room once, keep its fixed face and
//            directory aliases up to date, ensure the owner decisions room, and
//            keep the space graph closed over the live children: m.space.child
//            on the space for every child passed in, and the mirror
//            m.space.parent on each child. A child that is the space itself, a
//            duplicate, or not materialised is skipped; a room that stopped
//            being live keeps its stale link (curation, not the space, prunes).
//   input:  sink, child room ids, the node's server name, the synthetic domain
//   output: the space room id
//   sideEffects: delegated to the sink
// ensure_fleet_space:end
pub fn ensure_fleet_space<S: RoomSink>(
    sink: &S,
    children: &[String],
    server_name: &str,
    domain: &str,
) -> String {
    let room_id = fleet_space_room_id(domain);
    sink.ensure_room_state(&room_id);
    if !sink.room_has_create(&room_id) {
        sink.seed_fleet_space(&room_id);
    }
    sink.upsert_name(&room_id, FLEET_SPACE_NAME);
    sink.upsert_topic(&room_id, FLEET_SPACE_TOPIC);
    sink.ensure_avatar(&room_id, SPACE_AVATAR_KIND, FLEET_SPACE_NAME);
    // Directory aliases under #Флот (both the node's own server name and the
    // synthetic domain), plus canonical_alias state — same contract as project
    // and owner rooms.
    sink.register_alias(&space_alias(server_name), &room_id);
    sink.register_alias(&space_alias(domain), &room_id);
    sink.set_canonical_alias(&room_id, &space_alias(domain));
    // hubd's face in the space room (avatar retrofit, same as owner).
    sink.bridge_member_face(&room_id);
    sink.invite_operators(&room_id, OPERATOR_MEMBERSHIP);
    ensure_owner_room(sink, domain);
    let mut seen = HashSet::new();
    for child in children {
        if child == &room_id || !seen.insert(child.clone()) {
            continue;
        }
        // A stray id would seed an empty room: link only materialised rooms.
        if !sink.room_exists(child) {
            continue;
        }
        sink.link_space_child(&room_id, child);
    }
    sink.set_lowpriority(&room_id);
    room_id
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    /// Records every sink call as "method arg=value" so a driver test can assert
    /// the decision sequence without a state store.
    struct RecordingSink {
        card: Option<String>,
        has_create: bool,
        /// The room's current avatar content ("<kind> <name>"), the way a real
        /// store holds one slot per state key.
        avatar: RefCell<Option<String>>,
        calls: RefCell<Vec<String>>,
    }

    impl RecordingSink {
        fn new(card: Option<&str>) -> Self {
            Self {
                card: card.map(str::to_string),
                has_create: false,
                avatar: RefCell::new(None),
                calls: RefCell::new(Vec::new()),
            }
        }
        fn record(&self, call: impl Into<String>) {
            self.calls.borrow_mut().push(call.into());
        }
        fn calls(&self) -> Vec<String> {
            self.calls.borrow().clone()
        }
    }

    impl RoomSink for RecordingSink {
        fn ensure_room_state(&self, room_id: &str) {
            self.record(format!("ensure_room_state {room_id}"));
        }
        fn room_has_create(&self, _room_id: &str) -> bool {
            self.has_create
        }
        fn room_exists(&self, _room_id: &str) -> bool {
            true
        }
        fn project_card(&self, _slug: &str) -> Option<String> {
            self.card.clone()
        }
        fn seed_project_room(&self, room_id: &str, _slug: &str) {
            self.record(format!("seed_project_room {room_id}"));
        }
        fn seed_owner_room(&self, room_id: &str) {
            self.record(format!("seed_owner_room {room_id}"));
        }
        fn seed_fleet_space(&self, room_id: &str) {
            self.record(format!("seed_fleet_space {room_id}"));
        }
        fn upsert_name(&self, room_id: &str, name: &str) {
            self.record(format!("upsert_name {room_id} {name}"));
        }
        fn upsert_topic(&self, room_id: &str, topic: &str) {
            self.record(format!("upsert_topic {room_id} {topic}"));
        }
        fn ensure_avatar(&self, room_id: &str, kind: &str, name: &str) {
            self.record(format!("ensure_avatar {room_id} {kind} {name}"));
            let content = format!("{kind} {name}");
            let mut cur = self.avatar.borrow_mut();
            if cur.as_deref() != Some(content.as_str()) {
                *cur = Some(content);
            }
        }
        fn bridge_member_face(&self, room_id: &str) {
            self.record(format!("bridge_member_face {room_id}"));
        }
        fn invite_operators(&self, room_id: &str, membership: &str) {
            self.record(format!("invite_operators {room_id} {membership}"));
        }
        fn register_alias(&self, alias: &str, room_id: &str) {
            self.record(format!("register_alias {alias} {room_id}"));
        }
        fn set_canonical_alias(&self, room_id: &str, alias: &str) {
            self.record(format!("set_canonical_alias {room_id} {alias}"));
        }
        fn set_lowpriority(&self, room_id: &str) {
            self.record(format!("set_lowpriority {room_id}"));
        }
        fn link_space_child(&self, space_id: &str, child_id: &str) {
            self.record(format!("link_space_child {space_id} {child_id}"));
        }
    }

    // test:project_driver_dresses_from_card:start
    //   purpose: The driver seeds a fresh room, dresses it from the card, joins
    //            operators and pins the canonical #proj alias on the synthetic
    //            domain.
    //   input:  card "# Alpha\n\n## Digest\n\nFirst line.\n"
    //   output: calls contain name/topic/avatar, "invite_operators ... join",
    //           and canonical alias "#proj-alpha:hubd"
    //   sideEffects: none
    // test:project_driver_dresses_from_card:end
    #[test]
    fn project_driver_dresses_from_card() {
        let sink = RecordingSink::new(Some("# Alpha\n\n## Digest\n\nFirst line.\n"));
        let room = ensure_project_room(&sink, "alpha", None, "node", "hubd");
        assert_eq!(room, "!hub-alpha:hubd");
        let calls = sink.calls();
        assert!(calls.contains(&"seed_project_room !hub-alpha:hubd".to_string()));
        assert!(calls.contains(&"upsert_name !hub-alpha:hubd Alpha".to_string()));
        assert!(calls.contains(&"upsert_topic !hub-alpha:hubd First line.".to_string()));
        assert!(calls.contains(&"ensure_avatar !hub-alpha:hubd project Alpha".to_string()));
        assert!(calls.contains(&"invite_operators !hub-alpha:hubd join".to_string()));
        assert!(calls.contains(&"register_alias #proj-alpha:node !hub-alpha:hubd".to_string()));
        assert!(calls.contains(&"register_alias #proj-alpha:hubd !hub-alpha:hubd".to_string()));
        assert!(calls.contains(&"set_canonical_alias !hub-alpha:hubd #proj-alpha:hubd".to_string()));
    }

    // test:project_driver_without_card_skips_name_topic:start
    //   purpose: With no hub dir the driver does not invent a name/topic event;
    //            it still derives the slug face for the avatar.
    //   input:  card None
    //   output: no upsert_name/upsert_topic calls; avatar name "alpha"
    //   sideEffects: none
    // test:project_driver_without_card_skips_name_topic:end
    #[test]
    fn project_driver_without_card_skips_name_topic() {
        let sink = RecordingSink::new(None);
        ensure_project_room(&sink, "alpha", None, "node", "hubd");
        let calls = sink.calls();
        assert!(!calls.iter().any(|c| c.starts_with("upsert_name")));
        assert!(!calls.iter().any(|c| c.starts_with("upsert_topic")));
        assert!(calls.contains(&"ensure_avatar !hub-alpha:hubd project alpha".to_string()));
    }

    // test:room_without_avatar_gets_one_on_the_dress_pass:start
    //   purpose: A project room that already exists but carries no avatar event
    //            gets one from the avatar dress pass; a named card dresses the
    //            avatar with the card's name, not the slug.
    //   input:  sink with no avatar: card None, then card "# Ghost Project\n"
    //   output: avatar "project ghost", then "project Ghost Project"
    //   sideEffects: none
    // test:room_without_avatar_gets_one_on_the_dress_pass:end
    #[test]
    fn room_without_avatar_gets_one_on_the_dress_pass() {
        let room = "!hub-ghost:hubd";
        let sink = RecordingSink::new(None);
        assert!(sink.avatar.borrow().is_none());
        ensure_project_avatar(&sink, "ghost", room);
        assert_eq!(sink.avatar.borrow().as_deref(), Some("project ghost"));

        let named = RecordingSink::new(Some("# Ghost Project\n"));
        ensure_project_avatar(&named, "ghost", room);
        assert_eq!(
            named.avatar.borrow().as_deref(),
            Some("project Ghost Project")
        );
    }
}
