// START_AI_HEADER
// MODULE: plugins/hub/hub-rooms/src/plugin_projection.rs
// PURPOSE: The hub plugin's implementation of the projection contract the
//          runtime calls by name (hub_contract::HubProjection): the room
//          dressing drivers and the deterministic seed bursts, all decided
//          here, all stored by the host's RoomSink. The runtime never links
//          this crate; the node host installs this implementation.
// DEPENDENCIES: hub-contract (HubProjection, RoomSink, StateEvent)
// PUBLIC_API: HubRoomsProjection
// END_AI_HEADER

use hub_contract::{HubProjection, RoomSink, StateEvent};

use crate::{effects, seeds};

/// The plugin package's projection: one stateless implementation.
#[derive(Clone, Copy, Debug, Default)]
pub struct HubRoomsProjection;

impl HubProjection for HubRoomsProjection {
    fn ensure_project_room(
        &self,
        sink: &dyn RoomSink,
        slug: &str,
        room_id_override: Option<&str>,
        server_name: &str,
        domain: &str,
    ) -> String {
        effects::ensure_project_room(sink, slug, room_id_override, server_name, domain)
    }

    fn ensure_project_avatar(&self, sink: &dyn RoomSink, slug: &str, room_id: &str) {
        effects::ensure_project_avatar(sink, slug, room_id)
    }

    fn ensure_owner_room(&self, sink: &dyn RoomSink, domain: &str) -> String {
        effects::ensure_owner_room(sink, domain)
    }

    fn ensure_fleet_space(
        &self,
        sink: &dyn RoomSink,
        children: &[String],
        server_name: &str,
        domain: &str,
    ) -> String {
        effects::ensure_fleet_space(sink, children, server_name, domain)
    }

    fn project_state_events(&self, slug: &str) -> Vec<StateEvent> {
        seeds::project_state_events(slug)
    }

    fn owner_state_events(&self) -> Vec<StateEvent> {
        seeds::owner_state_events()
    }

    fn space_state_events(&self) -> Vec<StateEvent> {
        seeds::space_state_events()
    }
}
