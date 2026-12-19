// START_AI_HEADER
// MODULE: crates/hub-rooms/src/identity.rs
// PURPOSE: Deterministic room identity for hub rooms. One source for the
//          canonical alias (#proj-<slug>), the legacy #hub-<slug> alias and the
//          synthetic-domain room ids, so a server and a client core derive the
//          same room from the same project slug and never double a hub fed by
//          two sources.
// DEPENDENCIES: none
// PUBLIC_API: PROJECT_ROOM_PREFIX, project_alias, project_alias_in,
//             legacy_project_alias, project_room_id, fleet_space_room_id,
//             owner_room_id, space_alias, owner_alias
// END_AI_HEADER

/// Prefix of a per-project room id: `!hub-<slug>:<domain>`.
pub const PROJECT_ROOM_PREFIX: &str = "hub-";

// project_alias:start
//   purpose: Canonical directory alias of a project room, local part only:
//            `#proj-<slug>`. This is the stable identity a client core keys
//            rooms by, whatever server name the node runs under.
//   input:  project slug (already normalised by the caller)
//   output: "#proj-<slug>"
//   sideEffects: none
// project_alias:end
pub fn project_alias(slug: &str) -> String {
    format!("#proj-{slug}")
}

// project_alias_in:start
//   purpose: Fully qualified project alias: `#proj-<slug>:<domain>`. The same
//            slug yields the same event content on every node under LWW.
//   input:  slug, domain (the synthetic hub domain or a server name)
//   output: "#proj-<slug>:<domain>"
//   sideEffects: none
// project_alias_in:end
pub fn project_alias_in(slug: &str, domain: &str) -> String {
    format!("#proj-{slug}:{domain}")
}

// legacy_project_alias:start
//   purpose: The older #hub-<slug> directory alias, kept for clients built
//            before the canonical #proj-<slug> form existed.
//   input:  slug, domain
//   output: "#hub-<slug>:<domain>"
//   sideEffects: none
// legacy_project_alias:end
pub fn legacy_project_alias(slug: &str, domain: &str) -> String {
    format!("#{PROJECT_ROOM_PREFIX}{slug}:{domain}")
}

// project_room_id:start
//   purpose: Deterministic room id for a project slug: `!hub-<slug>:<domain>`.
//            Every node computes the same id for the same project.
//   input:  slug, domain
//   output: "!hub-<slug>:<domain>"
//   sideEffects: none
// project_room_id:end
pub fn project_room_id(slug: &str, domain: &str) -> String {
    format!("!{PROJECT_ROOM_PREFIX}{slug}:{domain}")
}

// fleet_space_room_id:start
//   purpose: Deterministic id of the fleet space room. The !fleet-space prefix
//            cannot collide with a project room (!hub-<slug>).
//   input:  domain
//   output: "!fleet-space:<domain>"
//   sideEffects: none
// fleet_space_room_id:end
pub fn fleet_space_room_id(domain: &str) -> String {
    format!("!fleet-space:{domain}")
}

// owner_room_id:start
//   purpose: Deterministic id of the owner decisions room.
//   input:  domain
//   output: "!owner-decisions:<domain>"
//   sideEffects: none
// owner_room_id:end
pub fn owner_room_id(domain: &str) -> String {
    format!("!owner-decisions:{domain}")
}

// space_alias:start
//   purpose: Fully qualified directory alias of the fleet space room.
//   input:  domain
//   output: "#<FLEET_SPACE_ALIAS>:<domain>"
//   sideEffects: none
// space_alias:end
pub fn space_alias(domain: &str) -> String {
    format!("#{}:{domain}", crate::face::FLEET_SPACE_ALIAS)
}

// owner_alias:start
//   purpose: Fully qualified directory alias of the owner decisions room.
//   input:  domain
//   output: "#owner-decisions:<domain>"
//   sideEffects: none
// owner_alias:end
pub fn owner_alias(domain: &str) -> String {
    format!("#owner-decisions:{domain}")
}

#[cfg(test)]
mod tests {
    use super::*;

    // test:alias_derives_from_slug:start
    //   purpose: The same project slug derives the canonical #proj-<slug>
    //            identity and the fully qualified form used in state events.
    //   input:  slug "alpha"
    //   output: "#proj-alpha"; "#proj-alpha:hubd"
    //   sideEffects: none
    // test:alias_derives_from_slug:end
    #[test]
    fn alias_derives_from_slug() {
        assert_eq!(project_alias("alpha"), "#proj-alpha");
        assert_eq!(project_alias_in("alpha", "hubd"), "#proj-alpha:hubd");
        assert_eq!(legacy_project_alias("alpha", "hubd"), "#hub-alpha:hubd");
    }

    // test:room_ids_use_the_slug:start
    //   purpose: Room ids are deterministic from the slug and domain, and the
    //            fixed space/owner rooms never collide with a project room.
    //   input:  slug "alpha", domain "hubd"
    //   output: "!hub-alpha:hubd", "!fleet-space:hubd", "!owner-decisions:hubd"
    //   sideEffects: none
    // test:room_ids_use_the_slug:end
    #[test]
    fn room_ids_use_the_slug() {
        assert_eq!(project_room_id("alpha", "hubd"), "!hub-alpha:hubd");
        assert_eq!(fleet_space_room_id("hubd"), "!fleet-space:hubd");
        assert_eq!(owner_room_id("hubd"), "!owner-decisions:hubd");
        assert_eq!(space_alias("hubd"), "#Флот:hubd");
        assert_eq!(owner_alias("hubd"), "#owner-decisions:hubd");
    }
}

// hub_event_id:start
//   purpose: Deterministic event_id for a seed host event (sha256 over the
//            room + type + state_key) — identical on every node so
//            concurrent seeding converges to a tie, same trick as the queue
//            rooms' state_event_id.
//   input:  room_id, event_type, state_key
//   output: "$" + base64url(sha256)
//   sideEffects: none
// hub_event_id:end
pub fn hub_event_id(room_id: &str, event_type: &str, state_key: &str) -> String {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(b"hubd-hub-host\0");
    h.update(event_type.as_bytes());
    h.update([0u8]);
    h.update(room_id.as_bytes());
    h.update([0u8]);
    h.update(state_key.as_bytes());
    format!("${}", URL_SAFE_NO_PAD.encode(h.finalize()))
}
