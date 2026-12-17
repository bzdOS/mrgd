// START_AI_HEADER
// MODULE: crates/hub-rooms/src/seed.rs
// PURPOSE: The seed values every node must agree on when it materialises a hub
//          room: the join rule, history visibility and the membership an
//          operator is seeded with. Keeping them here stops a second builder
//          (a client core) from seeding a room that a server would not join the
//          same way.
// DEPENDENCIES: serde_json
// PUBLIC_API: JOIN_RULE, HISTORY_VISIBILITY, OPERATOR_MEMBERSHIP,
//             join_rule_content, history_visibility_content
// END_AI_HEADER

/// Join rule of every hub room: invitation only.
pub const JOIN_RULE: &str = "invite";

/// History visibility of journal rooms: shared, so an invited operator sees the
/// history that predates the invite.
pub const HISTORY_VISIBILITY: &str = "shared";

/// Membership an operator is seeded with: join, so a viewer needs no manual
/// /join to see the room.
pub const OPERATOR_MEMBERSHIP: &str = "join";

// join_rule_content:start
//   purpose: State content for m.room.join_rules, byte-identical on every node.
//   input:  none
//   output: {"join_rule":"invite"}
//   sideEffects: none
// join_rule_content:end
pub fn join_rule_content() -> serde_json::Value {
    serde_json::json!({ "join_rule": JOIN_RULE })
}

// history_visibility_content:start
//   purpose: State content for m.room.history_visibility.
//   input:  none
//   output: {"history_visibility":"shared"}
//   sideEffects: none
// history_visibility_content:end
pub fn history_visibility_content() -> serde_json::Value {
    serde_json::json!({ "history_visibility": HISTORY_VISIBILITY })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seed_values_are_the_room_contract() {
        assert_eq!(JOIN_RULE, "invite");
        assert_eq!(HISTORY_VISIBILITY, "shared");
        assert_eq!(OPERATOR_MEMBERSHIP, "join");
        assert_eq!(join_rule_content()["join_rule"], JOIN_RULE);
        assert_eq!(
            history_visibility_content()["history_visibility"],
            HISTORY_VISIBILITY
        );
    }
}
