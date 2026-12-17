// START_AI_HEADER
// MODULE: crates/hub-rooms/src/dressing.rs
// PURPOSE: The human face of a hub room — display name, topic and which avatar
//          kind/letter to draw — and the fixed face of the fleet space and owner
//          rooms. Dressing is a pure decision: the caller stores the events and
//          renders the PNG bytes, this module only says what the face should be.
// DEPENDENCIES: none
// PUBLIC_API: FLEET_SPACE_NAME, FLEET_SPACE_TOPIC, FLEET_SPACE_ALIAS,
//             OWNER_ROOM_NAME, OWNER_ROOM_TOPIC, PROJECT_AVATAR_KIND,
//             OWNER_AVATAR_KIND, SPACE_AVATAR_KIND, ProjectFace, Avatar,
//             project_face, project_avatar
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

/// Human face of a project room: name and topic, both always non-empty.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectFace {
    pub name: String,
    pub topic: String,
}

/// Which avatar to draw: the kind picks the colour, the name the glyph letter.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Avatar {
    pub kind: &'static str,
    pub name: String,
}

// project_face:start
//   purpose: Name/topic of a project room from its card text.
//            name = first "# <text>" header (trimmed), else slug;
//            topic = first non-empty line of the "## Digest" section, else name.
//            A missing hub dir (card None) keeps the old behaviour: name = slug
//            and the topic fallback equals the slug.
//   input:  project slug, optional card text (None = no hub dir configured)
//   output: ProjectFace { name, topic }, both non-empty
//   sideEffects: none
// project_face:end
pub fn project_face(slug: &str, card: Option<&str>) -> ProjectFace {
    let Some(text) = card else {
        return ProjectFace {
            name: slug.to_string(),
            topic: slug.to_string(),
        };
    };
    let name = text
        .lines()
        .find(|l| l.starts_with("# "))
        .map(|l| l[2..].trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| slug.to_string());
    let mut found = String::new();
    let mut in_digest = false;
    for line in text.lines() {
        let t = line.trim();
        if !in_digest {
            if t == "## Digest" {
                in_digest = true;
            }
            continue;
        }
        if t.starts_with("## ") {
            break;
        }
        if t.is_empty() || t.starts_with("<!--") {
            continue;
        }
        found = t.to_string();
        break;
    }
    if found.is_empty() {
        // Topic fallback when the digest is empty: keep the room readable
        // instead of an empty topic.
        found = name.clone();
    }
    ProjectFace { name, topic: found }
}

// project_avatar:start
//   purpose: The avatar a project room should carry. Always present: an empty
//            display name is no reason to leave the room without an avatar
//            event, the renderer draws its stable fallback glyph for it.
//   input:  project display name
//   output: Avatar { kind: "project", name }
//   sideEffects: none
// project_avatar:end
pub fn project_avatar(name: &str) -> Avatar {
    Avatar {
        kind: PROJECT_AVATAR_KIND,
        name: name.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // test:face_with_topic_and_avatar:start
    //   purpose: A card with a header and a Digest line dresses the room with
    //            that name/topic and carries a project avatar.
    //   input:  card "# Project Alpha\n\n## Digest\n\nWe build alpha.\n"
    //   output: name "Project Alpha", topic "We build alpha.", avatar Some
    //   sideEffects: none
    // test:face_with_topic_and_avatar:end
    #[test]
    fn face_with_topic_and_avatar() {
        let card = "# Project Alpha\n\n## Digest\n\nWe build alpha.\n";
        let face = project_face("alpha", Some(card));
        assert_eq!(face.name, "Project Alpha");
        assert_eq!(face.topic, "We build alpha.");
        let avatar = project_avatar(&face.name);
        assert_eq!(avatar.kind, PROJECT_AVATAR_KIND);
        assert_eq!(avatar.name, "Project Alpha");
    }

    // test:face_without_topic_falls_back_to_name:start
    //   purpose: A card whose Digest section is empty still yields a readable
    //            topic (the name).
    //   input:  card header only
    //   output: topic == name
    //   sideEffects: none
    // test:face_without_topic_falls_back_to_name:end
    #[test]
    fn face_without_topic_falls_back_to_name() {
        let face = project_face("beta", Some("# Beta Room\n\n## Digest\n\n"));
        assert_eq!(face.name, "Beta Room");
        assert_eq!(face.topic, "Beta Room");
    }

    // test:nameless_room_still_carries_an_avatar:start
    //   purpose: An empty display name is no longer a reason to skip the avatar
    //            event: project_avatar is total (the renderer hashes the empty
    //            name into its fallback glyph) and distinct names stay distinct.
    //   input:  "", "   ", "Project Alpha"
    //   output: every call is an avatar of kind project; the empty name keeps
    //           its (empty) name; a named avatar differs from the empty one
    //   sideEffects: none
    // test:nameless_room_still_carries_an_avatar:end
    #[test]
    fn nameless_room_still_carries_an_avatar() {
        let empty = project_avatar("");
        assert_eq!(empty.kind, PROJECT_AVATAR_KIND);
        assert_eq!(empty.name, "");
        assert_eq!(project_avatar("   ").kind, PROJECT_AVATAR_KIND);
        assert_ne!(project_avatar("Project Alpha"), empty);
    }

    // test:face_without_card_uses_slug:start
    //   purpose: With no hub dir the face is the slug in both slots.
    //   input:  slug "gamma", card None
    //   output: name "gamma", topic "gamma"
    //   sideEffects: none
    // test:face_without_card_uses_slug:end
    #[test]
    fn face_without_card_uses_slug() {
        let face = project_face("gamma", None);
        assert_eq!(face.name, "gamma");
        assert_eq!(face.topic, "gamma");
    }
}
