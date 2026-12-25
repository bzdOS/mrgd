// START_AI_HEADER
// MODULE: tests/all/room_authority_test.rs
// PURPOSE: Who may change what in a room: the rules of the Matrix power levels
//          and membership, for local requests and for events of a peer.
// DEPENDENCIES: tests/all/real_server.rs, mrgd::state
// PUBLIC_API: none (tests)
// END_AI_HEADER

use crate::real_server::{http, Server, User, C};
use mrgd::state::{AppState, StateEvent};
use serde_json::{json, Value};
use std::sync::Arc;

// A room of three: the owner (100), and two members (0).
struct Room {
    server: Server,
    id: String,
    owner: User,
    member: User,
    other: User,
}

impl Room {
    fn new(tag: &str) -> Room {
        let server = Server::new(tag);
        let (owner, member, other) = (
            server.register("owner"),
            server.register("member"),
            server.register("other"),
        );
        let made = server.ok(
            "POST",
            &format!("{C}/createRoom"),
            Some(&owner.token),
            Some(&json!({"preset": "public_chat"})),
        );
        let id = made["room_id"].as_str().expect("room").to_string();
        for user in [&member, &other] {
            server.ok(
                "POST",
                &format!("{C}/join/{id}"),
                Some(&user.token),
                Some(&json!({})),
            );
        }
        Room {
            server,
            id,
            owner,
            member,
            other,
        }
    }

    fn call(&self, who: &User, method: &str, path: &str, body: Value) -> (u16, Value) {
        let path = format!("{C}/rooms/{}{path}", self.id);
        let body = (method != "GET").then_some(&body);
        http(self.server.port, method, &path, Some(&who.token), body).expect("answer")
    }

    fn put(&self, who: &User, kind: &str, key: &str, content: Value) -> u16 {
        self.call(who, "PUT", &format!("/state/{kind}/{key}"), content)
            .0
    }

    fn post(&self, who: &User, action: &str, target: &User) -> u16 {
        self.call(
            who,
            "POST",
            &format!("/{action}"),
            json!({"user_id": target.id}),
        )
        .0
    }

    fn send(&self, who: &User, kind: &str, txn: &str, content: Value) -> (u16, Value) {
        self.call(who, "PUT", &format!("/send/{kind}/{txn}"), content)
    }

    fn levels(&self) -> Value {
        self.call(
            &self.owner,
            "GET",
            "/state/m.room.power_levels",
            Value::Null,
        )
        .1
    }

    // The owner's change of the current power levels.
    fn set_levels(&self, change: impl FnOnce(&mut Value)) {
        let mut levels = self.levels();
        change(&mut levels);
        assert_eq!(
            self.put(&self.owner, "m.room.power_levels", "", levels),
            200
        );
    }
}

#[test]
fn state_permissions() {
    let room = Room::new("authority-state");
    let mut levels = room.levels();
    levels["users"] = json!({ room.member.id.clone(): 100, room.owner.id.clone(): 0 });
    let cases = [
        ("m.room.power_levels", levels),
        ("m.room.name", json!({"name": "taken"})),
        ("m.room.join_rules", json!({"join_rule": "invite"})),
        (
            "m.room.history_visibility",
            json!({"history_visibility": "world_readable"}),
        ),
        ("m.room.pinned_events", json!({"pinned": ["$x"]})),
        ("m.room.canonical_alias", json!({"alias": "#x:localhost"})),
        ("m.room.create", json!({"creator": room.member.id})),
    ];
    for (kind, content) in cases {
        assert_eq!(room.put(&room.member, kind, "", content), 403, "{kind}");
    }
    assert_eq!(room.levels()["users"][&room.owner.id], 100);
    assert_eq!(room.post(&room.member, "kick", &room.owner), 403);
    assert_eq!(
        room.put(
            &room.owner,
            "m.room.create",
            "",
            json!({"creator": room.owner.id})
        ),
        403,
        "written once"
    );
    assert_eq!(
        room.put(&room.owner, "m.room.name", "", json!({"name": "mine"})),
        200
    );
}

#[test]
fn level_permissions() {
    let room = Room::new("authority-levels");
    room.set_levels(|l| {
        l["users"][&room.member.id] = json!(50);
        l["events"]["m.room.tombstone"] = json!(100);
    });
    let now = room.levels();
    let refused: [(&str, Box<dyn Fn(&mut Value)>); 8] = [
        (
            "removes the owner",
            Box::new(|l| {
                l["users"].as_object_mut().unwrap().remove(&room.owner.id);
            }),
        ),
        (
            "demotes the owner",
            Box::new(|l| l["users"][&room.owner.id] = json!(0)),
        ),
        (
            "grants above itself",
            Box::new(|l| l["users"][&room.other.id] = json!(51)),
        ),
        (
            "raises itself",
            Box::new(|l| l["users"][&room.member.id] = json!(100)),
        ),
        (
            "raises the default",
            Box::new(|l| l["users_default"] = json!(60)),
        ),
        ("raises a threshold", Box::new(|l| l["ban"] = json!(100))),
        (
            "lowers a threshold above it",
            Box::new(|l| l["events"]["m.room.tombstone"] = json!(0)),
        ),
        (
            "drops a threshold above it",
            Box::new(|l| {
                l["events"]
                    .as_object_mut()
                    .unwrap()
                    .remove("m.room.tombstone");
            }),
        ),
    ];
    for (what, change) in refused.iter() {
        let mut next = now.clone();
        change(&mut next);
        assert_eq!(
            room.put(&room.member, "m.room.power_levels", "", next),
            403,
            "{what}"
        );
    }
    let mut next = now.clone();
    next["users"][&room.other.id] = json!(50);
    assert_eq!(
        room.put(&room.member, "m.room.power_levels", "", next.clone()),
        200,
        "up to its own"
    );
    let mut next = next.clone();
    next["users"][&room.other.id] = json!(0);
    assert_eq!(
        room.put(&room.member, "m.room.power_levels", "", next.clone()),
        403,
        "an equal stays"
    );
    next["users"][&room.other.id] = json!(50);
    next["users"][&room.member.id] = json!(10);
    assert_eq!(
        room.put(&room.member, "m.room.power_levels", "", next),
        200,
        "itself may step down"
    );
}

#[test]
fn membership_permissions() {
    let room = Room::new("authority-member");
    for membership in ["leave", "ban", "invite", "join"] {
        let content = json!({"membership": membership});
        assert_eq!(
            room.put(&room.member, "m.room.member", &room.other.id, content),
            403,
            "member: {membership}"
        );
    }
    assert_eq!(
        room.post(&room.member, "invite", &room.other),
        403,
        "invite threshold"
    );
    room.set_levels(|l| l["users"][&room.member.id] = json!(50));
    for membership in ["leave", "ban"] {
        let content = json!({"membership": membership});
        assert_eq!(
            room.put(&room.member, "m.room.member", &room.owner.id, content),
            403,
            "moderator against owner: {membership}"
        );
    }
    let join = json!({"membership": "join"});
    assert_eq!(
        room.put(&room.owner, "m.room.member", &room.other.id, join.clone()),
        403,
        "nobody joins another"
    );
    assert_eq!(
        room.put(&room.other, "m.room.member", &room.other.id, join),
        200,
        "its own profile"
    );
    assert_eq!(
        room.put(
            &room.member,
            "m.room.member",
            &room.other.id,
            json!({"membership": "ban"})
        ),
        200
    );
    assert_eq!(
        room.post(&room.other, "leave", &room.other),
        403,
        "leaving lifts no ban"
    );
    assert_eq!(room.call(&room.other, "POST", "/join", json!({})).0, 403);
    room.set_levels(|l| l["users"][&room.member.id] = json!(0));
    assert_eq!(room.post(&room.member, "unban", &room.other), 403);
    assert_eq!(room.post(&room.owner, "unban", &room.other), 200);
    assert_eq!(
        room.put(
            &room.owner,
            "m.room.join_rules",
            "",
            json!({"join_rule": "invite"})
        ),
        200
    );
    assert_eq!(
        room.call(&room.other, "POST", "/join", json!({})).0,
        403,
        "closed, not invited"
    );
    assert_eq!(room.post(&room.owner, "invite", &room.other), 200);
    assert_eq!(room.call(&room.other, "POST", "/join", json!({})).0, 200);
}

#[test]
fn message_permissions() {
    let room = Room::new("authority-messages");
    let text = json!({"msgtype": "m.text", "body": "of the owner"});
    let owners = room
        .send(&room.owner, "m.room.message", "o1", text.clone())
        .1["event_id"]
        .as_str()
        .expect("id")
        .to_string();
    let mine = room
        .send(&room.member, "m.room.message", "m1", text.clone())
        .1["event_id"]
        .as_str()
        .expect("id")
        .to_string();
    assert_eq!(
        room.call(
            &room.member,
            "PUT",
            &format!("/redact/{owners}/r1"),
            json!({})
        )
        .0,
        403
    );
    for (txn, content) in [
        ("s1", json!({"redacts": owners})),
        ("s2", json!({"redacts": "$nobody-knows"})),
    ] {
        assert_eq!(
            room.send(&room.member, "m.room.redaction", txn, content).0,
            403,
            "{txn}"
        );
    }
    assert_eq!(
        room.call(
            &room.member,
            "PUT",
            &format!("/redact/{mine}/r2"),
            json!({})
        )
        .0,
        200,
        "its own"
    );
    let second = room
        .send(&room.member, "m.room.message", "m2", text.clone())
        .1["event_id"]
        .as_str()
        .expect("id")
        .to_string();
    assert_eq!(
        room.call(
            &room.owner,
            "PUT",
            &format!("/redact/{second}/r3"),
            json!({})
        )
        .0,
        200
    );
    room.set_levels(|l| l["events_default"] = json!(50));
    assert_eq!(
        room.send(&room.member, "m.room.message", "m3", text.clone())
            .0,
        403
    );
    assert_eq!(
        room.send(&room.owner, "m.room.message", "o2", text.clone())
            .0,
        200
    );
    room.set_levels(|l| l["events"]["m.reaction"] = json!(0));
    assert_eq!(
        room.send(&room.member, "m.reaction", "m4", json!({})).0,
        200,
        "a level of its own"
    );
}

#[test]
fn creation_permissions() {
    let server = Server::new("authority-create");
    let (owner, friend) = (server.register("owner"), server.register("friend"));
    let create = |body: Value| {
        http(
            server.port,
            "POST",
            &format!("{C}/createRoom"),
            Some(&owner.token),
            Some(&body),
        )
        .expect("answer")
    };
    let forced = json!({"initial_state": [{"type": "m.room.member", "state_key": friend.id, "content": {"membership": "join"}}]});
    assert_eq!(create(forced).0, 403);
    let again =
        json!({"initial_state": [{"type": "m.room.create", "content": {"creator": friend.id}}]});
    assert_eq!(create(again).0, 403);
    let made = create(json!({"creation_content": {"creator": friend.id}})).1;
    let id = made["room_id"].as_str().expect("room");
    let got = server.ok(
        "GET",
        &format!("{C}/rooms/{id}/state/m.room.create"),
        Some(&owner.token),
        None,
    );
    assert_eq!(got["creator"], json!(owner.id));

    let open =
        json!({"power_level_content_override": {"events": {"m.call": 0}}, "preset": "public_chat"});
    let made = create(open).1;
    let id = made["room_id"].as_str().expect("room");
    server.ok(
        "POST",
        &format!("{C}/rooms/{id}/join"),
        Some(&friend.token),
        Some(&json!({})),
    );
    server.ok(
        "PUT",
        &format!("{C}/rooms/{id}/state/m.call"),
        Some(&friend.token),
        Some(&json!({})),
    );

    // A direct chat: both sides are equals.
    let made =
        create(json!({"preset": "trusted_private_chat", "is_direct": true, "invite": [friend.id]}))
            .1;
    let id = made["room_id"].as_str().expect("room");
    server.ok(
        "POST",
        &format!("{C}/rooms/{id}/join"),
        Some(&friend.token),
        Some(&json!({})),
    );
    server.ok(
        "PUT",
        &format!("{C}/rooms/{id}/state/m.room.name"),
        Some(&friend.token),
        Some(&json!({"name": "ours"})),
    );
}

#[test]
fn reserved_username() {
    let server = Server::new("authority-reserved");
    let body =
        json!({"username": "hubd", "password": "sync-exact", "auth": {"type": "m.login.dummy"}});
    let path = format!("{C}/register");
    let challenge = http(server.port, "POST", &path, None, Some(&body))
        .expect("answer")
        .1;
    let mut body = body.clone();
    body["auth"]["session"] = challenge["session"].clone();
    let (status, got) = http(server.port, "POST", &path, None, Some(&body)).expect("answer");
    assert!(
        status == 400 && got["errcode"] == "M_EXCLUSIVE",
        "{status} {got}"
    );
}

// ── The same rules for what a peer sends ─────────────────────────────────────

const ROOM: &str = "!peer:localhost";
const OWNER: &str = "@owner:localhost";
const MOD: &str = "@mod:localhost";
const MEMBER: &str = "@member:localhost";

fn event(n: u64, sender: &str, kind: &str, key: &str, content: Value) -> StateEvent {
    StateEvent {
        event_type: kind.to_string(),
        state_key: key.to_string(),
        sender: sender.to_string(),
        content,
        event_id: format!("$e{n}"),
        room_id: ROOM.to_string(),
        origin_server_ts: n,
    }
}

fn levels() -> Value {
    json!({"users": {OWNER: 100, MOD: 50}, "users_default": 0, "events_default": 0,
           "state_default": 50, "ban": 50, "kick": 50, "redact": 50, "invite": 50})
}

fn seeded(tag: &str, with_levels: bool) -> (Arc<AppState>, test_dir::TestDir) {
    let dir = test_dir::TestDir::new(tag);
    let state = AppState::with_data_dir(dir.to_path_buf());
    let mut events = vec![
        event(1, OWNER, "m.room.create", "", json!({"creator": OWNER})),
        event(
            2,
            OWNER,
            "m.room.member",
            OWNER,
            json!({"membership": "join"}),
        ),
        event(
            4,
            OWNER,
            "m.room.join_rules",
            "",
            json!({"join_rule": "public"}),
        ),
        event(5, MOD, "m.room.member", MOD, json!({"membership": "join"})),
        event(
            6,
            MEMBER,
            "m.room.member",
            MEMBER,
            json!({"membership": "join"}),
        ),
    ];
    if with_levels {
        events.insert(2, event(3, OWNER, "m.room.power_levels", "", levels()));
    }
    for ev in events {
        assert!(
            state.apply_remote_state_event(ev.clone()).expect("applied"),
            "{} {}",
            ev.event_type,
            ev.sender
        );
    }
    (state, dir)
}

fn taken(state: &AppState, ev: StateEvent) -> bool {
    state.apply_remote_state_event(ev).expect("no disk error")
}

#[test]
fn peer_state_permissions() {
    let (state, _dir) = seeded("authority-peer", true);
    let without_owner = json!({"users": {MOD: 50}, "users_default": 0, "state_default": 50});
    let refused = [
        event(10, MEMBER, "m.room.name", "", json!({"name": "taken"})),
        event(
            11,
            MEMBER,
            "m.room.power_levels",
            "",
            json!({"users": {MEMBER: 100}}),
        ),
        event(12, MOD, "m.room.power_levels", "", without_owner),
        event(
            13,
            MEMBER,
            "m.room.member",
            OWNER,
            json!({"membership": "ban"}),
        ),
        event(
            14,
            MOD,
            "m.room.member",
            OWNER,
            json!({"membership": "leave"}),
        ),
        event(
            15,
            MEMBER,
            "m.room.member",
            "@new:localhost",
            json!({"membership": "invite"}),
        ),
        event(
            16,
            MOD,
            "m.room.member",
            MEMBER,
            json!({"membership": "join"}),
        ),
        event(17, OWNER, "m.room.create", "", json!({"creator": MEMBER})),
    ];
    for ev in refused {
        assert!(
            !taken(&state, ev.clone()),
            "{} {} {}",
            ev.event_type,
            ev.sender,
            ev.state_key
        );
    }
    assert!(taken(
        &state,
        event(
            20,
            MOD,
            "m.room.member",
            MEMBER,
            json!({"membership": "ban"})
        )
    ));
    assert!(
        !taken(
            &state,
            event(
                21,
                MEMBER,
                "m.room.member",
                MEMBER,
                json!({"membership": "join"})
            )
        ),
        "banned"
    );
    assert!(
        !taken(
            &state,
            event(
                22,
                MEMBER,
                "m.room.member",
                MEMBER,
                json!({"membership": "leave"})
            )
        ),
        "leaving lifts no ban"
    );
    assert!(taken(
        &state,
        event(
            23,
            OWNER,
            "m.room.join_rules",
            "",
            json!({"join_rule": "invite"})
        )
    ));
    assert!(taken(
        &state,
        event(
            24,
            MOD,
            "m.room.member",
            MOD,
            json!({"membership": "leave"})
        )
    ));
    assert!(
        !taken(
            &state,
            event(25, MOD, "m.room.member", MOD, json!({"membership": "join"}))
        ),
        "closed, not invited"
    );
    assert!(taken(
        &state,
        event(
            26,
            OWNER,
            "m.room.member",
            MOD,
            json!({"membership": "invite"})
        )
    ));
    assert!(taken(
        &state,
        event(27, MOD, "m.room.member", MOD, json!({"membership": "join"}))
    ));
    let stranger = "@stranger:localhost";
    let join = |n| {
        event(
            n,
            stranger,
            "m.room.member",
            stranger,
            json!({"membership": "join"}),
        )
    };
    assert!(!taken(&state, join(28)), "closed, never invited");
    // In a catch-up answer the invite behind a join is no longer there to see.
    assert!(state
        .apply_caught_up_state(join(29))
        .expect("no disk error"));
}

#[test]
fn default_permissions() {
    let (state, _dir) = seeded("authority-nolevels", false);
    assert!(!taken(
        &state,
        event(10, MEMBER, "m.room.name", "", json!({"name": "taken"}))
    ));
    assert!(!taken(
        &state,
        event(
            11,
            MEMBER,
            "m.room.member",
            OWNER,
            json!({"membership": "ban"})
        )
    ));
    assert!(taken(
        &state,
        event(12, OWNER, "m.room.name", "", json!({"name": "mine"}))
    ));
}

#[cfg(feature = "cluster")]
#[test]
fn peer_message_permissions() {
    use mrgd::substrate::matrix_events::{Pdu, RoomLogDelta};
    let (state, _dir) = seeded("authority-peer-messages", true);
    let pdu = |sender: &str, kind: &str, content: Value, ts: u64| {
        let body = serde_json::to_vec(&content).unwrap();
        Pdu::signed(
            ROOM.to_string(),
            sender.to_string(),
            kind.to_string(),
            body,
            vec![],
            0,
            ts,
            &state.signer,
        )
    };
    let merge = |pdu: &Pdu| {
        let delta = RoomLogDelta {
            pdus: vec![pdu.clone()],
            collected_depth: 0,
        };
        mrgd::catchup::merge_catchup_delta(&state, ROOM, &delta, None, &mut Default::default());
        state
            .lock_rooms()
            .get(ROOM)
            .is_some_and(|l| l.contains_event_id(&pdu.event_id))
    };
    let owners = pdu(OWNER, "m.room.message", json!({"body": "x"}), 7);
    assert!(merge(&owners));
    assert!(!merge(&pdu(
        MEMBER,
        "m.room.redaction",
        json!({"redacts": owners.event_id}),
        8
    )));
    assert!(merge(&pdu(
        MOD,
        "m.room.redaction",
        json!({"redacts": owners.event_id}),
        9
    )));
    let mut closed = levels();
    closed["events_default"] = json!(50);
    assert!(taken(
        &state,
        event(100, OWNER, "m.room.power_levels", "", closed)
    ));
    assert!(!merge(&pdu(
        MEMBER,
        "m.room.message",
        json!({"body": "late"}),
        101
    )));
    assert!(
        merge(&pdu(
            MEMBER,
            "m.room.message",
            json!({"body": "from before"}),
            50
        )),
        "history stays"
    );
    assert!(merge(&pdu(
        MOD,
        "m.room.message",
        json!({"body": "allowed"}),
        102
    )));
}
