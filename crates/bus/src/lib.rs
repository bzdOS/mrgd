// START_AI_HEADER
// MODULE: crates/bus/src/lib.rs
// PURPOSE: The bus seam contract: rooms, events, media — one trait for
//          subscribe/send/state/media, plus the id and filter types that cross
//          it. The bus knows nothing above "room/event": no application, no
//          extension, no surface vocabulary. Rights are checked at this trait
//          boundary by implementations; this crate holds only the contract.
//          The outward contract is the Matrix client-server API; this trait is
//          the inward one.
// DEPENDENCIES: none (std only)
// PUBLIC_API: Bus, BusSubscription, RoomId, RoomEvent, EventId, RoomFilter,
//             BusError, MediaStore, MxcUri, MediaObject
// END_AI_HEADER

use std::fmt;

/// A room on the bus. Opaque id; the bus does not parse room semantics.
#[derive(Clone, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub struct RoomId(String);

impl RoomId {
    pub fn new(id: impl Into<String>) -> Self {
        RoomId(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RoomId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An event id minted by the bus on successful send.
#[derive(Clone, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub struct EventId(String);

impl EventId {
    pub fn new(id: impl Into<String>) -> Self {
        EventId(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for EventId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// One room event. The payload is opaque bytes: the bus carries it, never reads
/// it. Size ceilings belong to the implementation at the trait boundary.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RoomEvent {
    pub id: EventId,
    pub room: RoomId,
    pub kind: String,
    pub sender: String,
    pub payload: Vec<u8>,
}

/// A subscription filter over room events.
#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct RoomFilter {
    pub room: Option<RoomId>,
    pub kind_prefix: Option<String>,
}

impl RoomFilter {
    pub fn room(room: RoomId) -> Self {
        RoomFilter {
            room: Some(room),
            kind_prefix: None,
        }
    }

    pub fn matches(&self, event: &RoomEvent) -> bool {
        let room_ok = match &self.room {
            Some(want) => &event.room == want,
            None => true,
        };
        let kind_ok = match &self.kind_prefix {
            Some(prefix) => event.kind.starts_with(prefix.as_str()),
            None => true,
        };
        room_ok && kind_ok
    }
}

/// Bus failures. Rights and existence are implementation decisions made at the
/// trait boundary; the error shapes are the contract.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum BusError {
    RoomNotFound(RoomId),
    Forbidden {
        room: RoomId,
        action: &'static str,
    },
    Closed,
    Invalid(String),
}

impl fmt::Display for BusError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BusError::RoomNotFound(room) => write!(f, "room not found: {room}"),
            BusError::Forbidden { room, action } => write!(f, "forbidden: {action} in {room}"),
            BusError::Closed => write!(f, "bus is closed"),
            BusError::Invalid(what) => write!(f, "invalid: {what}"),
        }
    }
}

impl std::error::Error for BusError {}

/// A live subscription produced by `Bus::subscribe`: room events matching the
/// subscription's filter, in arrival order. `None` when the bus is closed.
pub trait BusSubscription: Send {
    fn next_event(&mut self) -> Option<RoomEvent>;
}

/// Attachment store behind `Bus::media`: put returns an mxc uri, get returns
/// the stored object.
pub trait MediaStore: Send + Sync {
    fn put(&self, data: Vec<u8>, content_type: &str) -> Result<MxcUri, BusError>;
    fn get(&self, uri: &MxcUri) -> Result<MediaObject, BusError>;
}

/// An attachment address as understood by the media side of the seam.
#[derive(Clone, PartialEq, Eq, Hash, Debug, PartialOrd, Ord)]
pub struct MxcUri(String);

impl MxcUri {
    pub fn new(uri: impl Into<String>) -> Self {
        MxcUri(uri.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for MxcUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A stored attachment: bytes plus the content type it was put under.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct MediaObject {
    pub content_type: String,
    pub data: Vec<u8>,
}

/// The bus seam: rooms, events, rights, sync, replication between nodes,
/// store-and-forward. No vocabulary above "room/event" exists here.
///
/// Rights are checked at this trait boundary; the bus knows no event semantics
/// above "room/event".
pub trait Bus: Send + Sync {
    type Sub: BusSubscription;

    /// Room events matching the filter, as a live subscription.
    fn subscribe(&self, filter: RoomFilter) -> Result<Self::Sub, BusError>;

    /// Put one event into a room; returns the id minted by the bus.
    fn send(&self, room: &RoomId, event: RoomEvent) -> Result<EventId, BusError>;

    /// Snapshot of the room's current state matching the filter.
    fn state(&self, room: &RoomId, filter: RoomFilter) -> Result<Vec<RoomEvent>, BusError>;

    /// Attachment upload/serve (mxc).
    fn media(&self) -> &dyn MediaStore;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct MockBus {
        log: Mutex<Vec<RoomEvent>>,
        media: MockMedia,
    }

    struct MockSub {
        cursor: usize,
        events: Vec<RoomEvent>,
    }

    impl BusSubscription for MockSub {
        fn next_event(&mut self) -> Option<RoomEvent> {
            let ev = self.events.get(self.cursor).cloned();
            if ev.is_some() {
                self.cursor += 1;
            }
            ev
        }
    }

    struct MockMedia;

    impl MediaStore for MockMedia {
        fn put(&self, data: Vec<u8>, _content_type: &str) -> Result<MxcUri, BusError> {
            Ok(MxcUri::new(format!("mxc://mock/{}", data.len())))
        }

        fn get(&self, uri: &MxcUri) -> Result<MediaObject, BusError> {
            Err(BusError::Invalid(uri.as_str().to_string()))
        }
    }

    impl Bus for MockBus {
        type Sub = MockSub;

        fn subscribe(&self, filter: RoomFilter) -> Result<Self::Sub, BusError> {
            let events: Vec<RoomEvent> = self
                .log
                .lock()
                .expect("log lock")
                .iter()
                .filter(|ev| filter.matches(ev))
                .cloned()
                .collect();
            Ok(MockSub {
                cursor: 0,
                events,
            })
        }

        fn send(&self, room: &RoomId, mut event: RoomEvent) -> Result<EventId, BusError> {
            if room.as_str() != event.room.as_str() {
                return Err(BusError::Invalid("event room mismatch".to_string()));
            }
            let id = EventId::new(format!("e{}", self.log.lock().expect("log lock").len()));
            event.id = id.clone();
            self.log.lock().expect("log lock").push(event);
            Ok(id)
        }

        fn state(&self, room: &RoomId, filter: RoomFilter) -> Result<Vec<RoomEvent>, BusError> {
            let mut events: Vec<RoomEvent> = self
                .log
                .lock()
                .expect("log lock")
                .iter()
                .filter(|ev| &ev.room == room && filter.matches(ev))
                .cloned()
                .collect();
            events.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
            Ok(events)
        }

        fn media(&self) -> &dyn MediaStore {
            &self.media
        }
    }

    fn event(room: &str, kind: &str) -> RoomEvent {
        RoomEvent {
            id: EventId::new("pending"),
            room: RoomId::new(room),
            kind: kind.to_string(),
            sender: "tester".to_string(),
            payload: b"payload".to_vec(),
        }
    }

    #[test]
    fn send_state_subscribe_roundtrip() {
        let bus = MockBus {
            log: Mutex::new(Vec::new()),
            media: MockMedia,
        };
        let room = RoomId::new("!room:a");
        let id = bus
            .send(&room, event("!room:a", "m.room.message"))
            .expect("send ok");
        assert_eq!(id.as_str(), "e0");
        let state = bus
            .state(&room, RoomFilter::room(room.clone()))
            .expect("state ok");
        assert_eq!(state.len(), 1);
        assert_eq!(state[0].kind, "m.room.message");
        let mut sub = bus
            .subscribe(RoomFilter::room(room.clone()))
            .expect("subscribe ok");
        let got = sub.next_event().expect("one event");
        assert_eq!(got.id, id);
        assert!(sub.next_event().is_none());
    }

    #[test]
    fn filter_matches_room_and_kind_prefix() {
        let f = RoomFilter {
            room: Some(RoomId::new("!r:a")),
            kind_prefix: Some("m.room".to_string()),
        };
        assert!(f.matches(&event("!r:a", "m.room.message")));
        assert!(!f.matches(&event("!r:b", "m.room.message")));
        assert!(!f.matches(&event("!r:a", "m.notice")));
    }

    #[test]
    fn send_rejects_room_mismatch() {
        let bus = MockBus {
            log: Mutex::new(Vec::new()),
            media: MockMedia,
        };
        let err = bus
            .send(&RoomId::new("!r:a"), event("!other:b", "x"))
            .expect_err("mismatch refused");
        assert!(matches!(err, BusError::Invalid(_)));
    }

    #[test]
    fn error_display() {
        let e = BusError::RoomNotFound(RoomId::new("!gone:a"));
        assert_eq!(e.to_string(), "room not found: !gone:a");
        let e = BusError::Forbidden {
            room: RoomId::new("!r:a"),
            action: "send",
        };
        assert_eq!(e.to_string(), "forbidden: send in !r:a");
    }

    #[test]
    fn media_put_returns_mxc() {
        let bus = MockBus {
            log: Mutex::new(Vec::new()),
            media: MockMedia,
        };
        let uri = bus.media().put(b"abc".to_vec(), "text/plain").expect("put ok");
        assert!(uri.as_str().starts_with("mxc://"));
    }
}
