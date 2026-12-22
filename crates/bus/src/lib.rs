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
//             BusError, MediaStore, MxcUri, MediaObject, StateEvent, LogEvent
// END_AI_HEADER

use std::fmt;
use std::future::Future;
use std::pin::Pin;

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

// bus_event_types:start
//   purpose: The event shapes that cross the seam, owned by neither side.
//   input:  none
//   output: two plain data types
//   sideEffects: none
// bus_event_types:end

/// One room-host event as a projection builds it.
#[derive(Clone, Debug)]
pub struct StateEvent {
    pub event_type: String,
    pub state_key: String,
    pub sender: String,
    pub content: Vec<u8>,
    pub event_id: String,
    pub room_id: String,
    pub origin_server_ts: u64,
}

/// One event as a room log stores it: identity, sender, kind, opaque bytes,
/// the clock it was ordered by, and the signer.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct LogEvent {
    pub event_id: String,
    pub sender: String,
    pub kind: String,
    pub content: Vec<u8>,
    pub ts: u64,
    pub signer_node: String,
}

struct ClosedMedia;

impl MediaStore for ClosedMedia {
    fn put(&self, _data: Vec<u8>, _content_type: &str) -> Result<MxcUri, BusError> {
        Err(BusError::Closed)
    }

    fn get(&self, _uri: &MxcUri) -> Result<MediaObject, BusError> {
        Err(BusError::Closed)
    }
}

static CLOSED_MEDIA: ClosedMedia = ClosedMedia;

/// The single inward seam: room/event operations plus the host effects a
/// projection asks for. Implementations own the effects; this crate owns only
/// the signatures. No implementation vocabulary lives here.
///
/// Rights are checked at the trait boundary; no event semantics above
/// "room/event" are interpreted here.
// bus_contract:start
//   purpose: One trait crossing the seam, so a runtime depends on a single
//            contract and a server implements that same contract.
//   input:  the projection's requested effects
//   output: their results, as contract types
//   sideEffects: none (the implementation performs them)
// bus_contract:end
pub trait Bus: Send + Sync {
    /// Room events matching the filter, as a live subscription.
    fn subscribe(&self, _filter: RoomFilter) -> Result<Box<dyn BusSubscription>, BusError> {
        Err(BusError::Closed)
    }

    /// Put one event into a room; returns the id minted by the bus.
    fn send(&self, _room: &RoomId, _event: RoomEvent) -> Result<EventId, BusError> {
        Err(BusError::Closed)
    }

    /// Snapshot of the room's current state matching the filter.
    fn state(&self, _room: &RoomId, _filter: RoomFilter) -> Result<Vec<RoomEvent>, BusError> {
        Err(BusError::Closed)
    }

    /// Attachment upload/serve (mxc).
    fn media(&self) -> &dyn MediaStore {
        &CLOSED_MEDIA
    }

    /// This node's server name (the domain of every local event).
    fn server_name(&self) -> &str;
    /// This node's name, normalised.
    fn node_name(&self) -> String;
    /// Next hybrid-logical-clock value for a local write.
    fn hlc_now(&self) -> u64;
    /// Apply a remote room-host event by LWW; Err carries the reason.
    fn apply_state_event(&self, event: StateEvent) -> Result<bool, String>;
    /// Ship one locally applied state event to peers (no-op without a cluster).
    fn publish_state<'a>(
        &'a self,
        _event: &'a StateEvent,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }
    /// The current host events of one room.
    fn room_state(&self, room_id: &str) -> Vec<StateEvent>;
    /// The room's timeline as client-event JSON bytes, newest DAG order.
    fn room_events(&self, room_id: &str) -> Vec<Vec<u8>>;
    /// Mint the local event id a projection names an event by.
    fn event_id(&self, room_id: &str, kind: &str, sender: &str) -> String;
    /// Store attachment bytes under an id; returns the uri the id addresses.
    fn store_media(&self, media_id: &str, data: Vec<u8>, content_type: &str) -> String;
    /// Fetch an attachment by uri.
    fn get_media(&self, uri: &str) -> Option<(String, Vec<u8>)>;
    /// Forget an attachment this node stored and no longer points at. A host
    /// without a media store keeps the default.
    fn drop_media(&self, _uri: &str) {}
    /// Fetch an attachment by uri, pulling it from a peer and caching it
    /// locally when this node does not hold it (cluster). The default is the
    /// local lookup, so a host with no mesh degrades to `get_media`.
    fn fetch_media<'a>(
        &'a self,
        uri: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<(String, Vec<u8>)>> + Send + 'a>> {
        Box::pin(async move { self.get_media(uri) })
    }
    /// Register a room's canonical alias.
    fn register_alias(&self, alias: &str, room_id: &str);
    /// Upsert the standard low-priority tag on an account.
    fn set_lowpriority_tag(&self, room_id: &str);
    /// Create a room's host container if missing.
    fn ensure_room(&self, room_id: &str);
    /// Set an account's profile.
    fn set_agent_profile(&self, localpart: &str, displayname: &str, avatar_url: &str);
    /// Ensure a user account exists.
    fn register_user(&self, localpart: &str, password: &str, display: &str);
    /// Hash a password the way accounts store it.
    fn hash_password(&self, password: &str) -> Option<String>;
    /// A user's device id, None when the account does not exist.
    fn user_device_id(&self, localpart: &str) -> Option<String>;
    /// Every room id with a live log.
    fn room_ids(&self) -> Vec<String>;
    /// One room's log in DAG order, or None when the room has no log.
    fn room_log(&self, room_id: &str) -> Option<Vec<LogEvent>>;
    /// A member's current join state content in a room, if any.
    fn member_state(&self, room_id: &str, user_id: &str) -> Option<Vec<u8>>;
    /// Senders seen in room timelines, as (room_id, sender) pairs.
    fn timeline_senders(&self) -> Vec<(String, String)>;
    /// Kick off queued inbound work (no-op without a cluster).
    fn drain_cluster(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async {})
    }
    /// Subscribe the room before the first tick (no-op without a cluster).
    fn subscribe_inbound<'a>(&'a self) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async {})
    }
    /// Insert one room event the way the server's send path does.
    fn insert_event<'a>(
        &'a self,
        room_id: &'a str,
        sender: &'a str,
        kind: &'a str,
        content: Vec<u8>,
        extra_fields: Vec<u8>,
        origin_server_ts: Option<u64>,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>>;
    // persist_room_secret:start
    //   purpose: Persist the room's replication secret sidecar beside its journal.
    //   input:  room_id, secret (32 bytes)
    //   output: none (best-effort; failure only logged)
    //   sideEffects: writes the 0600 sidecar, updates the in-memory map
    // persist_room_secret:end
    fn persist_room_secret(&self, room_id: &str, secret: &[u8]);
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
        fn subscribe(
            &self,
            filter: RoomFilter,
        ) -> Result<Box<dyn BusSubscription>, BusError> {
            let events: Vec<RoomEvent> = self
                .log
                .lock()
                .expect("log lock")
                .iter()
                .filter(|ev| filter.matches(ev))
                .cloned()
                .collect();
            Ok(Box::new(MockSub {
                cursor: 0,
                events,
            }))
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

        // mock_bus_host_effects:start
        //   purpose: The host-effect half of the seam, mocked: reads answer from
        //            the event log, effects the mock has no store for are
        //            no-ops, and insert_event goes through send.
        //   input:  the projection's requested effects
        //   output: events from the log, or benign empty results
        //   sideEffects: apply_state_event and insert_event append to the log
        fn server_name(&self) -> &str {
            "mock"
        }

        fn node_name(&self) -> String {
            "mock".to_string()
        }

        fn hlc_now(&self) -> u64 {
            self.log.lock().expect("log lock").len() as u64
        }

        fn apply_state_event(&self, event: StateEvent) -> Result<bool, String> {
            let room_event = RoomEvent {
                id: EventId::new(event.event_id),
                room: RoomId::new(event.room_id),
                kind: event.event_type,
                sender: event.sender,
                payload: event.content,
            };
            self.log.lock().map_err(|e| e.to_string())?.push(room_event);
            Ok(true)
        }

        fn room_state(&self, room_id: &str) -> Vec<StateEvent> {
            self.log
                .lock()
                .expect("log lock")
                .iter()
                .filter(|ev| ev.room.as_str() == room_id)
                .map(|ev| StateEvent {
                    event_type: ev.kind.clone(),
                    state_key: String::new(),
                    sender: ev.sender.clone(),
                    content: ev.payload.clone(),
                    event_id: ev.id.as_str().to_string(),
                    room_id: ev.room.as_str().to_string(),
                    origin_server_ts: 0,
                })
                .collect()
        }

        fn room_events(&self, room_id: &str) -> Vec<Vec<u8>> {
            self.log
                .lock()
                .expect("log lock")
                .iter()
                .filter(|ev| ev.room.as_str() == room_id)
                .map(|ev| ev.payload.clone())
                .collect()
        }

        fn event_id(&self, _room_id: &str, _kind: &str, _sender: &str) -> String {
            format!("e{}", self.log.lock().expect("log lock").len())
        }

        fn store_media(&self, media_id: &str, _data: Vec<u8>, _content_type: &str) -> String {
            format!("mxc://mock/{media_id}")
        }

        fn get_media(&self, _uri: &str) -> Option<(String, Vec<u8>)> {
            None
        }

        fn register_alias(&self, _alias: &str, _room_id: &str) {}

        fn set_lowpriority_tag(&self, _room_id: &str) {}

        fn ensure_room(&self, _room_id: &str) {}

        fn set_agent_profile(&self, _localpart: &str, _displayname: &str, _avatar_url: &str) {}

        fn register_user(&self, _localpart: &str, _password: &str, _display: &str) {}

        fn hash_password(&self, password: &str) -> Option<String> {
            Some(format!("mock:{password}"))
        }

        fn user_device_id(&self, _localpart: &str) -> Option<String> {
            None
        }

        fn room_ids(&self) -> Vec<String> {
            let log = self.log.lock().expect("log lock");
            let mut ids: Vec<String> = log.iter().map(|ev| ev.room.as_str().to_string()).collect();
            ids.sort();
            ids.dedup();
            ids
        }

        fn room_log(&self, room_id: &str) -> Option<Vec<LogEvent>> {
            let events: Vec<LogEvent> = self
                .log
                .lock()
                .expect("log lock")
                .iter()
                .filter(|ev| ev.room.as_str() == room_id)
                .map(|ev| LogEvent {
                    event_id: ev.id.as_str().to_string(),
                    sender: ev.sender.clone(),
                    kind: ev.kind.clone(),
                    content: ev.payload.clone(),
                    ts: 0,
                    signer_node: "mock".to_string(),
                })
                .collect();
            if events.is_empty() {
                None
            } else {
                Some(events)
            }
        }

        fn member_state(&self, _room_id: &str, _user_id: &str) -> Option<Vec<u8>> {
            None
        }

        fn timeline_senders(&self) -> Vec<(String, String)> {
            let log = self.log.lock().expect("log lock");
            let mut pairs: Vec<(String, String)> = log
                .iter()
                .map(|ev| (ev.room.as_str().to_string(), ev.sender.clone()))
                .collect();
            pairs.sort();
            pairs.dedup();
            pairs
        }

        fn insert_event<'a>(
            &'a self,
            room_id: &'a str,
            sender: &'a str,
            kind: &'a str,
            content: Vec<u8>,
            _extra_fields: Vec<u8>,
            _origin_server_ts: Option<u64>,
        ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
            Box::pin(async move {
                let room = RoomId::new(room_id);
                let event = RoomEvent {
                    id: EventId::new("pending"),
                    room: room.clone(),
                    kind: kind.to_string(),
                    sender: sender.to_string(),
                    payload: content,
                };
                self.send(&room, event)
                    .map(|id| id.as_str().to_string())
                    .map_err(|e| e.to_string())
            })
        }

        fn persist_room_secret(&self, _room_id: &str, _secret: &[u8]) {}
        // mock_bus_host_effects:end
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
