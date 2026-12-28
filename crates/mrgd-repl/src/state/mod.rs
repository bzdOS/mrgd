// START_AI_HEADER
// MODULE: matrix-hs/src/state.rs
// PURPOSE: Shared server state: a HashMap<room_id, RoomLog> behind a Mutex.
//          All handlers receive Arc<AppState> via axum's State extractor.
//
//          Stage 2 additions:
//            - server_name: String (from MATRIX_HS_SERVER_NAME env, default "localhost")
//            - public_base_url: Option<String> (from MATRIX_HS_PUBLIC_BASEURL env)
//            - room_state: per-room state events (separate from RoomLog timeline)
//            - aliases: #name:server → room_id mapping
//            - stream_pos: global monotonic counter for incremental sync
//            - notify: Notify for long-poll wakeup
//            - room_timeline: per-room (pos, event_json) list for incremental sync
//
//          Registration additions (Stage 2.5):
//            - users: local username → UserRecord map (plaintext pw skeleton; see UserRecord)
//            - uia_sessions: set of issued UIA session IDs (format "uia_<N>")
//            - uia_seq: AtomicU64 counter for session ID generation
//
//          Persistence additions (Stage 3):
//            - persist: PersistCtx (from persist.rs); enabled when MATRIX_HS_DATA_DIR is set.
//              Unset → pure in-memory (existing 13 tests unchanged).
//              Set → durable append-log per room + accounts + aliases journals.
//
//          `cluster` feature: AppState gains an optional ClusterState that holds
//          a per-room ZenohCrdtSink registry.  On PUT /send the handler publishes
//          a delta immediately; on GET /sync the handler drains incoming deltas
//          before assembling the timeline.  This makes multi-master convergence
//          observable at the HTTP level: POST to instance-A → GET on instance-B
//          sees the message after one Zenoh gossip round-trip (~200 ms loopback).
//
//          Implementation note: zenoh::Session is itself Arc-backed (Session(Arc<SessionInner>))
//          so cloning it is cheap — it just bumps an Arc refcount and shares the same
//          underlying Zenoh runtime.  Per-room ZenohCrdtSink instances each receive a
//          cloned session; they all share the same Zenoh network identity.
//
//          Alias uniqueness (coordination-free grow-set, mirrors username path):
//            - alias_provisional: set of full aliases provisionally registered pending
//              reconcile() on partition heal.  Managed by createRoom + ReconcileDriver.
//            - mark_alias_relinquished(): called by the ReconcileDriver loser handler
//              when this node holds the losing claimant for a grow-set alias conflict.
//              Removes the alias from the local map and flags it to stderr.
//              Full re-point (client notification, room alias update) is deferred —
//              same posture as the username rename flow ([see docs/DESIGN.md]).
//
//          Username rename (coordination-free loser rename, added Stage 3.1):
//            - renamed: Mutex<HashMap<orig_localpart, new_full_user_id>>
//              Populated by apply_username_loss() when the ReconcileDriver flags this
//              node as the loser.  Old tokens (tok_<orig>) resolve to the new user_id
//              via whoami/login so the client discovers the rename on next poll.
//              SCHEME: new_localpart = "<orig>--<loser_server>" where loser_server is
//              the Matrix homeserver part of the losing claimant MXID.  Pure function
//              of the losing claim → every node computes the same result identically
//              (coordination-free, no randomness, no clock).
//              RESIDUALS:
//                - No server-push: client discovers rename via GET /whoami on next poll.
//                - Already-sent events carry the old sender field; re-attribution is
//                  out of scope (same posture as [see docs/DESIGN.md]).
//                - The renamed map is node-local; cross-node propagation of the renamed
//                  map is not implemented (each node applies its own losses only).
//
//          OTK storage (Stage 3 — OWNERSHIP-PARTITION exactly-once claim barrier):
//            - device_otks: per-(user_id,device_id) map of "alg:key_id" → key JSON.
//              Keys are OWNED by the node they were uploaded to.  Claim pops atomically
//              (Mutex remove) — a given key is returned at most once (exactly-once barrier).
//              DEFERRED: cross-node claim routing to the owner via Zenoh queryable
//              (see routes/keys.rs — ownership-partition extension).
//            - device_keys: per-(user_id,device_id) stored device_keys JSON blob for query.
//
//          E2EE device-list change tracking (device-lists feature):
//            - device_list_changes: user_id → stream_pos of the most recent device-list
//              change (keys/upload device_keys, register, deactivate). See
//              AppState::mark_device_list_changed / device_list_changes_since /
//              users_sharing_room_with, and routes/keys.rs for the cross-node gossip.
//
//          To-device relay (real sendToDevice — replaces the old no-op stub):
//            - to_device_queue: per-(user_id,device_id) ordered Vec<(stream_pos, msg_id,
//              event)>. stream_pos is drawn from the SAME counter as room sync; it
//              orders the queue, and a later token above it acknowledges the message
//              (see drain_to_device). See routes/to_device.rs (PUT handler + cross-node
//              gossip) and AppState::enqueue_to_device / drain_to_device.
//            - to_device_seen: dedup set of msg_ids already enqueued (direct send + gossip
//              loop-back safety).
//
//          Media repository (routes/media.rs):
//            - media: media_id -> MediaEntry (content_type + bytes + owning node_id),
//              held in memory regardless of persistence mode so downloads are always
//              served from RAM once uploaded on THIS node. When MATRIX_HS_DATA_DIR is
//              set, store_media() ALSO fsyncs the blob to
//              <data_dir>/media/<sanitized_media_id> (+ a ".ct" sidecar carrying the
//              content-type) so a restart can restore it via persist::replay_media —
//              mirrors the room-journal / accounts.jsonl durability posture elsewhere
//              in this file.
//              owner_node records which node's upload created the entry (== server_name
//              at store time). This is NOT used for routing yet — see routes/media.rs's
//              module header for the CROSS-NODE FETCH SEAM (deferred, mirrors the
//              OWNERSHIP-PARTITION cross-node deferral pattern already used for OTK
//              claim in routes/keys.rs): a download miss on a node that did not receive
//              the upload currently 404s instead of querying the owner over Zenoh.
// DEPENDENCIES: mrgd_core::sync, crate::substrate::matrix_events::RoomLog,
//               persist::PersistCtx,
//               (cluster only) crate::substrate::crdt::ZenohCrdtSink, zenoh
// PUBLIC_API: AppState, StateEvent, UserRecord, ClusterConfig (cluster only)
// END_AI_HEADER

pub mod authority;
mod node_keys;
pub mod sent_txns;
mod pushers;
mod replication;
mod roomlog;
mod timeline;

use node_keys::build_signer;
pub use node_keys::ensure_node_key;
pub use pushers::PusherRecord;
pub use authority::{check_message, check_state, level_of, redacted_id, Source, StateError};
pub use timeline::RoomTimeline;
use roomlog::{redactions_max_entries_from_env, roomlog_max_events_from_env, roomlog_ram_window_from_env};
use crate::changes::Change;
use crate::persist::PersistCtx;
use crate::substrate::barrier::ClaimStore;
use crate::substrate::matrix_events::RoomLog;
use crate::substrate::node_auth::{NodeKeyStore, NodeSigner};
use serde_json::{json, Value};
use mrgd_core::sync::{Mutex, RwLock};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    sync::{Arc, OnceLock},
    time::{SystemTime, UNIX_EPOCH},
};

// ── Cluster-only imports ──────────────────────────────────────────────────────

#[cfg(feature = "cluster")]
use crate::substrate::crdt::ZenohCrdtSink;

type RoomKeyDataMap = HashMap<(String, String), HashMap<String, HashMap<String, Value>>>;
// TimelineEntry:start
//   purpose: Compact room_timeline record. The repeating identity strings
//            (type/sender/state_key) are interned through one global Arc<str>
//            cache (shared across entries/rooms); event_id is per-event unique
//            and is NOT interned (each truncated id must not live in the
//            cache forever). content is a single Value, and every other
//            top-level event field rides in `extra` so the served /sync
//            JSON keeps the exact field set. room_id is the map key
//            (re-attached at render), unsigned is read-side only.
//   input:  TimelineEntry::from_json consumes one full client-event Value (move; the
//           only event clone is the redaction branch in append_room_timeline)
//   output: TimelineEntry::to_json(room_id) rebuilds the client JSON for readers
//   sideEffects: the intern cache grows once per distinct type/sender/state_key string
// TimelineEntry:end
pub struct TimelineEntry {
    pub pos: u64,
    pub event_id: Arc<str>,
    pub event_type: Arc<str>,
    pub sender: Arc<str>,
    pub origin_server_ts: u64,
    pub state_key: Option<Arc<str>>,
    pub content: Value,
    pub extra: Option<serde_json::Map<String, Value>>,
}

static INTERN: OnceLock<Mutex<HashMap<Arc<str>, Arc<str>>>> = OnceLock::new();

fn intern_timeline_str(s: &str) -> Arc<str> {
    let cache = INTERN.get_or_init(|| Mutex::new(HashMap::new()));
    let mut map = cache.lock().unwrap_or_else(|poison| poison.into_inner());
    if let Some(existing) = map.get(s) {
        return Arc::clone(existing);
    }
    let a: Arc<str> = Arc::from(s);
    map.insert(Arc::clone(&a), Arc::clone(&a));
    a
}

// intern_cache_bytes:start
//   purpose: Total retained bytes of the intern cache: one string allocation per
//            distinct interned string (the map key and value are the same Arc<str).
//   input:  none
//   output: usize — sum of the length of every distinct interned string
//   sideEffects: none
// intern_cache_bytes:end
pub fn intern_cache_total_bytes() -> usize {
    let cache = INTERN.get_or_init(|| Mutex::new(HashMap::new()));
    match cache.lock() {
        Ok(map) => map.keys().map(|k| k.len()).sum(),
        Err(poison) => poison.into_inner().keys().map(|k| k.len()).sum(),
    }
}

impl TimelineEntry {
    pub fn from_json(ev: Value) -> Self {
        let mut map = match ev {
            Value::Object(m) => m,
            other => {
                return TimelineEntry {
                    pos: 0,
                    event_id: Arc::from(""),
                    event_type: Arc::from(""),
                    sender: Arc::from(""),
                    origin_server_ts: 0,
                    state_key: None,
                    content: other,
                    extra: None,
                };
            }
        };
        let as_intern = |v: Option<Value>| match v {
            Some(Value::String(s)) => Some(intern_timeline_str(&s)),
            _ => None,
        };
        let event_id = match map.remove("event_id") {
            Some(Value::String(s)) => Arc::from(s.as_str()),
            _ => Arc::from(""),
        };
        let event_type = as_intern(map.remove("type")).unwrap_or_else(|| Arc::from(""));
        let sender = as_intern(map.remove("sender")).unwrap_or_else(|| Arc::from(""));
        let _room_id = map.remove("room_id"); // map key; re-attached at render, not stored
        let origin_server_ts = map
            .remove("origin_server_ts")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let state_key = as_intern(map.remove("state_key"));
        let content = map.remove("content").unwrap_or(Value::Null);
        map.remove("unsigned"); // read-side redaction mask; never store a second copy
        let extra = if map.is_empty() { None } else { Some(map) };
        TimelineEntry {
            pos: 0,
            event_id,
            event_type,
            sender,
            origin_server_ts,
            state_key,
            content,
            extra,
        }
    }

    pub fn to_json(&self, room_id: &str) -> Value {
        let mut m = serde_json::Map::new();
        m.insert("event_id".into(), Value::String(self.event_id.to_string()));
        m.insert("type".into(), Value::String(self.event_type.to_string()));
        m.insert("sender".into(), Value::String(self.sender.to_string()));
        m.insert("room_id".into(), Value::String(room_id.to_string()));
        m.insert("origin_server_ts".into(), json!(self.origin_server_ts));
        if let Some(sk) = &self.state_key {
            m.insert("state_key".into(), Value::String(sk.to_string()));
        }
        m.insert("content".into(), self.content.clone());
        if let Some(extra) = &self.extra {
            for (k, v) in extra {
                m.insert(k.clone(), v.clone());
            }
        }
        Value::Object(m)
    }
}

type ToDeviceQueue = HashMap<(String, String), Vec<(u64, String, Value)>>;
type TypingRemoteMap = HashMap<String, HashMap<String, HashMap<String, u64>>>;
/// Account data type of the moderator's report inbox.
pub const ROOM_REPORTS_TYPE: &str = "m.room_reports";

type ReceiptsMap = HashMap<String, HashMap<String, (String, String, u64)>>;
type AccountDataRoomMap = HashMap<String, HashMap<String, HashMap<String, Value>>>;

// Dual-write log rate limiter: only log once per 60 seconds per room to avoid spam.
static DUAL_WRITE_LOG_RATE_LIMITER: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();

// should_log_dual_write_failure:start
//   purpose: Rate-limit dual-write error logging to once per 60 seconds per room.
//            Prevents log spam (~56 lines/sec) when ensure_subscribed fails repeatedly
//            for rooms without a cluster hash mapping.
//   input:  room_id — the room whose dual-write failure is being considered for logging
//   output: true if the error should be logged (first time or >60s since last log), false otherwise
//   sideEffects: updates the internal rate-limiter map with the current timestamp
// should_log_dual_write_failure:end
fn should_log_dual_write_failure(room_id: &str) -> bool {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let map = DUAL_WRITE_LOG_RATE_LIMITER.get_or_init(|| Mutex::new(HashMap::new()));
    let mut guard = map.lock().unwrap_or_else(|e| e.into_inner());
    let last = guard.get(room_id).copied().unwrap_or(0);
    if now.saturating_sub(last) >= 60 {
        guard.insert(room_id.to_string(), now);
        true
    } else {
        false
    }
}

// HLC_MAX_DRIFT_MS:start
//   purpose: How far ahead of local wall-clock time a peer's timestamp may be before
//            it is ignored rather than adopted. Five minutes is generous for genuine
//            clock skew between cooperating nodes and far short of the year-off values
//            a dead RTC produces.
//   input:  none
//   output: u64 milliseconds
//   sideEffects: none
// HLC_MAX_DRIFT_MS:end
pub const HLC_MAX_DRIFT_MS: u64 = 5 * 60 * 1000;

// ── PendingInvite (E3b selective replication) ────────────────────────────────

// PendingInvite:start
//   purpose: A room invite received for a local user while the node may not yet be
//            subscribed to the room. Carries the room secret (D-key) and relay hints so
//            the node can compute the room hash, subscribe, and catch up.
//   input:  constructed by invite handler / replay
//   output: PendingInvite value
//   sideEffects: none
// PendingInvite:end
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PendingInvite {
    pub room_id: String,
    pub room_secret: Vec<u8>,
    #[serde(default)]
    pub relays: Vec<String>,
    pub invited_user: String,
    pub ts: u64,
}

// ── StateEvent ────────────────────────────────────────────────────────────────

// StateEvent:start
//   purpose: A Matrix state event stored per-room, separate from the RoomLog timeline.
//            State events are returned in sync response's state.events array, not timeline.
//            They represent current room state (membership, power levels, name, etc.).
//   input:  constructed by createRoom and state update handlers
//   output: StateEvent value (serialisable to Matrix ClientEvent JSON)
//   sideEffects: none
// StateEvent:end
#[derive(Debug, Clone)]
pub struct StateEvent {
    pub event_type: String,
    pub state_key: String,
    pub sender: String,
    pub content: Value,
    pub event_id: String,
    pub room_id: String,
    pub origin_server_ts: u64,
}

// state_event_beats:start
//   purpose: The one winner rule for a room-state slot (event_type, state_key): a
//            duplicate never re-beats itself, a join supersedes an invite, otherwise
//            the greater (origin_server_ts, event_id) wins. Pure and order-independent;
//            shared by the live merge and the journal replay so a restart projects the
//            same winner the running node had, whatever order the journal was written in.
//   input:  existing — the current winner for the slot, if any; incoming — the candidate
//   output: true when incoming must replace existing
//   sideEffects: none
// state_event_beats:end
pub(crate) fn state_event_beats(existing: Option<&StateEvent>, incoming: &StateEvent) -> bool {
    let Some(cur) = existing else { return true };
    if cur.event_id == incoming.event_id {
        return false;
    }
    if incoming.event_type == "m.room.member"
        && cur.content.get("membership").and_then(|m| m.as_str()) == Some("invite")
        && incoming.content.get("membership").and_then(|m| m.as_str()) == Some("join")
    {
        return true;
    }
    (incoming.origin_server_ts, incoming.event_id.as_str())
        > (cur.origin_server_ts, cur.event_id.as_str())
}

// ── UserRecord ────────────────────────────────────────────────────────────────

// UserRecord:start
//   purpose: Per-user registration record stored in AppState.users (keyed by localpart).
//            password_hash stores an Argon2id PHC string (never plaintext).
//            device_id tracks the device created at registration.
//            provisional: true when the barrier returned Provisional{fence} (coordinator
//            unreachable, Policy::Optimistic) — the account is locally created but may
//            lose a reconcile() conflict on partition heal.  Reconcile-on-heal is modeled
//            by crate::substrate::barrier::reconcile() but is NOT yet driven by any heal path
//            (deferred milestone — see [see docs/DESIGN.md]).
//            rename_required: retained for backward compatibility with any callers that
//            inspect it; apply_username_loss() clears it to false after the rename is
//            applied (the account moves to the new localpart, so the flag on the NEW
//            record is always false).
//   input:  constructed by AppState::register_user()
//   output: UserRecord value
//   sideEffects: none
// UserRecord:end
// MediaEntry:start
//   purpose: One stored media blob (uploaded via POST /_matrix/media/*/upload) held in
//            AppState.media.media. Kept in memory unconditionally (fast download path); ALSO
//            durably persisted under <data_dir>/media/ when MATRIX_HS_DATA_DIR is set
//            (see AppState::store_media / persist::replay_media).
//   input:  constructed by AppState::store_media()
//   output: MediaEntry value
//   sideEffects: none
// MediaEntry:end
#[derive(Debug, Clone)]
pub struct MediaEntry {
    /// Original Content-Type header supplied at upload (e.g. "image/png").
    /// Falls back to "application/octet-stream" if the client omitted it.
    pub content_type: String,
    /// Raw file bytes exactly as uploaded.
    pub bytes: std::sync::Arc<Vec<u8>>,
    /// server_name of the node this media was uploaded to (== AppState.server_name at
    /// store time). Not yet used for routing — see routes/media.rs module header for the
    /// deferred cross-node fetch seam.
    pub owner_node: String,
}

#[derive(Debug, Clone)]
pub struct UserRecord {
    /// Argon2id PHC hash string (never plaintext). Use auth::verify_password() to check.
    pub password_hash: String,
    /// Device ID assigned at registration (e.g. "DEVICE1" or caller-supplied).
    pub device_id: String,
    /// True when this account was registered provisionally (barrier returned Provisional).
    /// The account is locally valid but subject to reconcile() on partition heal.
    /// Heal-driven reconcile is NOT yet implemented (deferred — see SPEC §8.6).
    pub provisional: bool,
    /// True when ReconcileDriver determined this account lost a grow-set uniqueness
    /// conflict (another node claimed the same username earlier).  Set then immediately
    /// cleared by apply_username_loss() after the rename is applied — the NEW record
    /// always has rename_required=false.  Retained for backward compatibility.
    pub rename_required: bool,
    /// Token revocation epoch (Phase 2 internal-task). Incremented on logout_devices, password change,
    /// or admin revocation. Tokens include this epoch at mint time; verify_token rejects any
    /// token whose epoch < current record.epoch (the token's epoch is stale). Immediately makes
    /// logout_devices real, password change end sessions, and admin session-kill possible.
    /// Default 0 for backward compatibility (newly registered users).
    pub epoch: u32,
    /// Fingerprint of the one token of an earlier epoch that still works: the
    /// session that changed the password and logged the others out.
    pub kept_token: Option<String>,
    /// Observer account: can read every room on the server as a participant (including
    /// rooms not joined/invited and rooms created later) but MUST NOT write anything.
    /// Created only through the server admin CLI; never through self-registration.
    pub observer: bool,
    /// Hub-room display profile, synthetic role accounts only (see set_agent_profile):
    /// the human-readable role name and avatar mxc the member events and profile
    /// routes answer with. Derived state — recomputed from the role card on every
    /// journal sight, so a restart self-heals on the next line; never persisted.
    /// A real registration (non-empty device_id) never gets one written.
    pub displayname: Option<String>,
    /// Avatar mxc:// URI paired with displayname; None for real registrations.
    pub avatar_url: Option<String>,
}

// ════════════════════════════════════════════════════════════════════════════════
// is_observer:start
//   purpose: Resolve whether a caller belongs to an observer account.
//            Called by /sync visibility and require_read_access to decide read-all
//            behavior, and by the router-level write guard to deny observer writes.
//            Accepts either a full MXID ("@observer:srv", what extract_caller and
//            the sync handlers hold) or a bare localpart: the users map is keyed
//            by localpart, so an unstripped MXID here must never miss silently.
//   input:  user — full MXID or localpart string
//   output: true if the user exists and is an observer
//   sideEffects: reads users map under lock
// is_observer:end
impl AppState {
    // AppState::hub_dir:start
    //   purpose: The hub mirror root this node serves the hub state from.
    //   input:  none
    //   output: Option<PathBuf> (a copy; the lock is never held by the caller)
    //   sideEffects: none
    // AppState::hub_dir:end
    pub fn hub_dir(&self) -> Option<PathBuf> {
        self.hub_dir.lock().ok().and_then(|dir| dir.clone())
    }

    // CONTRACT: The operators set on this state, if any; None leaves the list to
    // MATRIX_HS_HUBD_OPERATORS.
    pub fn hub_operators_override(&self) -> Option<Vec<String>> {
        self.hub_operators.lock().ok().and_then(|list| list.clone())
    }

    // CONTRACT: The push gateways allowed at a private address: "host" or
    // "host:port" (tests, embedders; otherwise MATRIX_HS_PUSH_ALLOW_HOSTS).
    pub fn set_push_allow_hosts(&self, hosts: Vec<String>) {
        if let Ok(mut slot) = self.push.allow_hosts.lock() {
            *slot = Some(hosts);
        }
    }

    pub fn push_allow_hosts(&self) -> Vec<String> {
        let set = self.push.allow_hosts.lock().ok().and_then(|hosts| hosts.clone());
        set.unwrap_or_else(|| {
            let env = std::env::var("MATRIX_HS_PUSH_ALLOW_HOSTS").unwrap_or_default();
            env.split(',').map(str::trim).filter(|h| !h.is_empty()).map(str::to_string).collect()
        })
    }

    // CONTRACT: Name the operators on this state (tests, embedders).
    pub fn set_hub_operators(&self, operators: Vec<String>) {
        if let Ok(mut slot) = self.hub_operators.lock() {
            *slot = Some(operators);
        }
    }

    // AppState::set_hub_dir:start
    //   purpose: Point this state at a hub mirror (tests, or a node that
    //            discovered the directory after construction).
    //   input:  dir
    //   output: none
    //   sideEffects: replaces the stored path and drops the cached sync handle
    //                bound to the old one
    // AppState::set_hub_dir:end
    pub fn set_hub_dir(&self, dir: Option<PathBuf>) {
        if let Ok(mut slot) = self.hub_dir.lock() {
            *slot = dir;
        }
        if let Ok(mut slot) = self.hub_sync.lock() {
            *slot = None;
        }
    }

    // AppState::hub_sync:start
    //   purpose: The one replication handle for the configured hub directory:
    //            created on first use and kept, so the background loop and the
    //            HTTP surface share the in-flight flag and the last-success
    //            time. A configured node-owned git state dir moves the catalog
    //            clone and its bare peer out of the live hub path; the handle
    //            then works on those instead. A different directory gets a new handle.
    //   input:  none
    //   output: Option<Arc<HubSync>> (None without a hub directory or when the
    //           hub is read-only: a sync writes it)
    //   sideEffects: may create the handle
    // AppState::hub_sync:end
    pub fn hub_sync(&self) -> Option<Arc<runtime::hub_sync::HubSync>> {
        let dir = self.hub_dir()?;
        if runtime::hub_write::is_sealed(&dir) {
            return None;
        }
        let (catalog, bare) = match runtime::hub::git_transport_state_dir_from_env(&dir) {
            Some(state) => (state.join("catalog"), Some(state.join("peer.git"))),
            None => (dir.clone(), None),
        };
        let mut slot = self.hub_sync.lock().ok()?;
        if let Some(sync) = slot.as_ref() {
            if sync.hub_dir() == catalog.as_path() && sync.bare_dir() == bare.as_deref() {
                return Some(sync.clone());
            }
        }
        let sync = Arc::new(runtime::hub_sync::HubSync::with_bare(catalog, bare));
        *slot = Some(sync.clone());
        Some(sync)
    }

    pub fn is_observer(&self, user: &str) -> bool {
        let localpart = user
            .strip_prefix('@')
            .and_then(|s| s.split(':').next())
            .unwrap_or(user);
        let guard = match self.users.lock() {
            Ok(g) => g,
            Err(_) => return false,
        };
        match guard.get(localpart) {
            Some(r) => r.observer,
            None => false,
        }
    }
}

// ── E2EE key backup (/room_keys) ─────────────────────────────────────────────

// RoomKeyBackupVersion:start
//   purpose: Per-(user_id, version) metadata for a Matrix key-backup version
//            (POST/GET/PUT/DELETE .../room_keys/version). algorithm/auth_data are
//            stored exactly as the client supplied them (opaque per spec — this
//            server never decrypts client E2EE payloads). etag is a monotonic
//            per-version counter bumped on every keys mutation (put/delete) that
//            touches this version's stored session-key data; serialised as a
//            decimal string in responses (Matrix etag is an opaque string).
//   input:  constructed by AppState::create_room_key_version
//   output: RoomKeyBackupVersion value
//   sideEffects: none
// RoomKeyBackupVersion:end
#[derive(Debug, Clone)]
pub struct RoomKeyBackupVersion {
    pub algorithm: Value,
    pub auth_data: Value,
    pub etag: u64,
}

// CrossSigningKeys:start
//   purpose: Per-user cross-signing key set uploaded via POST
//            /keys/device_signing/upload. Each field is the opaque JSON blob the
//            client supplied (a CrossSigningKey object per the Matrix spec: user_id,
//            usage, keys, signatures) — stored exactly as given, never validated or
//            re-derived. user_signing_key is PRIVATE (only returned to its owner by
//            keys/query); master_key/self_signing_key are PUBLIC (returned for any
//            queried user that has them).
//            Node-local only, in-memory — NOT persisted across restarts and NOT
//            cluster-replicated (see the module header note on cross_signing_keys
//            in AppState below for the single-node honesty statement).
//   input:  constructed by AppState::set_cross_signing_keys
//   output: CrossSigningKeys value
//   sideEffects: none
// CrossSigningKeys:end
#[derive(Debug, Clone, Default)]
pub struct CrossSigningKeys {
    pub master_key: Option<Value>,
    pub self_signing_key: Option<Value>,
    pub user_signing_key: Option<Value>,
}

impl CrossSigningKeys {
    fn named(&self, which: &str) -> Option<&Value> {
        match which {
            "master" => self.master_key.as_ref(),
            "self_signing" => self.self_signing_key.as_ref(),
            _ => self.user_signing_key.as_ref(),
        }
    }
}

// ── Push notifications (routes/pushers.rs, routes/push.rs) ──────────────────

// ── ClusterConfig (cluster feature only) ─────────────────────────────────────

// ClusterConfig:start
//   purpose: Configuration for the Zenoh cluster layer.
//            Holds an already-open zenoh::Session, the key prefix used to scope
//            CRDT delta publications for this instance, and this node's server_name.
//            Pass to AppState::with_cluster() during server startup.
//            server_name is explicit here (rather than read from the process-global
//            MATRIX_HS_SERVER_NAME env var) because two cluster nodes running as
//            separate AppState instances IN THE SAME PROCESS (e.g. cluster_test.rs)
//            cannot both read a distinct value from one process-wide env var — each
//            caller must supply its own server_name directly.  server_name doubles as
//            this node's node_id for signing (NodeSigner::node_id == server_name).
//   input:  session — open zenoh::Session (Arc-backed internally; cheap to clone);
//           key_prefix — e.g. "mrgd/matrix/room" (room_id appended per room);
//           server_name — this node's Matrix server_name / signing node_id
//   output: ClusterConfig value
//   sideEffects: none (session kept alive while ClusterState lives)
// ClusterConfig:end
#[cfg(feature = "cluster")]
pub struct ClusterConfig {
    pub session: zenoh::Session,
    pub key_prefix: String,
    pub server_name: String,
    /// This node's carrier-layer id (MATRIX_HS_NODE_ID): a received carrier table is
    /// mapped with THIS id, so the node picks out its own ends. Defaults to
    /// `server_name` when the caller does not set one.
    pub node_id: String,
    /// This node's carrier table as configured (MATRIX_HS_CARRIERS). Carried in a
    /// delivered invite so the invitee can map the inviter's ends itself. Empty means
    /// no carriers: an invite then arrives without a table and the old path is kept.
    pub carrier_entries: Vec<crate::carriers::CarrierEntry>,
    /// Persistence / node-key directory. None = in-memory node. Set by the caller; the
    /// library never reads the environment for it.
    pub data_dir: Option<PathBuf>,
    /// Timing of the startup wait and the re-query loop (used by `cluster_join`).
    pub catchup: crate::catchup::CatchupConfig,
    /// Test hook: ms to wait before the discovery subscriber is declared (0 = none).
    pub discovery_delay_ms: u64,
    /// Test flag: `cluster_join` does not declare the presence token (an older-build peer).
    pub skip_presence_token: bool,
    /// True when the node has an explicitly configured connect peer (lengthens the
    /// no-peer deadline of the startup wait).
    pub explicit_connect: bool,
    /// Barrier claim store, injected at construction: `with_cluster` sets the AppState
    /// field before wrapping in Arc. A post-wrap setter needs `Arc::get_mut`, which
    /// fails while any Weak exists on the allocation — the discovery back-pointer
    /// holds one.
    pub barrier_store: Option<Arc<dyn ClaimStore + Send + Sync>>,
    /// Startup gate, injected at construction for the same reason as barrier_store.
    pub startup_gate: Option<Arc<crate::startup_gate::StartupGate>>,
    /// Cluster key material (MATRIX_HS_KEYS_PSK): IKM of the node_id_hash derivation,
    /// shared by every node of the mesh, absent in tests that build a bare config.
    pub cluster_psk: Option<String>,
    /// Relay hints carried in a delivered invite (design section 6): locators the
    /// invitee can reach the room's holders at, PSK params stripped by the caller.
    pub relays: Vec<String>,
    /// Self-registration policy of the node. None = the server default (the token
    /// file, closed without one). An open node is only ever this explicit choice.
    pub registration_gate: Option<RegistrationGate>,
}

#[cfg(feature = "cluster")]
impl ClusterConfig {
    pub fn new(session: zenoh::Session, key_prefix: String, server_name: String) -> Self {
        Self {
            session,
            key_prefix,
            node_id: server_name.clone(),
            server_name,
            carrier_entries: Vec::new(),
            data_dir: None,
            catchup: crate::catchup::CatchupConfig {
                peer_wait: std::time::Duration::from_millis(3000),
                key_wait: std::time::Duration::from_millis(12000),
                interval: std::time::Duration::from_secs(300),
                settle: std::time::Duration::from_millis(6000),
                poll: std::time::Duration::from_secs(5),
                timeout: std::time::Duration::from_secs(2),
                max_response_bytes: crate::catchup_policy::CATCHUP_MAX_RESPONSE_BYTES_DEFAULT,
            },
            discovery_delay_ms: 0,
            skip_presence_token: false,
            explicit_connect: false,
            barrier_store: None,
            startup_gate: None,
            cluster_psk: None,
            relays: Vec::new(),
            registration_gate: None,
        }
    }
    pub fn with_cluster_psk(mut self, psk: Option<String>) -> Self {
        self.cluster_psk = psk;
        self
    }
    pub fn with_registration_gate(mut self, gate: RegistrationGate) -> Self {
        self.registration_gate = Some(gate);
        self
    }
    pub fn with_relays(mut self, relays: Vec<String>) -> Self {
        self.relays = relays;
        self
    }
    pub fn with_node_id(mut self, node_id: String) -> Self {
        self.node_id = node_id;
        self
    }
    pub fn with_carriers(mut self, carriers: Vec<crate::carriers::CarrierEntry>) -> Self {
        self.carrier_entries = carriers;
        self
    }
    pub fn with_data_dir(mut self, dir: Option<PathBuf>) -> Self {
        self.data_dir = dir;
        self
    }
    pub fn with_catchup(mut self, cfg: crate::catchup::CatchupConfig) -> Self {
        self.catchup = cfg;
        self
    }
    pub fn with_discovery_delay_ms(mut self, ms: u64) -> Self {
        self.discovery_delay_ms = ms;
        self
    }
    pub fn with_skip_presence_token(mut self, skip: bool) -> Self {
        self.skip_presence_token = skip;
        self
    }
    pub fn with_explicit_connect(mut self, explicit: bool) -> Self {
        self.explicit_connect = explicit;
        self
    }
    pub fn with_barrier_store(mut self, store: Arc<dyn ClaimStore + Send + Sync>) -> Self {
        self.barrier_store = Some(store);
        self
    }
    pub fn with_startup_gate(mut self, gate: Option<Arc<crate::startup_gate::StartupGate>>) -> Self {
        self.startup_gate = gate;
        self
    }
}

// ── ClusterState (cluster feature only) ──────────────────────────────────────

// ClusterState:start
//   purpose: Per-process Zenoh cluster layer.
//            Holds a ZenohCrdtSink per room, keyed by room_id.
//            Sinks are created lazily the first time a room is touched while
//            cluster mode is active.  The underlying zenoh::Session is cloned
//            cheaply per sink (Session is Arc<SessionInner> internally).
//   input:  ClusterConfig at construction; room_id string at per-room access
//   output: &ZenohCrdtSink via sink_for() (async, creates lazily)
//   sideEffects: opens one Zenoh subscriber per new room (in ZenohCrdtSink::new);
//                spawns one background tokio task per room
// ClusterState:end
#[cfg(feature = "cluster")]
pub struct ClusterState {
    /// Master Zenoh session — cloned cheaply per room sink (Arc-backed).
    session: zenoh::Session,
    /// Key prefix: "mrgd/matrix/room" — room_id appended to derive per-room key.
    key_prefix: String,
    /// Per-room sinks — created lazily. Keyed by room_id. Old `<prefix>/<room_id>/` layout.
    sinks: Mutex<HashMap<String, Arc<ZenohCrdtSink>>>,
    /// Release-N dual-write (design section 8.1): per-room sinks on the new
    /// `<prefix>/r/<hash>/` layout. Kept apart from `sinks` so a room holds one sink per
    /// layout — a single map made the layout depend on which call happened first, and the
    /// loser's prefix was then never written nor drained.
    sel_sinks: Mutex<HashMap<String, Arc<ZenohCrdtSink>>>,
    /// Migration counter (design section 8.3): samples seen on the old
    /// `<prefix>/<room_id>/` layout, counted before the selective-set filter, so release
    /// N+1 can wait for it to stay 0 before retiring the old prefix.
    old_samples: std::sync::atomic::AtomicU64,
    /// Set once by `start_discovery`; true after the wildcard subscriber is declared.
    discovery: std::sync::OnceLock<crate::catchup::DiscoveryReady>,
    /// Rooms whose events wait for an ancestor (crate::room_gap), by room id.
    pub gaps: Mutex<std::collections::BTreeMap<String, crate::room_gap::RoomGap>>,
    /// Questions sent for missing ancestors, all rooms together.
    pub gap_queries: std::sync::atomic::AtomicU64,
    /// Questions for a room's newest events (one per room once a peer answers).
    pub newest_queries: std::sync::atomic::AtomicU64,
    /// The discovery task; aborted on drop.
    discovery_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    server_name: String,
    /// Carrier-layer id this node maps a received carrier table with (own ends).
    node_id: String,
    /// This node's configured carrier table, carried in a delivered invite.
    carrier_entries: Vec<crate::carriers::CarrierEntry>,
    data_dir: Option<PathBuf>,
    catchup: crate::catchup::CatchupConfig,
    discovery_delay_ms: u64,
    skip_presence_token: bool,
    explicit_connect: bool,
    /// E3b selective replication: per-room secrets (room_id -> secret bytes).
    room_secrets: Mutex<HashMap<String, Vec<u8>>>,
    /// E3b selective replication: hash -> room_id mapping for subscribed rooms.
    hash_to_room: Mutex<HashMap<String, String>>,
    /// E3b D1: mismatch counter for samples whose payload room_id hash != key hash.
    hash_mismatch_drops: std::sync::atomic::AtomicU64,
    /// Handles of the two startup phases. Holding them here (not leaking them) is what lets
    /// dropping the state stop everything. Async mutex: a phase holds it across its awaits,
    /// which also serialises concurrent calls of one phase.
    phases: tokio::sync::Mutex<Phases>,
    /// Never sent on: dropping the state drops it, which makes `changed()` fail on every
    /// receiver handed out by `shutdown_signal`.
    shutdown: tokio::sync::watch::Sender<()>,
    /// Set once in with_cluster via `AppState::link_cluster`. Lets the discovery
    /// task gate foreign keys against the selective set (membership lives in
    /// AppState, not here).
    app: Mutex<std::sync::Weak<AppState>>,
    /// Cluster key material (MATRIX_HS_KEYS_PSK): IKM of node_id_hash, so this node can
    /// derive its own invite key and the invitee's. None = per-node invites are off.
    cluster_psk: Option<String>,
    /// Relay hints carried in a delivered invite (design section 6).
    relays: Vec<String>,
    /// ReconcileDriver background task — dropped on state drop (abort).
    reconcile_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Key-announcement background task — dropped on state drop (abort).
    keys_bg_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Media queryable — dropped on state drop (undeclare via undeclare_on_drop).
    media_qable: Mutex<Option<zenoh::query::Queryable<zenoh::handlers::FifoChannelHandler<zenoh::query::Query>>>>,
    /// Media queryable handler background task — dropped on state drop (abort).
    media_task_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Bounded startup invite-discovery retry — dropped on state drop (abort), so a
    /// shutdown mid-sleep never leaves its timer pending into the runtime teardown.
    retry_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

/// What the startup phases leave running. Dropping it stops all of it.
#[cfg(feature = "cluster")]
#[derive(Default)]
struct Phases {
    /// Phase 1 ran: its guard (None only when nothing was declared) and its first error.
    serve: Option<(Option<crate::catchup::QueryableGuard>, Option<String>)>,
    /// Phase 2 ran: the presence token and the re-query loop.
    join: Option<(Option<zenoh::liveliness::LivelinessToken>, crate::catchup::RequeryLoop)>,
}

#[cfg(feature = "cluster")]
impl Drop for ClusterState {
    // Never blocks and never needs a runtime: abort() only flags the tasks, and the
    // queryable guard / liveliness token undeclare synchronously. get_mut needs no lock.
    fn drop(&mut self) {
        if let Ok(slot) = self.discovery_task.get_mut() {
            if let Some(h) = slot.take() {
                h.abort();
            }
        }
        let phases = self.phases.get_mut();
        if let Some((token, requery)) = phases.join.take() {
            requery.abort();
            drop(token);
        }
        drop(phases.serve.take());
        if let Ok(slot) = self.reconcile_handle.get_mut() {
            if let Some(h) = slot.take() {
                h.abort();
            }
        }
        if let Ok(slot) = self.keys_bg_handle.get_mut() {
            if let Some(h) = slot.take() {
                h.abort();
            }
        }
        // Undeclare media queryable so it drops its handlers on the zenoh runtime.
        // The queryable is declared with undeclare_on_drop, so dropping it undeclares.
        if let Ok(slot) = self.media_qable.get_mut() {
            slot.take();
        }
        if let Ok(slot) = self.media_task_handle.get_mut() {
            if let Some(h) = slot.take() {
                h.abort();
            }
        }
        if let Ok(slot) = self.retry_handle.get_mut() {
            if let Some(h) = slot.take() {
                h.abort();
            }
        }
    }
}

#[cfg(feature = "cluster")]
impl ClusterState {
    // ClusterState::new:start
    //   purpose: Build a ClusterState from a ClusterConfig.
    //   input:  cfg — ClusterConfig with open session + key_prefix
    //   output: ClusterState
    //   sideEffects: none (no network I/O here; session already open)
    // ClusterState::new:end
    pub fn new(cfg: ClusterConfig) -> Self {
        ClusterState {
            session: cfg.session,
            key_prefix: cfg.key_prefix,
            sinks: Mutex::new(HashMap::new()),
            sel_sinks: Mutex::new(HashMap::new()),
            old_samples: std::sync::atomic::AtomicU64::new(0),
            discovery: std::sync::OnceLock::new(),
            gaps: Mutex::default(),
            gap_queries: Default::default(),
            newest_queries: Default::default(),
            discovery_task: Mutex::new(None),
            shutdown: tokio::sync::watch::channel(()).0,
            server_name: cfg.server_name,
            node_id: cfg.node_id,
            carrier_entries: cfg.carrier_entries,
            data_dir: cfg.data_dir,
            catchup: cfg.catchup,
            discovery_delay_ms: cfg.discovery_delay_ms,
            skip_presence_token: cfg.skip_presence_token,
            explicit_connect: cfg.explicit_connect,
            room_secrets: Mutex::new(HashMap::new()),
            hash_to_room: Mutex::new(HashMap::new()),
            hash_mismatch_drops: std::sync::atomic::AtomicU64::new(0),
            phases: tokio::sync::Mutex::new(Phases::default()),
            app: Mutex::new(std::sync::Weak::new()),
            cluster_psk: cfg.cluster_psk,
            relays: cfg.relays,
            reconcile_handle: Mutex::new(None),
            keys_bg_handle: Mutex::new(None),
            media_qable: Mutex::new(None),
            media_task_handle: Mutex::new(None),
            retry_handle: Mutex::new(None),
        }
    }

    // ClusterState::relays:start
    //   purpose: Relay hints this node advertises in a delivered invite (design section 6):
    //            configured connect peers plus its own listen locator, params stripped.
    //   input:  none
    //   output: &[String]
    //   sideEffects: none
    // ClusterState::relays:end
    pub fn relays(&self) -> &[String] {
        &self.relays
    }

    // ClusterState::node_id:start
    //   purpose: The carrier-layer id a received carrier table is mapped with.
    //   input:  none
    //   output: &str
    //   sideEffects: none
    // ClusterState::node_id:end
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    // ClusterState::carriers:start
    //   purpose: This node's configured carrier table, put into a delivered invite.
    //   input:  none
    //   output: &[CarrierEntry]
    //   sideEffects: none
    // ClusterState::carriers:end
    pub fn carriers(&self) -> &[crate::carriers::CarrierEntry] {
        &self.carrier_entries
    }

    // ClusterState::set_reconcile_handle:start
    //   purpose: Register the JoinHandle for the ReconcileDriver cycle task
    //            so it can be aborted when ClusterState drops.
    //   input:  handle — tokio::task::JoinHandle<()> from driver.spawn()
    //   output: none
    //   sideEffects: stores the handle (replaces any prior value)
    // ClusterState::set_reconcile_handle:end
    pub fn set_reconcile_handle(&self, handle: tokio::task::JoinHandle<()>) {
        if let Ok(mut slot) = self.reconcile_handle.lock() {
            *slot = Some(handle);
        }
    }

    // ClusterState::set_keys_bg_handle:start
    //   purpose: Register the JoinHandle for the key-announcement background task
    //            so it can be aborted when ClusterState drops.
    //   input:  handle — tokio::task::JoinHandle<()>
    //   output: none
    //   sideEffects: stores the handle (replaces any prior value)
    // ClusterState::set_keys_bg_handle:end
    pub fn set_keys_bg_handle(&self, handle: tokio::task::JoinHandle<()>) {
        if let Ok(mut slot) = self.keys_bg_handle.lock() {
            *slot = Some(handle);
        }
    }

    // ClusterState::set_media_qable:start
    //   purpose: Register the media queryable so it is undeclared on state drop.
    //   input:  qable — zenoh::query::Queryable<zenoh::handlers::FifoChannelHandler<zenoh::query::Query>>
    //   output: none
    //   sideEffects: stores the handle (replaces any prior value)
    // ClusterState::set_media_qable:end
    pub fn set_media_qable(
        &self,
        qable: zenoh::query::Queryable<zenoh::handlers::FifoChannelHandler<zenoh::query::Query>>,
    ) {
        if let Ok(mut slot) = self.media_qable.lock() {
            *slot = Some(qable);
        }
    }

    // ClusterState::set_media_task_handle:start
    //   purpose: Register the JoinHandle for the media queryable handler task
    //            so it can be aborted when ClusterState drops.
    //   input:  handle — tokio::task::JoinHandle<()>
    //   output: none
    //   sideEffects: stores the handle (replaces any prior value)
    // ClusterState::set_media_task_handle:end
    pub fn set_media_task_handle(&self, handle: tokio::task::JoinHandle<()>) {
        if let Ok(mut slot) = self.media_task_handle.lock() {
            *slot = Some(handle);
        }
    }

    // ClusterState::set_retry_handle:start
    //   purpose: Register the JoinHandle for the bounded startup invite-discovery retry
    //            so it can be aborted when ClusterState drops.
    //   input:  handle — tokio::task::JoinHandle<()>
    //   output: none
    //   sideEffects: stores the handle (replaces any prior value)
    // ClusterState::set_retry_handle:end
    pub fn set_retry_handle(&self, handle: tokio::task::JoinHandle<()>) {
        if let Ok(mut slot) = self.retry_handle.lock() {
            *slot = Some(handle);
        }
    }

    // ClusterState::catchup_config:start
    //   purpose: The timing knobs of this cluster (pass timeout, response cap) for callers
    //            outside the module that run one scoped catch-up — join and invite receipt.
    //   input:  none
    //   output: a copy of CatchupConfig
    //   sideEffects: none
    // ClusterState::catchup_config:end
    pub fn catchup_config(&self) -> crate::catchup::CatchupConfig {
        self.catchup
    }

    // ClusterState::cluster_psk:start
    //   purpose: The cluster key material this node shares with its mesh (IKM of the
    //            node_id_hash derivation, design section 6 / D-invite). None in tests
    //            that build a bare ClusterConfig: per-node invite delivery is then off.
    //   input:  none
    //   output: Option<&str>
    //   sideEffects: none
    // ClusterState::cluster_psk:end
    pub fn cluster_psk(&self) -> Option<&str> {
        self.cluster_psk.as_deref()
    }

    // ClusterState::node_invite_key:start
    //   purpose: The invite key "<prefix>/n/<node_id_hash>/invite" for a target node,
    //            when this node holds the cluster key material to derive the hash.
    //   input:  node_id — the target node's server name
    //   output: Option<String>
    //   sideEffects: none
    // ClusterState::node_invite_key:end
    pub fn node_invite_key(&self, node_id: &str) -> Option<String> {
        let psk = self.cluster_psk.as_ref()?;
        Some(crate::substrate::keyexpr::node_invite_key(
            &self.key_prefix,
            psk.as_bytes(),
            node_id,
        ))
    }

    // ClusterState::node_invite_wildcard:start
    pub fn node_invite_wildcard(&self, node_id: &str) -> Option<String> {
        let psk = self.cluster_psk.as_ref()?;
        Some(crate::substrate::keyexpr::node_invite_wildcard(
            &self.key_prefix,
            psk.as_bytes(),
            node_id,
        ))
    }
    // ClusterState::node_invite_wildcard:end

    // ClusterState::node_invite_publish_key:start
    pub fn node_invite_publish_key(&self, node_id: &str, invite_id: &str) -> Option<String> {
        let psk = self.cluster_psk.as_ref()?;
        Some(crate::substrate::keyexpr::node_invite_publish_key(
            &self.key_prefix,
            psk.as_bytes(),
            node_id,
            invite_id,
        ))
    }
    // ClusterState::node_invite_publish_key:end

    // ClusterState::own_node_invite_wildcard:start
    pub fn own_node_invite_wildcard(&self) -> Option<String> {
        self.node_invite_wildcard(&self.server_name)
    }
    // ClusterState::own_node_invite_wildcard:end

    // ClusterState::own_node_invite_key:start
    //   purpose: This node's own always-subscribed invite key (design section 6): every
    //            node subscribes to it at startup so an invite can reach a node that holds
    //            no subscription for the room.
    //   input:  none
    //   output: Option<String>
    //   sideEffects: none
    // ClusterState::own_node_invite_key:end
    pub fn own_node_invite_key(&self) -> Option<String> {
        self.node_invite_key(&self.server_name)
    }

    // ClusterState::session:start
    //   purpose: Hand out the master Zenoh session (Arc-backed, so this is a refcount
    //            bump, not a new connection). main.rs declares the catch-up queryables
    //            on it.
    //
    //            It used to open a SIBLING session from the same env instead, which is
    //            a trap on any node that sets MATRIX_HS_ZENOH_LISTEN: the second
    //            session tries to bind the port the first one already holds, gets
    //            "Address already in use", and the whole catch-up subsystem is skipped.
    //            That silently disabled catch-up on exactly the node most likely to
    //            have it — the listener, i.e. the hub of an ssh -L / autossh topology,
    //            the one every spoke asks. Sharing the session cannot collide.
    //   input:  none
    //   output: a clone of the master session
    //   sideEffects: none
    // ClusterState::session:end
    pub fn session(&self) -> zenoh::Session {
        self.session.clone()
    }

    // ClusterState::shutdown_signal:start
    //   purpose: Receiver whose changed() returns Err once this state is dropped. A
    //            background task waits on it next to its own work and ends. Take it
    //            while a strong reference is still held, before spawning the task.
    //   input:  none
    //   output: watch::Receiver<()>
    //   sideEffects: none
    // ClusterState::shutdown_signal:end
    pub fn shutdown_signal(&self) -> tokio::sync::watch::Receiver<()> {
        self.shutdown.subscribe()
    }

    // ClusterState::key_prefix:start
    //   purpose: This cluster's key prefix (e.g. "mrgd/matrix/room") — needed
    //            wherever a caller derives a key itself (claim_key, media_key,
    //            etc.) rather than going through a method that already has it.
    //   input:  none
    //   output: &str
    //   sideEffects: none
    // ClusterState::key_prefix:end
    pub fn key_prefix(&self) -> &str {
        &self.key_prefix
    }

    pub fn set_room_secret(&self, room_id: &str, secret: Vec<u8>) {
        let hash = crate::substrate::keyexpr::room_hash(&secret, room_id);
        if let Ok(mut m) = self.room_secrets.lock() { m.insert(room_id.to_string(), secret.clone()); }
        if let Ok(mut m) = self.hash_to_room.lock() { m.insert(hash, room_id.to_string()); }
    }

    pub fn room_secret(&self, room_id: &str) -> Option<Vec<u8>> {
        self.room_secrets.lock().ok().and_then(|m| m.get(room_id).cloned())
    }

    pub fn room_hash_for(&self, room_id: &str) -> Option<String> {
        self.room_secret(room_id).map(|s| crate::substrate::keyexpr::room_hash(&s, room_id))
    }

    pub fn room_id_for_hash(&self, hash: &str) -> Option<String> {
        self.hash_to_room.lock().ok().and_then(|m| m.get(hash).cloned())
    }

    pub fn hash_mismatch_drops(&self) -> u64 {
        self.hash_mismatch_drops.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn note_hash_mismatch_drop(&self, key_hash: &str, payload_room_id: &str) {
        let n = self.hash_mismatch_drops.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        mrgd_core::wall_eprintln!("[matrix-hs] selective D1 drop #{n}: payload room_id={payload_room_id} does not match key hash={key_hash}");
    }

    pub fn room_in_selective_set(&self, room_id: &str) -> bool {
        self.room_secrets.lock().ok().map(|m| m.contains_key(room_id)).unwrap_or(false)
    }


    pub fn selective_room_ids(&self) -> Vec<String> {
        self.room_secrets.lock().ok().map(|m| m.keys().cloned().collect()).unwrap_or_default()
    }

    // ClusterState::ensure_subscribed:start
    //   purpose: Ensure this node subscribes to the selective-replication pdu key for a
    //            room it has a local member or pending invite for. Idempotent: reuses an
    //            existing sink. The room secret must already be registered.
    //   input:  room_id
    //   output: Result<Arc<ZenohCrdtSink>, String>
    //   sideEffects: may clone session, open a Zenoh subscriber, spawn a tokio task
    // ClusterState::ensure_subscribed:end
    pub async fn ensure_subscribed(&self, room_id: &str) -> Result<Arc<ZenohCrdtSink>, String> {
        let Some(room_prefix) = self.selective_room_prefix(room_id) else {
            return Err(format!("no room secret for {room_id}"));
        };
        {
            let guard = self.sel_sinks.lock().map_err(|e| e.to_string())?;
            if let Some(sink) = guard.get(room_id) {
                return Ok(sink.clone());
            }
        }
        let session_clone = self.session.clone();
        let sink = ZenohCrdtSink::new(session_clone, &room_prefix)
            .await
            .map_err(|e| format!("ZenohCrdtSink selective for room {room_id}: {e}"))?;
        let sink = Arc::new(sink);
        let mut guard = self.sel_sinks.lock().map_err(|e| e.to_string())?;
        Ok(guard.entry(room_id.to_string()).or_insert_with(|| sink.clone()).clone())
    }

    // ClusterState::selective_sink:start
    //   purpose: The existing new-layout sink for `room_id`, without creating one. Callers
    //            that only need to read (the drains) must not open a subscription for a room
    //            this node holds no membership in.
    //   input:  room_id
    //   output: Option<Arc<ZenohCrdtSink>> — None when no new-layout sink exists yet
    //   sideEffects: none
    // ClusterState::selective_sink:end
    pub fn selective_sink(&self, room_id: &str) -> Option<Arc<ZenohCrdtSink>> {
        self.sel_sinks.lock().ok().and_then(|g| g.get(room_id).cloned())
    }

    // ClusterState::dual_write_enabled:start
    //   purpose: Release-N dual-write gate (design section 8.1) — a flag ON by default:
    //            every room write also goes to the new `<prefix>/r/<hash>/` keys, so an N-1
    //            peer reading only the old prefix still receives it. MATRIX_HS_DUAL_WRITE=0
    //            (or off/false/no) turns the new-layout copy off, which is exactly the N-1
    //            writer the mixed-fleet test needs. Read at most once per process.
    //   input:  none (reads MATRIX_HS_DUAL_WRITE env at first call)
    //   output: bool — true when unset (default on)
    //   sideEffects: reads the env once, cached in a OnceLock
    // ClusterState::dual_write_enabled:end
    pub fn dual_write_enabled() -> bool {
        static GATE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *GATE.get_or_init(|| match std::env::var("MATRIX_HS_DUAL_WRITE") {
            Ok(v) => {
                let v = v.trim();
                !(v == "0"
                    || v.eq_ignore_ascii_case("off")
                    || v.eq_ignore_ascii_case("false")
                    || v.eq_ignore_ascii_case("no"))
            }
            Err(_) => true,
        })
    }

    // ClusterState::old_sample_count:start
    //   purpose: How many samples this node has seen on the old `<prefix>/<room_id>/`
    //            layout since start (design section 8.3). Release N+1 retires the old
    //            prefix only once this holds at 0 across a window on every node.
    //   input:  none
    //   output: u64
    //   sideEffects: none (relaxed atomic load)
    // ClusterState::old_sample_count:end
    pub fn old_sample_count(&self) -> u64 {
        self.old_samples.load(std::sync::atomic::Ordering::Relaxed)
    }

    // ClusterState::dual_publish:start
    //   purpose: Publish one room sample to BOTH layouts of design section 8.1: the old
    //            `<prefix>/<room_id>/<key>` (what an N-1 peer reads) and, when the flag is
    //            on and the room's hash is known, `<prefix>/r/<hash>/<key>`. The old
    //            layout is written unconditionally — turning the flag off degrades this
    //            node to the N-1 writer rather than to a node that replicates nowhere.
    //   input:  room_id, crdt key leaf, serialised payload
    //   output: Err only when the OLD layout fails; a rejected new-layout copy never
    //           undoes the write an N-1 peer must see
    //   sideEffects: may open the new-layout subscriber (first write per room); two puts
    // ClusterState::dual_publish:end
    pub async fn dual_publish(
        &self,
        room_id: &str,
        key: &str,
        bytes: Vec<u8>,
    ) -> Result<(), String> {
        use crate::substrate::crdt::CrdtSink as _;

        let old = self.sink_for(room_id).await?;
        old.publish(key, bytes.clone()).map_err(|e| e.to_string())?;

        let has_hash = self.room_hash_for(room_id).is_some();
        if std::env::var("MATRIX_HS_DBG").is_ok() {
            let hash = self.room_hash_for(room_id).unwrap_or_default();
            mrgd_core::wall_eprintln!("[matrix-hs] DBG dual_publish node={} room={} key={} bytes={} old_layout=yes new_hash={} dual_write={}", self.server_name, room_id, key, bytes.len(), if has_hash { hash.as_str() } else { "none" }, Self::dual_write_enabled());
        }
        if !Self::dual_write_enabled() || !has_hash {
            return Ok(());
        }
        let new = match self.ensure_subscribed(room_id).await {
            Ok(s) => s,
            Err(e) => {
                if should_log_dual_write_failure(room_id) {
                    mrgd_core::wall_eprintln!("[matrix-hs] dual-write new layout for {room_id}: {e}");
                }
                return Ok(());
            }
        };
        new.publish(key, bytes).map_err(|e| e.to_string())
    }

    // ClusterState::drain_both:start
    //   purpose: Drain one leaf from BOTH of a room's sinks and return their payloads. A
    //            sample published on either layout must reach the merge exactly once per
    //            sink it rode in on; the merges are idempotent, so the same payload seen
    //            twice is applied once (the wildcard subscriber already delivers it twice).
    //   input:  room_id, crdt key leaf
    //   output: all pending payloads, old layout first
    //   sideEffects: clears both inboxes for that leaf
    // ClusterState::drain_both:end
    pub async fn drain_both(
        &self,
        room_id: &str,
        key: &str,
    ) -> Result<Vec<Vec<u8>>, String> {
        use crate::substrate::crdt::CrdtSink as _;

        let mut out = match self.sink_for(room_id).await {
            Ok(s) => s.drain(key).map_err(|e| e.to_string())?,
            Err(e) => return Err(e),
        };
        if let Some(s) = self.selective_sink(room_id) {
            out.append(&mut s.drain(key).map_err(|e| e.to_string())?);
        }
        Ok(out)
    }

    // ClusterState::drop_if_unreferenced:start
    //   purpose: Drop a room's selective subscription when no local member remains and no
    //            pending invite remains. Keeps stored history; removes sink and hash/secret
    //            mapping so the node no longer receives or answers for the room.
    //   input:  room_id, has_local_member, has_pending_invite
    //   output: bool — true when unsubscribed
    //   sideEffects: drops sink (abort on Drop), removes hash/secret mappings
    // ClusterState::drop_if_unreferenced:end
    pub fn drop_if_unreferenced(
        &self,
        room_id: &str,
        has_local_member: bool,
        has_pending_invite: bool,
    ) -> bool {
        if has_local_member || has_pending_invite {
            return false;
        }
        let hash = self.room_hash_for(room_id);
        if let Ok(mut sinks) = self.sinks.lock() {
            sinks.remove(room_id);
        }
        if let Ok(mut sinks) = self.sel_sinks.lock() {
            sinks.remove(room_id);
        }
        if let Some(h) = hash {
            if let Ok(mut m) = self.hash_to_room.lock() { m.remove(&h); }
        }
        if let Ok(mut m) = self.room_secrets.lock() { m.remove(room_id); }
        true
    }

    // ClusterState::start_discovery:start
    //   purpose: Spawn a background task subscribing to `<key_prefix>/**` and, for every
    //            sample, ensure a per-room sink exists for the room_id encoded in the key
    //            and inject the payload into that sink's inbox.
    //
    //            This is room *discovery*: without it a node only ever drains rooms it
    //            already knows about locally, so a completely fresh — or previously
    //            partitioned — node never learns that a room was created on a peer. The
    //            wildcard subscriber closes that gap with no room-list gossip round.
    //
    //            Complements the per-room subscriber in `sink_for`: this one catches the
    //            *first* sample for an unknown room (which would otherwise be dropped,
    //            since the room's own subscriber does not exist yet); the per-room
    //            subscriber handles everything after.
    //   input:  self — must be an Arc so the spawned task can keep the state alive
    //   output: DiscoveryReady — true once declare_subscriber has succeeded, false (and
    //           never true) when it failed. A second call spawns nothing and returns the
    //           same handle.
    //   sideEffects: spawns a tokio task; declares one Zenoh wildcard subscriber
    // ClusterState::start_discovery:end
    pub fn start_discovery(self: &Arc<Self>) -> crate::catchup::DiscoveryReady {
        let (tx, ready) = crate::catchup::DiscoveryReady::channel();
        if self.discovery.set(ready.clone()).is_err() {
            return self.discovery_ready();
        }
        // Migration startup line (design section 8.3): where the old-sample counter starts
        // from and which way the dual-write flag points, so a later log line showing it
        // grow is read against a printed baseline instead of an assumption.
        mrgd_core::wall_eprintln!(
            "[matrix-hs] selective migration: old-sample counter={} dual-write={} (old layout {}/<room_id>/**)",
            self.old_sample_count(),
            if Self::dual_write_enabled() { "on" } else { "off" },
            self.key_prefix,
        );
        // Weak: the task must not keep the cluster layer (and through it the state) alive.
        let weak = Arc::downgrade(self);
        let session = self.session.clone();
        let delay_ms = self.discovery_delay_ms;
        let prefix = self.key_prefix.clone();
        let handle = tokio::spawn(async move {
            if delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
            }
            let sub_key = format!("{prefix}/**");
            let declared = session.declare_subscriber(&sub_key).await;
            let Some(subscriber) = crate::catchup::DiscoveryReady::settle(&tx, declared) else {
                return;
            };
            // Coalescing accumulator for discovery crdt.recv: crdt_key -> (bucket_sec, count, distinct_ids).
            let mut recv_acc: std::collections::HashMap<String, (u64, u64, Vec<String>)> =
                std::collections::HashMap::new();
            while let Ok(sample) = subscriber.recv_async().await {
                let full_key = sample.key_expr().as_str();
                // Expected shape: "<key_prefix>/<room_id>/<crdt_key>".
                let suffix = full_key
                    .strip_prefix(&prefix)
                    .and_then(|s| s.strip_prefix('/'))
                    .unwrap_or(full_key);
                if let Some(slash) = suffix.find('/') {
                    // The room segment arrives percent-encoded (see substrate::keyexpr), so
                      // decode it: sink_for() and the local room map both speak raw room
                      // ids, and an undecoded segment would create a sink for a room that
                      // does not exist — the node would then never drain it.
                      let room_id = crate::substrate::keyexpr::decode_segment(&suffix[..slash]);
                    let crdt_key = &suffix[slash + 1..];
                    let bytes = sample.payload().to_bytes().to_vec();
                    let Some(this) = weak.upgrade() else { return };
                    // selective_discovery_gate:start
                    //   purpose: Never create a subscription from a foreign key: samples
                    //            for rooms outside this node's selective set are dropped,
                    //            not stored, so no sink (and no subscriber) ever exists
                    //            for a room with no local member or pending invite
                    //            (docs/selective-replication.md section 4). New-layout
                    //            keys ("r/<hash>/...") resolve through room_id_for_hash;
                    //            an unresolvable hash is dropped the same way.
                    //   input:  room_id decoded from the sample key (or via hash map)
                    //   output: none (drops are silent — the periodic catch-up logs them)
                    //   sideEffects: none for out-of-set rooms; sink + inject for set rooms
                    // selective_discovery_gate:end
                    let app = this.app.lock().ok().and_then(|g| g.upgrade());
                    let Some(app) = app else { return };
                    // New-layout key: "r/<hash>/<leaf>" — resolve the hash first. Anything
                    // else arrived on the old `<prefix>/<room_id>/` layout, which release
                    // N still subscribes to and release N+1 retires.
                    let old_layout = room_id != "r";
                    let (room_id, crdt_key) = if room_id == "r" {
                        let mut parts = crdt_key.splitn(2, '/');
                        let (Some(hash), Some(leaf)) = (parts.next(), parts.next()) else {
                            continue;
                        };
                        let Some(rid) = this.room_id_for_hash(hash) else {
                            continue;
                        };
                        (rid, leaf)
                    } else {
                        (room_id, crdt_key)
                    };
                    if old_layout {
                        this.old_samples
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    // Internal gossip keys (__device_list__, __to_device__, __ephemeral__, etc.)
                    // are not rooms and must never be selective-dropped.
                    // skip_node_invite_in_room_discovery:start
                    //   purpose: per-node invite keys ride the room prefix as "n/<hash>/invite/..."
                    //            and are handled by the dedicated node-invite subscriber; the
                    //            room discovery loop must not treat them as rooms.
                    // skip_node_invite_in_room_discovery:end
                    if room_id == "n" {
                        continue;
                    }
                    let is_internal_key = room_id.starts_with("__");
                    // selective_old_prefix_filter:start
                    //   purpose: the old-prefix drain filtered by the known-room set
                    //            (docs/selective-replication.md section 8.2, Q3): a sample
                    //            for a room this node holds no membership or invite in is
                    //            DROPPED, never stored, and never opens a sink — selectivity
                    //            applies at once even while the old prefix is still read.
                    //            The drop is logged so a misrouted prefix is visible.
                    //   input:  room_id resolved above; old_layout marks the prefix
                    //   output: none — drops continue past every sink and store below
                    //   sideEffects: increments old_samples; one log line per drop
                    // selective_old_prefix_filter:end
                    if !is_internal_key && !selective_in_set(&app, &room_id) {
                        // Wildcard discovery may surface a room this node should hold (e.g. an
                        // invite for a local user carrying a room_secret). Promote only on that
                        // explicit signal; pure wire discovery must not promote, or a node ends
                        // up holding rooms with no local users (isolation break).
                        let promoted = if crdt_key == Self::state_crdt_key() {
                            serde_json::from_slice::<StateCatchupMsg>(&bytes)
                                .ok()
                                .map(|msg| {
                                    msg.into_events().iter().any(|ev| {
                                        ev.event_type == "m.room.member"
                                            && ev.content.get("membership").and_then(|m| m.as_str()) == Some("invite")
                                            && is_local_user(&app, &ev.state_key)
                                            &&                                             ev.content.get("room_secret").and_then(|s| s.as_str())
                                                 .and_then(|sec_b64| {
                                                     use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
                                                     URL_SAFE_NO_PAD.decode(sec_b64).ok()
                                                 })
                                                .filter(|secret| secret.len() == 32)
                                                .map(|secret| {
                                                    selective_note_invite(
                                                        &app, &room_id, &secret, &ev.state_key,
                                                    )
                                                })
                                                .unwrap_or(false)
                                    })
                                })
                                .unwrap_or(false)
                        } else {
                            crate::substrate::matrix_events::delta_from_bytes(&bytes)
                                .map(|delta| {
                                    delta.pdus.iter().any(|pdu| {
                                        if pdu.kind != "m.room.member" || pdu.room_id != room_id { return false; }
                                        let Ok(content_val) = serde_json::from_slice::<serde_json::Value>(&pdu.content) else { return false; };
                                        if content_val.get("membership").and_then(|m| m.as_str()) != Some("invite") { return false; }
                                        let Some(invited_user) = content_val.get("state_key").and_then(|k| k.as_str()) else { return false; };
                                        if !is_local_user(&app, invited_user) { return false; }
                                          let Some(sec_b64) = content_val.get("room_secret").and_then(|s| s.as_str()) else { return false; };
                                          use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
                                          let Ok(secret) = URL_SAFE_NO_PAD.decode(sec_b64) else { return false; };
                                        if secret.len() != 32 { return false; }
                                        selective_note_invite(&app, &room_id, &secret, invited_user)
                                    })
                                })
                                .unwrap_or(false)
                        };
                        if !promoted && !selective_in_set(&app, &room_id) {
                            if old_layout {
                                let n = this
                                    .old_samples
                                    .load(std::sync::atomic::Ordering::Relaxed);
                                mrgd_core::wall_eprintln!(
                                    "[matrix-hs] selective old-prefix drop #{n}: outside the room set, not stored; key={full_key}"
                                );
                            }
                            continue;
                        }
                    }
                    // Observability: this sample is now being handed to the room's sink.
                    // The sink's own subscriber only logs when the sample rides that
                    // room's prefix, so a room whose traffic arrives on the other layout
                    // would otherwise read as receiving nothing — and "receives zero" is
                    // the isolation axis an isolation control has to be unable to fake.
                    // Out-of-set rooms never get here: the gate above drops them first.
                    if crate::substrate::observ::enabled() {
                        let id = crate::substrate::observ::content_id(&bytes);
                        let bucket = crate::substrate::observ::wall_unix_secs();
                        let stale: Vec<String> = recv_acc
                            .iter()
                            .filter(|(_, (b, _, _))| *b < bucket)
                            .map(|(k, _)| k.clone())
                            .collect();
                        for k in stale {
                            if let Some((_, n, ids)) = recv_acc.remove(&k) {
                                let n_str = n.to_string();
                                let ids_joined = ids.join(",");
                                crate::substrate::observ::emit(
                                    "crdt.recv",
                                    &[("crdt_key", &k), ("n", &n_str), ("ids", &ids_joined)],
                                );
                            }
                        }
                        let entry = recv_acc
                            .entry(crdt_key.to_string())
                            .or_insert_with(|| (bucket, 0, Vec::new()));
                        entry.1 += 1;
                        if !entry.2.contains(&id) {
                            entry.2.push(id);
                        }
                    }
                    // Lazily create the per-room sink, then hand it the sample we just
                    // took delivery of — its own subscriber was declared too late to see it.
                    match this.sink_for(&room_id).await {
                        Ok(sink) => sink.inject(crdt_key, bytes),
                        Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] discovery sink_for({room_id}): {e}"),
                    }
                }
            }
            // Flush any remaining coalesced discovery crdt.recv buckets on close.
            if crate::substrate::observ::enabled() {
                for (k, (_, n, ids)) in recv_acc.drain() {
                    let n_str = n.to_string();
                    let ids_joined = ids.join(",");
                    crate::substrate::observ::emit(
                        "crdt.recv",
                        &[("crdt_key", &k), ("n", &n_str), ("ids", &ids_joined)],
                    );
                }
            }
            // Subscriber closed (session dropped) — task exits cleanly.
        });
        if let Ok(mut slot) = self.discovery_task.lock() {
            *slot = Some(handle);
        }
        ready
    }

    // ClusterState::discovery_ready:start
    //   purpose: The DiscoveryReady of the discovery subscription started by
    //            start_discovery; one that never becomes ready if it was not started.
    // ClusterState::discovery_ready:end
    pub fn discovery_ready(&self) -> crate::catchup::DiscoveryReady {
        self.discovery
            .get()
            .cloned()
            .unwrap_or_else(crate::catchup::DiscoveryReady::never)
    }

    // ClusterState::list_room_ids:start
    //   purpose: Every room_id for which a per-room sink exists — including rooms this
    //            node learned about only through `start_discovery` and has no local
    //            entry for yet. `sync` unions this with the locally-known rooms so
    //            discovered rooms actually get drained.
    //   input:  none
    //   output: Vec<String>
    //   sideEffects: none
    // ClusterState::list_room_ids:end
    pub fn list_room_ids(&self) -> Vec<String> {
        let mut ids = match self.sinks.lock() {
            Ok(guard) => guard.keys().cloned().collect::<Vec<_>>(),
            Err(_) => Vec::new(),
        };
        if let Ok(guard) = self.sel_sinks.lock() {
            for id in guard.keys() {
                if !ids.contains(id) {
                    ids.push(id.clone());
                }
            }
        }
        ids
    }

    pub fn has_room_sink(&self, room_id: &str) -> bool {
        self.sinks
            .lock()
            .map(|g| g.contains_key(room_id))
            .unwrap_or(false)
            || self
                .sel_sinks
                .lock()
                .map(|g| g.contains_key(room_id))
                .unwrap_or(false)
    }

    // ClusterState::sink_for:start
    //   purpose: Return the ZenohCrdtSink for `room_id`, creating it lazily if absent.
    //            Creation clones the master session (cheap — Arc refcount bump),
    //            opens a Zenoh subscriber on `<key_prefix>/<room_id>/**`,
    //            and spawns a background task.  Subsequent calls return the cached sink.
    //   input:  room_id — string key identifying the room
    //   output: Result<Arc<ZenohCrdtSink>, String>
    //   sideEffects: may clone session, open a Zenoh subscriber, spawn a tokio task (first call)
    // ClusterState::sink_for:end
    pub async fn sink_for(&self, room_id: &str) -> Result<Arc<ZenohCrdtSink>, String> {
        // Fast path: sink already exists.
        {
            let guard = self.sinks.lock().map_err(|e| e.to_string())?;
            if let Some(sink) = guard.get(room_id) {
                return Ok(sink.clone());
            }
        }

        // Slow path: create a new sink for this room. The room id is encoded: a raw one
        // containing `#`, `?` or `*` makes the router reject the whole subscribe
        // expression, which is what broke initial /sync for every room on the node.
        let room_prefix = format!(
            "{}/{}",
            self.key_prefix,
            crate::substrate::keyexpr::encode_segment(room_id)
        );

        // Clone the session — cheap because zenoh::Session is Arc<SessionInner>.
        let session_clone = self.session.clone();

        let sink = ZenohCrdtSink::new(session_clone, &room_prefix)
            .await
            .map_err(|e| format!("ZenohCrdtSink for room {room_id}: {e}"))?;

        let sink = Arc::new(sink);
        {
            let mut guard = self.sinks.lock().map_err(|e| e.to_string())?;
            guard
                .entry(room_id.to_string())
                .or_insert_with(|| sink.clone());
            Ok(guard[room_id].clone())
        }
    }

    // ClusterState::crdt_key:start
    //   purpose: Return the CRDT routing key used inside each room's sink prefix.
    //            A single fixed key "events" routes all PDU deltas for a room.
    //            E3b: new-layout rooms also use "pdu" on <P>/r/<hash>/; this keeps
    //            the old name for the legacy per-room-id sink layout.
    //   input:  none
    //   output: &'static str "events"
    //   sideEffects: none
    // ClusterState::crdt_key:end
    pub fn crdt_key() -> &'static str {
        "events"
    }

    pub fn pdu_crdt_key() -> &'static str {
        "pdu"
    }

    pub fn catchup_crdt_key() -> &'static str {
        "catchup"
    }

    pub fn selective_room_prefix(&self, room_id: &str) -> Option<String> {
        let h = self.room_hash_for(room_id)?;
        Some(format!("{}/r/{}", self.key_prefix, h))
    }

    pub fn selective_pdu_key(&self, room_id: &str) -> Option<String> {
        Some(format!("{}/pdu", self.selective_room_prefix(room_id)?))
    }

    pub fn selective_catchup_key(&self, room_id: &str) -> Option<String> {
        Some(format!("{}/catchup", self.selective_room_prefix(room_id)?))
    }

    // ClusterState::state_crdt_key:start
    //   purpose: Return the CRDT routing key used inside each room's sink prefix for
    //            room STATE deltas (m.room.member, m.room.name, ...), separate from
    //            "events" (RoomLog/timeline PDUs) so state and timeline replication
    //            can be drained independently (see routes/room_state.rs
    //            publish_state_event / drain_cluster_state).
    //   input:  none
    //   output: &'static str "state"
    //   sideEffects: none
    // ClusterState::state_crdt_key:end
    pub fn state_crdt_key() -> &'static str {
        "state"
    }

    // ClusterState::room_from_key:start
    //   purpose: Pull the room_id out of a catch-up key "<prefix>/<room_id>/<leaf>".
    //            Used on both sides of catch-up: a queryable reads it to learn which
    //            room is being asked for, and a querier reads it off the REPLY key to
    //            learn which room a reply is about — which is how a node discovers
    //            rooms it had never heard of.
    //   input:  key — full key expression; prefix — the cluster key prefix;
    //           leaf — trailing segment, "history" or "state"
    //   output: Some(room_id) if the key has that exact shape, else None
    //   sideEffects: none
    // ClusterState::room_from_key:end
    pub fn room_from_key(key: &str, prefix: &str, leaf: &str) -> Option<String> {
        let seg = key
            .strip_prefix(prefix)?
            .strip_prefix('/')?
            .strip_suffix(leaf)?
            .strip_suffix('/')?;
        // A room_id is one key chunk; anything with a '/' is a different shape. The chunk
        // is percent-encoded on the wire (see substrate::keyexpr), so decode it here:
        // otherwise a room whose id needed encoding would never match its own entry.
        if seg.is_empty() || seg.contains('/') {
            None
        } else {
            Some(crate::substrate::keyexpr::decode_segment(seg))
        }
    }

    // ClusterState::rooms_for_query:start
    //   purpose: Decide which rooms to answer a catch-up query for. A wildcard room
    //            segment means "every room this node has"; a concrete room_id means
    //            just that one. Answering wildcards from live state — rather than
    //            declaring one queryable per room at startup — is what lets a peer
    //            recover a room that was created AFTER this node started.
    //   input:  query_key — the queried key expression; prefix, leaf — as above;
    //           local — room ids this node can actually answer for
    //   output: the subset of `local` to reply for, in the given order
    //   sideEffects: none
    // ClusterState::rooms_for_query:end
    pub fn rooms_for_query(
        query_key: &str,
        prefix: &str,
        leaf: &str,
        local: Vec<String>,
    ) -> Vec<String> {
        match Self::room_from_key(query_key, prefix, leaf) {
            // Concrete room asked for: answer only if we have it.
            Some(rid) if rid != "*" && rid != "**" => {
                local.into_iter().filter(|r| r == &rid).collect()
            }
            // Wildcard, or a key we cannot parse: answer for everything we have.
            // Being generous is safe — the reply key names the room, so a querier
            // can always tell what it received.
            _ => local,
        }
    }

    // ── Media ────────────────────────────────────────────────────────────────
    //
    // Media is pulled on demand, never gossiped. Blobs are megabytes; pushing
    // every upload to every node would flood the same Zenoh mesh that carries
    // room events, to replicate files most nodes will never be asked for. So a
    // node that is asked for media it does not have queries the mesh for it and
    // caches what comes back — the cost lands on the first reader, once.

    // ClusterState::media_key:start
    //   purpose: Key a media blob is served under: "<prefix>/media/<media_id>".
    //            The "media" segment keeps blobs out of the room key space, where
    //            "<prefix>/<room_id>/<leaf>" lives.
    //   input:  prefix — cluster key prefix; media_id
    //   output: the full key expression
    //   sideEffects: none
    // ClusterState::media_key:end
    pub fn media_key(prefix: &str, media_id: &str) -> String {
        format!("{prefix}/media/{media_id}")
    }

    // ClusterState::media_from_key:start
    //   purpose: Inverse of media_key — read the media_id out of a query or reply key.
    //   input:  key — full key expression; prefix — cluster key prefix
    //   output: Some(media_id) if the key has that exact shape, else None
    //   sideEffects: none
    // ClusterState::media_from_key:end
    pub fn media_from_key<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
        let id = key
            .strip_prefix(prefix)?
            .strip_prefix('/')?
            .strip_prefix("media")?
            .strip_prefix('/')?;
        if id.is_empty() || id.contains('/') {
            None
        } else {
            Some(id)
        }
    }

    // ClusterState::encode_media_reply:start
    //   purpose: Frame a media blob for the wire. Length-prefixed rather than JSON
    //            because the payload is raw bytes — base64 would inflate every
    //            transfer by a third for no benefit.
    //            Layout: u16be content_type len | content_type | u16be owner len |
    //            owner_node | blob (to end).
    //   input:  content_type; owner_node — the node that originally accepted the
    //           upload, carried so a cached copy does not claim local ownership;
    //           blob — raw bytes
    //   output: the framed payload
    //   sideEffects: none
    // ClusterState::encode_media_reply:end
    pub fn encode_media_reply(content_type: &str, owner_node: &str, blob: &[u8]) -> Vec<u8> {
        let ct = content_type.as_bytes();
        let ow = owner_node.as_bytes();
        // Truncation is not a risk worth branching on: both fields are a MIME type
        // and a server name, and u16 caps them at 64 KiB.
        let ct_len = ct.len().min(u16::MAX as usize);
        let ow_len = ow.len().min(u16::MAX as usize);
        let mut out = Vec::with_capacity(4 + ct_len + ow_len + blob.len());
        out.extend_from_slice(&(ct_len as u16).to_be_bytes());
        out.extend_from_slice(&ct[..ct_len]);
        out.extend_from_slice(&(ow_len as u16).to_be_bytes());
        out.extend_from_slice(&ow[..ow_len]);
        out.extend_from_slice(blob);
        out
    }

    // ClusterState::decode_media_reply:start
    //   purpose: Inverse of encode_media_reply. Rejects anything that does not parse
    //            exactly rather than guessing — this decodes bytes from the network.
    //   input:  bytes — a framed payload
    //   output: Some((content_type, owner_node, blob)) or None if malformed
    //   sideEffects: none
    // ClusterState::decode_media_reply:end
    pub fn decode_media_reply(bytes: &[u8]) -> Option<(String, String, Vec<u8>)> {
        let mut at = 0usize;
        let take_str = |buf: &[u8], at: &mut usize| -> Option<String> {
            if buf.len() < *at + 2 {
                return None;
            }
            let len = u16::from_be_bytes([buf[*at], buf[*at + 1]]) as usize;
            *at += 2;
            if buf.len() < *at + len {
                return None;
            }
            let s = std::str::from_utf8(&buf[*at..*at + len]).ok()?.to_string();
            *at += len;
            Some(s)
        };
        let content_type = take_str(bytes, &mut at)?;
        let owner_node = take_str(bytes, &mut at)?;
        Some((content_type, owner_node, bytes[at..].to_vec()))
    }

    // ClusterState::fetch_media:start
    //   purpose: Ask the mesh for a media blob this node does not have. The key is
    //            concrete, and a node that lacks the blob stays silent, so the only
    //            replies are from nodes that actually hold it — no owner-to-node
    //            mapping has to be gossiped to find it.
    //   input:  media_id; timeout — budget per receive; max_bytes — refuse a reply
    //           larger than this (a peer's payload is untrusted input)
    //   output: Some(MediaEntry) from the first reply that decodes, else None
    //   sideEffects: one Zenoh query; logs refusals and malformed replies
    // ClusterState::fetch_media:end
    pub async fn fetch_media(
        &self,
        media_id: &str,
        timeout: std::time::Duration,
        max_bytes: usize,
    ) -> Option<MediaEntry> {
        let key = Self::media_key(&self.key_prefix, media_id);
        let replies = match self.session.get(&key).timeout(timeout).await {
            Ok(r) => r,
            Err(e) => {
                mrgd_core::wall_eprintln!("[matrix-hs] media fetch: GET {key}: {e}");
                return None;
            }
        };
        while let Ok(Ok(reply)) = tokio::time::timeout(timeout, replies.recv_async()).await {
            let sample = match reply.result() {
                Ok(s) => s,
                Err(e) => {
                    mrgd_core::wall_eprintln!("[matrix-hs] media fetch {media_id}: reply error: {e}");
                    continue;
                }
            };
            let bytes = sample.payload().to_bytes();
            if bytes.is_empty() {
                continue;
            }
            if bytes.len() > max_bytes {
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] media fetch {media_id}: reply of {} bytes exceeds the \
                     {max_bytes}-byte cap — refused",
                    bytes.len()
                );
                continue;
            }
            match Self::decode_media_reply(&bytes) {
                Some((content_type, owner_node, blob)) => {
                    return Some(MediaEntry {
                        content_type,
                        bytes: Arc::new(blob),
                        owner_node,
                    });
                }
                None => mrgd_core::wall_eprintln!(
                    "[matrix-hs] media fetch {media_id}: malformed reply ({} bytes) — skipped",
                    bytes.len()
                ),
            }
        }
        None
    }

    // ── OTK claims (cross-node) ─────────────────────────────────────────────
    //
    // A device's one-time-keys are owned by whichever node its owner uploaded
    // them to (never replicated — device_otks is node-local, per the agent handoff record (kept private)).
    // Mirrors the media pattern exactly: a concrete key names the (user,
    // device, algorithm) being claimed; a node without a match for it stays
    // silent, so the only replies are from the one node that could ever have
    // an answer. Segments are base64url-encoded because a raw user_id's
    // leading '@' does not survive Zenoh key-expression matching intact.

    // ClusterState::claim_key:start
    //   purpose: Key an OTK claim is served under:
    //            "<prefix>/keys/claim/<b64 user_id>/<b64 device_id>/<b64 algorithm>".
    //            Each segment base64url-encoded (URL_SAFE_NO_PAD, same engine
    //            persist.rs already uses) — a raw user_id's '@'/':' does not
    //            survive Zenoh's key-expression grammar as a literal.
    //   input:  prefix — cluster key prefix; user_id, device_id, algorithm
    //   output: the full key expression
    //   sideEffects: none
    // ClusterState::claim_key:end
    pub fn claim_key(prefix: &str, user_id: &str, device_id: &str, algorithm: &str) -> String {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        format!(
            "{prefix}/keys/claim/{}/{}/{}",
            URL_SAFE_NO_PAD.encode(user_id),
            URL_SAFE_NO_PAD.encode(device_id),
            URL_SAFE_NO_PAD.encode(algorithm)
        )
    }

    // ClusterState::claim_from_key:start
    //   purpose: Inverse of claim_key — decode the (user_id, device_id, algorithm)
    //            out of a concrete query key. Malformed/undecodable segments
    //            yield None rather than a panic — this parses untrusted input
    //            off the wire.
    //   input:  key — full key expression; prefix — cluster key prefix
    //   output: Some((user_id, device_id, algorithm)) if the key has that exact
    //           shape and every segment decodes as UTF-8, else None
    //   sideEffects: none
    // ClusterState::claim_from_key:end
    pub fn claim_from_key(key: &str, prefix: &str) -> Option<(String, String, String)> {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        let rest = key
            .strip_prefix(prefix)?
            .strip_prefix('/')?
            .strip_prefix("keys")?
            .strip_prefix('/')?
            .strip_prefix("claim")?
            .strip_prefix('/')?;
        let mut parts = rest.split('/');
        let (u, d, a) = (parts.next()?, parts.next()?, parts.next()?);
        if parts.next().is_some() {
            return None; // extra segments — not a well-formed claim key
        }
        let decode = |seg: &str| -> Option<String> {
            String::from_utf8(URL_SAFE_NO_PAD.decode(seg).ok()?).ok()
        };
        Some((decode(u)?, decode(d)?, decode(a)?))
    }

    // ClusterState::encode_claim_reply / decode_claim_reply:start
    //   purpose: Frame a claimed OTK for the wire. JSON, not the media blob's
    //            binary framing — the payload here is a short key id plus a
    //            small JSON key object, the same scale as the state queryable's
    //            own JSON replies, not megabytes.
    //   input:  encode: key_id, key_value — the claimed "alg:key_id" -> key JSON;
    //           decode: bytes — a framed reply
    //   output: encode: the framed payload; decode: Some((key_id, key_value)) or
    //           None if malformed
    //   sideEffects: none
    // ClusterState::encode_claim_reply / decode_claim_reply:end
    pub fn encode_claim_reply(key_id: &str, key_value: &serde_json::Value) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({ "key_id": key_id, "key_value": key_value }))
            .unwrap_or_default()
    }

    pub fn decode_claim_reply(bytes: &[u8]) -> Option<(String, serde_json::Value)> {
        let parsed: serde_json::Value = serde_json::from_slice(bytes).ok()?;
        let key_id = parsed.get("key_id")?.as_str()?.to_string();
        let key_value = parsed.get("key_value")?.clone();
        Some((key_id, key_value))
    }

    // ClusterState::fetch_otk:start
    //   purpose: Ask the mesh for an OTK this node does not own. The key is
    //            concrete (a specific user/device/algorithm), and a node that
    //            does not own that device's keys stays silent, so the first
    //            (and only, since a key exists on at most one node and is
    //            popped atomically there) reply is authoritative.
    //   input:  user_id, device_id, algorithm; timeout — budget per receive
    //   output: Some((key_id, key_value)) from the owning node's reply, or
    //           None if no node has it, the reply was malformed, or the
    //           query itself failed
    //   sideEffects: one Zenoh query; logs failures/malformed replies
    // ClusterState::fetch_otk:end
    pub async fn fetch_otk(
        &self,
        user_id: &str,
        device_id: &str,
        algorithm: &str,
        timeout: std::time::Duration,
    ) -> Option<(String, serde_json::Value)> {
        let key = Self::claim_key(&self.key_prefix, user_id, device_id, algorithm);
        let replies = match self.session.get(&key).timeout(timeout).await {
            Ok(r) => r,
            Err(e) => {
                mrgd_core::wall_eprintln!("[matrix-hs] otk claim fetch: GET {key}: {e}");
                return None;
            }
        };
        while let Ok(Ok(reply)) = tokio::time::timeout(timeout, replies.recv_async()).await {
            let sample = match reply.result() {
                Ok(s) => s,
                Err(e) => {
                    mrgd_core::wall_eprintln!("[matrix-hs] otk claim fetch {user_id}/{device_id}: reply error: {e}");
                    continue;
                }
            };
            let bytes = sample.payload().to_bytes();
            if bytes.is_empty() {
                continue;
            }
            match Self::decode_claim_reply(&bytes) {
                Some(pair) => return Some(pair),
                None => mrgd_core::wall_eprintln!(
                    "[matrix-hs] otk claim fetch {user_id}/{device_id}: malformed reply \
                     ({} bytes) — skipped",
                    bytes.len()
                ),
            }
        }
        None
    }
}

// ── Node signing (P1.1 internal-task: wire node→node signing into the live cluster path) ──


// ── AppState ──────────────────────────────────────────────────────────────────

// AppState:start
//   purpose: Shared mutable state for all handlers.
//            rooms: per-room CRDT event log, keyed by room_id string (e.g. "!abc:localhost").
//            room_state: per-room state events (separate from RoomLog timeline).
//            aliases: #alias:server → room_id mapping.
//            alias_provisional: set of full aliases that were registered provisionally
//                   (barrier returned Provisional{fence} — coordinator unreachable, AP path).
//                   A provisional alias is locally valid but subject to reconcile() on heal.
//                   Heal-driven reconcile is NOT yet implemented (deferred — SPEC §8.6).
//            stream_pos: global monotonic counter for incremental sync pagination.
//            notify: Notify for long-poll wakeup on new events.
//            room_timeline: per-room (pos, event_json) list used for since-based sync.
//            server_name: Matrix server name (from env MATRIX_HS_SERVER_NAME, default "localhost").
//            public_base_url: optional public base URL override (from env MATRIX_HS_PUBLIC_BASEURL).
//            users: local user store — localpart → UserRecord (LOCAL uniqueness only;
//                   cluster-wide uniqueness requires a mrgd coordination barrier,
//                   see docs/specs/docs/DESIGN.md and AppState::register_user).
//            uia_sessions: set of active UIA session IDs (format "uia_<N>").
//            uia_seq: AtomicU64 counter used to mint UIA session IDs without Math/rand.
//            persist: PersistCtx — durable append-log journals; disabled when
//                   MATRIX_HS_DATA_DIR is unset (pure in-memory, all existing tests pass).
//            barrier_store: optional Arc<dyn ClaimStore + Send + Sync> for cluster-wide
//                   username AND alias uniqueness coordination.  None in single-node mode —
//                   the existing local-uniqueness path is used unchanged (all existing tests
//                   pass with None).  Injected via with_barrier_store() before wrapping
//                   in Arc, or populated in build_state's cluster branch.
//                   NOT feature-gated so it can be tested with MemClaimStore in the
//                   default build without enabling the cluster feature.
//            renamed: orig_localpart → new_full_user_id mapping.  Populated by
//                   apply_username_loss() when the ReconcileDriver loser handler fires.
//                   whoami and login resolve old tokens via this map so the client
//                   discovers its new identity on the next poll (no server-push).
//                   Node-local only — cross-node propagation is not implemented.
//            signer: this node's NodeSigner (node_id == server_name) — every locally
//                   created PDU is signed with it before insertion into a RoomLog
//                   (P1.1 internal-task).  key_store: TOFU grow-set of node_id → pubkey, seeded
//                   with signer's own pubkey; the verify path for network-received PDUs
//                   (routes/sync.rs drain, main.rs catch-up merge) uses this store.
//            Wrapped in Arc<Mutex<…>> so axum can clone Arc across tokio tasks.
//            cluster (optional, feature="cluster"): Zenoh-backed delta-sync layer.
//   input:  none (construct with AppState::new() or AppState::with_cluster())
//   output: AppState value (wrapped in Arc)
//   sideEffects: none
// AppState:end

// TurnConfig:start
//   purpose: Configuration for the VoIP TURN credential endpoint
//            (GET /_matrix/client/v3/voip/turnServer, see routes/voip.rs). Holds
//            the operator's TURN server URIs and the coturn `static-auth-secret`
//            used to mint short-lived (ephemeral) TURN credentials per the
//            standard TURN REST credential scheme (username = "<expiry>:<mxid>",
//            password = base64(HMAC-SHA1(secret, username))) — the same scheme
//            Synapse's turn_shared_secret uses, so it works against a stock
//            coturn configured with `use-auth-secret` + a matching
//            `static-auth-secret`. The homeserver never relays media; it only
//            hands the client these credentials so the client can reach the
//            (external) TURN server for NAT traversal.
//   input:  TurnConfig::from_env() reads MATRIX_HS_TURN_URIS (comma-separated),
//           MATRIX_HS_TURN_SHARED_SECRET, MATRIX_HS_TURN_TTL (seconds, default
//           86400). Returns None unless BOTH uris and secret are set — so an
//           unconfigured server keeps returning an empty {} turnServer response
//           (no VoIP), unchanged from the previous stub.
//   output: Option<TurnConfig>
//   sideEffects: reads environment variables (from_env only)
// TurnConfig:end
#[derive(Clone)]
pub struct TurnConfig {
    pub uris: Vec<String>,
    pub shared_secret: String,
    pub ttl_secs: u64,
}

impl TurnConfig {
    pub fn from_env() -> Option<TurnConfig> {
        let uris: Vec<String> = std::env::var("MATRIX_HS_TURN_URIS")
            .ok()?
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        let shared_secret = std::env::var("MATRIX_HS_TURN_SHARED_SECRET").ok()?;
        if uris.is_empty() || shared_secret.is_empty() {
            return None;
        }
        let ttl_secs = std::env::var("MATRIX_HS_TURN_TTL")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(86_400);
        Some(TurnConfig {
            uris,
            shared_secret,
            ttl_secs,
        })
    }
}

// E2ee:start
//   purpose: E2EE key management + durability, grouped into one sub-struct so
//            every field a fresh feature adds to "encryption" lands here, not
//            as another flat AppState field. All node-local / single-node-
//            correct (see each field's own doc comment for the specific
//            cross-node deferral it inherits from — device_otks/device_keys
//            OWNERSHIP-PARTITION, room_key_*/cross_signing_*/cross_signatures
//            not cluster-replicated).
//   input:  Default::default() — every field starts empty
//   output: E2ee value, held as AppState.e2ee
//   sideEffects: none (plain data holder — no impl block)
// E2ee:end
#[derive(Default)]
pub struct E2ee {
    /// Per-device one-time keys: (user_id, device_id) → HashMap<"alg:key_id", key JSON>.
    /// OWNERSHIP-PARTITION: keys are owned by the node they were uploaded to.
    /// Claim (keys/claim) pops one matching key atomically — never returned twice
    /// = exactly-once barrier. DEFERRED: cross-node owner-routing via Zenoh queryable
    /// (see routes/keys.rs).
    pub device_otks: Mutex<HashMap<(String, String), HashMap<String, serde_json::Value>>>,

    /// Per-device device_keys JSON blob uploaded via keys/upload (for keys/query).
    /// (user_id, device_id) → device_keys JSON value.
    pub device_keys: Mutex<HashMap<(String, String), serde_json::Value>>,

    /// Cross-signing keys (cross-signing feature): user_id -> CrossSigningKeys.
    /// SINGLE-NODE / NODE-LOCAL ONLY — mirrors device_keys/device_otks above.
    pub cross_signing_keys: Mutex<HashMap<String, CrossSigningKeys>>,

    /// Cross-signature blobs uploaded via POST /keys/signatures/upload, stored
    /// opaquely and keyed by (uploader_user_id, target_key_or_device_id) -> the
    /// raw JSON blob. Not merged into device_keys/cross_signing_keys — see
    /// routes/keys.rs post_signatures_upload doc comment. Node-local only.
    pub cross_signatures: Mutex<HashMap<(String, String), Value>>,

    /// E2EE key backup (/room_keys) — per-(user_id, version) backup metadata.
    /// version strings are minted by room_key_backup_seq (monotonically
    /// increasing per user, never reused even after delete). Persisted when
    /// MATRIX_HS_DATA_DIR is set via persist_room_key_version_op /
    /// replay_room_key_versions. Node-local: cross-node replication would
    /// require routing writes to whichever node the user is currently talking
    /// to (same shape of problem as the OTK OWNERSHIP-PARTITION deferral) —
    /// NOT implemented; single-node-correct only.
    pub room_key_versions: Mutex<HashMap<(String, String), RoomKeyBackupVersion>>,

    /// Per-user monotonic counter for minting the next backup version number
    /// ("1", "2", ...). Never decreases, never reuses a number after a delete.
    pub room_key_backup_seq: Mutex<HashMap<String, u64>>,

    /// Per-user "current" backup version — the version GET .../room_keys/version
    /// (no version in the path) resolves to. Cleared if that same version is
    /// later deleted (a deleted version is never silently re-adopted as current).
    pub room_key_current_version: Mutex<HashMap<String, String>>,

    /// Stored encrypted session-key backups: (user_id, version) -> room_id ->
    /// session_id -> KeyBackupData JSON blob (opaque per Matrix spec). Persisted
    /// via persist_room_key_data_op / replay when MATRIX_HS_DATA_DIR is set.
    pub room_key_data: Mutex<RoomKeyDataMap>,

    /// E2EE device-list change tracking: user_id → the stream_pos at which that
    /// user's device list most recently changed (keys/upload with device_keys
    /// present, register, or deactivate). Drawn from the SAME global stream_pos
    /// counter as room sync / to-device, so one since-token space covers all
    /// three — see mark_device_list_changed and device_list_changes_since.
    /// Node-local; cross-node reach is via gossip (see
    /// routes/keys.rs::gossip_device_list_change / drain_device_list_gossip).
    pub device_list_changes: Mutex<HashMap<String, u64>>,
}

// ToDevice:start
//   purpose: The sendToDevice relay's per-target-device queue + cross-node
//            gossip dedup, grouped together since they're always touched as a
//            pair (enqueue_to_device writes both; drain_to_device reads the
//            queue).
//   input:  Default::default()
//   output: ToDevice value, held as AppState.to_device
//   sideEffects: none (plain data holder)
// ToDevice:end

/// Cap on the per-device delivered-msg_id redrain guard (see
/// ToDevice::to_device_delivered_ids). 128 covers the realistic Zenoh
/// at-least-once redelivery window and the sending node's own gossip loop-back
/// with wide margin, while bounding guard memory at (#devices × 128) msg_ids
/// regardless of traffic volume.
const TO_DEVICE_DELIVERED_GUARD: usize = 128;

#[derive(Default)]
pub struct ToDevice {
    /// Per-target-device to-device message queue. Keyed by (target_user_id,
    /// target_device_id) → Vec<(stream_pos, event_json)> where event_json =
    /// {"sender", "type", "content"}. stream_pos is drawn from the SAME global
    /// counter used for room sync (AppState.stream_pos) — the position is used
    /// for FIFO order and for acknowledging (see drain_to_device).
    /// Delivery: enqueue_to_device() appends here; sync.rs/sliding_sync.rs call
    /// drain_to_device() on every GET, which returns the pending events and drops
    /// those the client's token acknowledges.
    pub to_device_queue: Mutex<ToDeviceQueue>,

    /// Dedup set of to-device msg_ids ALREADY ENQUEUED but NOT YET DELIVERED —
    /// an in-flight index, not a grow-only history. A to-device message sent on
    /// one node is (a) enqueued directly AND (b) broadcast via Zenoh gossip, so
    /// a node may see the same message twice — this set makes
    /// enqueue_to_device() a no-op on replay while the message is still pending.
    /// CRITICAL CHANGE (task/td-seen-watermark): entries are now EVICTED when
    /// drain_to_device actually hands the message to the device (moved into
    /// to_device_delivered_ids). Before this change the set grew ∝ traffic and
    /// never drained (718 entries after 720 messages in the #163 leak survey) —
    /// it doubled as an unbounded delivered-history. The delivered-history role
    /// is now played by the bounded per-device ring `to_device_delivered_ids`.
    pub to_device_seen: Mutex<HashSet<String>>,

    /// Bounded per-device ring of the LAST N msg_ids actually DELIVERED to that
    /// device — the redrain guard. Its only job is the red line of this change:
    /// dedup must survive long enough that a gossip redrain of an already
    /// delivered message cannot re-enqueue it (which would re-deliver it on the
    /// next /sync — "вечная пере-доставка"). A per-device WATERMARK (highest
    /// delivered stream_pos) cannot replace the msg_id here: a gossip sample
    /// carries the ORIGIN node's stream_pos, which is drawn from a different
    /// counter than this node's `delivered` watermark — comparing them is
    /// exactly the room-key-loss bug (a foreign pos below the local cursor
    /// would be silently dropped). So the guard keys on msg_id (the id that
    /// actually travels in the gossip payload) but is bounded to
    /// `TO_DEVICE_DELIVERED_GUARD` entries per device, evicting oldest-first.
    /// That caps memory at (#devices × guard), independent of traffic, while
    /// covering the realistic redrain window (Zenoh at-least-once redelivery
    /// and the sending node's own loop-back, both well inside N recent sends).
    pub to_device_delivered_ids: Mutex<HashMap<(String, String), VecDeque<String>>>,
}

/// The account data type a client sets with /read_markers only.
pub const FULLY_READ: &str = "m.fully_read";
/// The longest a user is seen typing after one request, ms.
pub const TYPING_MAX_MS: u64 = 120_000;

// Ephemeral:start
//   purpose: Ephemeral EDUs (typing / receipts / read markers) — transient,
//            never persisted to disk, always cluster-gossiped where noted.
//            Grouped together since routes/ephemeral.rs and the sync/
//            sliding_sync ephemeral-block builders always touch several of
//            these fields in the same call.
//   input:  Default::default()
//   output: Ephemeral value, held as AppState.ephemeral
//   sideEffects: none (plain data holder)
// Ephemeral:end
#[derive(Default)]
pub struct Ephemeral {
    /// room_id -> user_id -> expiry stream_pos-ish timestamp for LOCALLY-set
    /// typing indicators. See the design note above AppState::set_typing for
    /// the full lazy-expiry contract.
    pub typing: Mutex<HashMap<String, HashMap<String, u64>>>,
    /// room_id -> node_id -> (user_id -> expiry) — the last full typing
    /// snapshot published by EACH remote node (cluster feature).
    pub typing_remote: Mutex<TypingRemoteMap>,
    /// room_id -> user_id -> (receipt_type, event_id, ts) — last-writer-wins by
    /// timestamp so local and cluster-drained writes merge safely.
    pub receipts: Mutex<ReceiptsMap>,
    /// (room_id, user_id) -> event_id for the m.fully_read marker. Node-local
    /// only — NOT cluster-replicated.
    pub fully_read: Mutex<HashMap<(String, String), String>>,
}

// MediaStore:start
//   purpose: The media repository's in-memory blob index. Its own sub-struct
//            mainly for naming symmetry with the other feature groups — media
//            has just one field today, but this is where a future addition
//            (e.g. a thumbnail cache) would land.
//   input:  Default::default()
//   output: MediaStore value, held as AppState.media.media
//   sideEffects: none (plain data holder)
// MediaStore:end
#[derive(Default)]
pub struct MediaStore {
    /// media_id -> MediaEntry. In-memory index/cache, always populated
    /// regardless of persistence mode; see MediaEntry doc comment and
    /// routes/media.rs. A media_id uploaded on node A is stored ONLY in node
    /// A's copy of this map — cross-node fetch is a documented, tested,
    /// deferred seam (see routes/media.rs module header).
    pub media: Mutex<HashMap<String, MediaEntry>>,
}

// PushState:start
//   purpose: Registered push-notification pushers. Named PushState (not Push)
//            to avoid reading oddly at call sites (state.push.pushers).
//   input:  Default::default()
//   output: PushState value, held as AppState.push
//   sideEffects: none (plain data holder)
// PushState:end
#[derive(Default)]
pub struct PushState {
    /// (user_id, app_id, pushkey) -> PusherRecord. Populated/updated by POST
    /// /pushers/set (kind:null deletes the entry); read by GET /pushers and by
    /// routes/push.rs::dispatch_push to decide who/where to POST message
    /// notifications. Node-local only — NOT persisted, NOT cluster-replicated.
    pub pushers: Mutex<HashMap<(String, String, String), PusherRecord>>,
    /// Gateways that may be at a private address, when set here instead of
    /// MATRIX_HS_PUSH_ALLOW_HOSTS.
    pub allow_hosts: Mutex<Option<Vec<String>>>,
}

// AccountData:start
//   purpose: Account data + room tags (routes/account_data.rs) — client
//            settings storage, grouped since all three maps share the same
//            node-local, non-persisted, non-replicated posture and are always
//            read together when building a /sync response's account_data
//            blocks.
//   input:  Default::default()
//   output: AccountData value, held as AppState.account_data
//   sideEffects: none (plain data holder)
// AccountData:end
#[derive(Default)]
pub struct AccountData {
    /// Global per-user account data: user_id -> event_type -> opaque JSON
    /// content. Set via PUT /user/{userId}/account_data/{type}; surfaced in
    /// /sync's top-level account_data.events.
    pub account_data_global: Mutex<HashMap<String, HashMap<String, Value>>>,
    /// Per-room per-user account data: user_id -> room_id -> event_type ->
    /// opaque JSON content. Surfaced in each joined room's account_data.events.
    pub account_data_room: Mutex<AccountDataRoomMap>,
    /// Room tags (m.tag): user_id -> room_id -> tag -> opaque JSON content
    /// (typically {"order": <f64>}). Surfaced as a synthetic "m.tag"
    /// account_data event in that room's account_data.events block.
    pub room_tags: Mutex<AccountDataRoomMap>,
    /// Client event reports (POST /rooms/{roomId}/report/{eventId}), node-local
    /// moderation queue: room_id -> report objects {reporter, event_id, reason,
    /// score, ts}. Reason/score text lives ONLY here, never in a server log line;
    /// the operator reads the queue via the moderator account_data_global inbox
    /// (m.room_reports) with the moderator account's own token.
    pub room_reports: Mutex<HashMap<String, Vec<Value>>>,
}

// AppServiceConfigType:start
//   purpose: Application-service identity for the agent socket. `token` is the
//            shared secret presented as a Bearer on AS calls (constant-time
//            compared); `prefix` is the exclusive localpart namespace this AS
//            owns — it may create and mint tokens ONLY for localparts starting
//            with the prefix, and nothing else (UIA registration, password
//            login) is granted by it.
//   input:   constructed from env or tests
//   output:  none (data)
//   sideEffects: none
// AppServiceConfigType:end
#[derive(Clone, Debug)]
pub struct AppServiceConfig {
    pub token: String,
    pub prefix: String,
}

impl AppServiceConfig {
    // AppServiceConfig::from_env:start
    //   purpose: Read MATRIX_HS_AS_TOKEN + MATRIX_HS_AS_PREFIX. Token without
    //            prefix → prefix defaults to "as_" (documented); prefix
    //            without token → ignored (no AS). One env pair, one service —
    //            the single-tenant shape Case 2 actually needs; plural AS
    //            support is not built until a second consumer asks.
    //   input:  process env
    //   output: Option<AppServiceConfig>
    //   sideEffects: none
    // AppServiceConfig::from_env:end
    pub fn from_env() -> Option<Self> {
        let token = std::env::var("MATRIX_HS_AS_TOKEN").ok()?;
        if token.trim().is_empty() {
            return None;
        }
        let prefix = std::env::var("MATRIX_HS_AS_PREFIX")
            .ok()
            .filter(|p| !p.trim().is_empty())
            .unwrap_or_else(|| "as_".to_string());
        Some(Self { token, prefix })
    }

    // AppServiceConfig::owns_localpart:start
    //   purpose: Namespace check — is this localpart inside the AS's exclusive
    //            prefix? The empty prefix owns nothing (defensive; from_env
    //            never produces one).
    //   input:  localpart (bare, no @ or :; localpart() normalises callers)
    //   output: bool
    //   sideEffects: none
    // AppServiceConfig::owns_localpart:end
    pub fn owns_localpart(&self, localpart: &str) -> bool {
        !self.prefix.is_empty() && localpart.starts_with(&self.prefix)
    }
}

pub struct AppState {
    /// Per-room CRDT event log.
    pub rooms: Mutex<HashMap<String, RoomLog>>,

    /// Per-room state events (m.room.create, m.room.member, etc.).
    /// Separate from RoomLog timeline — these go in state.events in sync, not timeline.events.
    pub room_state: Mutex<HashMap<String, Vec<StateEvent>>>,

    /// Per-room replication secret (E3b selective replication, D-key/Q6).
    /// room_id -> 32-byte secret. Generated at room creation, carried in invites,
    /// persisted with membership. Nodes without membership do not have it.
    pub room_secrets: Mutex<HashMap<String, Vec<u8>>>,

    /// Pending invites for local users: room_id -> PendingInvite. Persisted so a
    /// restart resubscribes before the first catch-up pass.
    pub pending_invites: Mutex<HashMap<String, PendingInvite>>,

    /// Room alias → room_id mapping. "#name:server" → "!id:server"
    pub aliases: Mutex<HashMap<String, String>>,

    /// Full aliases registered provisionally (barrier returned Provisional{fence}).
    /// Locally valid but subject to reconcile() on partition heal.
    /// Heal-driven reconcile is NOT yet implemented (deferred — SPEC §8.6).
    pub alias_provisional: Mutex<HashSet<String>>,

    /// Global monotonic stream position counter for incremental sync (s<N> tokens).
    pub stream_pos: Arc<AtomicU64>,

    /// What keeps a position valid across a restart, see stream_log.
    pub stream: crate::stream_log::StreamLog,
    pub account_journal: crate::account_journal::AccountJournal,
    /// Where in the stream typing, receipts and settings last changed.
    pub changes: crate::changes::Changes,
    /// Called where two replication passes can cross: "snapshot" (a pass has
    /// noted what the room held) and "append" (before it writes the timeline).
    /// Set by tests to make them cross; unset otherwise.
    pub merge_hook: std::sync::OnceLock<Box<dyn Fn(&str) + Send + Sync>>,
    /// One per room, held while a change of it is judged and applied, see authority.
    pub room_gates: Mutex<HashMap<String, Arc<Mutex<()>>>>,

    /// Hybrid logical clock, in milliseconds, used as `origin_server_ts` for state
    /// events and therefore as the LWW ordering key. Seeded from the wall clock and
    /// pushed past anything seen from a peer, so ordering is causally coupled across
    /// nodes instead of depending on whose clock is fastest.
    pub hlc: Arc<AtomicU64>,

    /// Wakeup for long-poll /sync
    pub notify: Arc<tokio::sync::Notify>,

    /// Per-room timeline entries: (stream_pos, client_event_json).
    /// Message events and state events both land here so since-based sync works.
    /// Bounded by `timeline_max_events` (0 = unlimited); trimmed oldest-first
    /// via AppState::append_room_timeline so steady-state memory is capped.
    pub room_timeline: Mutex<HashMap<String, RoomTimeline>>,

    /// Retention cap for each room's timeline (Phase 1 GC). 0 = unlimited
    /// (preserves the original append-only behaviour and all existing tests).
    /// When > 0, append_room_timeline trims the oldest entries per room to
    /// this size, and classic /sync signals `limited:true` + `prev_batch` so
    /// clients can backfill the dropped tail via /rooms/{id}/messages.
    pub timeline_max_events: usize,

    /// GC cap on the RoomLog itself — the CRDT set, not the read projection.
    /// 0 = unlimited (explicit opt-out); default from env is 10_000 so public
    /// installs are bounded. When exceeded, AppState::collect_room_log raises
    /// the log's depth watermark, which both drops the old events here and stops
    /// peers putting them back.
    /// This is the bound that actually matters: `timeline_max_events` caps what
    /// /sync can see, while the RoomLog is what grows forever underneath it.
    pub roomlog_max_events: usize,

    /// RAM window for the RoomLog CRDT set (reversible trim, NOT GC).
    /// 0 = as now (whole RoomLog resident in RAM). When > 0, only the newest N
    /// PDUs of a room stay resident; older PDUs remain on disk (journal/pdumeta)
    /// and are read back from disk on demand. Does NOT raise collected_depth and
    /// does NOT delete anything on disk — the CRDT set is logically complete there.
    pub roomlog_ram_window: usize,

    /// Redaction records, keyed by the REDACTED (target) event_id → the full
    /// client-event JSON of the m.room.redaction event that redacted it.
    /// NOT persisted as its own file: rebuilt on replay from the redaction events
    /// in the room journals, and populated on every replication path too — see
    /// routes/redact.rs's module header for the full list of writers.
    /// Populated by routes/redact.rs::put_redact_event. Consulted at read time
    /// by AppState::apply_redaction — every place that serves a timeline event
    /// (classic /sync build_join_rooms, /rooms/{id}/messages, sliding-sync
    /// build_rooms) masks content to {} and adds unsigned.redacted_because for
    /// any event_id present here. The underlying room_timeline entry is left
    /// UNTOUCHED (masking is read-side only) — this keeps redaction idempotent
    /// and avoids racing writers that already hold a room_timeline lock.
    /// Bounded by `redactions_max_entries` (0 = unlimited); when the cap is
    /// exceeded, mark_redacted evicts excess entries. Eviction is safe because
    /// the map is rebuilt on replay from the room journals — evicted entries
    /// are restored on restart, so this is a memory bound, not a correctness bound.
    pub redactions: Mutex<HashMap<(String, String), Value>>,
    /// GC cap for AppState.redactions — the in-memory redaction record map
    /// (event_id → redaction event JSON). 0 (default) = unlimited. When > 0,
    /// mark_redacted evicts excess entries when the map grows past it. This
    /// closes leak candidate #3 (redactions map grows unbounded per distinct
    /// redacted event) without changing the read-side masking contract.
    pub redactions_max_entries: usize,

    /// Matrix server name (e.g. "localhost").
    pub server_name: String,

    /// Optional public base URL override (e.g. "https://matrix.example.com").
    pub public_base_url: Option<String>,

    /// Registered users: localpart → UserRecord.
    /// LOCAL uniqueness only — see register_user() for the cross-node barrier note.
    pub users: Mutex<HashMap<String, UserRecord>>,

    /// Active UIA session IDs issued by POST /register (first-call 401 challenge).
    pub uia_sessions: Mutex<HashSet<String>>,

    /// Active device IDs per user (user_id -> set). Used by GET/DELETE devices.
    pub devices: Mutex<HashMap<String, HashSet<String>>>,

    /// Device IDs whose tokens must be rejected after deletion.
    pub revoked_devices: Mutex<HashSet<(String, String)>>,

    /// Last successful-authentication time per device ((user_id, device_id) -> unix ms).
    /// Presence/cache data for GET /devices last_seen_ts; in-memory only, not security state.
    pub device_seen: Mutex<HashMap<(String, String), u64>>,

    /// Monotonic counter for minting UIA session IDs ("uia_<N>").
    pub uia_seq: AtomicU64,

    /// Durable persistence context.
    /// When MATRIX_HS_DATA_DIR is set: writes append-only journals + enables replay.
    /// When unset: all persist_* calls are no-ops (pure in-memory, existing tests unchanged).
    pub persist: PersistCtx,

    /// Optional barrier store for cluster-wide username and alias uniqueness coordination.
    /// None → single-node mode: local HashMap uniqueness only (all existing tests pass).
    /// Some(store) → registration + createRoom call crate::substrate::barrier::claim() BEFORE
    /// local insert.  NOT feature-gated: testable with MemClaimStore in the default build.
    /// Set via AppState::with_barrier_store() or injected in cluster startup (main.rs).
    pub barrier_store: Option<Arc<dyn ClaimStore + Send + Sync>>,

    /// Some(gate) on a cluster node with a configured peer: grow-set writes
    /// (register, room alias claim) answer 503 until the first catch-up with the
    /// peer, including its claims, has completed or the gate deadline passed.
    /// None (single node, tests) -> no gate. See startup_gate.rs.
    pub startup_gate: Option<Arc<crate::startup_gate::StartupGate>>,

    /// Username rename map: orig_localpart → new full user_id "@<new>:<server>".
    /// Populated by apply_username_loss() when the ReconcileDriver elects this node's
    /// account as the loser.  whoami and login consult this map to return the new
    /// identity for old tokens (tok_<orig_localpart>).
    /// Node-local: cross-node propagation of the renamed map is not implemented here.
    pub renamed: Mutex<HashMap<String, String>>,

    /// E2EE key management + durability — see the E2ee struct doc comment.
    pub e2ee: E2ee,

    /// sendToDevice relay queue + gossip dedup — see the ToDevice struct doc comment.
    pub to_device: ToDevice,

    /// Client transaction ids of sent events (state/sent_txns.rs).
    pub sent: sent_txns::SentTxns,

    /// HMAC-SHA256 signing key for access tokens.
    /// Injected at construction from MATRIX_HS_TOKEN_SECRET env or via
    /// AppState::with_token_secret() (for tests).  Falls back to the process-global
    /// ephemeral key if neither is set (dev-only, tokens don't survive restart).
    pub token_secret: Vec<u8>,

    /// Optional shared secret gating self-registration (internal-task: close open registration
    /// on publicly reachable nodes). None (default) preserves existing open-registration
    /// behaviour — all pre-existing tests and deployments are unaffected.
    /// When Some(secret): every POST /register call must include a matching
    /// `registration_secret` field in its JSON body, compared in constant time; a
    /// missing/wrong secret → 403 M_FORBIDDEN before any UIA session is issued.
    /// Set via MATRIX_HS_REGISTRATION_SHARED_SECRET env, or injected directly with
    /// AppState::with_registration_shared_secret() (tests — avoids the env-var race
    /// a global process env would create across parallel `cargo test` threads).
    pub registration_shared_secret: Option<String>,

    // registration_gate_field:start
    //   purpose: Which self-registration policy POST /register and
    //            GET /register/available enforce — see `RegistrationGate`.
    //            A cluster node (`with_cluster`) is closed without a token file unless its
    //            ClusterConfig says otherwise. The single-node constructors are Open
    //            without one (library and test use); the server binary closes them via
    //            `RegistrationGate::for_server`.
    //   input:   none (data)
    //   output:  none (data)
    //   sideEffects: none
    // registration_gate_field:end
    pub registration_gate: RegistrationGate,

    // registration_token_lock_field:start
    //   purpose: Serialises verify+consume of the registration token file so two
    //            concurrent registrations with the same one-time token cannot both
    //            pass: the loser reads the truncated file and fails closed.
    //   input:   none (data)
    //   output:  none (data)
    //   sideEffects: none
    // registration_token_lock_field:end
    pub registration_token_lock: Mutex<()>,

    // appservice:start
    //   purpose: Optional application-service configuration — the agent socket
    //            (ROADMAP Phase 3 item 3, AGENT-USE-CASES Case 2). When set,
    //            a holder of `token` can register users under `prefix` with NO
    //            UIA (POST /register with an AS bearer) and mint per-device
    //            tokens for them with NO password (POST /login type
    //            m.login.application_service). That is the "one MXID per
    //            tenant, workers as devices" shape: a fleet worker is just a
    //            login with its own device_id; a worker dying is it stopping
    //            syncing — nothing to clean up.
    //   input:   env MATRIX_HS_AS_TOKEN + MATRIX_HS_AS_PREFIX (or with_appservice in tests)
    //   output:  none (data)
    //   sideEffects: none
    // appservice:end
    // appservice_config / with_appservice wrap this in interior mutability so a
    // test can inject a config after a cluster sink task has already cloned the
    // Arc (refcount > 1): the write goes through &self, no Arc::get_mut, no
    // process-global slot (a global races across parallel cargo-test threads).
    pub appservice: RwLock<Option<AppServiceConfig>>,

    /// VoIP TURN configuration (see TurnConfig). None → GET /voip/turnServer
    /// returns an empty {} (no VoIP), unchanged from the pre-existing stub.
    /// Some → the endpoint mints ephemeral TURN credentials. Set from env at
    /// construction (TurnConfig::from_env), or injected in tests via
    /// AppState::with_turn_config (avoids the process-env race across parallel
    /// test threads, same rationale as registration_shared_secret above).
    pub turn: Option<TurnConfig>,

    /// Deactivated users: set of localparts that have been deactivated.
    /// Deactivated accounts are removed from users but remembered here so
    /// login/registration can return appropriate errors if needed in future.
    /// Currently, once removed from users, login fails with M_FORBIDDEN and
    /// re-registration succeeds (slot freed).
    pub deactivated: Mutex<std::collections::HashSet<String>>,

    /// This node's ed25519 signing key (node_id == server_name).  Every locally-created
    /// PDU is signed with this before being added to a RoomLog (see routes/send.rs) —
    /// P1.1 internal-task: closes the self-asserted-sender / node→node forgery gap.
    pub signer: Arc<NodeSigner>,

    /// TOFU grow-set of node_id → ed25519 pubkey.  Pre-seeded with this node's own
    /// pubkey at construction.  Cluster mode additionally grows this via peer key
    /// announcements (see main.rs) — TOFU key distribution is NOT sound until the mesh
    /// itself is authenticated (see internal-task); the sender-binding check in
    /// Pdu::verify_sig limits the blast radius of a race-claimed node_id in the
    /// meantime (a claimed key can only forge senders on ITS OWN claimed node_id
    /// namespace, not arbitrary domains).
    pub key_store: Arc<NodeKeyStore>,

    /// Zenoh cluster layer — None in default (single-node) mode.
    ///
    /// `Arc` because `ClusterState::start_discovery` spawns a background task that
    /// must keep the state alive independently of this `AppState`.
    #[cfg(feature = "cluster")]
    pub cluster: Option<Arc<ClusterState>>,

    /// Ephemeral EDUs (typing / receipts / read markers) — see the Ephemeral
    /// struct doc comment.
    pub ephemeral: Ephemeral,

    /// Media repository — see the MediaStore struct doc comment.
    pub media: MediaStore,

    /// Registered pushers (push notifications feature) — see the PushState
    /// struct doc comment.
    pub push: PushState,

    /// Account data + room tags — see the AccountData struct doc comment.
    pub account_data: AccountData,

    /// DC++-style Lua scripting engine (hook surface: on_room_visible, ...).
    /// Default is empty (no hooks → fully spec-compliant). Populated at startup
    /// from MATRIX_HS_SCRIPTS_DIR by main.rs; hot-reloadable via load_dir.
    pub scripting: runtime::scripting::Scripting,
    /// Hub mirror root (MATRIX_HS_HUBD_HUB_DIR) read by GET /_mrgd/hub_state:
    /// the same directory the hubd bridge reads. None = the endpoint answers
    /// with the empty state. Set explicitly by tests; default reads the env.
    pub hub_dir: Mutex<Option<PathBuf>>,

    /// Who may use /_mrgd/*, when set here instead of the environment.
    pub hub_operators: Mutex<Option<Vec<String>>>,

    /// The one replication handle for `hub_dir`, shared by the node's
    /// background sync loop and the client-facing /_mrgd/hub_sync surface:
    /// an in-flight sync started by either is visible to both. Created on
    /// first use (AppState::hub_sync), dropped when the directory changes.
    pub hub_sync: Mutex<Option<Arc<runtime::hub_sync::HubSync>>>,

}

// timeline_max_events_from_env:start
//   purpose: Read the Phase 1 GC retention cap from MATRIX_HS_TIMELINE_MAX_EVENTS.
//            0 (the default when unset/unparseable) means unlimited, preserving the
//            original append-only behaviour. Shared by EVERY constructor, including
//            with_server_name: a constructor that hardcoded 0 here would silently
//            remove the only bound there is between a deployment and unbounded
//            growth, and the bound is invisible in the process once it is gone.
//   input:  none
//   output: usize
//   sideEffects: reads an environment variable
// timeline_max_events_from_env:end
fn timeline_max_events_from_env() -> usize {
    std::env::var("MATRIX_HS_TIMELINE_MAX_EVENTS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

// hub_dir_from_env:start
//   purpose: Read MATRIX_HS_HUBD_HUB_DIR from the process environment and resolve
//            the hub mirror root the node was configured with: the same directory
//            the bridge reads. None when unset/blank. The raw value is parsed by
//            hub_dir_from_var so the mapping is unit-testable without mutating the
//            process-global environment in a parallel test binary.
//   input:  none
//   output: Option<PathBuf>
//   sideEffects: reads an environment variable
// hub_dir_from_env:end
fn hub_dir_from_env() -> Option<PathBuf> {
    hub_dir_from_var(std::env::var("MATRIX_HS_HUBD_HUB_DIR").ok())
}

// hub_dir_from_var:start
//   purpose: Map the raw MATRIX_HS_HUBD_HUB_DIR value to a hub mirror root: a
//            trimmed non-empty string becomes a PathBuf; unset, empty or
//            whitespace-only becomes None. Pure (no environment read) so parallel
//            tests cover the mapping without set_var/remove_var leaking into other
//            state constructors in the same test process.
//   input:  raw environment value (None when the variable is unset)
//   output: Option<PathBuf>
//   sideEffects: none
// hub_dir_from_var:end
fn hub_dir_from_var(raw: Option<String>) -> Option<PathBuf> {
    raw.map(|dir| dir.trim().to_string())
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
}


// RegistrationGate:start
//   purpose: Which self-registration policy POST /register and GET /register/available
//            enforce. Open: legacy m.login.dummy UIA (library/test default — every
//            pre-existing test keeps registering without touching the process env).
//            Closed: every self-registration call returns 403 M_FORBIDDEN, no UIA
//            challenge is ever issued. TokenFile: one-time registration token — the
//            UIA stage is m.login.registration_token, the token is read from the
//            file at request time and consumed (file truncated to zero bytes) once
//            a registration succeeds, so a replayed token gets 403.
//   input:   none (data)
//   output:  none (data)
//   sideEffects: none
// RegistrationGate:end
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RegistrationGate {
    Open,
    Closed,
    TokenFile(PathBuf),
}

// RegistrationGate::from_env:start
//   purpose: Read MATRIX_HS_REGISTRATION_TOKEN_FILE (absolute path of a 0600 file
//            holding the one-time registration token). Set → TokenFile; unset → Open.
//            The closed-by-default server policy is applied separately by the binary
//            (RegistrationGate::for_server) so library constructors
//            stay test-friendly without env races across parallel cargo-test threads.
//   input:   process env
//   output:  RegistrationGate
//   sideEffects: reads one environment variable
// RegistrationGate::from_env:end
impl RegistrationGate {
    // CONTRACT: The policy of a serving node: the one-time token of the file in
    // MATRIX_HS_REGISTRATION_TOKEN_FILE, closed when there is none.
    pub fn server_default() -> Self {
        match Self::from_env() {
            RegistrationGate::Open => RegistrationGate::Closed,
            gate => gate,
        }
    }

    // CONTRACT: The policy of a server binary listening for clients on `listen`.
    // MATRIX_HS_REGISTRATION=open lets anyone register, and only there: every
    // address must be loopback and no token file may be set. Unset leaves
    // server_default. Anything else is an error the server does not start on.
    pub fn for_server(listen: &[std::net::IpAddr]) -> Result<Self, String> {
        let Some(mode) = std::env::var_os("MATRIX_HS_REGISTRATION") else {
            return Ok(Self::server_default());
        };
        if mode != "open" {
            return Err(format!(
                "MATRIX_HS_REGISTRATION={mode:?} is not understood: the only value is \"open\""
            ));
        }
        if std::env::var_os("MATRIX_HS_REGISTRATION_TOKEN_FILE").is_some() {
            return Err("MATRIX_HS_REGISTRATION=open contradicts \
                        MATRIX_HS_REGISTRATION_TOKEN_FILE: unset one of them"
                .to_string());
        }
        if let Some(addr) = listen.iter().find(|a| !a.is_loopback()) {
            return Err(format!(
                "MATRIX_HS_REGISTRATION=open is for loopback listeners only, not {addr}"
            ));
        }
        Ok(RegistrationGate::Open)
    }

    pub fn from_env() -> Self {
        std::env::var("MATRIX_HS_REGISTRATION_TOKEN_FILE")
            .ok()
            .map(|p| RegistrationGate::TokenFile(PathBuf::from(p)))
            .unwrap_or(RegistrationGate::Open)
    }
}

impl Default for AppState {
    // AppState::default:start
    //   purpose: Build an AppState from the process env (server name, base URL, data dir, secrets,
    //            signer).
    //   input:  env MATRIX_HS_SERVER_NAME / PUBLIC_BASEURL / DATA_DIR / REGISTRATION_SHARED_SECRET
    //   output: AppState
    //   sideEffects: creates or loads the node signing key under the data dir
    // AppState::default:end
    fn default() -> Self {
        let server_name =
            std::env::var("MATRIX_HS_SERVER_NAME").unwrap_or_else(|_| "localhost".to_string());
        let public_base_url = std::env::var("MATRIX_HS_PUBLIC_BASEURL").ok();
        let data_dir = std::env::var("MATRIX_HS_DATA_DIR").ok().map(PathBuf::from);
        let token_secret = crate::auth::TokenSecret::global().bytes().to_vec();
        let registration_shared_secret = std::env::var("MATRIX_HS_REGISTRATION_SHARED_SECRET").ok();
        let (signer, key_store) = build_signer(&server_name, data_dir.as_deref());

        AppState {
            rooms: Mutex::new(HashMap::new()),
            room_state: Mutex::new(HashMap::new()),
            aliases: Mutex::new(HashMap::new()),
            alias_provisional: Mutex::new(HashSet::new()),
            stream_pos: Arc::new(AtomicU64::new(0)),
            stream: Default::default(),
            account_journal: Default::default(),
            changes: Default::default(),
            room_gates: Default::default(),
            merge_hook: Default::default(),
            hlc: Arc::new(AtomicU64::new(0)),
            notify: Arc::new(tokio::sync::Notify::new()),
            room_timeline: Mutex::new(HashMap::new()),
            redactions: Mutex::new(HashMap::new()),
            server_name,
            public_base_url,
            users: Mutex::new(HashMap::new()),
            uia_sessions: Mutex::new(HashSet::new()),
            devices: Mutex::new(HashMap::new()),
            revoked_devices: Mutex::new(HashSet::new()),
            device_seen: Mutex::new(HashMap::new()),
            uia_seq: AtomicU64::new(0),
            persist: PersistCtx::new(data_dir),
            barrier_store: None,
            startup_gate: None,
            renamed: Mutex::new(HashMap::new()),
            e2ee: E2ee::default(),
            to_device: ToDevice::default(),
            sent: Default::default(),
            token_secret,
            registration_shared_secret,
            registration_gate: RegistrationGate::from_env(),
            registration_token_lock: Mutex::new(()),
            turn: TurnConfig::from_env(),
            appservice: RwLock::new(AppServiceConfig::from_env()),
            deactivated: Mutex::new(std::collections::HashSet::new()),
            signer,
            key_store,
            #[cfg(feature = "cluster")]
            cluster: None,
            ephemeral: Ephemeral::default(),
            media: MediaStore::default(),
            push: PushState::default(),
            account_data: AccountData::default(),
            scripting: runtime::scripting::Scripting::default(),
            hub_dir: Mutex::new(hub_dir_from_env()),
            hub_sync: Mutex::new(None),
            hub_operators: Mutex::new(None),
            timeline_max_events: timeline_max_events_from_env(),
            roomlog_max_events: roomlog_max_events_from_env(),
            roomlog_ram_window: roomlog_ram_window_from_env(),
            redactions_max_entries: redactions_max_entries_from_env(),
            room_secrets: Mutex::new(HashMap::new()),
            pending_invites: Mutex::new(HashMap::new()),
        }
    }
}

impl AppState {
    // AppState::new:start
    //   purpose: Construct a fresh AppState with an empty room map (single-node mode).
    //            Reads MATRIX_HS_SERVER_NAME and MATRIX_HS_PUBLIC_BASEURL from environment.
    //   input:  none
    //   output: Arc<AppState>
    //   sideEffects: reads environment variables
    // AppState::new:end
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    // AppState::with_server_name:start
    //   purpose: Construct an AppState with an explicit server_name.
    //            Reads the two retention caps from the environment, like every other
    //            constructor; see with_server_name_and_caps to pass them explicitly.
    //   input:  name — server name string (e.g. "localhost")
    //   output: Arc<AppState>
    //   sideEffects: reads the two cap environment variables
    // AppState::with_server_name:end
    pub fn with_server_name(name: String) -> Arc<Self> {
        Self::with_server_name_and_caps(
            name,
            timeline_max_events_from_env(),
            roomlog_max_events_from_env(),
            redactions_max_entries_from_env(),
            roomlog_ram_window_from_env(),
        )
    }

    // AppState::with_server_name_and_caps:start
    //   purpose: Construct an AppState with an explicit server_name AND explicit
    //            retention caps. This is the constructor with_server_name delegates
    //            to, and the one a test should call when it wants a specific cap
    //            without touching the process environment: environment variables
    //            are process-global, so a test that sets one to pin a cap also
    //            changes it for every other test running in parallel.
    //            Passing the caps in is also the reason with_server_name can read
    //            them from the environment without creating a hidden dependency:
    //            the values have exactly one place they enter the state.
    //   input:  name — server name string
    //            timeline_max_events — retention cap for the per-room timeline
    //                                    (0 = unlimited)
    //            roomlog_max_events — GC cap for the RoomLog CRDT set (0 = unlimited)
    //            redactions_max_entries — GC cap for the in-memory redactions map
    //                                    (0 = unlimited)
    //   output: Arc<AppState>
    //   sideEffects: none
    // AppState::with_server_name_and_caps:end
    pub fn with_server_name_and_caps(
        name: String,
        timeline_max_events: usize,
        roomlog_max_events: usize,
        redactions_max_entries: usize,
        roomlog_ram_window: usize,
    ) -> Arc<Self> {
        let token_secret = crate::auth::TokenSecret::global().bytes().to_vec();
        let (signer, key_store) = build_signer(&name, None);
        Arc::new(AppState {
            rooms: Mutex::new(HashMap::new()),
            room_state: Mutex::new(HashMap::new()),
            aliases: Mutex::new(HashMap::new()),
            alias_provisional: Mutex::new(HashSet::new()),
            stream_pos: Arc::new(AtomicU64::new(0)),
            stream: Default::default(),
            account_journal: Default::default(),
            changes: Default::default(),
            room_gates: Default::default(),
            merge_hook: Default::default(),
            hlc: Arc::new(AtomicU64::new(0)),
            notify: Arc::new(tokio::sync::Notify::new()),
            room_timeline: Mutex::new(HashMap::new()),
            redactions: Mutex::new(HashMap::new()),
            redactions_max_entries,
            server_name: name,
            public_base_url: None,
            users: Mutex::new(HashMap::new()),
            uia_sessions: Mutex::new(HashSet::new()),
            devices: Mutex::new(HashMap::new()),
            revoked_devices: Mutex::new(HashSet::new()),
            device_seen: Mutex::new(HashMap::new()),
            uia_seq: AtomicU64::new(0),
            persist: PersistCtx::new(None),
            barrier_store: None,
            startup_gate: None,
            renamed: Mutex::new(HashMap::new()),
            e2ee: E2ee::default(),
            to_device: ToDevice::default(),
            sent: Default::default(),
            token_secret,
            registration_shared_secret: None,
            registration_gate: RegistrationGate::from_env(),
            registration_token_lock: Mutex::new(()),
            turn: None,
            appservice: RwLock::new(None),
            deactivated: Mutex::new(std::collections::HashSet::new()),
            signer,
            key_store,
            #[cfg(feature = "cluster")]
            cluster: None,
            ephemeral: Ephemeral::default(),
            media: MediaStore::default(),
            push: PushState::default(),
            account_data: AccountData::default(),
            scripting: runtime::scripting::Scripting::default(),
            hub_dir: Mutex::new(None),
            hub_sync: Mutex::new(None),
            hub_operators: Mutex::new(None),
            timeline_max_events,
            roomlog_max_events,
            roomlog_ram_window,
            room_secrets: Mutex::new(HashMap::new()),
            pending_invites: Mutex::new(HashMap::new()),
        })
    }

    // AppState::with_data_dir:start
    //   purpose: Construct an AppState with persistence enabled at the given directory.
    //            Reads MATRIX_HS_SERVER_NAME from env; used by tests and main.rs.
    //   input:  data_dir — PathBuf pointing at the data directory
    //   output: Arc<AppState>
    //   sideEffects: creates directory structure via PersistCtx::new
    // AppState::with_data_dir:end
    pub fn with_data_dir(data_dir: PathBuf) -> Arc<Self> {
        let server_name =
            std::env::var("MATRIX_HS_SERVER_NAME").unwrap_or_else(|_| "localhost".to_string());
        let public_base_url = std::env::var("MATRIX_HS_PUBLIC_BASEURL").ok();
        let token_secret = crate::auth::TokenSecret::global().bytes().to_vec();
        let registration_shared_secret = std::env::var("MATRIX_HS_REGISTRATION_SHARED_SECRET").ok();
        let (signer, key_store) = build_signer(&server_name, Some(&data_dir));
        Arc::new(AppState {
            rooms: Mutex::new(HashMap::new()),
            room_state: Mutex::new(HashMap::new()),
            aliases: Mutex::new(HashMap::new()),
            alias_provisional: Mutex::new(HashSet::new()),
            stream_pos: Arc::new(AtomicU64::new(0)),
            stream: Default::default(),
            account_journal: Default::default(),
            changes: Default::default(),
            room_gates: Default::default(),
            merge_hook: Default::default(),
            hlc: Arc::new(AtomicU64::new(0)),
            notify: Arc::new(tokio::sync::Notify::new()),
            room_timeline: Mutex::new(HashMap::new()),
            redactions: Mutex::new(HashMap::new()),
            server_name,
            public_base_url,
            users: Mutex::new(HashMap::new()),
            uia_sessions: Mutex::new(HashSet::new()),
            devices: Mutex::new(HashMap::new()),
            revoked_devices: Mutex::new(HashSet::new()),
            device_seen: Mutex::new(HashMap::new()),
            uia_seq: AtomicU64::new(0),
            persist: PersistCtx::new(Some(data_dir)),
            barrier_store: None,
            startup_gate: None,
            renamed: Mutex::new(HashMap::new()),
            e2ee: E2ee::default(),
            to_device: ToDevice::default(),
            sent: Default::default(),
            token_secret,
            registration_shared_secret,
            registration_gate: RegistrationGate::from_env(),
            registration_token_lock: Mutex::new(()),
            turn: TurnConfig::from_env(),
            appservice: RwLock::new(AppServiceConfig::from_env()),
            deactivated: Mutex::new(std::collections::HashSet::new()),
            signer,
            key_store,
            #[cfg(feature = "cluster")]
            cluster: None,
            ephemeral: Ephemeral::default(),
            media: MediaStore::default(),
            push: PushState::default(),
            account_data: AccountData::default(),
            scripting: runtime::scripting::Scripting::default(),
            hub_dir: Mutex::new(hub_dir_from_env()),
            hub_sync: Mutex::new(None),
            hub_operators: Mutex::new(None),
            timeline_max_events: timeline_max_events_from_env(),
            roomlog_max_events: roomlog_max_events_from_env(),
            roomlog_ram_window: roomlog_ram_window_from_env(),
            redactions_max_entries: redactions_max_entries_from_env(),
            room_secrets: Mutex::new(HashMap::new()),
            pending_invites: Mutex::new(HashMap::new()),
        })
    }

    // AppState::with_cluster:start
    //   purpose: Construct an AppState in cluster mode.
    //            The ClusterConfig carries an open zenoh::Session, a key prefix, and this
    //            node's server_name.  Handlers that run under this state publish/drain
    //            CRDT deltas via Zenoh.
    //            server_name comes from cfg.server_name (NOT the process-global
    //            MATRIX_HS_SERVER_NAME env var) so two cluster nodes constructed in the
    //            SAME process (cluster_test.rs) get distinct node identities; it is used
    //            both as AppState.server_name and as the NodeSigner node_id.
    //   input:  cfg — ClusterConfig (cluster feature only)
    //   output: Arc<AppState>
    //   sideEffects: none (session already open by caller); may create/read
    //                <data_dir>/node_ed25519.key if cfg.data_dir is set. Starts the
    //                discovery subscription task only; the catch-up phases are
    //                cluster_serve / cluster_join (or with_cluster_started in tests).
    // AppState::with_cluster:end
    #[cfg(feature = "cluster")]
    pub fn with_cluster(mut cfg: ClusterConfig) -> Arc<Self> {
        let barrier_store = cfg.barrier_store.take();
        let startup_gate = cfg.startup_gate.take();
        let server_name = cfg.server_name.clone();
        let public_base_url = std::env::var("MATRIX_HS_PUBLIC_BASEURL").ok();
        let data_dir = cfg.data_dir.clone();
        let token_secret = crate::auth::TokenSecret::global().bytes().to_vec();
        let registration_shared_secret = std::env::var("MATRIX_HS_REGISTRATION_SHARED_SECRET").ok();
        let (signer, key_store) = build_signer(&server_name, data_dir.as_deref());
        // A node built here serves: its gate is set during construction (a later
        // setter cannot be used once the discovery task holds the state) and is
        // closed unless the configuration says otherwise.
        let registration_gate = cfg
            .registration_gate
            .take()
            .unwrap_or_else(RegistrationGate::server_default);

        let app = AppState {
            rooms: Mutex::new(HashMap::new()),
            room_state: Mutex::new(HashMap::new()),
            aliases: Mutex::new(HashMap::new()),
            alias_provisional: Mutex::new(HashSet::new()),
            stream_pos: Arc::new(AtomicU64::new(0)),
            stream: Default::default(),
            account_journal: Default::default(),
            changes: Default::default(),
            room_gates: Default::default(),
            merge_hook: Default::default(),
            hlc: Arc::new(AtomicU64::new(0)),
            notify: Arc::new(tokio::sync::Notify::new()),
            room_timeline: Mutex::new(HashMap::new()),
            redactions: Mutex::new(HashMap::new()),
            server_name,
            public_base_url,
            users: Mutex::new(HashMap::new()),
            uia_sessions: Mutex::new(HashSet::new()),
            devices: Mutex::new(HashMap::new()),
            revoked_devices: Mutex::new(HashSet::new()),
            device_seen: Mutex::new(HashMap::new()),
            uia_seq: AtomicU64::new(0),
            persist: PersistCtx::new(data_dir),
            barrier_store,
            startup_gate,
            renamed: Mutex::new(HashMap::new()),
            e2ee: E2ee::default(),
            to_device: ToDevice::default(),
            sent: Default::default(),
            token_secret,
            registration_shared_secret,
            registration_gate,
            registration_token_lock: Mutex::new(()),
            turn: TurnConfig::from_env(),
            appservice: RwLock::new(AppServiceConfig::from_env()),
            deactivated: Mutex::new(std::collections::HashSet::new()),
            signer,
            key_store,
            cluster: {
                // Arc first — the wildcard subscriber task holds a clone of this Arc,
                // so the cluster layer outlives any single request handler.
                let cluster = Arc::new(ClusterState::new(cfg));
                Some(cluster)
            },
            ephemeral: Ephemeral::default(),
            media: MediaStore::default(),
            push: PushState::default(),
            account_data: AccountData::default(),
            scripting: runtime::scripting::Scripting::default(),
            hub_dir: Mutex::new(hub_dir_from_env()),
            hub_sync: Mutex::new(None),
            hub_operators: Mutex::new(None),
            timeline_max_events: timeline_max_events_from_env(),
            roomlog_max_events: roomlog_max_events_from_env(),
            roomlog_ram_window: roomlog_ram_window_from_env(),
            redactions_max_entries: redactions_max_entries_from_env(),
            room_secrets: Mutex::new(HashMap::new()),
            pending_invites: Mutex::new(HashMap::new()),
        };
        let app = Arc::new(app);
        app.link_cluster();
        // Discovery after the link: its task reads the back-pointer on every sample,
        // so a sample arriving before the link existed would kill the task.
        if let Some(cluster) = app.cluster.as_ref() {
            cluster.start_discovery();
            crate::room_gap::start(&app);
        }
        app
    }

    // AppState::link_cluster:start
    //   purpose: Hand the cluster layer the back-pointer its discovery task uses to
    //            gate foreign keys against the selective set (membership lives here,
    //            not in ClusterState). Called by with_cluster right after wrapping;
    //            idempotent.
    //   input:  self — &Arc<Self>
    //   output: none
    //   sideEffects: stores a Weak in ClusterState (no refcount change)
    // AppState::link_cluster:end
    #[cfg(feature = "cluster")]
    pub fn link_cluster(self: &Arc<Self>) {
        if let Some(cluster) = self.cluster.as_ref() {
            if let Ok(mut g) = cluster.app.lock() {
                let weak = Arc::downgrade(self);
                debug_assert!(weak.strong_count() == 1);
                *g = weak;
            }
        }
    }

    // AppState::cluster_serve:start
    //   purpose: Phase 1 of the catch-up startup: declare the history and state queryables
    //            (crate::catchup::serve_queryables) and keep their guard in ClusterState.
    //            Idempotent: a second call declares nothing and returns the first result.
    //   output: the first declare error, if any (the caller prefixes and logs it); a
    //           queryable declared before the error stays alive. Some(..) as well when
    //           this state is not in cluster mode.
    // AppState::cluster_serve:end
    #[cfg(feature = "cluster")]
    pub async fn cluster_serve(self: &Arc<Self>) -> Option<String> {
        let cluster = match self.cluster.as_ref() {
            Some(c) => c.clone(),
            None => return Some("cluster mode is not configured".to_string()),
        };
        let mut phases = cluster.phases.lock().await;
        if let Some((_, err)) = phases.serve.as_ref() {
            return err.clone();
        }
        let session = cluster.session();
        let (guard, err) = crate::catchup::serve_queryables(
            self,
            &session,
            &cluster.key_prefix,
            cluster.catchup.max_response_bytes,
        )
        .await;
        phases.serve = Some((Some(guard), err.clone()));
        err
    }

    // AppState::cluster_join:start
    //   purpose: Phase 2: wait for the discovery subscription, declare the presence token
    //            (unless the test flag says not to, or phase 1 did not come up clean), run
    //            the startup pass, then spawn the re-query loop. Returns after the startup
    //            pass. The handles live in ClusterState. Idempotent: a second call does
    //            nothing (no second pass, token or loop).
    // AppState::cluster_join:end
    #[cfg(feature = "cluster")]
    pub async fn cluster_join(self: &Arc<Self>) {
        let Some(cluster) = self.cluster.as_ref().cloned() else { return };
        let mut phases = cluster.phases.lock().await;
        if phases.join.is_some() {
            return;
        }
        let cfg = cluster.catchup;
        let session = cluster.session();
        let prefix = cluster.key_prefix.clone();
        let ready = cluster.discovery_ready();
        let queryables_up = matches!(phases.serve, Some((_, None)));
        let token = if cluster.skip_presence_token {
            // Subscription readiness is still awaited (bounded), only the token is skipped.
            let _ = tokio::time::timeout(cfg.key_wait, ready.wait()).await;
            None
        } else {
            crate::catchup::announce_presence(&session, &prefix, &ready, queryables_up, cfg.key_wait)
                .await
        };
        let _ = crate::catchup::startup_pass(
            self,
            &session,
            &prefix,
            cluster.data_dir.as_deref(),
            &cluster.server_name,
            &cfg,
            cluster.explicit_connect,
        )
        .await;
        let requery = crate::catchup::spawn_requery_loop(
            self.clone(),
            session,
            prefix,
            cluster.data_dir.clone(),
            cluster.server_name.clone(),
            cfg,
        );
        phases.join = Some((token, requery));
    }

    // AppState::retry_startup_discovery_if_fresh:start
    //   purpose: A fresh node (no rooms, no pending invites) whose single startup discovery
    //            pass ran before any peer link existed retries the invite-key fetch once
    //            the first peer is seen, bounded: 6 attempts, 10 s apart. Spawned, so the
    //            listener and the rest of startup never wait for it; a join arriving before
    //            the retry accepts the invite still answers M_NOT_FOUND, as before.
    //   input:  prefix; data_dir; server_name.
    //   output: whether a retry task was spawned (true only for a fresh node).
    //   sideEffects: spawns a background task that issues up to 6 Zenoh wildcard GETs and
    //                may record pending invites and catch up discovered rooms; the task
    //                holds only a Weak reference and is aborted when ClusterState drops.
    // AppState::retry_startup_discovery_if_fresh:end
    #[cfg(feature = "cluster")]
    pub fn retry_startup_discovery_if_fresh(
        self: &Arc<Self>,
        prefix: &str,
        data_dir: Option<&Path>,
        server_name: &str,
    ) -> bool {
        let Some(cluster) = self.cluster.as_ref() else {
            return false;
        };
        let fresh = self
            .pending_invites
            .lock()
            .map(|m| m.is_empty())
            .unwrap_or(false)
            && self
                .room_state
                .lock()
                .map(|rs| rs.is_empty())
                .unwrap_or(false);
        if !fresh {
            return false;
        }
        let session = cluster.session();
        let cfg = cluster.catchup;
        let prefix = prefix.to_string();
        let data_dir = data_dir.map(|p| p.to_path_buf());
        let server_name = server_name.to_string();
        // Weak, not a clone: a strong reference held across the retry's 10 s sleeps would
        // keep this state alive, and with it the task, so the abort on drop below could
        // never fire. Taken before spawning, while a strong reference still exists.
        let state = Arc::downgrade(self);
        let shutdown = cluster.shutdown_signal();
        let handle = tokio::spawn(async move {
            let (accepted, _scanned) = crate::catchup::startup_invite_discovery_retry(
                &state,
                &session,
                &prefix,
                data_dir.as_deref(),
                &server_name,
                &cfg,
                6,
                std::time::Duration::from_secs(10),
                shutdown,
            )
            .await;
            if accepted > 0 {
                mrgd_core::wall_println!(
                    "[matrix-hs] startup invite discovery: retry accepted {accepted} invite room(s)"
                );
            }
        });
        cluster.set_retry_handle(handle);
        true
    }

    // AppState::with_cluster_started:start
    //   purpose: with_cluster + cluster_serve + cluster_join, for tests that want a node
    //            that has fully started. A phase-1 error is logged and phase 2 is skipped,
    //            as the binary does.
    // AppState::with_cluster_started:end
    #[cfg(feature = "cluster")]
    pub async fn with_cluster_started(cfg: ClusterConfig) -> Arc<Self> {
        let state = Self::with_cluster(cfg);
        if let Some(e) = state.cluster_serve().await {
            mrgd_core::wall_eprintln!("[matrix-hs] startup: {e}");
            return state;
        }
        state.cluster_join().await;
        state
    }

    // AppState::with_barrier_store:start
    //   purpose: Builder-style setter that injects a ClaimStore into an AppState
    //            constructed by new()/with_server_name()/with_data_dir() — before wrapping
    //            in Arc.  Used by tests (inject MemClaimStore). Cluster startup injects
    //            through ClusterConfig::with_barrier_store instead: a post-wrap setter
    //            calls Arc::get_mut, which fails while the discovery back-pointer's
    //            Weak exists on the allocation.
    //            Consumes the Arc<AppState>, temporarily takes ownership, sets the field,
    //            and returns the Arc.  This is safe because the Arc was just created and
    //            has a single strong reference at call time.
    //   input:  state — Arc<AppState> (strong refcount == 1 at call time);
    //           store — Arc<dyn ClaimStore + Send + Sync>
    //   output: Arc<AppState> with barrier_store set
    //   sideEffects: mutates barrier_store field via Arc::get_mut (panics if refcount > 1)
    // AppState::with_barrier_store:end
    pub fn with_barrier_store(
        mut state: Arc<Self>,
        store: Arc<dyn ClaimStore + Send + Sync>,
    ) -> Arc<Self> {
        Arc::get_mut(&mut state)
            .expect("with_barrier_store: Arc refcount > 1 — call before sharing the Arc")
            .barrier_store = Some(store);
        state
    }

    // AppState::with_startup_gate:start
    //   purpose: Builder-style setter, same contract as with_barrier_store.
    // AppState::with_startup_gate:end
    pub fn with_startup_gate(
        mut state: Arc<Self>,
        gate: Arc<crate::startup_gate::StartupGate>,
    ) -> Arc<Self> {
        Arc::get_mut(&mut state)
            .expect("with_startup_gate: Arc refcount > 1 — call before sharing the Arc")
            .startup_gate = Some(gate);
        state
    }

    // AppState::with_token_secret:start
    //   purpose: Builder-style setter that overrides the token_secret on a freshly
    //            constructed Arc<AppState> (refcount == 1).  Used in tests to inject
    //            a deterministic secret without touching the process-global OnceLock.
    //   input:  state — Arc<AppState> (strong refcount == 1);
    //           secret — Vec<u8> HMAC key
    //   output: Arc<AppState> with token_secret replaced
    //   sideEffects: mutates token_secret via Arc::get_mut (panics if refcount > 1)
    // AppState::with_token_secret:end
    pub fn with_token_secret(mut state: Arc<Self>, secret: Vec<u8>) -> Arc<Self> {
        Arc::get_mut(&mut state)
            .expect("with_token_secret: Arc refcount > 1")
            .token_secret = secret;
        state
    }

    // AppState::with_registration_shared_secret:start
    //   purpose: Builder-style setter that injects a registration_shared_secret on a
    //            freshly constructed Arc<AppState> (refcount == 1).  Used by tests to
    //            exercise the internal-task registration gate without setting a process-global
    //            env var (which would race across parallel `cargo test` threads).
    //   input:  state — Arc<AppState> (strong refcount == 1);
    //           secret — the shared secret string clients must echo back
    //   output: Arc<AppState> with registration_shared_secret set
    //   sideEffects: mutates registration_shared_secret via Arc::get_mut (panics if
    //                refcount > 1)
    // AppState::with_registration_shared_secret:end
    pub fn with_registration_shared_secret(mut state: Arc<Self>, secret: String) -> Arc<Self> {
        Arc::get_mut(&mut state)
            .expect("with_registration_shared_secret: Arc refcount > 1")
            .registration_shared_secret = Some(secret);
        state
    }

    // AppState::with_registration_gate:start
    //   purpose: Builder-style setter that injects a RegistrationGate on a freshly
    //            constructed Arc<AppState> (refcount == 1). Used by tests to exercise
    //            the Closed / TokenFile registration gates without setting a
    //            process-global env var (which would race across parallel
    //            `cargo test` threads).
    //   input:  state — Arc<AppState> (strong refcount == 1);
    //           gate — the registration policy to enforce
    //   output: Arc<AppState> with registration_gate replaced
    //   sideEffects: mutates registration_gate via Arc::get_mut (panics if refcount > 1)
    // AppState::with_registration_gate:end
    pub fn with_registration_gate(mut state: Arc<Self>, gate: RegistrationGate) -> Arc<Self> {
        Arc::get_mut(&mut state)
            .expect("with_registration_gate: Arc refcount > 1")
            .registration_gate = gate;
        state
    }

    // AppState::verify_registration_token:start
    //   purpose: Compare a presented one-time registration token with the token file's
    //            trimmed content, WITHOUT consuming it. The file is read at request
    //            time (it may be created after startup); absent, unreadable or empty
    //            file means no valid token — fail closed. Constant-time compare.
    //   input:  presented — the auth.token value from the UIA request body
    //   output: Ok(true) matched | Ok(false) mismatch or no token | Err(fault) on
    //           mutex poisoning
    //   sideEffects: none (read-only; holds registration_token_lock)
    // AppState::verify_registration_token:end
    pub fn verify_registration_token(&self, presented: &str) -> Result<bool, String> {
        let path = match &self.registration_gate {
            RegistrationGate::TokenFile(p) => p,
            _ => return Ok(false),
        };
        let _guard = self
            .registration_token_lock
            .lock()
            .map_err(|e| e.to_string())?;
        let content = std::fs::read_to_string(path).unwrap_or_default();
        let expected = content.trim();
        if expected.is_empty() {
            return Ok(false);
        }
        Ok(crate::auth::constant_time_eq(
            presented.as_bytes(),
            expected.as_bytes(),
        ))
    }

    // AppState::consume_registration_token:start
    //   purpose: Consume the one-time registration token by truncating the token file
    //            to zero bytes, so a replayed token reads as empty and every later
    //            attempt fails closed. Called only after the account was created.
    //   input:  none (uses the configured token file)
    //   output: Ok(()) consumed | Err(fault) io or mutex error
    //   sideEffects: truncates the token file; holds registration_token_lock
    // AppState::consume_registration_token:end
    pub fn consume_registration_token(&self) -> Result<(), String> {
        let path = match &self.registration_gate {
            RegistrationGate::TokenFile(p) => p,
            _ => return Ok(()),
        };
        let _guard = self
            .registration_token_lock
            .lock()
            .map_err(|e| e.to_string())?;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .map_err(|e| e.to_string())?;
        f.set_len(0).map_err(|e| e.to_string())?;
        Ok(())
    }

    // AppState::with_appservice:start
    //   purpose: Builder-style setter injecting an AppServiceConfig. Tests use
    //            this instead of MATRIX_HS_AS_* env vars, which would race
    //            across parallel cargo-test threads (same rationale as
    //            with_registration_shared_secret). The config lives in a
    //            per-state RwLock, so the write goes through &self and works
    //            even when a cluster sink task already holds a clone of the Arc
    //            (refcount > 1): no Arc::get_mut panic, and no process-global
    //            slot that would leak one test's config into another.
    //   input:  state — Arc<AppState>; cfg — AppServiceConfig
    //   output: Arc<AppState> (the same Arc, config stored in place)
    //   sideEffects: writes the per-state appservice RwLock
    // AppState::with_appservice:end
    pub fn appservice_config(&self) -> Option<AppServiceConfig> {
        self.appservice
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub fn with_appservice(state: Arc<Self>, cfg: AppServiceConfig) -> Arc<Self> {
        *state
            .appservice
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(cfg);
        state
    }

    // AppState::with_turn_config:start
    //   purpose: Builder-style setter that injects a TurnConfig on a freshly
    //            constructed Arc<AppState> (refcount == 1).  Used by tests to
    //            exercise the VoIP turnServer endpoint without setting process-
    //            global MATRIX_HS_TURN_* env vars (which would race across
    //            parallel `cargo test` threads — same rationale as
    //            with_registration_shared_secret).
    //   input:  state — Arc<AppState> (strong refcount == 1); cfg — TurnConfig
    //   output: Arc<AppState> with turn set to Some(cfg)
    //   sideEffects: mutates turn via Arc::get_mut (panics if refcount > 1)
    // AppState::with_turn_config:end
    pub fn with_turn_config(mut state: Arc<Self>, cfg: TurnConfig) -> Arc<Self> {
        Arc::get_mut(&mut state)
            .expect("with_turn_config: Arc refcount > 1")
            .turn = Some(cfg);
        state
    }

    // AppState::register_user:start
    //   purpose: Insert a new user into the local user store.
    //            Returns Err(()) if the username is already taken — the caller
    //            converts this to a 400 M_USER_IN_USE response.
    //            The `provisional` flag is set true when the barrier returned
    //            Provisional{fence} (coordinator unreachable, AP path) — the account is
    //            locally valid but subject to reconcile() on partition heal.
    //            password_hash MUST be an Argon2id PHC string produced by
    //            auth::hash_password(); plaintext passwords must never be stored here.
    //   input:  username — localpart string;
    //           password_hash — Argon2id PHC hash string (from auth::hash_password());
    //           device_id — device identifier string;
    //           provisional — true if inserted under AP-optimistic barrier outcome
    //   output: Ok(()) on success; Err(()) if username already exists or mutex poisoned
    //   sideEffects: inserts into self.users
    // AppState::register_user:end
    #[allow(clippy::result_unit_err)]
    // AppState::set_agent_profile:start
    //   purpose: Write the hub-room display profile of a SYNTHETIC role account —
    //            the mirror of ensure_agent_user's account minting. The GUARD
    //            carries over unchanged: a record with a non-empty device_id is a
    //            real registration (394's claim sets it), so its profile stays
    //            exactly as it is (absent); an absent localpart is refused too —
    //            this writes, never mints.
    //   input:  localpart (already normalised), displayname, avatar_url (mxc://)
    //   output: true when a synthetic record was updated; false when the account
    //           is real, absent, or the users mutex is poisoned
    //   sideEffects: sets displayname/avatar_url of the existing record
    // AppState::set_agent_profile:end
    pub fn set_agent_profile(&self, localpart: &str, displayname: &str, avatar_url: &str) -> bool {
        let mut users = match self.users.lock() {
            Ok(u) => u,
            Err(_) => return false,
        };
        match users.get_mut(localpart) {
            Some(rec) if rec.device_id.is_empty() => {
                rec.displayname = Some(displayname.to_string());
                rec.avatar_url = Some(avatar_url.to_string());
                true
            }
            _ => false,
        }
    }

    pub fn register_user(
        &self,
        username: &str,
        password_hash: &str,
        device_id: &str,
        provisional: bool,
    ) -> Result<(), ()> {
        let mut users = self.users.lock().map_err(|_| ())?;
        if users.contains_key(username) || self.is_deactivated(username) {
            return Err(());
        }
        users.insert(
            username.to_string(),
            UserRecord {
                password_hash: password_hash.to_string(),
                device_id: device_id.to_string(),
                provisional,
                rename_required: false,
                epoch: 0,
                kept_token: None,
                observer: false,
                displayname: None,
                avatar_url: None,
            },
        );
        Ok(())
    }

    // AppState::is_deactivated:start
    //   purpose: Whether a localpart was deactivated. A lock that cannot be read
    //            counts as yes: nothing is allowed on an unknown answer.
    //   sideEffects: none
    // AppState::is_deactivated:end
    pub fn is_deactivated(&self, localpart: &str) -> bool {
        self.deactivated
            .lock()
            .map(|d| d.contains(localpart))
            .unwrap_or(true)
    }

    // AppState::deactivate_account:start
    //   purpose: Take a name out of use for good: mark it deactivated and drop
    //            its record. Never holds both locks at once (register_user takes
    //            users, then deactivated).
    //   output: false when a lock could not be taken
    //   sideEffects: mutates deactivated and users
    // AppState::deactivate_account:end
    pub fn deactivate_account(&self, localpart: &str) -> bool {
        let marked = self
            .deactivated
            .lock()
            .map(|mut d| d.insert(localpart.to_string()))
            .is_ok();
        let removed = self.users.lock().map(|mut u| u.remove(localpart)).is_ok();
        marked && removed
    }

    // AppState::revoke_sessions:start
    //   purpose: End every session of an account but the one whose token has the
    //            fingerprint `keep`: the next epoch is on disk, then applied.
    //   output: Err when it did not reach the disk; nothing changes then
    //   sideEffects: account_state.jsonl; the record's epoch and kept_token
    // AppState::revoke_sessions:end
    pub fn revoke_sessions(&self, localpart: &str, keep: Option<String>) -> Result<(), String> {
        static ONE: mrgd_core::sync::Mutex<()> = mrgd_core::sync::Mutex::new(());
        let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
        let epoch = match self.users.lock().map_err(|e| e.to_string())?.get(localpart) {
            Some(record) => record.epoch.saturating_add(1),
            None => return Ok(()),
        };
        let mut line = serde_json::json!({ "localpart": localpart, "epoch": epoch });
        if let Some(keep) = &keep {
            line["keep"] = keep.as_str().into();
        }
        self.persist_account_state(&line)?;
        self.restore_epoch(localpart, epoch, keep);
        Ok(())
    }

    // AppState::restore_epoch:start
    //   purpose: Set a revocation epoch that is on disk, at replay or after the write.
    //   sideEffects: raises the record's epoch; makes a passwordless placeholder
    //                (device_id "") when there is no record
    // AppState::restore_epoch:end
    pub fn restore_epoch(&self, localpart: &str, epoch: u32, keep: Option<String>) {
        if self.is_deactivated(localpart) {
            return;
        }
        if let Ok(mut users) = self.users.lock() {
            let record = users
                .entry(localpart.to_string())
                .or_insert_with(|| UserRecord {
                    password_hash: String::new(),
                    device_id: String::new(),
                    provisional: false,
                    rename_required: false,
                    epoch: 0,
                    kept_token: None,
                    observer: false,
                    displayname: None,
                    avatar_url: None,
                });
            if epoch >= record.epoch {
                record.epoch = epoch;
                record.kept_token = keep;
            }
        }
    }

    // AppState::claim_synthetic_account:start
    //   purpose: Claim an account that ensure_agent_user materialised as a
    //            passwordless placeholder for a journal agent name. Synthetic
    //            records carry device_id == "" — the only discriminator — which
    //            is what makes claiming safe: a real account has a non-empty
    //            device_id and is refused.
    //   input:  username — localpart; password_hash — Argon2id PHC hash of the
    //           registrant's password; device_id — client device id, non-empty;
    //           provisional — barrier outcome for this username (false in
    //           single-node mode), mirrored onto the claimed record.
    //   output: true when the placeholder was claimed in place; false when the
    //           account is real (non-empty device_id), absent, device_id is
    //           empty, or the users mutex is poisoned — caller answers
    //           M_USER_IN_USE in that case.
    //   sideEffects: rewrites password_hash/device_id of the existing record and
    //           sets provisional. The MXID is unchanged, so event history,
    //           room memberships and device lists stay coherent.
    // AppState::claim_synthetic_account:end
    pub fn claim_synthetic_account(
        &self,
        username: &str,
        password_hash: &str,
        device_id: &str,
        provisional: bool,
    ) -> bool {
        if device_id.is_empty() {
            // An empty device_id would leave the account indistinguishable from a
            // synthetic placeholder — a restart would recreate it as synthetic.
            return false;
        }
        let mut users = match self.users.lock() {
            Ok(u) => u,
            Err(_) => return false,
        };
        match users.get_mut(username) {
            Some(rec) if rec.device_id.is_empty() => {
                rec.password_hash = password_hash.to_string();
                rec.device_id = device_id.to_string();
                rec.provisional = provisional;
                true
            }
            _ => false,
        }
    }

    // AppState::deterministic_new_localpart:start
    //   purpose: Compute the deterministic new localpart for a losing username claim.
    //            Scheme: "<orig_localpart>--<loser_server>" where loser_server is the
    //            homeserver part of the losing claimant MXID ("@user:server" → "server").
    //            This is a pure function of the losing claim — no randomness, no clock —
    //            so every node computes the same result identically (coordination-free).
    //            Assumption: loser_claimant is a well-formed MXID "@<user>:<server>".
    //            If the server part cannot be extracted (malformed MXID), falls back to
    //            "<orig>--lost" to guarantee a rename always occurs.
    //   input:  orig_localpart — the original username localpart (e.g. "alice");
    //           loser_claimant — the losing MXID (e.g. "@alice:node-42")
    //   output: String — new localpart (e.g. "alice--node-42")
    //   sideEffects: none
    // AppState::deterministic_new_localpart:end
    pub fn deterministic_new_localpart(orig_localpart: &str, loser_claimant: &str) -> String {
        // Parse "@user:server" → "server".  Strip leading '@', split on ':', take tail.
        let server_part = loser_claimant
            .strip_prefix('@')
            .and_then(|s| s.split_once(':').map(|x| x.1))
            .unwrap_or("lost");
        format!("{orig_localpart}--{server_part}")
    }

    // AppState::apply_username_loss:start
    //   purpose: Apply a coordination-free rename for the losing account in a grow-set
    //            username conflict.  Called by the ReconcileDriver loser handler.
    //            Actions (all under a single users-lock):
    //              1. Look up orig_localpart in users (no-op if absent — not our account).
    //              2. Compute new_localpart via deterministic_new_localpart.
    //              3. Move the UserRecord from orig_localpart to new_localpart in users;
    //                 clear rename_required on the new record.
    //              4. Record orig_localpart → "@<new_localpart>:<server>" in renamed map.
    //            After this call:
    //              - users["alice"] is gone; users["alice--node-42"] is present.
    //              - renamed["alice"] = "@alice--node-42:localhost".
    //              - register_user("alice") succeeds (slot is free again).
    //              - whoami(tok_alice) returns "@alice--node-42:localhost" (via renamed map).
    //            Only renames when THIS node actually holds the orig account in users.
    //            Winners are untouched (their localpart is not in users as orig on this node
    //            when the loser fires, OR when orig == winner we simply skip).
    //   input:  orig_localpart — the localpart that lost (e.g. "alice");
    //           loser_claimant — the losing MXID (e.g. "@alice:node-42"), used for scheme;
    //           winner_claimant — the winning MXID (for the log entry)
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: mutates users (move) + renamed (insert); writes to stderr
    // AppState::apply_username_loss:end
    pub fn apply_username_loss(
        &self,
        orig_localpart: &str,
        loser_claimant: &str,
        winner_claimant: &str,
    ) -> Result<(), String> {
        let new_localpart = Self::deterministic_new_localpart(orig_localpart, loser_claimant);
        let new_user_id = format!("@{}:{}", new_localpart, self.server_name);

        // ── Move the UserRecord under the users lock ───────────────────────────
        let mut users = self.users.lock().map_err(|e| e.to_string())?;

        // Only act if this node actually holds the losing account.
        let record = match users.remove(orig_localpart) {
            Some(r) => r,
            None => {
                // Account not found locally — not our problem (winner-side node, or already
                // renamed).  Log and return cleanly.
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] apply_username_loss: {orig_localpart:?} not found locally \
                     (winner={winner_claimant:?}) — skipping rename"
                );
                return Ok(());
            }
        };

        // Insert under the new localpart with rename_required cleared.
        let new_record = UserRecord {
            rename_required: false,
            ..record
        };
        users.insert(new_localpart.clone(), new_record);
        drop(users);

        // ── Record the old→new mapping in renamed ─────────────────────────────
        let mut renamed = self.renamed.lock().map_err(|e| e.to_string())?;
        renamed.insert(orig_localpart.to_string(), new_user_id.clone());
        drop(renamed);

        // Wake any long-polling /sync so the org.mrgd.renamed push field (routes/sync.rs)
        // is seen on this poll rather than only after the client's next timeout elapses.
        self.notify.notify_waiters();

        mrgd_core::wall_eprintln!(
            "[matrix-hs] RENAMED: {orig_localpart:?} → {new_localpart:?} ({new_user_id:?}) \
             lost grow-set conflict to winner={winner_claimant:?}. \
             Client discovers rename via GET /whoami on next poll. \
             Already-sent events keep old sender field (re-attribution out of scope). \
             renamed map is node-local (cross-node propagation not implemented)."
        );
        Ok(())
    }

    // AppState::mark_rename_required:start
    //   purpose: Compatibility shim that delegates to apply_username_loss.
    //            Kept so the loser-handler call site in main.rs compiles without change
    //            during a refactor.  New callers should use apply_username_loss directly.
    //            loser_claimant defaults to "@<username>:<server_name>" when not provided
    //            here; see the main.rs loser handler for the full call with loser_claimant.
    //   input:  username — orig localpart; winner_claimant — winning MXID
    //   output: Ok(()) on success; Err(String) on error
    //   sideEffects: delegates to apply_username_loss
    // AppState::mark_rename_required:end
    pub fn mark_rename_required(
        &self,
        username: &str,
        winner_claimant: &str,
    ) -> Result<(), String> {
        // Reconstruct loser_claimant as "@<username>:<server_name>" — this is what
        // register.rs passes to crate::substrate::barrier::claim as the claimant string.
        let loser_claimant = format!("@{}:{}", username, self.server_name);
        self.apply_username_loss(username, &loser_claimant, winner_claimant)
    }

    // AppState::mark_alias_relinquished:start
    //   purpose: Relinquish a room alias that lost a grow-set uniqueness conflict.
    //            Called by the ReconcileDriver loser handler when this node holds the
    //            losing claimant for an mx:alias: key.  Removes the alias from the
    //            local aliases map (so this node no longer serves it) and removes it
    //            from alias_provisional.  The room itself is unaffected.
    //            Full re-point flow (new alias assignment, room directory update, client
    //            notification) is OUT OF SCOPE for this milestone — flag + eprintln only.
    //            Same posture as mark_rename_required for usernames (SPEC §8.6).
    //   input:  alias — full alias string (e.g. "#foo:localhost") to relinquish;
    //           winner_claimant — the room_id that won the conflict (for the log entry)
    //   output: Ok(()) on success; Err(String) if mutex poisoned
    //   sideEffects: removes alias from self.aliases; removes from self.alias_provisional;
    //                writes to stderr
    // AppState::mark_alias_relinquished:end
    pub fn mark_alias_relinquished(
        &self,
        alias: &str,
        winner_claimant: &str,
    ) -> Result<(), String> {
        let mut aliases = self.aliases.lock().map_err(|e| e.to_string())?;
        let relinquished_room_id = aliases.remove(alias);
        drop(aliases);

        // Remove from provisional set if it was there.
        if let Ok(mut prov) = self.alias_provisional.lock() {
            prov.remove(alias);
        }

        // A room continuing to advertise a canonical_alias the directory no longer
        // resolves back to it is a worse inconsistency than the room simply having
        // none — clear it if it still names the alias just lost. Guarded on the
        // content actually matching: an unrelated, still-valid canonical alias (this
        // room was re-pointed since, or never was this one) must be left untouched.
        // Node-local, unreplicated — same posture as the aliases-map removal above:
        // no PDU is signed for this, so a peer that also held this alias resolves
        // its own copy of the same conflict independently. Visible on a client's
        // next FULL /sync (state is always sent whole there); not synthesized into
        // an in-flight incremental /sync, which would need a synthetic event_id for
        // a state change with no underlying signed event.
        if let Some(room_id) = relinquished_room_id {
            if let Ok(mut rs) = self.room_state.lock() {
                if let Some(events) = rs.get_mut(&room_id) {
                    if let Some(canonical) = events.iter_mut().find(|ev| {
                        ev.event_type == "m.room.canonical_alias" && ev.state_key.is_empty()
                    }) {
                        let names_lost_alias =
                            canonical.content.get("alias").and_then(|v| v.as_str()) == Some(alias);
                        if names_lost_alias {
                            canonical.content = serde_json::json!({});
                        }
                    }
                }
            }
        }

        mrgd_core::wall_eprintln!(
            "[matrix-hs] ALIAS_RELINQUISHED: alias={alias:?} \
             lost grow-set conflict to winner={winner_claimant:?}. \
             Cleared this room's stale canonical_alias, if it named this alias. \
             Full re-point (new alias assignment, client notification) deferred — \
             see [see docs/DESIGN.md]"
        );
        Ok(())
    }

    // AppState::issue_uia_session:start
    //   purpose: Mint a new UIA session ID and store it in uia_sessions.
    //            The ID format is "uia_<N>" where N is a monotonically increasing u64.
    //            No Math/rand dependency — the AtomicU64 counter is sufficient for
    //            in-process uniqueness.
    //   input:  none
    //   output: Ok(String) — the new session ID; Err(String) on mutex poison
    //   sideEffects: increments uia_seq; inserts into self.uia_sessions
    // AppState::issue_uia_session:end
    pub fn issue_uia_session(&self) -> Result<String, String> {
        let n = self.uia_seq.fetch_add(1, Ordering::Relaxed);
        let id = format!("uia_{n}");
        let mut sessions = self.uia_sessions.lock().map_err(|e| e.to_string())?;
        sessions.insert(id.clone());
        Ok(id)
    }

    // AppState::consume_uia_session:start
    //   purpose: Check if a UIA session ID is valid and remove it (one-shot use).
    //            Returns true if the session was present and has been consumed.
    //            Returns false if the session ID is unknown.
    //   input:  session_id — string to look up
    //   output: Ok(bool) — true = consumed; false = not found; Err(String) on mutex poison
    //   sideEffects: removes from self.uia_sessions if present
    // AppState::consume_uia_session:end
    pub fn consume_uia_session(&self, session_id: &str) -> Result<bool, String> {
        let mut sessions = self.uia_sessions.lock().map_err(|e| e.to_string())?;
        Ok(sessions.remove(session_id))
    }

    // AppState::add_device:start
    //   purpose: Record that a user has an active device (login or registration).
    //            Clears any prior revocation for that (user, device) pair, and
    //            journals the clearing when there was one, so the next replay
    //            does not bring the revocation back.
    //   sideEffects: mutates self.devices and self.revoked_devices; appends an
    //                un-revoke record to revoked_devices.jsonl when a marker was set
    // AppState::add_device:end
    pub fn add_device(&self, user_id: &str, device_id: &str) -> Result<(), String> {
        if device_id.is_empty() {
            return Ok(());
        }
        let new = self.devices.lock().is_ok_and(|devices| {
            devices.get(user_id).is_none_or(|set| !set.contains(device_id))
        });
        if new {
            self.remember_device(user_id, device_id, json!(true))?;
        }
        let slot = (user_id.to_string(), device_id.to_string());
        if self.revoked_devices.lock().is_ok_and(|revoked| revoked.contains(&slot)) {
            self.persist_device_unrevoked(user_id, device_id)?;
            if let Ok(mut revoked) = self.revoked_devices.lock() {
                revoked.remove(&slot);
            }
        }
        Ok(())
    }

    // AppState::list_devices:start
    //   purpose: Return the tracked active device IDs for a user, sorted.
    //            None means "no tracked device list" (legacy callers fall back).
    //   sideEffects: none
    // AppState::list_devices:end
    pub fn list_devices(&self, user_id: &str) -> Option<Vec<String>> {
        let devices = self.devices.lock().ok()?;
        devices.get(user_id).map(|set| {
            let mut v: Vec<String> = set.iter().cloned().collect();
            v.sort();
            v
        })
    }

    // AppState::listed_devices:start
    //   purpose: The device IDs GET /devices reports for a user: the tracked
    //            active set, or the registration record's single device for a
    //            legacy account whose device set was never tracked. It is the
    //            ONE listing source: keys/query reads it too, so a device key is
    //            never served for a device /devices does not list.
    //   sideEffects: none
    // AppState::listed_devices:end
    pub fn listed_devices(&self, user_id: &str) -> Vec<String> {
        self.list_devices(user_id).unwrap_or_else(|| {
            self.users
                .lock()
                .ok()
                .and_then(|users| {
                    let localpart = user_id.strip_prefix('@')?.split(':').next()?;
                    users
                        .get(localpart)
                        .filter(|r| !r.device_id.is_empty())
                        .map(|r| vec![r.device_id.clone()])
                })
                .unwrap_or_default()
        })
    }

    // AppState::remove_device:start
    //   purpose: Remove a device from the active set, revoke its token, drop its
    //            to-device queue/delivery state, and purge its E2EE material
    //            (device_keys, one-time keys) so keys/query stops returning a
    //            device /devices no longer lists. Records a device-list change so
    //            /sync sends device_lists.changed/left to the user and peers.
    //            The token revocation is journalled so a restart does not
    //            resurrect it.
    //   sideEffects: mutates devices, revoked_devices, to-device queues,
    //                e2ee.device_keys/device_otks; appends delete and revoke
    //                records to the key journals; bumps device_list_changes
    // AppState::remove_device:end
    pub fn remove_device(&self, user_id: &str, device_id: &str) {
        // Refused (and logged) when it cannot be written; the revocation below holds anyway.
        let _ = self.remember_device(user_id, device_id, Value::Null);
        // A device that is gone is not notified any more.
        if let Err(e) = self.change_pushers(|map| {
            map.retain(|key, p| key.0 != user_id || p.device_id != device_id)
        }) {
            mrgd_core::wall_eprintln!("[matrix-hs] pushers: removing a device's: {e}");
        }
        let newly_revoked = self
            .revoked_devices
            .lock()
            .map(|mut revoked| revoked.insert((user_id.to_string(), device_id.to_string())))
            .unwrap_or(false);
        if newly_revoked {
            let _ = self.persist_device_revoked(user_id, device_id); // queued
        }
        let key = (user_id.to_string(), device_id.to_string());
        if let Ok(mut queue) = self.to_device.to_device_queue.lock() {
            queue.remove(&key);
        }
        if let Ok(mut guard) = self.to_device.to_device_delivered_ids.lock() {
            guard.remove(&key);
        }
        if let Ok(mut dk) = self.e2ee.device_keys.lock() {
            dk.remove(&key);
        }
        if let Ok(mut otks) = self.e2ee.device_otks.lock() {
            otks.remove(&key);
        }
        let _ = self.persist_device_keys_deleted(user_id, device_id); // queued
        let _ = self.persist_device_otks_deleted(user_id, device_id); // queued
        let _ = self.mark_device_list_changed(user_id);
    }

    // AppState::device_revoked:start
    //   purpose: Whether an access token for (user_id, device_id) has been revoked
    //            by device deletion.
    //   sideEffects: none
    // AppState::device_revoked:end
    pub fn device_revoked(&self, user_id: &str, device_id: &str) -> bool {
        self.revoked_devices
            .lock()
            .map(|g| g.contains(&(user_id.to_string(), device_id.to_string())))
            .unwrap_or(false)
    }

    // AppState::touch_device_seen:start
    //   purpose: Record the last time a device successfully authenticated, feeding
    //            GET /devices last_seen_ts. Best-effort presence cache only.
    //   input:  user_id, device_id from the verified token
    //   sideEffects: upserts device_seen[(user, device)] = now unix ms; lock poison ignored
    // AppState::touch_device_seen:end
    pub fn touch_device_seen(&self, user_id: &str, device_id: &str) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        if let Ok(mut seen) = self.device_seen.lock() {
            seen.insert((user_id.to_string(), device_id.to_string()), now);
        }
    }

    // AppState::device_seen_ts:start
    //   purpose: Read the last-seen unix millis for one device.
    //   output: Some(ms) for tracked devices; None for devices seen before tracking
    //   sideEffects: none (read-only lock)
    // AppState::device_seen_ts:end
    pub fn device_seen_ts(&self, user_id: &str, device_id: &str) -> Option<u64> {
        self.device_seen
            .lock()
            .ok()
            .and_then(|g| g.get(&(user_id.to_string(), device_id.to_string())).copied())
    }

    // AppState::enqueue_to_device:start
    //   purpose: Enqueue one to-device message for (target_user, target_device), assigning
    //            it a fresh position from the SAME global stream_pos counter used for room
    //            sync (so a single since-token space covers both). Idempotent per msg_id —
    //            two-tier, because `to_device_seen` is now an in-flight index that drains
    //            on delivery (see ToDevice::to_device_seen):
    //              1. to_device_delivered_ids (bounded per-device ring): a gossip redrain
    //                 of a message this device ALREADY received is a silent no-op. This is
    //                 the red line — without it, evicting from `seen` on delivery would let
    //                 a late redrain re-enqueue and re-deliver on the next /sync forever.
    //              2. to_device_seen (in-flight set): a duplicate of a message still
    //                 PENDING (not yet delivered) — direct send + gossip loop-back racing
    //                 before the device fetches — is a silent no-op.
    //            This is what makes it safe for the PUT handler to enqueue locally AND
    //            publish cross-node gossip unconditionally: the gossip may loop back to the
    //            publishing node's own subscriber (cluster feature) and would otherwise
    //            double-store the same message.
    //
    //            The position is minted UNDER the to_device_queue lock, so vec order
    //            equals pos order (drain hands entries out in vec order). A msg_id
    //            already in the queue is not pushed again.
    //   input:  target_user, target_device — recipient identity;
    //           sender — verified sender user_id;
    //           event_type — to-device event type (e.g. "m.room_key_request");
    //           content — event content JSON;
    //           msg_id — caller-computed dedup key, unique per (sender, txn_id, target_user,
    //                    target_device)
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: on accept, mutates to_device_seen + to_device_queue; appends one JSON
    //                line to data_dir/to_device.jsonl when persistence is enabled; wakes
    //                long-poll /sync waiters via self.notify (shared with room-event delivery)
    // AppState::enqueue_to_device:end
    pub fn enqueue_to_device(
        &self,
        target_user: &str,
        target_device: &str,
        sender: &str,
        event_type: &str,
        content: &Value,
        msg_id: &str,
    ) -> Result<(), String> {
        self.queue_to_device(target_user, target_device, sender, event_type, content, msg_id, false)
    }

    // CONTRACT: `enqueue_to_device` for what a peer sent: it is kept even if the
    // disk refuses it now, and written later.
    pub fn enqueue_to_device_from_peer(
        &self,
        target_user: &str,
        target_device: &str,
        sender: &str,
        event_type: &str,
        content: &Value,
        msg_id: &str,
    ) -> Result<(), String> {
        self.queue_to_device(target_user, target_device, sender, event_type, content, msg_id, true)
    }

    #[allow(clippy::too_many_arguments)]
    fn queue_to_device(
        &self,
        target_user: &str,
        target_device: &str,
        sender: &str,
        event_type: &str,
        content: &Value,
        msg_id: &str,
        from_peer: bool,
    ) -> Result<(), String> {
        {
            // BOTH locks are held here, in the SAME order the drain handoff takes them
            // (seen -> delivered_ids), so this dedup check is atomic against a concurrent
            // delivery's seen->ring handoff. That closes the window a two-lock split left
            // open: with tier-1 under guard and tier-2 under seen separately, a redrain
            // could pass tier-1 (ring still empty because the id was still in seen) and
            // then lose the race — a concurrent drain hands the id off seen->ring — so by
            // the time tier-2 ran, seen no longer held it, insert succeeded, and the acked
            // message was re-enqueued (redelivered) in the same run. Under both locks the
            // handoff cannot run mid-check: the id is either still in seen (tier-2 catches
            // it) or already in the ring (tier-1 catches it), never neither.
            //
            // Lock order is seen -> delivered_ids everywhere (this block and the drain
            // handoff both use it), so there is no inversion. Neither lock is held while
            // enqueue later waits for to_device_queue, so enqueue never forms a cycle with
            // drain (which holds queue and then takes seen/guard).
            let mut seen = self
                .to_device
                .to_device_seen
                .lock()
                .map_err(|e| e.to_string())?;
            let guard = self
                .to_device
                .to_device_delivered_ids
                .lock()
                .map_err(|e| e.to_string())?;

            // Tier 1: already DELIVERED to this device (bounded redrain guard) — a gossip
            // redrain of an acked message must not re-enqueue it.
            if guard
                .get(&(target_user.to_string(), target_device.to_string()))
                .is_some_and(|ring| ring.iter().any(|m| m == msg_id))
            {
                return Ok(());
            }
            // Tier 2: still IN FLIGHT (pending, not yet delivered) — duplicate direct send
            // or gossip loop-back racing before the device fetches.
            if !seen.insert(msg_id.to_string()) {
                // Already enqueued (direct send or an earlier gossip delivery) — no-op.
                return Ok(());
            }
        }

        let ev = serde_json::json!({
            "sender":  sender,
            "type":    event_type,
            "content": content,
        });

        let mut queue = self
            .to_device
            .to_device_queue
            .lock()
            .map_err(|e| e.to_string())?;
        let pending = queue
            .entry((target_user.to_string(), target_device.to_string()))
            .or_default();
        // Dedup by msg id under the same lock: a message already queued must not take
        // a second position. The seen set above drops it earlier; this keeps the queue
        // itself free of duplicates.
        if pending.iter().any(|(_, id, _)| id == msg_id) {
            return Ok(());
        }
        // Mint the position INSIDE the queue lock. The queue is handed out in vec
        // order, so a position minted before the lock lets a later writer push first
        // and a device receive a lower-pos message after a higher one.
        let pos = self.take_pos();
        // Persist UNDER the queue lock: each message has a distinct pos and the
        // journal must be in pos order, replay keeping file order.
        if from_peer {
            if let Some(dir) = &self.persist.data_dir {
                let record = Self::to_device_line(target_user, target_device, sender, event_type, content, msg_id, pos);
                let _ = self.write_or_queue(dir.join("to_device.jsonl"), &record);
            }
        } else if let Err(e) = self.persist_to_device(target_user, target_device, sender, event_type, content, msg_id, pos) {
            // Not saved, not sent: the sender's retry must not be taken for a repeat.
            if pending.is_empty() {
                queue.remove(&(target_user.to_string(), target_device.to_string()));
            }
            drop(queue);
            if let Ok(mut seen) = self.to_device.to_device_seen.lock() {
                seen.remove(msg_id);
            }
            return Err(e);
        }
        pending.push((pos, msg_id.to_string(), ev));
        drop(queue);

        self.notify.notify_waiters();
        Ok(())
    }

    // AppState::drain_to_device:start
    //   purpose: The pending to-device messages of a device, dropping those its
    //            client has acknowledged. A message stays until the client asks
    //            with a token that covers it: a response that never arrived loses
    //            nothing. A response with next_batch N carries every message
    //            below N (positions are taken under the queue lock, and N is read
    //            before the queue), so a token N acknowledges exactly those.
    //            Dropped ids leave `to_device_seen` for the bounded ring
    //            to_device_delivered_ids, which keeps a late gossip copy from
    //            being queued again, and the journal is compacted.
    //   input:  user_id, device_id; since — the client's token, only one of this
    //           server's exact tokens (token_is_exact), None acknowledges nothing;
    //           until — the next_batch of the response being built
    //   output: Ok(events {"sender","type","content"}), oldest first
    //   sideEffects: mutates to_device_queue; rewrites data_dir/to_device.jsonl
    //                when something was acknowledged
    // AppState::drain_to_device:end
    pub fn drain_to_device(
        &self,
        user_id: &str,
        device_id: &str,
        since: Option<u64>,
        until: u64,
    ) -> Result<Vec<Value>, String> {
        let mut queue = self
            .to_device
            .to_device_queue
            .lock()
            .map_err(|e| e.to_string())?;
        let key = (user_id.to_string(), device_id.to_string());

        let Some(entries) = queue.get_mut(&key) else {
            return Ok(Vec::new());
        };
        // Oldest-first FIFO.
        entries.sort_by_key(|(pos, _, _)| *pos);
        let acked = entries.partition_point(|(pos, _, _)| since.is_some_and(|s| *pos < s));
        let acked: Vec<String> = entries.drain(..acked).map(|(_, msg_id, _)| msg_id).collect();
        let deliver: Vec<Value> = entries
            .iter()
            .take_while(|(pos, _, _)| *pos < until)
            .map(|(_, _, ev)| ev.clone())
            .collect();

        if !acked.is_empty() {
            // The queue lock is still held: enqueue_to_device persists under it,
            // so nothing is appended between collecting the ids and rewriting.
            if let Some(ref dir) = self.persist.data_dir {
                let keep_ids: HashSet<String> = queue
                    .values()
                    .flat_map(|v| v.iter().map(|(_, msg_id, _)| msg_id.clone()))
                    .collect();
                crate::persist::compact_to_device_journal(dir, &keep_ids);
            }
            // Both locks, in the order enqueue_to_device takes them, so an id is
            // never seen in neither set.
            let mut seen = self
                .to_device
                .to_device_seen
                .lock()
                .map_err(|e| e.to_string())?;
            let mut guard = self
                .to_device
                .to_device_delivered_ids
                .lock()
                .map_err(|e| e.to_string())?;
            let ring = guard.entry(key).or_default();
            for msg_id in &acked {
                seen.remove(msg_id);
                if let Some(at) = ring.iter().position(|m| m == msg_id) {
                    ring.remove(at);
                }
                ring.push_back(msg_id.clone());
                while ring.len() > TO_DEVICE_DELIVERED_GUARD {
                    ring.pop_front();
                }
            }
        }

        Ok(deliver)
    }

    // AppState::memprobe_struct_gauges:start
    //   purpose: The three per-structure counters the soak recorder's memprobe
    //            line now carries — to_device_seen, the typing map's OUTER room
    //            keys, and uia_sessions. These are exactly the three structures
    //            the recorder's banner used to list as "not observable from
    //            outside the process": a soak number could say memory grew but
    //            not which of them held it. Reading them here turns that from an
    //            argument into a csv column. Read-only, three short
    //            lock-and-count reads, no mutation; called only from the sampler
    //            thread when a probe fires, never from a request path, so it adds
    //            nothing to the hot path.
    //   input:  none
    //   output: (to_device_seen, typing_outer_room_keys, uia_sessions)
    //   sideEffects: none (each lock is taken and released in turn; a poisoned
    //                lock reads as 0 rather than panicking a probe)
    // AppState::memprobe_struct_gauges:end
    pub fn memprobe_struct_gauges(&self) -> (usize, usize, usize) {
        let to_device_seen = self
            .to_device
            .to_device_seen
            .lock()
            .map(|g| g.len())
            .unwrap_or(0);
        let typing_outer = self.ephemeral.typing.lock().map(|g| g.len()).unwrap_or(0);
        let uia_sessions = self.uia_sessions.lock().map(|g| g.len()).unwrap_or(0);
        (to_device_seen, typing_outer, uia_sessions)
    }

    // AppState::new_media_id:start
    //   purpose: Mint a fresh, unguessable media_id for a POST upload. 24 random bytes
    //            (OsRng) base64url-nopad encoded — same building blocks auth.rs already
    //            uses for token nonces, no new crate. Collision probability is
    //            astronomically small (192 bits of entropy); no uniqueness check against
    //            the media map is performed (mirrors event_id / token generation elsewhere
    //            in this codebase, which also do not re-check).
    //   input:  none
    //   output: String — URL-safe media_id with no path-unsafe characters
    //   sideEffects: reads from OsRng
    // AppState::new_media_id:end
    pub fn new_media_id() -> String {
        use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
        use rand::{rngs::OsRng, RngCore};
        let mut buf = [0u8; 24];
        OsRng.fill_bytes(&mut buf);
        URL_SAFE_NO_PAD.encode(buf)
    }

    // AppState::max_media_upload_bytes:start
    //   purpose: Return the configured maximum upload size in bytes for
    //            GET .../media/config's "m.upload.size" and for upload-size enforcement.
    //            Reads MATRIX_HS_MEDIA_MAX_BYTES once per call (cheap env lookup; no
    //            caching needed — this is not a hot path). Defaults to 50 MiB, a common
    //            Synapse default or of that order of magnitude, when unset or unparsable.
    //   input:  none
    //   output: u64 — max upload size in bytes
    //   sideEffects: reads an environment variable
    // AppState::max_media_upload_bytes:end
    pub fn max_media_upload_bytes(&self) -> u64 {
        std::env::var("MATRIX_HS_MEDIA_MAX_BYTES")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(50 * 1024 * 1024)
    }

    // AppState::store_media:start
    //   purpose: Store one uploaded media blob under `media_id`, owned by this node
    //            (owner_node = self.server_name). Inserts into the in-memory media map
    //            (always) and, when persistence is enabled, fsyncs the blob + a
    //            content-type sidecar to disk via persist_media_blob so it survives a
    //            restart (see persist::replay_media).
    //   input:  media_id — the id to store under (from new_media_id());
    //           content_type — the client-supplied Content-Type (already defaulted by
    //           the caller if absent); bytes — raw file contents
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: inserts into self.media.media; (persist enabled) writes two files under
    //                <data_dir>/media/
    // AppState::store_media:end
    pub fn store_media(
        &self,
        media_id: &str,
        content_type: &str,
        bytes: Vec<u8>,
    ) -> Result<(), String> {
        self.persist_media_blob(media_id, content_type, &bytes)?;
        // MEMORY (gamma-33, 2026-08-25): when persistence is on, the disk
        // copy is the source of truth and the in-RAM map holds ONLY the index
        // (empty-bytes sentinel) — get_media loads the blob from disk on
        // demand. Retaining every uploaded blob here leaked at the exact rate
        // media arrived: the camera pipeline uploads ~5 MiB clips around the
        // clock, RSS+swap grew 8-9 GiB/day on an otherwise idle node, and the
        // ~20 GiB anon footprint matched the on-disk media dir 1:1. Without
        // persistence (in-memory mode, every non-persist test) the full bytes
        // stay in RAM as before — there is no disk copy to fall back on.
        let ram_bytes = if self.persist.enabled() {
            Arc::new(Vec::new())
        } else {
            Arc::new(bytes)
        };
        let mut guard = self.media.media.lock().map_err(|e| e.to_string())?;
        guard.insert(
            media_id.to_string(),
            MediaEntry {
                content_type: content_type.to_string(),
                bytes: ram_bytes,
                owner_node: self.server_name.clone(),
            },
        );
        Ok(())
    }

    // AppState::get_media:start
    //   purpose: Look up a stored media blob by media_id. Local-node only — does NOT
    //            attempt any cross-node fetch (see routes/media.rs module header for the
    //            deferred cross-node seam); callers that need cross-node behaviour must
    //            invoke that seam themselves on a None result.
    //   input:  media_id
    //   output: Some(MediaEntry) clone if present locally; None if absent or mutex poisoned
    //   sideEffects: none
    // AppState::get_media:end
    pub fn get_media(&self, media_id: &str) -> Option<MediaEntry> {
        let mut entry = self.media.media.lock().ok()?.get(media_id).cloned()?;
        // Persisted mode: the map holds only the index — load the blob from
        // disk on demand (gamma-33: retaining it in RAM leaked at the rate
        // media arrived). An empty index entry whose file is gone (operator
        // pruned data/media) returns None — a missing blob, not an empty one.
        if entry.bytes.is_empty() && self.persist.enabled() {
            let bytes = self.load_media_blob_from_disk(media_id)?;
            entry.bytes = Arc::new(bytes);
        }
        Some(entry)
    }

    // AppState::load_media_blob_from_disk:start
    //   purpose: Read one persisted media blob back from
    //            <data_dir>/media/<sanitized_media_id>. Mirrors
    //            persist_media_blob's layout exactly (same sanitizer, same
    //            filename derivation). Best-effort: any fs error → None, which
    //            get_media surfaces as "not held".
    //   input:  media_id
    //   output: Some(bytes) if the file exists and reads; None otherwise
    //   sideEffects: one file read
    // AppState::load_media_blob_from_disk:end
    fn load_media_blob_from_disk(&self, media_id: &str) -> Option<Vec<u8>> {
        let dir = self.persist.data_dir.as_ref()?;
        let path = dir
            .join("media")
            .join(crate::persist::sanitize_filename(media_id));
        std::fs::read(&path).ok()
    }

    // AppState::cache_media_from_peer:start
    //   purpose: Store a blob fetched from another node. Differs from store_media in
    //            the one way that matters: owner_node is preserved from the peer
    //            rather than overwritten with this node's name, so a cached copy does
    //            not claim to be the original.
    //            Persisted like any upload when a data_dir is set — a blob worth
    //            fetching once is worth surviving a restart, and it means a node that
    //            has served a room's media can keep serving it even if the uploader
    //            never comes back. The trade is disk: every node that reads a blob
    //            eventually keeps it.
    //   input:  media_id; entry — as returned by ClusterState::fetch_media
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: inserts into self.media.media; (persist enabled) writes two files
    //                under <data_dir>/media/
    // AppState::cache_media_from_peer:end
    pub fn cache_media_from_peer(&self, media_id: &str, entry: &MediaEntry) -> Result<(), String> {
        self.persist_media_blob(media_id, &entry.content_type, &entry.bytes)?;
        // Same index-only rule as store_media under persistence (gamma-33):
        // the bytes were needed to write the disk copy, not to be retained.
        let mut indexed = entry.clone();
        if self.persist.enabled() {
            indexed.bytes = Arc::new(Vec::new());
        }
        let mut guard = self.media.media.lock().map_err(|e| e.to_string())?;
        guard.insert(media_id.to_string(), indexed);
        Ok(())
    }

    // AppState::ensure_room:start
    //   purpose: Ensure the room exists in the rooms map (creates an empty RoomLog if absent).
    //            Called by send-event and createRoom to initialise rooms lazily.
    //   input:  room_id — string key
    //   output: () — room is guaranteed to exist in rooms map after this call
    //   sideEffects: may insert a new empty RoomLog into self.rooms
    // AppState::ensure_room:end
    pub fn ensure_room(&self, room_id: &str) {
        let mut rooms = self.lock_rooms();
        let log = rooms.entry(room_id.to_string()).or_default();
        log.set_ram_window(self.roomlog_ram_window);
    }

    // AppState::ensure_room_state:start
    //   purpose: Ensure both rooms and room_state have entries for room_id.
    //            Called by createRoom and join handlers.
    //   input:  room_id — string key
    //   output: () — both maps have an entry for room_id after this call
    //   sideEffects: may insert into self.rooms and self.room_state
    // AppState::ensure_room_state:end
    pub fn ensure_room_state(&self, room_id: &str) {
        self.ensure_room(room_id);
        let mut rs = self.room_state.lock().expect("room_state mutex poisoned");
        rs.entry(room_id.to_string()).or_default();
        let mut rt = self
            .room_timeline
            .lock()
            .expect("room_timeline mutex poisoned");
        rt.entry(room_id.to_string()).or_default();
    }

    // AppState::resolve_room_id:start
    //   purpose: Resolve a room identifier that may be a room_id ("!id:server") OR a
    //            room alias ("#alias:server") to the canonical room_id.
    //            Room-scoped CS-API endpoints nominally take a room_id, but some real
    //            clients (matrix-nio / matrix-commander --tail) pass the alias directly
    //            in the {roomId} path slot.  Accepting both is a harmless leniency that
    //            broadens client compat; a non-alias input is returned unchanged.
    //   input:  id_or_alias — room_id or alias from the request path
    //   output: String — resolved room_id if id_or_alias is a known alias, else the
    //                     input unchanged.
    //   sideEffects: none (read-only lock of aliases)
    // AppState::resolve_room_id:end
    pub fn resolve_room_id(&self, id_or_alias: &str) -> String {
        if id_or_alias.starts_with('#') {
            if let Ok(aliases) = self.aliases.lock() {
                if let Some(room_id) = aliases.get(id_or_alias) {
                    return room_id.clone();
                }
            }
        }
        id_or_alias.to_string()
    }

    // AppState::base_url_for_request:start
    //   purpose: Return the base URL to advertise to clients.
    //            Uses public_base_url if set, else constructs from host header, else localhost.
    //   input:  host_header — optional Host header value from the request
    //   output: String base URL (e.g. "http://localhost")
    //   sideEffects: none
    // AppState::base_url_for_request:end
    pub fn base_url_for_request(&self, host_header: Option<&str>) -> String {
        if let Some(ref url) = self.public_base_url {
            return url.clone();
        }
        if let Some(host) = host_header {
            return format!("http://{host}");
        }
        format!("http://{}", self.server_name)
    }

    // ── Ephemeral EDUs: typing / receipts / read markers ──────────────────────
    //
    // DESIGN NOTE (typing):
    //   `typing` holds ONLY the user_ids this node itself has been told are typing
    //   (room_id → user_id → expiry_ms).  It is the local source of truth that
    //   put_typing (routes/ephemeral.rs) mutates directly.
    //   `typing_remote` holds the last full snapshot published by EACH remote node
    //   for a room (room_id → node_id → user_id → expiry_ms).  Bucketing by
    //   node_id (rather than flattening into one shared map) means a node's
    //   "stopped typing" update — which republishes its OWN snapshot without that
    //   user — correctly clears the entry on every other node on the next drain,
    //   without needing an explicit tombstone/remove message.  This is a plain
    //   last-writer-wins register per (room_id, node_id): commutative, idempotent,
    //   and self-healing (a lost/duplicated snapshot converges on the next publish).
    //   typing_user_ids() unions the local view with every remote bucket, filtering
    //   out anything past its expiry (lazy expiry at read time — no background
    //   sweep thread needed).
    //
    // DESIGN NOTE (receipts):
    //   `receipts` is a single shared map keyed by room_id → user_id → (receipt_type,
    //   event_id, ts_ms).  Only the newest ts per (room,user,type) key wins — a
    //   plain LWW-register merge, applied identically whether the write is local
    //   (post_receipt/post_read_markers) or came from a remote node via
    //   drain_cluster_ephemeral.  Cross-node conflicts are not expected in practice
    //   (a user's client talks to one home node), but the LWW rule keeps the merge
    //   safe (commutative/idempotent) regardless.
    //
    // DESIGN NOTE (fully_read):
    //   `fully_read` is node-local only — NOT replicated across the cluster. The
    //   user's devices on this node are told of it as room account data.

    // AppState::set_typing:start
    //   purpose: Record (or clear) this node's local view of `user_id` typing in
    //            `room_id`.  typing=true inserts an expiry timestamp clamped to
    //            [1ms, 120s] from now (guards against a client sending 0 or an
    //            absurdly large timeout); typing=false removes the entry outright.
    //   input:  room_id, user_id; typing — start/stop; timeout_ms — client-supplied
    //           timeout (only meaningful when typing=true)
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: mutates self.ephemeral.typing[room_id]; a user who starts
    //            or stops is a change in the stream, one who goes on is not
    // AppState::set_typing:end
    pub fn set_typing(
        &self,
        room_id: &str,
        user_id: &str,
        typing: bool,
        timeout_ms: u64,
    ) -> Result<(), String> {
        let mut guard = self.ephemeral.typing.lock().map_err(|e| e.to_string())?;
        let room_map = guard.entry(room_id.to_string()).or_default();
        let before = if typing {
            let capped = timeout_ms.clamp(1, TYPING_MAX_MS);
            room_map.insert(user_id.to_string(), now_ms() + capped)
        } else {
            room_map.remove(user_id)
        };
        drop(guard);
        if before.is_some() != typing {
            self.note_change(Change::Typing, room_id, "");
        }
        Ok(())
    }

    // AppState::typing_snapshot_local:start
    //   purpose: Return a clone of this node's local (non-expired) typing map for
    //            `room_id` — the payload cluster mode publishes to remote nodes.
    //   input:  room_id
    //   output: HashMap<user_id, expiry_ms> (empty if room absent or lock poisoned)
    //   sideEffects: none (prunes expired entries from self.ephemeral.typing as a side benefit)
    // AppState::typing_snapshot_local:end
    pub fn typing_snapshot_local(&self, room_id: &str) -> HashMap<String, u64> {
        self.end_typing(room_id);
        let guard = self.ephemeral.typing.lock();
        guard.ok().and_then(|g| g.get(room_id).cloned()).unwrap_or_default()
    }

    // CONTRACT: Drop those whose time to be seen typing in the room is over, here
    // and on other nodes; that is a change in the stream as a stop is.
    fn end_typing(&self, room_id: &str) {
        let now = now_ms();
        let mut ended = false;
        let mut keep = |users: &mut HashMap<String, u64>| {
            let held = users.len();
            users.retain(|_, expiry| *expiry > now);
            ended |= users.len() < held;
            !users.is_empty()
        };
        if let Ok(mut guard) = self.ephemeral.typing.lock() {
            if guard.get_mut(room_id).is_some_and(|users| !keep(users)) {
                guard.remove(room_id);
            }
        }
        if let Ok(mut guard) = self.ephemeral.typing_remote.lock() {
            if let Some(nodes) = guard.get_mut(room_id) {
                nodes.retain(|_, users| keep(users));
            }
        }
        if ended {
            self.note_change(Change::Typing, room_id, "");
        }
    }

    // AppState::merge_typing_remote:start
    //   purpose: Replace the cached typing bucket for `node_id` in `room_id` with a
    //            freshly received snapshot (last-writer-wins per node — see the
    //            design note above).  Called by drain_cluster_ephemeral for every
    //            blob pulled off the "typing" Zenoh key.
    //   input:  room_id; node_id — the publishing node's server_name;
    //           users — that node's full typing snapshot for this room
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: mutates self.ephemeral.typing_remote[room_id][node_id]
    // AppState::merge_typing_remote:end
    pub fn merge_typing_remote(
        &self,
        room_id: &str,
        node_id: &str,
        users: HashMap<String, u64>,
    ) -> Result<(), String> {
        let mut guard = self
            .ephemeral
            .typing_remote
            .lock()
            .map_err(|e| e.to_string())?;
        let who = |users: &HashMap<String, u64>| users.keys().cloned().collect::<HashSet<_>>();
        let now = who(&users);
        let before = guard.entry(room_id.to_string()).or_default().insert(node_id.to_string(), users);
        drop(guard);
        if before.as_ref().map(who).unwrap_or_default() != now {
            self.note_change(Change::Typing, room_id, "");
        }
        Ok(())
    }

    // AppState::typing_user_ids:start
    //   purpose: Return the current (non-expired) set of user_ids typing in
    //            `room_id` — the union of this node's local view and every remote
    //            node's last-published bucket.  Expired entries are dropped at
    //            read time (see end_typing).  Sorted for a deterministic
    //            response body.
    //   input:  room_id
    //   output: Vec<String> (empty if nobody is typing / on mutex poison)
    //   sideEffects: none
    // AppState::typing_user_ids:end
    pub fn typing_user_ids(&self, room_id: &str) -> Vec<String> {
        self.end_typing(room_id);
        let mut ids: HashSet<String> = HashSet::new();
        if let Ok(guard) = self.ephemeral.typing.lock() {
            ids.extend(guard.get(room_id).into_iter().flat_map(|users| users.keys().cloned()));
        }
        if let Ok(guard) = self.ephemeral.typing_remote.lock() {
            let nodes = guard.get(room_id).into_iter().flat_map(|nodes| nodes.values());
            ids.extend(nodes.flat_map(|users| users.keys().cloned()));
        }
        let mut out: Vec<String> = ids.into_iter().collect();
        out.sort();
        out
    }

    // AppState::set_receipt:start
    //   purpose: Record a read receipt for (room_id, user_id, receipt_type),
    //            applying last-writer-wins on ts_ms — an older/duplicate/replayed
    //            receipt (ts_ms <= the currently stored one) is a no-op so this is
    //            safe to call from both the local HTTP path and the cluster drain
    //            path without an ordering guarantee between them.
    //   input:  room_id, user_id, receipt_type (e.g. "m.read", "m.read.private"),
    //           event_id — the event the receipt points at, ts_ms — receipt time
    //   output: Ok(true) if this write was newer and got applied; Ok(false) if a
    //           newer/equal receipt was already stored (no-op); Err(String) on
    //           mutex poison
    //   sideEffects: mutates self.ephemeral.receipts[room_id][user_id] when
    //           applied, a change in the stream: a private one for its author alone
    // AppState::set_receipt:end
    pub fn set_receipt(
        &self,
        room_id: &str,
        user_id: &str,
        receipt_type: &str,
        event_id: &str,
        ts_ms: u64,
    ) -> Result<bool, String> {
        let key = format!("{user_id}\u{0}{receipt_type}");
        let newer = || {
            self.ephemeral.receipts.lock().is_ok_and(|g| {
                g.get(room_id).and_then(|room| room.get(&key)).is_none_or(|(_, _, ts)| ts_ms > *ts)
            })
        };
        let line = ("receipt", &[room_id, user_id, receipt_type][..], json!([event_id, ts_ms]));
        let applied = self.remember(line, false, newer, || {
            let should_apply = newer();
            if should_apply {
                let mut guard = self.ephemeral.receipts.lock().map_err(|e| e.to_string())?;
                let room_map = guard.entry(room_id.to_string()).or_default();
                room_map.insert(key.clone(), (receipt_type.to_string(), event_id.to_string(), ts_ms));
            }
            Ok(should_apply)
        })?;
        if applied {
            let told = if receipt_type == "m.read.private" { user_id } else { "" };
            self.note_change(Change::Receipts, room_id, told);
        }
        Ok(applied)
    }

    // AppState::receipt_event_content:start
    //   purpose: Build the content object for an "m.receipt" ephemeral event from
    //            the current receipts recorded for `room_id`:
    //            {event_id: {receipt_type: {user_id: {"ts": ts_ms}}}} — the shape
    //            the Matrix spec requires (grouped by event_id, then receipt type).
    //   input:  room_id; viewer — the user the content is built for: an
    //           m.read.private receipt is shown to its author only
    //   output: Some(Value::Object(...)) if the viewer has receipts to see;
    //           None otherwise or if the lock is poisoned
    //   sideEffects: none
    // AppState::receipt_event_content:end
    pub fn receipt_event_content(&self, room_id: &str, viewer: &str) -> Option<Value> {
        let guard = self.ephemeral.receipts.lock().ok()?;
        let room_map = guard.get(room_id)?;
        if room_map.is_empty() {
            return None;
        }

        // event_id -> receipt_type -> user_id -> {"ts": ts}
        let mut by_event: HashMap<String, HashMap<String, serde_json::Map<String, Value>>> =
            HashMap::new();

        for (key, (receipt_type, event_id, ts)) in room_map.iter() {
            // key is "user_id\0receipt_type"; recover user_id (the part before \0).
            let user_id = key.split('\u{0}').next().unwrap_or(key.as_str());
            if receipt_type == "m.read.private" && user_id != viewer {
                continue;
            }
            let by_type = by_event.entry(event_id.clone()).or_default();
            let by_user = by_type.entry(receipt_type.clone()).or_default();
            by_user.insert(user_id.to_string(), json!({ "ts": ts }));
        }

        if by_event.is_empty() {
            return None;
        }
        let mut content = serde_json::Map::new();
        for (event_id, by_type) in by_event {
            let mut type_obj = serde_json::Map::new();
            for (receipt_type, by_user) in by_type {
                type_obj.insert(receipt_type, Value::Object(by_user));
            }
            content.insert(event_id, Value::Object(type_obj));
        }
        Some(Value::Object(content))
    }

    // AppState::set_fully_read:start
    //   purpose: Record the m.fully_read marker position for (room_id, user_id).
    //            Node-local only — see the design note above the ephemeral EDU
    //            section header (cross-node replication is out of scope here).
    //   input:  room_id, user_id, event_id — the event the marker points at
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: mutates self.ephemeral.fully_read[(room_id, user_id)], a
    //            change of the user's settings of the room
    // AppState::set_fully_read:end
    pub fn set_fully_read(
        &self,
        room_id: &str,
        user_id: &str,
        event_id: &str,
    ) -> Result<(), String> {
        let key = (room_id.to_string(), user_id.to_string());
        let changes = || {
            self.ephemeral.fully_read.lock().is_ok_and(|g| g.get(&key).map(String::as_str) != Some(event_id))
        };
        let line = ("fully_read", &[room_id, user_id][..], json!([event_id]));
        let moved = self.remember(line, false, changes, || {
            let mut guard = self.ephemeral.fully_read.lock().map_err(|e| e.to_string())?;
            Ok(guard.insert(key.clone(), event_id.to_string()).as_deref() != Some(event_id))
        })?;
        if moved {
            self.note_change(Change::Settings, room_id, user_id);
        }
        Ok(())
    }

    fn fully_read(&self, room_id: &str, user_id: &str) -> Option<String> {
        self.ephemeral.fully_read.lock().ok()?.get(&(room_id.to_string(), user_id.to_string())).cloned()
    }

    // ── E2EE device-list change tracking ──────────────────────────────────────

    // AppState::mark_device_list_changed:start
    //   purpose: Record that `user_id`'s device list changed — called on keys/upload
    //            (device_keys present), register (device add), and deactivate/logout
    //            (device removal). Draws a fresh position from the SAME global
    //            stream_pos counter used for room sync / to-device, so the change is
    //            ordered in the single since-token space; stores it as this user's
    //            latest change-pos (last-writer-wins register — only the most recent
    //            pos matters for "changed since N").
    //   input:  user_id — full MXID whose device list changed
    //   output: Ok(new_pos) on success; Err(String) on mutex poison
    //   sideEffects: mutates self.e2ee.device_list_changes; bumps stream_pos; wakes /sync
    //                long-poll waiters via self.notify
    // AppState::mark_device_list_changed:end
    pub fn mark_device_list_changed(&self, user_id: &str) -> Result<u64, String> {
        let mut guard = self
            .e2ee
            .device_list_changes
            .lock()
            .map_err(|e| e.to_string())?;
        // Mint the position INSIDE the register lock: a position handed out before it
        // can be inserted after a reader already took stream_pos as its since-token,
        // and device_list_changes_since (pos >= since) then skips the change forever.
        let pos = self.device_list_pos(user_id);
        guard.insert(user_id.to_string(), pos);
        drop(guard);
        self.notify.notify_waiters();
        Ok(pos)
    }

    // AppState::device_list_changes_since:start
    //   purpose: Return every user_id whose device list changed strictly after
    //            `since_pos` (its recorded change-pos > since_pos). Used by /sync and
    //            sliding-sync to compute the candidate set for device_lists.changed —
    //            the caller further filters this down to users sharing a room with
    //            the requester (see users_sharing_room_with).
    //   input:  since_pos — the incoming since-token's stream position
    //   output: Vec<String> of user_ids (unsorted); empty on mutex poison
    //   sideEffects: none
    //
    //   NOTE on the >= (not >) comparison: a since-token's numeric value is
    //   stream_pos.load() at response-build time — i.e. the position the NEXT new
    //   event will receive (fetch_add returns the pre-increment value). So the very
    //   next change after the token is issued gets pos == since_pos, not
    //   pos == since_pos + 1. This mirrors build_join_rooms's identical `pos >= n`
    //   convention for room-timeline events on incremental sync.
    // AppState::device_list_changes_since:end
    pub fn device_list_changes_since(&self, since_pos: u64) -> Vec<String> {
        match self.e2ee.device_list_changes.lock() {
            Ok(guard) => guard
                .iter()
                .filter(|(_, &pos)| pos >= since_pos)
                .map(|(u, _)| u.clone())
                .collect(),
            Err(_) => Vec::new(),
        }
    }

    // AppState::joined_members:start
    //   purpose: Return the user_ids of every CURRENT joined member of `room_id`
    //            (latest m.room.member state event per state_key, membership=="join").
    //            Used by routes/push.rs::dispatch_push to compute the notify
    //            candidate set for a newly-sent message. Mirrors get_room_members'
    //            scan pattern in routes/room_state.rs but returns bare user_ids
    //            instead of full event JSON.
    //   input:  room_id — canonical room_id (already alias-resolved by the caller)
    //   output: Vec<String> of joined user_ids (unsorted, may be empty); empty on
    //           mutex poison or unknown room
    //   sideEffects: none (read-only scan of room_state)
    // AppState::joined_members:end
    pub fn joined_members(&self, room_id: &str) -> Vec<String> {
        let Ok(guard) = self.room_state.lock() else {
            return Vec::new();
        };
        let Some(events) = guard.get(room_id) else {
            return Vec::new();
        };

        // room_state stores one entry per state event ever applied to a state_key;
        // take the LAST (most recent) m.room.member event per state_key to get
        // current membership, same convention as get_room_members's snapshot use
        // elsewhere assumes append-order == recency.
        let mut latest: HashMap<&str, &str> = HashMap::new();
        for ev in events {
            if ev.event_type == "m.room.member" {
                if let Some(membership) = ev.content.get("membership").and_then(|v| v.as_str()) {
                    latest.insert(ev.state_key.as_str(), membership);
                }
            }
        }
        latest
            .into_iter()
            .filter(|(_, membership)| *membership == "join")
            .map(|(user_id, _)| user_id.to_string())
            .collect()
    }

    // AppState::user_membership_in_room:start
    //   purpose: Look up a specific user's current membership state ("join",
    //            "invite", "leave", "ban", ...) in a room, from room_state's
    //            m.room.member event for (room_id, user_id). Building block for
    //            /sync's per-caller room filtering — see routes/sync.rs and
    //            routes/sliding_sync.rs, which previously returned EVERY room in
    //            the server to EVERY caller (including unauthenticated ones)
    //            with no membership check at all — a severe live-confirmed
    //            privacy bug (any registered account, even a brand-new one,
    //            could read every other room's full history via /sync).
    //   input:  room_id, user_id
    //   output: Some(membership_str) if an m.room.member event exists for this
    //           user in this room; None if the room or the membership event is
    //           unknown
    //   sideEffects: none (read-only)
    // AppState::user_membership_in_room:end
    pub fn user_membership_in_room(&self, room_id: &str, user_id: &str) -> Option<String> {
        let guard = self.room_state.lock().ok()?;
        let events = guard.get(room_id)?;
        events
            .iter()
            .find(|ev| ev.event_type == "m.room.member" && ev.state_key == user_id)
            .and_then(|ev| {
                ev.content
                    .get("membership")
                    .and_then(|v| v.as_str())
                    .map(String::from)
            })
    }

    // AppState::mark_redacted:start
    //   purpose: Record that `target_event_id` has been redacted by the given
    //            m.room.redaction client-event JSON. Called once by
    //            routes/redact.rs::put_redact_event right after the redaction event
    //            itself has been inserted into the RoomLog/timeline via
    //            routes/send.rs::insert_pdu. Idempotent: redacting an
    //            already-redacted event just overwrites with the latest redaction
    //            (last write wins — mirrors the CRDT LWW convention used elsewhere
    //            in this module; there is no "un-redact").
    //   input:  target_event_id — the event_id being redacted;
    //           redaction_event — full client-event JSON of the m.room.redaction event
    //   output: Result<(), String> — Err on mutex poison
    //   sideEffects: inserts/overwrites self.redactions[target_event_id]
    // AppState::mark_redacted:end
    // AppState::redaction_target:start
    //   purpose: If `ev` is an m.room.redaction, return the event_id it redacts —
    //            and normalise `ev` so the target is present at the top level.
    //
    //            Two shapes exist. Locally-issued redactions carry `redacts` at the
    //            top level; ones that arrived over the mesh carry it in `content`,
    //            because a Pdu replicates content and nothing else. Accept either,
    //            and leave the event carrying both, so a client sees the same shape
    //            whichever node it happens to be talking to.
    //
    //            Deliberately takes no locks: callers on the replication paths hold
    //            the room_timeline lock while building events, and must not acquire
    //            the redactions lock underneath it (read paths take those two in the
    //            opposite order). Extract here, record with mark_redacted after the
    //            timeline lock is released.
    //   input:  ev — a client-event JSON, mutated in place to carry top-level `redacts`
    //   output: Some(target_event_id) if this is a redaction naming a target, else None
    //   sideEffects: may insert a top-level "redacts" key into `ev`
    // AppState::redaction_target:end
    pub fn redaction_target(ev: &mut Value) -> Option<String> {
        if ev.get("type").and_then(|v| v.as_str()) != Some("m.room.redaction") {
            return None;
        }
        let target = ev
            .get("redacts")
            .and_then(|v| v.as_str())
            .or_else(|| {
                ev.get("content")
                    .and_then(|c| c.get("redacts"))
                    .and_then(|v| v.as_str())
            })?
            .to_string();
        if ev.get("redacts").is_none() {
            if let Some(obj) = ev.as_object_mut() {
                obj.insert("redacts".to_string(), Value::String(target.clone()));
            }
        }
        Some(target)
    }

    pub fn mark_redacted(
        &self,
        room_id: &str,
        target_event_id: &str,
        redaction_event: Value,
    ) -> Result<(), String> {
        let mut guard = self.redactions.lock().map_err(|e| e.to_string())?;
        // A redaction reaches only events of the room it was sent to.
        guard.insert((room_id.to_string(), target_event_id.to_string()), redaction_event);
        if self.redactions_max_entries > 0 && guard.len() > self.redactions_max_entries {
            // The redactions map is rebuilt on replay from the room journals
            // (persist.rs), so evicting entries here is safe — evicted redactions
            // are restored on restart. Eviction order from HashMap is arbitrary,
            // which is acceptable because the cap is a memory bound, not a
            // correctness bound.
            let excess = guard.len() - self.redactions_max_entries;
            let keys: Vec<(String, String)> = guard.keys().take(excess).cloned().collect();
            for key in &keys {
                guard.remove(key);
            }
        }
        Ok(())
    }

    // AppState::apply_redaction:start
    //   purpose: Read-side masking. Given a client-event JSON as stored in
    //            room_timeline, return it unchanged if its event_id has not been
    //            redacted, or a masked copy if it has: content stripped to {} and
    //            unsigned.redacted_because set to the recorded m.room.redaction
    //            event. event_id/type/sender/room_id/origin_server_ts are preserved.
    //            Called by every timeline read path — routes/sync.rs
    //            build_join_rooms, routes/room_state.rs get_room_messages,
    //            routes/sliding_sync.rs build_rooms — so redaction masking is
    //            applied uniformly regardless of which endpoint served the event.
    //   input:  room_id — the room the event was read from; ev — a client-event
    //           JSON value (must have an "event_id" field to be
    //           maskable; events without one, e.g. malformed input, pass through
    //           unchanged)
    //   output: Value — ev unchanged, or a masked clone
    //   sideEffects: none (read-only; on mutex poison, fails open and returns ev
    //                unchanged rather than panicking)
    // AppState::apply_redaction:end
    pub fn apply_redaction(&self, room_id: &str, ev: &Value) -> Value {
        let Some(event_id) = ev.get("event_id").and_then(|v| v.as_str()) else {
            return ev.clone();
        };
        let Ok(guard) = self.redactions.lock() else {
            return ev.clone();
        };
        let Some(redaction_event) = guard.get(&(room_id.to_string(), event_id.to_string())) else {
            return ev.clone();
        };

        json!({
            "event_id":         ev.get("event_id").cloned().unwrap_or(Value::Null),
            "type":             ev.get("type").cloned().unwrap_or(Value::Null),
            "sender":           ev.get("sender").cloned().unwrap_or(Value::Null),
            "room_id":          ev.get("room_id").cloned().unwrap_or(Value::Null),
            "origin_server_ts": ev.get("origin_server_ts").cloned().unwrap_or(Value::Null),
            "content":          json!({}),
            "unsigned":         { "redacted_because": redaction_event.clone() }
        })
    }

    // AppState::users_sharing_room_with:start
    //   purpose: Return the set of user_ids who are joined members of at least one
    //            room that `user_id` is ALSO a joined member of — the simplest
    //            correct approximation of "should this user's key changes be pushed
    //            to me" (Matrix requires this for /sync's device_lists.changed).
    //            SEAM: the spec-precise refinement scopes this to ENCRYPTED rooms
    //            only (rooms with an m.room.encryption state event); this server
    //            does not special-case that event type yet, so the coarser
    //            "any shared room" superset is used — safe (a client just runs an
    //            extra harmless keys/query) but not minimal.
    //            `user_id` itself is never included in the result.
    //   input:  user_id — the caller's full MXID
    //   output: HashSet<String> of other users' MXIDs; empty on mutex poison
    //   sideEffects: none (read-only scan of room_state)
    // AppState::users_sharing_room_with:end
    pub fn users_sharing_room_with(&self, user_id: &str) -> HashSet<String> {
        let mut result = HashSet::new();
        let Ok(guard) = self.room_state.lock() else {
            return result;
        };

        for events in guard.values() {
            let caller_is_member = events.iter().any(|ev| {
                ev.event_type == "m.room.member"
                    && ev.state_key == user_id
                    && ev.content.get("membership").and_then(|v| v.as_str()) == Some("join")
            });
            if !caller_is_member {
                continue;
            }
            for ev in events {
                if ev.event_type == "m.room.member"
                    && ev.state_key != user_id
                    && ev.content.get("membership").and_then(|v| v.as_str()) == Some("join")
                {
                    result.insert(ev.state_key.clone());
                }
            }
        }
        result
    }

    // AppState::append_room_timeline:start
    //   purpose: Append one client event to a room's timeline at a freshly minted
    //            stream_pos, applying the retention cap (timeline_max_events) when
    //            configured. This is the SINGLE chokepoint for timeline growth so
    //            the cap is honoured regardless of which write path produced the
    //            event (local send, state change, cluster merge, catch-up, replay).
    //            Phase 1 GC: trims oldest-first when over cap, mirroring the
    //            drain_to_device since-token retain pattern. No-op on mutex poison
    //            (best-effort, never panics on a poisoned lock).
    //            The position is minted UNDER the timeline lock, so position order
    //            equals push order: a reader that observed stream_pos=N then holds
    //            every entry with pos<=N. An event id already in the timeline is not
    //            appended again (no second position for a replayed event).
    //   input:  room_id — target room; ev — the client_event JSON to append
    //   output: the stream_pos assigned to this event; 0 when the event was already
    //           present or the timeline lock is poisoned
    //   sideEffects: increments stream_pos; pushes (pos, ev) onto room_timeline;
    //                may drain the oldest entries if over cap
    // AppState::append_room_timeline:end

    pub fn append_room_timeline(&self, room_id: &str, ev: Value) -> u64 {
        use std::sync::atomic::Ordering;
        let mut ev = ev;
        // The journal line's private field goes to the table and no further.
        if let Some(txn) = ev.as_object_mut().and_then(|m| m.remove(sent_txns::TXN_KEY)) {
            self.sent.note(&ev, &txn);
        }
        // Recording happens here, before the timeline lock, so that a redaction takes
        // effect on every path that reaches this chokepoint — including journal replay,
        // which is what makes a redaction survive a restart. The redactions lock is
        // taken and released before room_timeline is acquired; never nest them.
        if let Some(target) = Self::redaction_target(&mut ev) {
            if let Err(e) = self.mark_redacted(room_id, &target, ev.clone()) {
                mrgd_core::wall_eprintln!("[matrix-hs] redaction of {target}: {e}");
            }
        }
        let Ok(mut rt) = self.room_timeline.lock() else {
            // Best-effort as before: a poisoned timeline still keeps the shared
            // counter monotonic, it just drops the entry.
            return self.take_pos();
        };
        let v = rt.entry(room_id.to_string()).or_default();
        // Dedup by event id: a replayed or merged event must not take a second
        // position, or a client would be handed the same event twice.
        if let Some(id) = ev.get("event_id").and_then(Value::as_str) {
            if !id.is_empty() && v.contains(id) {
                return 0;
            }
        }
        // Mint the position INSIDE the lock. A position handed out before the lock
        // lets this writer be overtaken by a later one: a reader then takes
        // stream_pos=N as its next_batch while this entry (pos<N) is not in the
        // timeline yet, advances its since token past it, and never delivers it.
        let pos = self.event_pos(room_id, ev.get("event_id").and_then(Value::as_str).unwrap_or(""));
        let mut entry = TimelineEntry::from_json(ev);
        entry.pos = pos;
        v.push(entry);
        v.trim_to(self.timeline_max_events);
        pos
    }


    // ── E2EE key backup (/room_keys) ──────────────────────────────────────────

    // AppState::create_room_key_version:start
    //   purpose: Mint a new backup version for `user_id` and store its metadata.
    //            Version numbers are minted from room_key_backup_seq — monotonically
    //            increasing per user, starting at "1", never reused (even across a
    //            delete). Sets this new version as the user's current version.
    //   input:  user_id — full MXID; algorithm, auth_data — opaque JSON as supplied
    //           by the client (stored exactly as given, never validated/decrypted)
    //   output: Ok(version_string) on success; Err(String) on mutex poison
    //   sideEffects: mutates room_key_backup_seq, room_key_versions,
    //                room_key_current_version
    // AppState::create_room_key_version:end
    pub fn next_room_key_version(&self, user_id: &str) -> Result<String, String> {
        let seq = self.e2ee.room_key_backup_seq.lock().map_err(|e| e.to_string())?;
        Ok((seq.get(user_id).copied().unwrap_or(0) + 1).to_string())
    }

    pub fn create_room_key_version(
        &self,
        user_id: &str,
        algorithm: Value,
        auth_data: Value,
    ) -> Result<String, String> {
        let version = {
            let mut seq = self
                .e2ee
                .room_key_backup_seq
                .lock()
                .map_err(|e| e.to_string())?;
            let n = seq.entry(user_id.to_string()).or_insert(0);
            *n += 1;
            n.to_string()
        };

        {
            let mut versions = self
                .e2ee
                .room_key_versions
                .lock()
                .map_err(|e| e.to_string())?;
            versions.insert(
                (user_id.to_string(), version.clone()),
                RoomKeyBackupVersion {
                    algorithm,
                    auth_data,
                    etag: 0,
                },
            );
        }
        {
            let mut cur = self
                .e2ee
                .room_key_current_version
                .lock()
                .map_err(|e| e.to_string())?;
            cur.insert(user_id.to_string(), version.clone());
        }
        Ok(version)
    }

    // AppState::current_room_key_version:start
    //   purpose: Resolve `user_id`'s current backup version (the target of GET
    //            .../room_keys/version with no version in the path).
    //   input:  user_id — full MXID
    //   output: Some(version_string) if one is set (and has not been deleted);
    //           None if the user never created a backup, or their current version
    //           was deleted and no new one has been created since
    //   sideEffects: none
    // AppState::current_room_key_version:end
    pub fn current_room_key_version(&self, user_id: &str) -> Option<String> {
        self.e2ee
            .room_key_current_version
            .lock()
            .ok()?
            .get(user_id)
            .cloned()
    }

    // AppState::get_room_key_version:start
    //   purpose: Look up the stored (algorithm, auth_data, etag, count) for
    //            (user_id, version). count is computed on the fly from
    //            room_key_data (number of stored sessions across all rooms).
    //   input:  user_id, version
    //   output: Some((algorithm, auth_data, etag, count)) if the version exists;
    //           None if absent or mutex poisoned
    //   sideEffects: none
    // AppState::get_room_key_version:end
    pub fn get_room_key_version(
        &self,
        user_id: &str,
        version: &str,
    ) -> Option<(Value, Value, u64, u64)> {
        let meta = {
            let versions = self.e2ee.room_key_versions.lock().ok()?;
            versions
                .get(&(user_id.to_string(), version.to_string()))?
                .clone()
        };
        let count = self.room_key_count(user_id, version);
        Some((meta.algorithm, meta.auth_data, meta.etag, count))
    }

    // AppState::update_room_key_version:start
    //   purpose: Update algorithm and/or auth_data of an existing backup version
    //            in place. Fields omitted by the caller (None) are left unchanged.
    //   input:  user_id, version; algorithm — Some(new value) to replace, None to
    //           keep; auth_data — same
    //   output: Ok(true) if the version existed and was updated; Ok(false) if the
    //           version does not exist (caller should 404); Err(String) on mutex
    //           poison
    //   sideEffects: mutates room_key_versions
    // AppState::update_room_key_version:end
    pub fn update_room_key_version(
        &self,
        user_id: &str,
        version: &str,
        algorithm: Option<Value>,
        auth_data: Option<Value>,
    ) -> Result<bool, String> {
        let mut versions = self
            .e2ee
            .room_key_versions
            .lock()
            .map_err(|e| e.to_string())?;
        let Some(meta) = versions.get_mut(&(user_id.to_string(), version.to_string())) else {
            return Ok(false);
        };
        if let Some(a) = algorithm {
            meta.algorithm = a;
        }
        if let Some(ad) = auth_data {
            meta.auth_data = ad;
        }
        Ok(true)
    }

    // AppState::delete_room_key_version:start
    //   purpose: Delete a backup version's metadata and all of its stored keys.
    //            If this was the user's current version, clears current (Matrix-
    //            correct: the client must create a new version to resume backing
    //            up — a deleted version is never silently re-adopted as current).
    //   input:  user_id, version
    //   output: Ok(true) if the version existed and was deleted; Ok(false) if it
    //           did not exist (caller should 404); Err(String) on mutex poison
    //   sideEffects: mutates room_key_versions, room_key_data,
    //                room_key_current_version
    // AppState::delete_room_key_version:end
    pub fn delete_room_key_version(&self, user_id: &str, version: &str) -> Result<bool, String> {
        let key = (user_id.to_string(), version.to_string());
        let existed = {
            let mut versions = self
                .e2ee
                .room_key_versions
                .lock()
                .map_err(|e| e.to_string())?;
            versions.remove(&key).is_some()
        };
        if !existed {
            return Ok(false);
        }
        {
            let mut data = self.e2ee.room_key_data.lock().map_err(|e| e.to_string())?;
            data.remove(&key);
        }
        {
            let mut cur = self
                .e2ee
                .room_key_current_version
                .lock()
                .map_err(|e| e.to_string())?;
            if cur.get(user_id).map(|v| v.as_str()) == Some(version) {
                cur.remove(user_id);
            }
        }
        Ok(true)
    }

    // AppState::room_key_count:start
    //   purpose: Count the total number of stored sessions across all rooms for
    //            (user_id, version) — the "count" field in backup-version and
    //            keys-mutation responses.
    //   input:  user_id, version
    //   output: u64 total session count (0 if the version has no stored keys, or
    //           does not exist, or on mutex poison)
    //   sideEffects: none
    // AppState::room_key_count:end
    pub fn room_key_count(&self, user_id: &str, version: &str) -> u64 {
        let Ok(data) = self.e2ee.room_key_data.lock() else {
            return 0;
        };
        let Some(rooms) = data.get(&(user_id.to_string(), version.to_string())) else {
            return 0;
        };
        rooms.values().map(|sessions| sessions.len() as u64).sum()
    }

    // AppState::bump_room_key_etag:start
    //   purpose: Increment and return the etag counter for (user_id, version) —
    //            called after any mutation (put or delete) to that version's
    //            stored keys, so the caller's response reflects the new etag.
    //   input:  user_id, version
    //   output: Ok(Some(new_etag)) if the version exists; Ok(None) if it does not
    //           (caller should 404); Err(String) on mutex poison
    //   sideEffects: mutates room_key_versions[(user_id,version)].etag
    // AppState::bump_room_key_etag:end
    pub fn bump_room_key_etag(&self, user_id: &str, version: &str) -> Result<Option<u64>, String> {
        let mut versions = self
            .e2ee
            .room_key_versions
            .lock()
            .map_err(|e| e.to_string())?;
        let Some(meta) = versions.get_mut(&(user_id.to_string(), version.to_string())) else {
            return Ok(None);
        };
        meta.etag += 1;
        Ok(Some(meta.etag))
    }

    // AppState::version_exists:start
    //   purpose: Check whether (user_id, version) has backup-version metadata —
    //            used to 404 the keys PUT/GET/DELETE endpoints when the caller
    //            references a version that was never created (or was deleted).
    //   input:  user_id, version
    //   output: bool (false on mutex poison)
    //   sideEffects: none
    // AppState::version_exists:end
    pub fn room_key_version_exists(&self, user_id: &str, version: &str) -> bool {
        self.e2ee
            .room_key_versions
            .lock()
            .map(|v| v.contains_key(&(user_id.to_string(), version.to_string())))
            .unwrap_or(false)
    }

    // AppState::put_room_key_session:start
    //   purpose: Store (overwrite) one session's KeyBackupData for
    //            (user_id, version, room_id, session_id). Does NOT validate the
    //            version exists — callers (routes/room_keys.rs) check
    //            room_key_version_exists first and 404 before calling this.
    //   input:  user_id, version, room_id, session_id; data — opaque KeyBackupData
    //           JSON blob exactly as the client supplied it
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: mutates room_key_data[(user_id,version)][room_id][session_id]
    // AppState::put_room_key_session:end
    pub fn put_room_key_session(
        &self,
        user_id: &str,
        version: &str,
        room_id: &str,
        session_id: &str,
        data: Value,
    ) -> Result<(), String> {
        let mut store = self.e2ee.room_key_data.lock().map_err(|e| e.to_string())?;
        store
            .entry((user_id.to_string(), version.to_string()))
            .or_default()
            .entry(room_id.to_string())
            .or_default()
            .insert(session_id.to_string(), data);
        Ok(())
    }

    // AppState::get_room_key_data:start
    //   purpose: Read stored backup data for (user_id, version), optionally scoped
    //            to a room and/or session.
    //   input:  user_id, version; room_id — Some to scope to one room, None for all;
    //           session_id — Some to scope to one session (requires room_id Some),
    //           None for all sessions in scope
    //   output: serde_json::Value shaped per Matrix spec:
    //             - room_id+session_id given: the single KeyBackupData blob, or
    //               Value::Null if absent
    //             - room_id given, session_id None: {"sessions": {session_id: data}}
    //             - neither given: {"rooms": {room_id: {"sessions": {session_id: data}}}}
    //   sideEffects: none
    // AppState::get_room_key_data:end
    pub fn get_room_key_data(
        &self,
        user_id: &str,
        version: &str,
        room_id: Option<&str>,
        session_id: Option<&str>,
    ) -> Value {
        let Ok(store) = self.e2ee.room_key_data.lock() else {
            return json!({ "rooms": {} });
        };
        let Some(rooms) = store.get(&(user_id.to_string(), version.to_string())) else {
            return match (room_id, session_id) {
                (Some(_), Some(_)) => Value::Null,
                (Some(_), None) => json!({ "sessions": {} }),
                (None, _) => json!({ "rooms": {} }),
            };
        };

        match (room_id, session_id) {
            (Some(rid), Some(sid)) => rooms
                .get(rid)
                .and_then(|sessions| sessions.get(sid))
                .cloned()
                .unwrap_or(Value::Null),
            (Some(rid), None) => {
                let sessions = rooms.get(rid).cloned().unwrap_or_default();
                json!({ "sessions": Value::Object(sessions.into_iter().collect()) })
            }
            (None, _) => {
                let mut rooms_obj = serde_json::Map::new();
                for (rid, sessions) in rooms.iter() {
                    let sessions_obj: serde_json::Map<String, Value> = sessions
                        .iter()
                        .map(|(sid, v)| (sid.clone(), v.clone()))
                        .collect();
                    rooms_obj.insert(
                        rid.clone(),
                        json!({ "sessions": Value::Object(sessions_obj) }),
                    );
                }
                json!({ "rooms": Value::Object(rooms_obj) })
            }
        }
    }

    // AppState::delete_room_key_data:start
    //   purpose: Delete stored backup data for (user_id, version), scoped exactly
    //            like get_room_key_data (room_id/session_id optional).
    //   input:  user_id, version, room_id, session_id — same scoping rules as
    //           get_room_key_data
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: mutates room_key_data (removes the matching sub-tree)
    // AppState::delete_room_key_data:end
    pub fn delete_room_key_data(
        &self,
        user_id: &str,
        version: &str,
        room_id: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<(), String> {
        let mut store = self.e2ee.room_key_data.lock().map_err(|e| e.to_string())?;
        let Some(rooms) = store.get_mut(&(user_id.to_string(), version.to_string())) else {
            return Ok(());
        };
        match (room_id, session_id) {
            (Some(rid), Some(sid)) => {
                if let Some(sessions) = rooms.get_mut(rid) {
                    sessions.remove(sid);
                }
            }
            (Some(rid), None) => {
                rooms.remove(rid);
            }
            (None, _) => {
                rooms.clear();
            }
        }
        Ok(())
    }

    // ── Cross-signing (POST /keys/device_signing/upload, keys/signatures/upload) ──

    // AppState::set_cross_signing_keys:start
    //   purpose: Store (overwrite) a user's cross-signing key set. Fields the
    //            client omitted are left unchanged (a client may re-upload just
    //            one key later); fields present overwrite the prior value.
    //            SEAM: real Matrix requires User-Interactive Auth for this upload —
    //            see routes/keys.rs post_device_signing_upload for the marked seam;
    //            this method itself performs no auth, it just stores.
    //   input:  user_id; master_key, self_signing_key, user_signing_key — each
    //           Some(blob) to set/replace, None to leave the existing value as-is
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: mutates self.e2ee.cross_signing_keys[user_id]
    // AppState::set_cross_signing_keys:end
    pub fn set_cross_signing_keys(
        &self,
        user_id: &str,
        master_key: Option<Value>,
        self_signing_key: Option<Value>,
        user_signing_key: Option<Value>,
    ) -> Result<(), String> {
        let given = [("master", master_key), ("self_signing", self_signing_key), ("user_signing", user_signing_key)];
        for (which, key) in given {
            if let Some(key) = key {
                self.set_cross_signing_key(user_id, which, key)?;
            }
        }
        Ok(())
    }

    // AppState::get_cross_signing_keys:start
    //   purpose: Look up a user's stored cross-signing keys, for keys/query.
    //   input:  user_id
    //   output: Some(CrossSigningKeys) clone if the user has uploaded any; None if
    //           absent or mutex poisoned
    //   sideEffects: none
    // AppState::get_cross_signing_keys:end
    pub fn get_cross_signing_keys(&self, user_id: &str) -> Option<CrossSigningKeys> {
        self.e2ee
            .cross_signing_keys
            .lock()
            .ok()?
            .get(user_id)
            .cloned()
    }

    // AppState::store_cross_signature:start
    //   purpose: Store one cross-signature blob uploaded via keys/signatures/upload,
    //            keyed by (uploader_user_id, target_key_or_device_id). Opaque:
    //            stored exactly as supplied, not merged into device_keys or
    //            cross_signing_keys (see routes/keys.rs post_signatures_upload doc
    //            comment for the exact minimal scope of this MVP implementation).
    //   input:  user_id — the uploading/authenticated caller; target_id — the key_id
    //           or device_id the signature blob is attached to; blob — the JSON
    //           value for that target_id as supplied in the request body
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: mutates self.e2ee.cross_signatures[(user_id, target_id)]
    // AppState::store_cross_signature:end
    pub fn store_cross_signature(
        &self,
        user_id: &str,
        target_id: &str,
        blob: Value,
    ) -> Result<(), String> {
        let key = (user_id.to_string(), target_id.to_string());
        let changes = || self.e2ee.cross_signatures.lock().is_ok_and(|g| g.get(&key) != Some(&blob));
        let line = ("signature", &[user_id, target_id][..], blob.clone());
        self.remember(line, true, changes, || {
            let mut guard = self.e2ee.cross_signatures.lock().map_err(|e| e.to_string())?;
            guard.insert(key.clone(), blob.clone());
            Ok(())
        })
    }

    // AppState::merge_signature:start
    //   purpose: Fold a signatures blob uploaded via keys/signatures/upload into
    //            the stored object it targets, so keys/query naturally returns it
    //            embedded in the object's "signatures" map (closes the MVP gap
    //            documented in routes/keys.rs::post_signatures_upload — without
    //            this, cross-signing master keys never acquire their device
    //            signature, so clients' crypto identity stays forever unverified
    //            and matrix-dart-sdk's bootstrap cannot complete verification).
    //
    //            Target resolution mirrors the Matrix spec:
    //              1. target_id is a device_id  -> merge into device_keys[(user, target_id)]
    //              2. target_id is a cross-signing key's ed25519 pubkey -> merge into the
    //                 matching master/self_signing/user_signing key object
    //              3. neither matched -> no-op (the opaque store_cross_signature, still
    //                 called by the handler, keeps the blob durably for later/other uses)
    //   input:  user_id — owner of the key being signed; target_id — device_id or
    //           cross-signing pubkey; sigs — the "signatures" map from the uploaded blob
    //           (shape {signing_user_id: {ed25519:KEY: signature}})
    //   output: Ok always (unknown targets are silently ignored per spec)
    //   sideEffects: mutates self.e2ee.device_keys or self.e2ee.cross_signing_keys
    // AppState::merge_signature:end
    pub fn merge_signature(
        &self,
        user_id: &str,
        target_id: &str,
        sigs: &serde_json::Map<String, Value>,
    ) -> Result<(), String> {
        // Helper: merge `sigs` into obj["signatures"] (creating it if absent),
        // unioning per-signer key→sig entries without dropping existing ones.
        fn fold_sigs(obj: &mut Value, sigs: &serde_json::Map<String, Value>) {
            let Some(map) = obj.as_object_mut() else {
                return;
            };
            let existing = map
                .entry("signatures".to_string())
                .or_insert_with(|| Value::Object(serde_json::Map::new()));
            let Some(ex_map) = existing.as_object_mut() else {
                return;
            };
            for (signer, additions) in sigs {
                if let Some(add_map) = additions.as_object() {
                    let slot = ex_map
                        .entry(signer.clone())
                        .or_insert_with(|| Value::Object(serde_json::Map::new()));
                    if let Some(slot_map) = slot.as_object_mut() {
                        for (k, v) in add_map {
                            slot_map.insert(k.clone(), v.clone());
                        }
                    }
                }
            }
        }
        // Helper: does this cross-signing key object's `keys` map reference target_id?
        // keys shape: {"ed25519:<pub>": "<pub>"} — target_id is the bare <pub>.
        fn key_matches(obj: &Value, target_id: &str) -> bool {
            let Some(keys) = obj.get("keys").and_then(|v| v.as_object()) else {
                return false;
            };
            keys.values().any(|v| v.as_str() == Some(target_id))
                || keys.contains_key(&format!("ed25519:{target_id}"))
        }

        // 1. device_keys keyed by (user_id, device_id == target_id)?
        {
            let slot = (user_id.to_string(), target_id.to_string());
            let held = self.e2ee.device_keys.lock().map_err(|e| e.to_string())?.get(&slot).cloned();
            if let Some(mut updated) = held {
                fold_sigs(&mut updated, sigs);
                self.save_then(
                    || self.persist_device_keys(user_id, target_id, &updated),
                    || {
                        if let Ok(mut guard) = self.e2ee.device_keys.lock() {
                            guard.insert(slot.clone(), updated.clone());
                        }
                    },
                )?;
                return Ok(());
            }
        }
        // 2. cross_signing_keys: match target_id against master/self/user pubkeys.
        let signed = {
            let guard = self.e2ee.cross_signing_keys.lock().map_err(|e| e.to_string())?;
            guard.get(user_id).and_then(|csk| {
                ["master", "self_signing", "user_signing"].into_iter().find_map(|which| {
                    let obj = csk.named(which).filter(|obj| key_matches(obj, target_id))?;
                    let mut signed = obj.clone();
                    fold_sigs(&mut signed, sigs);
                    Some((which, signed))
                })
            })
        };
        if let Some((which, signed)) = signed {
            self.set_cross_signing_key(user_id, which, signed)?;
        }
        Ok(())
    }

    // ── Account data + room tags ─────────────────────────────────────────────

    // AppState::set_account_data_global:start
    //   purpose: Upsert one global account_data entry for a user.
    //            PUT /user/{userId}/account_data/{type} — content is stored exactly
    //            as supplied (opaque JSON blob per the Matrix spec).
    //   input:  user_id — full MXID; event_type — account data type
    //           (e.g. "m.direct"); content — opaque JSON value
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: inserts/overwrites self.account_data.account_data_global[user_id][event_type]
    // AppState::set_account_data_global:end
    pub fn set_account_data_global(
        &self,
        user_id: &str,
        event_type: &str,
        content: Value,
    ) -> Result<(), String> {
        let changes = || self.get_account_data_global(user_id, event_type) != Ok(Some(content.clone()));
        let line = ("account_data", &[user_id, "", event_type][..], content.clone());
        let changed = self.remember(line, true, changes, || {
            let mut guard = self.account_data.account_data_global.lock().map_err(|e| e.to_string())?;
            let held = guard.entry(user_id.to_string()).or_default();
            Ok(held.insert(event_type.to_string(), content.clone()).as_ref() != Some(&content))
        })?;
        if changed {
            self.note_change(Change::Settings, "", user_id);
        }
        Ok(())
    }

    // AppState::get_account_data_global:start
    //   purpose: Look up one global account_data entry for a user.
    //            GET /user/{userId}/account_data/{type} — 404 M_NOT_FOUND if absent
    //            (the route handler converts None accordingly).
    //   input:  user_id, event_type
    //   output: Ok(Some(content)) if set; Ok(None) if not set; Err on mutex poison
    //   sideEffects: none
    // AppState::get_account_data_global:end
    pub fn get_account_data_global(
        &self,
        user_id: &str,
        event_type: &str,
    ) -> Result<Option<Value>, String> {
        let guard = self
            .account_data
            .account_data_global
            .lock()
            .map_err(|e| e.to_string())?;
        Ok(guard.get(user_id).and_then(|m| m.get(event_type)).cloned())
    }

    // AppState::account_data_global_events:start
    //   purpose: Build the "events" array for /sync's top-level account_data block
    //            (and the sliding-sync account_data extension's "global" array):
    //            one {"type","content"} object per event_type this user has set.
    //   input:  user_id — full MXID
    //   output: Vec<Value> of {"type": .., "content": ..} objects; empty if the
    //           user has never set any global account data, or on mutex poison
    //   sideEffects: none
    // AppState::account_data_global_events:end
    pub fn account_data_global_events(&self, user_id: &str) -> Vec<Value> {
        let Ok(guard) = self.account_data.account_data_global.lock() else {
            return Vec::new();
        };
        let Some(map) = guard.get(user_id) else {
            return Vec::new();
        };
        map.iter()
            .map(|(event_type, content)| json!({ "type": event_type, "content": content }))
            .collect()
    }

    // CONTRACT: One of a user's three cross-signing keys, by its name.
    fn set_cross_signing_key(&self, user_id: &str, which: &str, key: Value) -> Result<(), String> {
        let changes = || {
            let held = self.e2ee.cross_signing_keys.lock().ok();
            held.and_then(|g| g.get(user_id).and_then(|k| k.named(which).cloned())) != Some(key.clone())
        };
        let line = ("cross_keys", &[user_id, which][..], key.clone());
        self.remember(line, true, changes, || {
            let mut guard = self.e2ee.cross_signing_keys.lock().map_err(|e| e.to_string())?;
            let entry = guard.entry(user_id.to_string()).or_default();
            match which {
                "master" => entry.master_key = Some(key.clone()),
                "self_signing" => entry.self_signing_key = Some(key.clone()),
                _ => entry.user_signing_key = Some(key.clone()),
            }
            Ok(())
        })
    }

    // CONTRACT: A device whose token works is in the device list, so that it can
    // be signed out: also one that logged in before the list was kept. Never
    // lifts a revocation.
    pub fn note_device_in_use(&self, user_id: &str, device_id: &str) {
        let listed = self.devices.lock().map_or(true, |devices| {
            devices.get(user_id).is_some_and(|set| set.contains(device_id))
        });
        if !listed && !device_id.is_empty() && !self.device_revoked(user_id, device_id) {
            let _ = self.remember_device(user_id, device_id, json!(true));
        }
    }

    // CONTRACT: A device is listed or, with a null value, no longer is.
    fn remember_device(&self, user_id: &str, device_id: &str, value: Value) -> Result<(), String> {
        let listed = !value.is_null();
        let line = ("device", &[user_id, device_id][..], value);
        let apply = || {
            let mut devices = self.devices.lock().map_err(|e| e.to_string())?;
            let set = devices.entry(user_id.to_string()).or_default();
            if listed {
                set.insert(device_id.to_string());
            } else {
                set.remove(device_id);
            }
            Ok(())
        };
        self.remember(line, true, || true, apply).inspect_err(|e| {
            mrgd_core::wall_eprintln!("[matrix-hs] device list of {user_id}: {e}");
        })
    }

    // CONTRACT: A report joins the room's queue and the moderator's inbox
    // (account data m.room_reports).
    pub fn add_room_report(&self, room_id: &str, moderator: &str, report: Value) -> Result<(), String> {
        let id = format!("{} {} {}", report["reporter"], report["event_id"], report["ts"]);
        let line = ("report", &[room_id, moderator, &id][..], report.clone());
        self.remember(line, true, || true, || {
            let mut queue = self.account_data.room_reports.lock().map_err(|e| e.to_string())?;
            queue.entry(room_id.to_string()).or_default().push(report.clone());
            drop(queue);
            let mut global = self.account_data.account_data_global.lock().map_err(|e| e.to_string())?;
            let inbox = global
                .entry(moderator.to_string())
                .or_default()
                .entry(ROOM_REPORTS_TYPE.to_string())
                .or_insert_with(|| json!([]));
            if let Some(list) = inbox.as_array_mut() {
                list.push(report.clone());
            }
            Ok(())
        })?;
        self.note_change(Change::Settings, "", moderator);
        Ok(())
    }

    // AppState::set_account_data_room:start
    //   purpose: Upsert one per-room account_data entry for a user.
    //            PUT /user/{userId}/rooms/{roomId}/account_data/{type}.
    //   input:  user_id, room_id, event_type, content — opaque JSON value
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: inserts/overwrites
    //                self.account_data.account_data_room[user_id][room_id][event_type]
    // AppState::set_account_data_room:end
    pub fn set_account_data_room(
        &self,
        user_id: &str,
        room_id: &str,
        event_type: &str,
        content: Value,
    ) -> Result<(), String> {
        let changes =
            || self.get_account_data_room(user_id, room_id, event_type) != Ok(Some(content.clone()));
        let line = ("account_data", &[user_id, room_id, event_type][..], content.clone());
        let changed = self.remember(line, true, changes, || {
            let mut guard = self.account_data.account_data_room.lock().map_err(|e| e.to_string())?;
            let held = guard.entry(user_id.to_string()).or_default().entry(room_id.to_string()).or_default();
            Ok(held.insert(event_type.to_string(), content.clone()).as_ref() != Some(&content))
        })?;
        if changed {
            self.note_change(Change::Settings, room_id, user_id);
        }
        Ok(())
    }

    // AppState::get_account_data_room:start
    //   purpose: Look up one per-room account_data entry for a user.
    //            GET /user/{userId}/rooms/{roomId}/account_data/{type} — 404
    //            M_NOT_FOUND if absent (handled by the route handler).
    //   input:  user_id, room_id, event_type
    //   output: Ok(Some(content)) if set; Ok(None) if not; Err on mutex poison
    //   sideEffects: none
    // AppState::get_account_data_room:end
    pub fn get_account_data_room(
        &self,
        user_id: &str,
        room_id: &str,
        event_type: &str,
    ) -> Result<Option<Value>, String> {
        if event_type == FULLY_READ {
            return Ok(self.fully_read(room_id, user_id).map(|event_id| json!({ "event_id": event_id })));
        }
        let guard = self
            .account_data
            .account_data_room
            .lock()
            .map_err(|e| e.to_string())?;
        Ok(guard
            .get(user_id)
            .and_then(|rooms| rooms.get(room_id))
            .and_then(|m| m.get(event_type))
            .cloned())
    }

    // AppState::account_data_room_events:start
    //   purpose: Build the "events" array for one room's account_data block in
    //            /sync (rooms.join.{roomId}.account_data.events) and the
    //            sliding-sync account_data extension's "rooms" map — one
    //            {"type","content"} object per event_type set for this
    //            (user, room), PLUS a synthetic "m.tag" event when the user has
    //            set tags on this room and "m.fully_read" when they have read
    //            it to some event (per the Matrix spec both are delivered to
    //            clients as account_data events, not a separate sync block).
    //   input:  user_id, room_id
    //   output: Vec<Value> of {"type","content"} objects; empty if nothing set
    //           for this (user, room), or on mutex poison
    //   sideEffects: none
    // AppState::account_data_room_events:end
    pub fn account_data_room_events(&self, user_id: &str, room_id: &str) -> Vec<Value> {
        let mut events = Vec::new();

        if let Ok(guard) = self.account_data.account_data_room.lock() {
            if let Some(map) = guard.get(user_id).and_then(|rooms| rooms.get(room_id)) {
                for (event_type, content) in map.iter() {
                    events.push(json!({ "type": event_type, "content": content }));
                }
            }
        }

        // Without tags too, once there were any: that is how the last goes.
        if let Ok(guard) = self.account_data.room_tags.lock() {
            if let Some(tags) = guard.get(user_id).and_then(|rooms| rooms.get(room_id)) {
                events.push(json!({ "type": "m.tag", "content": { "tags": tags } }));
            }
        }
        if let Some(event_id) = self.fully_read(room_id, user_id) {
            events.push(json!({ "type": FULLY_READ, "content": { "event_id": event_id } }));
        }

        events
    }

    // AppState::set_room_tag:start
    //   purpose: Upsert one room tag for a user (PUT
    //            .../rooms/{roomId}/tags/{tag}). content is stored opaquely
    //            (typically {"order": <f64>} per the Matrix spec, but any JSON
    //            object is accepted unvalidated).
    //   input:  user_id, room_id, tag, content — opaque JSON value
    //   output: Ok(()) on success; Err(String) on mutex poison
    //   sideEffects: inserts/overwrites self.account_data.room_tags[user_id][room_id][tag]
    // AppState::set_room_tag:end
    pub fn set_room_tag(
        &self,
        user_id: &str,
        room_id: &str,
        tag: &str,
        content: Value,
    ) -> Result<(), String> {
        let held = || self.room_tags_for(user_id, room_id).unwrap_or_default();
        let changes = || held().get(tag) != Some(&content);
        let line = ("tag", &[user_id, room_id, tag][..], content.clone());
        let changed = self.remember(line, true, changes, || {
            let mut guard = self.account_data.room_tags.lock().map_err(|e| e.to_string())?;
            let held = guard.entry(user_id.to_string()).or_default().entry(room_id.to_string()).or_default();
            Ok(held.insert(tag.to_string(), content.clone()).as_ref() != Some(&content))
        })?;
        if changed {
            self.note_change(Change::Settings, room_id, user_id);
        }
        Ok(())
    }

    // AppState::delete_room_tag:start
    //   purpose: Remove one room tag for a user (DELETE
    //            .../rooms/{roomId}/tags/{tag}).
    //   input:  user_id, room_id, tag
    //   output: Ok(true) if a tag was actually removed; Ok(false) if it was not
    //           present (still a 200 per the Matrix spec — delete is idempotent);
    //           Err(String) on mutex poison
    //   sideEffects: removes self.account_data.room_tags[user_id][room_id][tag] if present
    // AppState::delete_room_tag:end
    pub fn delete_room_tag(&self, user_id: &str, room_id: &str, tag: &str) -> Result<bool, String> {
        let held = || self.room_tags_for(user_id, room_id).is_some_and(|tags| tags.contains_key(tag));
        let line = ("tag", &[user_id, room_id, tag][..], Value::Null);
        let removed = self.remember(line, true, held, || {
            let mut guard = self.account_data.room_tags.lock().map_err(|e| e.to_string())?;
            let removed = guard
                .get_mut(user_id)
                .and_then(|rooms| rooms.get_mut(room_id))
                .is_some_and(|tags| tags.remove(tag).is_some());
            Ok(removed)
        })?;
        if removed {
            self.note_change(Change::Settings, room_id, user_id);
        }
        Ok(removed)
    }

    // AppState::room_tags_for:start
    //   purpose: Return all tags a user has set on a room (GET
    //            .../rooms/{roomId}/tags, and account_data_room_events above for
    //            the synthetic m.tag sync event).
    //   input:  user_id, room_id
    //   output: Some(HashMap<tag, content>) — empty map if the room is known but
    //           has no tags; None only on mutex poison (callers treat that the
    //           same as "no tags")
    //   sideEffects: none
    // AppState::room_tags_for:end
    pub fn room_tags_for(&self, user_id: &str, room_id: &str) -> Option<HashMap<String, Value>> {
        let guard = self.account_data.room_tags.lock().ok()?;
        Some(
            guard
                .get(user_id)
                .and_then(|rooms| rooms.get(room_id))
                .cloned()
                .unwrap_or_default(),
        )
    }
}

// localpart:start
//   purpose: Normalise a client-supplied user identifier to its bare localpart.
//            Per the Matrix spec, an `m.id.user` login identifier's `user` field
//            MAY be either a bare localpart ("tester") or a full MXID
//            ("@tester:localhost") — servers must accept both.  matrix-nio /
//            matrix-commander send the full MXID; Element sends the localpart.
//            Normalising here (before minting tok_<localpart>) keeps every
//            downstream `tok_` → user_id derivation correct and prevents the
//            "@@tester:localhost:localhost" double-wrap.
//   input:  user — bare localpart or full MXID
//   output: &str — the localpart (leading '@' stripped, truncated at first ':')
//   sideEffects: none
// localpart:end
pub fn localpart(user: &str) -> &str {
    let no_at = user.strip_prefix('@').unwrap_or(user);
    no_at.split(':').next().unwrap_or(no_at)
}

// now_ms:start
//   purpose: Wall-clock milliseconds since the Unix epoch, for event origin_server_ts.
//            mrgd's Pdu layer is deliberately clock-free (ts injected by the
//            caller) so it stays deterministic/testable; the HTTP layer injects real
//            time here.  Real timestamps matter for clients: Element sorts and dates
//            the timeline by origin_server_ts — a 0/epoch value shows every message
//            at 1970-01-01 and misorders rooms.
//   input:  none
//   output: u64 — milliseconds since 1970-01-01T00:00:00Z (0 if the clock is before
//                 the epoch, which cannot happen in practice)
//   sideEffects: reads the system clock
// now_ms:end
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

// StateDeltaMsg:start
//   purpose: Wire format for one room-state delta broadcast over the room's
//            ZenohCrdtSink under the "state" routing key (mirrors ToDeviceGossipMsg
//            in routes/to_device.rs). Serialised with serde_json — a control-plane
//            message, not a hot loop.
//   input:  constructed by publish_state_event (From<&StateEvent>)
//   output: round-trips through serde_json::to_vec / from_slice; converts back to
//           StateEvent (Into<StateEvent>) for AppState::apply_remote_state_event
//   sideEffects: none
// StateDeltaMsg:end
#[cfg(feature = "cluster")]
#[derive(serde::Serialize, serde::Deserialize)]
pub struct StateDeltaMsg {
    event_type: String,
    state_key: String,
    sender: String,
    content: Value,
    event_id: String,
    room_id: String,
    origin_server_ts: u64,
}

// StateCatchupCursor:start
//   purpose: The position of one slot in the deterministic (event_type, state_key)
//            order of a room's state projection. A paged state catch-up reply names
//            the cursor of its last event; the next request asks for the slots after
//            it (the cursor travels as the Zenoh GET payload). Plain data on the wire.
//   input:  none
//   output: serde JSON {"event_type":...,"state_key":...}
//   sideEffects: none
// StateCatchupCursor:end
#[cfg(feature = "cluster")]
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StateCatchupCursor {
    pub event_type: String,
    pub state_key: String,
}

// StateCatchupMsg:start
//   purpose: Wire format for the current state of one room during catch-up
//            (Phase 1 P1.1), possibly ONE PAGE of it. Contains state events the
//            responding node holds, serialized as Vec<StateDeltaMsg>. The catch-up
//            receiver applies each via AppState::apply_remote_state_event,
//            which converges via LWW (origin_server_ts, event_id) per
//            (event_type, state_key) — the same logic as live replication.
//            `next` is the cursor of this page's last event when more slots follow;
//            absent on the last page AND in every unpaged reply, so an old peer
//            that does not know the field decodes the message as complete (it
//            merges the page it got and asks no further).
//   input:  constructed by the state queryable from AppState.room_state
//   output: round-trips through serde_json; converts back to StateEvent via
//           Into<StateEvent> for apply_remote_state_event
//   sideEffects: none
// StateCatchupMsg:end
#[cfg(feature = "cluster")]
#[derive(serde::Serialize, serde::Deserialize)]
pub struct StateCatchupMsg {
    events: Vec<StateDeltaMsg>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    next: Option<StateCatchupCursor>,
}

#[cfg(feature = "cluster")]
impl From<&Vec<StateEvent>> for StateCatchupMsg {
    fn from(events: &Vec<StateEvent>) -> Self {
        StateCatchupMsg {
            events: events.iter().map(|ev| ev.into()).collect(),
            next: None,
        }
    }
}

#[cfg(feature = "cluster")]
impl StateCatchupMsg {
    pub fn from_events(events: Vec<StateEvent>) -> Self {
        StateCatchupMsg {
            events: events.into_iter().map(|ev| StateDeltaMsg::from(&ev)).collect(),
            next: None,
        }
    }

    // state_catchup_msg_pages:start
    //   purpose: A page of a state projection: the events and the cursor to resume
    //            after them (None on the last page).
    //   input:  events of this page; next cursor
    //   output: StateCatchupMsg
    //   sideEffects: none
    // state_catchup_msg_pages:end
    pub fn from_page(events: Vec<StateEvent>, next: Option<StateCatchupCursor>) -> Self {
        StateCatchupMsg {
            events: events.into_iter().map(|ev| StateDeltaMsg::from(&ev)).collect(),
            next,
        }
    }

    /// The cursor to resume after this page, when it was not the last one.
    pub fn next(&self) -> Option<&StateCatchupCursor> {
        self.next.as_ref()
    }

    pub fn into_events(self) -> Vec<StateEvent> {
        self.events.into_iter().map(|msg| msg.into()).collect()
    }
}

#[cfg(feature = "cluster")]
impl From<&StateEvent> for StateDeltaMsg {
    fn from(ev: &StateEvent) -> Self {
        StateDeltaMsg {
            event_type: ev.event_type.clone(),
            state_key: ev.state_key.clone(),
            sender: ev.sender.clone(),
            content: ev.content.clone(),
            event_id: ev.event_id.clone(),
            room_id: ev.room_id.clone(),
            origin_server_ts: ev.origin_server_ts,
        }
    }
}

#[cfg(feature = "cluster")]
impl From<StateDeltaMsg> for StateEvent {
    fn from(msg: StateDeltaMsg) -> Self {
        StateEvent {
            event_type: msg.event_type,
            state_key: msg.state_key,
            sender: msg.sender,
            content: msg.content,
            event_id: msg.event_id,
            room_id: msg.room_id,
            origin_server_ts: msg.origin_server_ts,
        }
    }
}

// state_delta_wire:start
//   purpose: The ONE encoder of a state delta on the wire: publish_state_event sends
//            these bytes on the room's live "state" key AND seals the same bytes into the
//            relay mailbox. A second, differently-shaped encoder for the relay is how
//            the two sides drifted apart before (the relay branch recognised only the
//            StateCatchupMsg wrapper while every deposit is a bare StateDeltaMsg, so a
//            deposited member join unsealed and was then dropped as unparseable).
//   input:  ev — the StateEvent just written locally
//   output: Result<Vec<u8>, serde_json::Error> — StateDeltaMsg JSON
//   sideEffects: none
// state_delta_wire:end
#[cfg(feature = "cluster")]
pub fn state_delta_wire(ev: &StateEvent) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&StateDeltaMsg::from(ev))
}

// state_event_from_wire:start
//   purpose: Decode one state delta as deposited to the relay mailbox (bare
//            StateDeltaMsg JSON, one event per envelope) back into a StateEvent.
//            Consumer side of state_delta_wire: a relay catch-up reply carries these
//            sealed, so recognising them is what lets a member recover a membership
//            PDU (the join) from the relay when pub/sub missed it.
//   input:  bytes — one unsealed relay envelope payload
//   output: Some(StateEvent) when it is a state delta, None for any other payload
//   sideEffects: none
// state_event_from_wire:end
#[cfg(feature = "cluster")]
pub fn state_event_from_wire(bytes: &[u8]) -> Option<StateEvent> {
    serde_json::from_slice::<StateDeltaMsg>(bytes).ok().map(Into::into)
}


// selective_in_set:start
//   purpose: Whether `room_id` is in this node's selective-replication set: the node
//            holds the room locally (an entry in room_state — creator, ensure_room_state,
//            join, invite processing, or targeted catch-up acquisition) or holds its
//            room secret (creator / received invite / persisted secret-only room). Only
//            set rooms are stored from replication and subscribed on the per-room keys
//            (docs/selective-replication.md section 4). A room known ONLY from the wire
//            is NOT in the set — that is the isolation invariant (942f471). This is
//            loop-free because every wire path is gated BEFORE it could create the
//            room_state entry: the history-reply gate and the state-reply gate in
//            catchup_pass, the merge_state_catchup gate, and the wildcard subscriber
//            filter in ClusterState — all drop out-of-set samples with "selective drop",
//            so presence in room_state can only come from a deliberate local
//            acquisition. Discovery of a room a node should hold happens via targeted
//            catch-up on invite / 404, not by blanket promotion.
//   input:  state, room_id
//   output: bool
//   sideEffects: none — read-only locks, no mutation
// selective_in_set:end
pub fn selective_in_set(state: &Arc<AppState>, room_id: &str) -> bool {
    if selective_secret(state, room_id).is_some() {
        return true;
    }
    state
        .room_state
        .lock()
        .map(|rs| rs.contains_key(room_id))
        .unwrap_or(false)
}

// selective_is_local_user:start
//   purpose: Whether `user_id` names an account registered on this node
//            (@localpart:server_name with localpart in the users map).
//   input:  state, user_id
//   output: bool
//   sideEffects: none — read-only locks, no mutation
// selective_is_local_user:end
pub fn is_local_user(state: &Arc<AppState>, user_id: &str) -> bool {
    let stripped = match user_id.strip_prefix('@') {
        Some(s) => s,
        None => return false,
    };
    let (localpart, server) = match stripped.split_once(':') {
        Some(p) => p,
        None => return false,
    };
    if server != state.server_name {
        return false;
    }
    state.users.lock().map(|u| u.contains_key(localpart)).unwrap_or(false)
}

// selective_secret:start
//   purpose: This node's room secret for `room_id`, when the room is in the
//            selective set AND the secret is known (creator, or learned from a
//            merged invite). None means old-prefix only.
//   input:  state, room_id
//   output: Option<32-byte secret>
//   sideEffects: none — read-only locks, no mutation
// selective_secret:end
pub fn selective_secret(state: &Arc<AppState>, room_id: &str) -> Option<Vec<u8>> {
    #[cfg(feature = "cluster")]
    if let Some(c) = state.cluster.as_ref() {
        if let Some(s) = c.room_secret(room_id) {
            return Some(s);
        }
    }
    state.room_secrets.lock().ok().and_then(|m| m.get(room_id).cloned())
}

// selective_note_invite:start
//   purpose: Record a received invite for a local user: persist the room secret
//            (sidecar + both maps) so a restart resubscribes before catch-up.
//            No-op when the invite carries no secret or names no local user.
//   input:  state, room_id, secret bytes, invited user_id
//   output: bool — true when recorded
//   sideEffects: writes the secret sidecar when a data dir is set; mutates maps
// selective_note_invite:end
pub fn selective_note_invite(
    state: &Arc<AppState>,
    room_id: &str,
    secret: &[u8],
    invited_user: &str,
) -> bool {
    if secret.len() != 32 || !is_local_user(state, invited_user) {
        return false;
    }
    if let Some(dir) = state.persist.data_dir.as_ref() {
        let path = dir.join("rooms").join(format!(
            "{}.secret",
            crate::persist::sanitize_filename(room_id)
        ));
        if mrgd_core::durable::replace_file(&path, secret, true).is_err() {
            return false;
        }
    }
    if let Ok(mut m) = state.room_secrets.lock() {
        m.insert(room_id.to_string(), secret.to_vec());
    }
    #[cfg(feature = "cluster")]
    if let Some(c) = state.cluster.as_ref() {
        c.set_room_secret(room_id, secret.to_vec());
    }
    true
}



#[cfg(test)]
mod hub_dir_env_test {
    use super::*;

    // The startup constructors (the cluster path with_cluster and the env-reading
    // Default/from_env path) seed hub_dir from MATRIX_HS_HUBD_HUB_DIR through
    // hub_dir_from_env -> hub_dir_from_var. The value mapping is tested here as a
    // PURE function. An earlier revision set the real process-global variable around
    // a live with_cluster; std::env::set_var is visible to every parallel test in the
    // binary, including non-zenoh AppState::new()/hub_state readers that do not hold
    // ZENOH_TEST_LOCK, so the temporary directory leaked into them and produced an
    // order-dependent red (full gate rc=101). Injecting the raw value — the same
    // mock-env-map pattern hubd_bridge uses in its tests — removes the mutation and
    // the leak window entirely.

    // hub_dir_env_set_seeds_some:start
    //   purpose: A set, non-empty MATRIX_HS_HUBD_HUB_DIR resolves to that hub mirror
    //            root, the value the constructors seed into hub_dir at startup.
    //   input:  raw env value Some("<tmpdir>")
    //   output: Some(PathBuf("<tmpdir>"))
    //   sideEffects: none (pure; no process env mutation, no live cluster state)
    // hub_dir_env_set_seeds_some:end
    #[test]
    fn hub_dir_env_set_seeds_some() {
        let dir = "/srv/mrgd-hub-dir-env-test";
        assert_eq!(
            hub_dir_from_var(Some(dir.to_string())),
            Some(PathBuf::from(dir)),
            "a set MATRIX_HS_HUBD_HUB_DIR must seed hub_dir"
        );
    }

    // hub_dir_env_unset_or_blank_is_none:start
    //   purpose: Unset, empty or whitespace-only MATRIX_HS_HUBD_HUB_DIR resolves to no
    //            hub directory, the pre-fix None default of the constructors.
    //   input:  None, Some(""), Some("   ")
    //   output: None in every case
    //   sideEffects: none (pure; no process env mutation, no live cluster state)
    // hub_dir_env_unset_or_blank_is_none:end
    #[test]
    fn hub_dir_env_unset_or_blank_is_none() {
        assert_eq!(hub_dir_from_var(None), None);
        assert_eq!(hub_dir_from_var(Some(String::new())), None);
        assert_eq!(hub_dir_from_var(Some("   ".to_string())), None);
    }
}

#[cfg(test)]
mod to_device_delivery_test {
    use super::*;
    use serde_json::json;

    // A message stays until a token covers it: a response that never arrived
    // loses nothing, and a token acknowledges only what was queued before it.
    #[test]
    fn to_device_stays_until_a_token_covers_it() {
        let st = AppState::new();
        let send = |id: &str| {
            st.enqueue_to_device("@bob:localhost", "BOBDEV", "@alice:localhost", "m.room_key",
                &json!({"session_id": id}), id)
                .unwrap()
        };
        let ask = |since| {
            let until = st.stream_pos.load(std::sync::atomic::Ordering::SeqCst);
            (st.drain_to_device("@bob:localhost", "BOBDEV", since, until).unwrap(), until)
        };

        send("one");
        let (first, next_batch) = ask(None);
        assert_eq!(first.len(), 1);
        assert_eq!(ask(None).0, first, "the response got lost: asked again, given again");

        send("two");
        let (second, next_batch) = ask(Some(next_batch));
        assert_eq!(second.len(), 1);
        assert_eq!(second[0]["content"]["session_id"], "two");
        assert!(ask(Some(next_batch)).0.is_empty());
    }

    // Two devices of the same user have independent watermarks: delivering to one
    // must not suppress delivery to the other.
    #[test]
    fn to_device_watermarks_are_per_device() {
        let st = AppState::new();

        st.enqueue_to_device(
            "@bob:localhost",
            "BOBDEV1",
            "@alice:localhost",
            "m.room_key",
            &json!({"session_id": "sess-3"}),
            "a:keys/:bob:BOBDEV1",
        )
        .unwrap();
        st.enqueue_to_device(
            "@bob:localhost",
            "BOBDEV2",
            "@alice:localhost",
            "m.room_key",
            &json!({"session_id": "sess-3"}),
            "a:keys/:bob:BOBDEV2",
        )
        .unwrap();

        assert_eq!(st.drain_to_device("@bob:localhost", "BOBDEV1", None, u64::MAX).unwrap().len(), 1);
        assert_eq!(st.drain_to_device("@bob:localhost", "BOBDEV2", None, u64::MAX).unwrap().len(), 1);
    }

    // The three memprobe structure gauges count the maps they name, and the
    // counts move with the operations that write those maps. This is the check
    // behind the new csv columns: if a gauge returned a constant, a soak row
    // would carry three zeros that read as three flat structures.
    #[test]
    fn memprobe_struct_gauges_count_the_three_maps() {
        let st = AppState::new();
        assert_eq!(
            st.memprobe_struct_gauges(),
            (0, 0, 0),
            "a fresh state has none of the three"
        );

        // to_device_seen: one entry per distinct to-device msg_id.
        st.enqueue_to_device(
            "@bob:localhost",
            "BOBDEV",
            "@alice:localhost",
            "m.room_key",
            &json!({"session_id": "sess-gauge"}),
            "a:keys/:bob:BOBDEV:gauge",
        )
        .unwrap();
        // uia_sessions: one entry per issued (here abandoned) session.
        st.issue_uia_session().unwrap();
        // typing: the gauge counts OUTER room keys, not inner users.
        st.set_typing("!room:localhost", "@alice:localhost", true, 30_000)
            .unwrap();

        let (td, typing_outer, uia) = st.memprobe_struct_gauges();
        assert_eq!(td, 1, "to_device_seen counts the enqueued msg_id");
        assert_eq!(typing_outer, 1, "typing gauge counts outer room keys");
        assert_eq!(uia, 1, "uia_sessions counts the issued session");
    }

    #[test]
    fn typing_prune_empty_outer_keys_after_expiry() {
        let st = AppState::new();

        // Set typing with a 50ms timeout: long enough to survive the
        // immediate snapshot below (1ms races with now_ms() and prunes
        // the entry before the gauge check), short enough that the sleep
        // that follows still drives expiry.
        st.set_typing("!room:localhost", "@alice:localhost", true, 50)
            .unwrap();

        // While the entry is alive: outer key present, gauge = 1.
        let snapshot = st.typing_snapshot_local("!room:localhost");
        assert_eq!(snapshot.len(), 1, "one user typing before expiry");
        let (_, typing_outer, _) = st.memprobe_struct_gauges();
        assert_eq!(typing_outer, 1, "outer room key present before expiry");

        // Wait past the 50ms expiry.
        std::thread::sleep(std::time::Duration::from_millis(100));

        // After expiry: snapshot prunes inner entries AND removes the
        // now-empty outer room key, so the gauge drops to 0.
        let snapshot = st.typing_snapshot_local("!room:localhost");
        assert!(snapshot.is_empty(), "no users typing after expiry");
        let (_, typing_outer, _) = st.memprobe_struct_gauges();
        assert_eq!(typing_outer, 0, "outer room key pruned after expiry");
    }

    // Persist-across-restart: undelivered to-device messages survive a restart
    // when MATRIX_HS_DATA_DIR is set. New process, same on-disk journal → replay
    // restores them. stream_pos is node-local (resets to 0) — replay assigns fresh
    // positions from the live counter in file order, so ordering is preserved by file
    // order, not by the persisted pos field.
    #[test]
    fn to_device_persist_across_restart() {
        let dir = test_dir::TestDir::new(format!("mrgd_td_persist_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::create_dir_all(&dir);

        // First instance: enqueue N messages with persistence enabled.
        let st1 = AppState::with_data_dir(dir.clone());
        for i in 0..5u32 {
            st1
                .enqueue_to_device(
                    "@bob:localhost",
                    "BOBDEV",
                    "@alice:localhost",
                    "m.test",
                    &json!({ "i": i }),
                    &format!("msg:{}", i),
                )
                .unwrap();
        }
        // Journal must be on disk after enqueue.
        assert!(
            dir.join("to_device.jsonl").exists(),
            "journal must be on disk after enqueue"
        );

        // Second instance: same dir → replay_from_dir restores undelivered messages.
        let st2 = AppState::with_data_dir(dir.clone());
        crate::persist::replay_from_dir(&st2, &dir).unwrap();

        let got = st2
            .drain_to_device("@bob:localhost", "BOBDEV", None, u64::MAX)
            .unwrap();
        assert_eq!(got.len(), 5, "all 5 messages must survive restart");
        // Order and content preserved (file-order replay, fresh stream_pos).
        assert_eq!(got[0]["content"]["i"], 0);
        assert_eq!(got[1]["content"]["i"], 1);
        assert_eq!(got[2]["content"]["i"], 2);
        assert_eq!(got[3]["content"]["i"], 3);
        assert_eq!(got[4]["content"]["i"], 4);

        let _ = std::fs::remove_dir_all(&dir);
    }

    // Evict-after-delivery: draining delivered messages evicts them from the
    // in-memory queue AND from the on-disk journal. A second drain returns 0
    // (in-memory GC handles this), but the KEY assertion is that the journal
    // file itself has been compacted — without the compaction, restart would
    // replay the delivered entries and re-deliver them.
    #[test]
    fn evict_after_delivery() {
        let dir = test_dir::TestDir::new(format!("mrgd_td_evict_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::create_dir_all(&dir);

        let st = AppState::with_data_dir(dir.clone());
        for i in 0..3u32 {
            st.enqueue_to_device(
                "@bob:localhost",
                "BOBDEV",
                "@alice:localhost",
                "m.test",
                &json!({ "i": i }),
                &format!("msg:{}", i),
            )
            .unwrap();
        }

        // First drain delivers all 3 — in-memory GC + journal compaction.
        let first = st
            .drain_to_device("@bob:localhost", "BOBDEV", None, u64::MAX)
            .unwrap();
        assert_eq!(first.len(), 3, "first drain delivers all 3");

        // The next request acknowledges: nothing is left.
        let second = st
            .drain_to_device("@bob:localhost", "BOBDEV", Some(u64::MAX), u64::MAX)
            .unwrap();
        assert_eq!(
            second.len(),
            0,
            "second drain must be empty — evict-after-delivery"
        );

        // Journal must be compacted: all delivered entries evicted from disk.
        let remaining = std::fs::read_to_string(dir.join("to_device.jsonl"))
            .unwrap_or_default();
        assert_eq!(
            remaining.lines().count(),
            0,
            "journal must be compacted to 0 lines after all deliveries evicted"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    // No-redelivery-after-restart: after draining (which compacts the journal),
    // a restart replays only undelivered entries. Delivered messages must NOT be
    // re-delivered. Undelivered messages for a different device MUST survive.
    #[test]
    fn no_redelivery_after_restart() {
        let dir = test_dir::TestDir::new(format!("mrgd_td_noredeliver_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::create_dir_all(&dir);

        // First instance: enqueue for TWO devices — BOBDEV1 and BOBDEV2.
        let st1 = AppState::with_data_dir(dir.clone());
        for i in 0..3u32 {
            st1
                .enqueue_to_device(
                    "@bob:localhost",
                    "BOBDEV1",
                    "@alice:localhost",
                    "m.test",
                    &json!({ "i": i }),
                    &format!("msg1:{}", i),
                )
                .unwrap();
        }
        for i in 0..2u32 {
            st1
                .enqueue_to_device(
                    "@bob:localhost",
                    "BOBDEV2",
                    "@alice:localhost",
                    "m.test",
                    &json!({ "i": i }),
                    &format!("msg2:{}", i),
                )
                .unwrap();
        }

        // Drain BOBDEV1 → compacts journal, evicts BOBDEV1's delivered entries.
        // BOBDEV2's entries survive because they're still in the queue (keep-set).
        let d1 = st1
            .drain_to_device("@bob:localhost", "BOBDEV1", None, u64::MAX)
            .unwrap();
        assert_eq!(d1.len(), 3, "BOBDEV1 gets all 3 messages");

        st1.drain_to_device("@bob:localhost", "BOBDEV1", Some(u64::MAX), u64::MAX).unwrap();

        // Second instance: restart → replay only undelivered entries.
        let st2 = AppState::with_data_dir(dir.clone());
        crate::persist::replay_from_dir(&st2, &dir).unwrap();

        // BOBDEV1: no redelivery — delivered entries were evicted from journal.
        let redelivered1 = st2
            .drain_to_device("@bob:localhost", "BOBDEV1", None, u64::MAX)
            .unwrap();
        assert_eq!(
            redelivered1.len(),
            0,
            "delivered messages must not be re-delivered after restart"
        );

        // BOBDEV2: undelivered messages survive on disk and are delivered.
        let d2 = st2
            .drain_to_device("@bob:localhost", "BOBDEV2", None, u64::MAX)
            .unwrap();
        assert_eq!(
            d2.len(),
            2,
            "undelivered messages must survive restart"
        );
        assert_eq!(d2[0]["content"]["i"], 0);
        assert_eq!(d2[1]["content"]["i"], 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    // Acceptance 1 (task/td-seen-watermark): after a device FULLY fetches (drain returns
    // every pending message), the in-flight `to_device_seen` set must drain to ~0. Before
    // this change it grew ∝ traffic and never emptied (718 entries after 720 msgs in the
    // #163 leak survey). Negative check: enqueue N, full fetch, assert seen is empty.
    #[test]
    fn seen_drains_after_full_fetch() {
        let st = AppState::new();

        const N: u32 = 50;
        for i in 0..N {
            st.enqueue_to_device(
                "@bob:localhost",
                "BOBDEV",
                "@alice:localhost",
                "m.room_key",
                &json!({ "i": i }),
                &format!("drain-msg:{}", i),
            )
            .unwrap();
        }
        assert_eq!(
            st.to_device.to_device_seen.lock().unwrap().len(),
            N as usize,
            "before the fetch, every msg_id is in-flight"
        );

        // Full fetch: one drain returns all N.
        let got = st.drain_to_device("@bob:localhost", "BOBDEV", None, u64::MAX).unwrap();
        assert_eq!(got.len(), N as usize, "full fetch returns all N");
        st.drain_to_device("@bob:localhost", "BOBDEV", Some(u64::MAX), u64::MAX).unwrap();

        // THE leak assertion: seen must have drained.
        assert_eq!(
            st.to_device.to_device_seen.lock().unwrap().len(),
            0,
            "in-flight seen must drain to 0 after a full fetch (was the #163 leak)"
        );
        // Queue is also empty (in-memory GC).
        let queue_len: usize = st
            .to_device
            .to_device_queue
            .lock()
            .unwrap()
            .values()
            .map(|v| v.len())
            .sum();
        assert_eq!(queue_len, 0, "queue must be empty after a full fetch");
    }

    // Acceptance 2 (task/td-seen-watermark): the RED LINE. A gossip redrain of a message
    // the device ALREADY received (acknowledged by a drain) must NOT re-enqueue or
    // re-deliver it. drain_to_device_gossip calls enqueue_to_device for every gossip
    // sample, so a redrain is exactly "enqueue_to_device with a msg_id already delivered".
    // Negative check: deliver M, redrain M via the gossip path, second drain returns 0.
    #[test]
    fn no_redelivery_same_run_after_gossip_redrain() {
        let st = AppState::new();

        st.enqueue_to_device(
            "@bob:localhost",
            "BOBDEV",
            "@alice:localhost",
            "m.room_key",
            &json!({ "session_id": "sess-redrain" }),
            "a:keys/:bob:BOBDEV:redrain",
        )
        .unwrap();

        // First /sync delivers it (the ack).
        let first = st.drain_to_device("@bob:localhost", "BOBDEV", None, u64::MAX).unwrap();
        assert_eq!(first.len(), 1, "first sync delivers the message");
        st.drain_to_device("@bob:localhost", "BOBDEV", Some(u64::MAX), u64::MAX).unwrap();

        // A late gossip redrain of the SAME msg_id arrives — this is what
        // drain_to_device_gossip does per sample. It must be a no-op (tier-1 guard).
        st.enqueue_to_device(
            "@bob:localhost",
            "BOBDEV",
            "@alice:localhost",
            "m.room_key",
            &json!({ "session_id": "sess-redrain" }),
            "a:keys/:bob:BOBDEV:redrain",
        )
        .unwrap();

        // Second /sync: 0 new. No re-delivery after ack, gossip path included.
        let second = st.drain_to_device("@bob:localhost", "BOBDEV", None, u64::MAX).unwrap();
        assert_eq!(
            second.len(),
            0,
            "gossip redrain of an acked message must not re-deliver it"
        );
    }

    // Acceptance 3 (task/td-seen-watermark): gossip dedup must stay intact BEFORE delivery.
    // A duplicate enqueue of a message still PENDING (direct send + gossip loop-back racing
    // before the device fetches) must not double-store it. This is tier-2 (in-flight seen).
    #[test]
    fn gossip_dedup_intact_before_delivery() {
        let st = AppState::new();

        st.enqueue_to_device(
            "@bob:localhost",
            "BOBDEV",
            "@alice:localhost",
            "m.room_key",
            &json!({ "session_id": "sess-dedup" }),
            "a:keys/:bob:BOBDEV:dedup",
        )
        .unwrap();
        // Gossip loop-back of the SAME msg_id while it is still pending — no-op.
        st.enqueue_to_device(
            "@bob:localhost",
            "BOBDEV",
            "@alice:localhost",
            "m.room_key",
            &json!({ "session_id": "sess-dedup" }),
            "a:keys/:bob:BOBDEV:dedup",
        )
        .unwrap();

        // Only ONE copy is queued and only ONE is delivered.
        let queue_len: usize = st
            .to_device
            .to_device_queue
            .lock()
            .unwrap()
            .values()
            .map(|v| v.len())
            .sum();
        assert_eq!(queue_len, 1, "duplicate pending msg_id must not double-store");

        let got = st.drain_to_device("@bob:localhost", "BOBDEV", None, u64::MAX).unwrap();
        assert_eq!(got.len(), 1, "dedup before delivery: exactly one copy delivered");
        assert_eq!(got[0]["content"]["session_id"], "sess-dedup");
    }
}

#[cfg(test)]
mod timeline_order_test {
    use super::*;
    use serde_json::json;

    // Regression for the /sync stall after redaction commits: stream_pos used to be
    // minted BEFORE the room_timeline lock, so a later writer could push its entry
    // first and a reader could take the higher stream_pos as next_batch while the
    // lower entry was still missing — advancing a client's since token past an
    // event it was never given. With the position minted under the lock, positions
    // in the timeline are strictly increasing in push order.
    #[test]
    fn room_timeline_positions_follow_push_order() {
        use std::sync::Arc;
        let mut st = AppState::new();
        Arc::get_mut(&mut st).expect("sole owner").timeline_max_events = 0;
        let mut workers = Vec::new();
        for w in 0..8 {
            let st = Arc::clone(&st);
            workers.push(std::thread::spawn(move || {
                for i in 0..500 {
                    st.append_room_timeline(
                        "!order:localhost",
                        json!({
                            "event_id": format!("$w{w}-{i}"),
                            "type": "m.room.message",
                            "sender": "@a:localhost",
                            "room_id": "!order:localhost",
                            "origin_server_ts": 0,
                            "content": {"body": "x"}
                        }),
                    );
                }
            }));
        }
        for w in workers {
            w.join().expect("writer thread");
        }
        let rt = st.room_timeline.lock().unwrap();
        let timeline = rt.get("!order:localhost").expect("timeline entries");
        let mut last: Option<u64> = None;
        for e in timeline.iter() {
            if let Some(prev) = last {
                assert!(
                    e.pos > prev,
                    "timeline positions must increase in push order: {} after {}",
                    e.pos,
                    prev
                );
            }
            last = Some(e.pos);
        }
    }
}

#[cfg(test)]
mod stream_pos_order_test {
    use super::*;
    use serde_json::json;
    use std::sync::Barrier;
    use std::time::Duration;

    // Regression for a stream_pos minted OUTSIDE the lock that guards what it orders.
    // to_device_queue is documented as an ordered Vec<(stream_pos, msg_id, event)> and
    // drain_to_device hands entries out in vec order. When the position was minted
    // before the queue lock, a later writer could push first: the queue was no longer
    // in pos order and a device could receive a lower-pos message after a higher one.
    #[test]
    fn to_device_queue_positions_follow_push_order() {
        let st = AppState::new();
        let n = 8;
        let barrier = Arc::new(Barrier::new(n));
        let mut workers = Vec::new();
        for w in 0..n {
            let st = Arc::clone(&st);
            let barrier = Arc::clone(&barrier);
            workers.push(std::thread::spawn(move || {
                barrier.wait();
                for i in 0..500 {
                    st.enqueue_to_device(
                        "@order:localhost",
                        "ORDERDEV",
                        "@sender:localhost",
                        "m.room_key",
                        &json!({"body": "x"}),
                        &format!("$w{w}-{i}"),
                    )
                    .expect("enqueue");
                }
            }));
        }
        for w in workers {
            w.join().expect("writer thread");
        }
        let queue = st.to_device.to_device_queue.lock().unwrap();
        let entries = queue
            .get(&("@order:localhost".to_string(), "ORDERDEV".to_string()))
            .expect("queue entries");
        assert_eq!(entries.len(), n * 500);
        let mut last: Option<u64> = None;
        for (pos, _, _) in entries.iter() {
            if let Some(prev) = last {
                assert!(
                    *pos > prev,
                    "to-device queue positions must increase in push order: {pos} after {prev}"
                );
            }
            last = Some(*pos);
        }
    }

    // The device-list register has the same defect: a position minted before the
    // register lock can be inserted after a reader already took stream_pos as its
    // since-token, and device_list_changes_since (pos >= since) then skips the change
    // forever. Hold the register lock so the writer is stuck between minting and
    // inserting; a reader takes its token; the change must still be delivered.
    #[test]
    fn device_list_change_visible_below_its_since_token() {
        let st = AppState::new();
        let guard = st.e2ee.device_list_changes.lock().unwrap();
        let st2 = Arc::clone(&st);
        let writer = std::thread::spawn(move || st2.mark_device_list_changed("@order:localhost"));
        std::thread::sleep(Duration::from_millis(200));
        let since = st.stream_pos.load(Ordering::SeqCst);
        drop(guard);
        let pos = writer.join().expect("writer thread").expect("mark");
        let changed = st.device_list_changes_since(since);
        assert!(
            changed.contains(&"@order:localhost".to_string()),
            "device-list change pos {pos} is below since={since} and is skipped forever; changed={changed:?}"
        );
    }
}
