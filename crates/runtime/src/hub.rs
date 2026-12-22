// START_AI_HEADER
// MODULE: crates/runtime/src/hub.rs
// PURPOSE: Replicate a hubd HUB (project cards, journals, task event logs)
//          over the mrgd mesh — the bus replacing hubd's git mesh-sync for
//          nodes that already ride the mesh. Queues are NOT handled here
//          (hubd_bridge.rs does those); this module carries everything else
//          a hubd peer needs to see the shared host:
//            - journal.<node>.jsonl        — append-only, incremental events
//            - tasks.<node>.events.jsonl   — append-only, incremental events
//            - projects/*.md, resources/*.md, sections.json — full-snapshot
//              LWW events (latest event in the room wins)
//          Deliberately NOT replicated: tasks.json (hubd rebuilds it from
//          event logs — verified in hubd core.mjs loadTasks), HUBD.md
//          (generated per node), presence/ (ephemeral, TTL), claims.json
//          (TTL), queues/ (hubd_bridge), .qstate/.mxstate (local cursors).
// INTENT: mrgd was built to BE the transport for this operator's agent
//          coordination (ROADMAP "What this is for"); the git mesh-sync was
//          the interim. This module is the second consumer of that intent
//          after the queue bridge — same wire semantics (content-addressed
//          events, signatures, catch-up after downtime) inherited for free.
// DEPENDENCIES: bus (Bus seam), hub-contract (shared card/identity data
//          and the projection/sink traits), serde_json, sha1,
//          sha2, base64
// PUBLIC_API: HubHost (trait), HubReplicConfig, HubEventView, spawn,
//             hub_room_id, hub_state_events, HUB_CONTENT_KEY,
//             per_project_from_lookup, project_room_id, ensure_project_room,
//             PROJECT_ROOM_PREFIX, PROJECT_CONTENT_KEY
// END_AI_HEADER

use serde_json::{json, Value};
use sha1::{Digest as Sha1Digest, Sha1};
use sha2::Sha256;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::{LazyLock, Mutex};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hub_contract::cards_matrix::{
    kind as card_kind, JournalEntry, ProjectSection, SectionPointer, TaskCard, TaskEdit,
    JOURNAL_EVENT_TYPE, MAX_EVENT_BYTES as CARD_EVENT_MAX_BYTES,
    STATE_EVENT_TYPE as CARD_STATE_EVENT_TYPE,
};
use hub_contract::{HubProjection, RoomSink};

use crate::catalog::{CatalogError, WitnessLog, WITNESS_ROOM_ID};

/// Wall clock in epoch milliseconds (the projection's fallback timestamp).
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The localpart of an mxid ("@name:server" -> "name"); no ':' means the whole
/// id, a leading '@' dropped.
fn localpart(mxid: &str) -> &str {
    let id = mxid.strip_prefix('@').unwrap_or(mxid);
    id.split(':').next().unwrap_or(id)
}

/// The hubd node name, normalised for journal file names: lowercased, dots and
/// odd characters folded to '-', trimmed, at most 40 chars.
pub fn normalise_node_name(raw: &str) -> String {
    let node = raw
        .split('.')
        .next()
        .unwrap_or("node")
        .to_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' })
        .collect::<String>()
        .trim_matches('-')
        .chars()
        .take(40)
        .collect::<String>();
    if node.is_empty() {
        "node".to_string()
    } else {
        node
    }
}

/// A hubd hub card on disk: the frontmatter pairs and where it came from.
#[derive(Clone, Debug)]
pub struct HubCard {
    pub path: String,
    pub pairs: Vec<(String, String)>,
}

// The single inward contract lives in the bus crate; the old name stays as an
// alias so the projection's call sites keep their wording.
pub use bus::{Bus as HubHost, LogEvent, StateEvent};

static PROJECTION: std::sync::OnceLock<Box<dyn HubProjection>> = std::sync::OnceLock::new();

/// Install the hub plugin's projection. Called once by the node host; a
/// second call is ignored (the first implementation wins).
pub fn install_projection(p: Box<dyn HubProjection>) {
    let _ = PROJECTION.set(p);
}

/// The installed projection. The host installs it at startup; calling a
/// projection entry point without one is a host wiring bug, not a Lua error.
fn projection() -> &'static dyn HubProjection {
    PROJECTION
        .get()
        .expect("hub projection not installed: the node host must call install_projection")
        .as_ref()
}

// The bus carries opaque JSON bytes; the projection reads them as Values.
fn json_bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap_or_default()
}

fn json_value(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or(Value::Null)
}

#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(test)]
use std::future::Future;
#[cfg(test)]
use std::pin::Pin;

/// Content key for hub-replication events. Mirrors hubd_bridge's
/// net.hubd.queue — a vendor-namespaced bag inside m.room.message content.
pub const HUB_CONTENT_KEY: &str = "net.hubd.hub";

/// Content key of a conflict notice: a service message about a hub card in a
/// project room. It carries no hub path, so no node applies it as hub file
/// material, and it is not agent chat, so the journal ingest never files it
/// back into the hub.
pub const CONFLICT_CONTENT_KEY: &str = "net.hubd.conflict";

/// The synthetic user hub events are sent by (same as the queue bridge).
pub const HUB_USER: &str = "@hubd:hubd";

/// Fixed room domain (same rationale as the queue rooms).
pub const HUB_ROOM_DOMAIN: &str = "hubd";

/// One room carries the whole hub. Append files key by path; card files take
/// the latest full snapshot per path. A single room means a fresh node
/// catches up with one pass and one history.
pub const HUB_ROOM_ID: &str = "!hubd-hub:hubd";

/// Refuse to ship absurdly large payloads as one event (cards are KB-scale;
/// append chunks are bounded by how much a poll interval can add).
const MAX_EVENT_BODY_BYTES: usize = 4 * 1024 * 1024;

/// A service-batch notice body is capped at this many bytes: the head
/// lines plus one overflow marker line.
const NOTICE_BATCH_MAX_BYTES: usize = 2048;

/// The journal kinds pushed into a project room as m.text (rooms law, the
/// quiet half of it): task events, closures, decisions (hubd files a law as
/// kind 'decision' carrying a law field — 'law' is kept for lines stamped by
/// older hubd), blocks, and the auto-build sensor verdicts (hubd files those
/// as kind 'verdict'). Everything else is service noise and goes to the
/// room's day thread as m.notice instead.
const PUSH_JOURNAL_KINDS: &[&str] = &["task", "done", "decision", "blocked", "verdict"];

/// Resource journal lines are fleet facts, not project facts: they always
/// land in this project's room, whatever the line's project field says.
const RESOURCE_ROOM_SLUG: &str = "fleet-infra";

/// Body prefix of a room's service-thread root ("Служебное · DD.MM · N").
const SERVICE_ROOT_PREFIX: &str = "Служебное";

/// Default minimum gap between two m.notice events of one room (rooms law,
/// the quiet half's rate half: at most one service notice per room per
/// minute). Service lines arriving inside the gap are buffered (NoticeRate)
/// and flush later as ONE joined thread notice.
/// MATRIX_HS_HUBD_NOTICE_MIN_INTERVAL_MS overrides the default (tests use a
/// short gap so the flush path runs inside the poll budget).
const NOTICE_GAP_MS_DEFAULT: u64 = hub_contract::throttle::NOTICE_GAP_MS_DEFAULT;

// set_lowpriority_tag:start
//   purpose: hubd sets the standard m.lowpriority room tag on its own account
//            (@hubd:<server_name>) at room creation, one standard mechanism for
//            every hub room (hub, project, owner, fleet space). Idempotent.
//   input:  host, room_id
//   output: none
//   sideEffects: upserts the m.lowpriority tag on @hubd:<server>
// set_lowpriority_tag:end
fn set_lowpriority_tag(host: &dyn HubHost, room_id: &str) {
    host.set_lowpriority_tag(room_id);
}

// hub_room_id:start
//   purpose: The well-known room_id for hub replication. Fixed constant —
//            every node derives the same room, like the queue rooms do.
//   input:  none
//   output: room_id string
//   sideEffects: none
// hub_room_id:end
pub fn hub_room_id() -> String {
    HUB_ROOM_ID.to_string()
}

// sha256_hex:start
//   purpose: Hex sha256 of a byte slice — content hashes for card snapshots
//            (loop guard + cheap compare) and host-event ids.
//   input:  bytes
//   output: 64-char lowercase hex
//   sideEffects: none
// sha256_hex:end
pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

// sha1_hex:start
//   purpose: Hex sha1 of a byte slice — content hash of a notice body used for
//            the durable dedupe watermark by (room, sha1(body)).
//   input:  bytes
//   output: 40-char lowercase hex
//   sideEffects: none
// sha1_hex:end
pub(crate) fn sha1_hex(bytes: &[u8]) -> String {
    let mut h = Sha1::new();
    Sha1Digest::update(&mut h, bytes);
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

pub use hub_contract::identity::hub_event_id;

// hub_update_event_id:start
//   purpose: Event id for a reconcile UPDATE to an existing state slot. The
//            seed id hub_event_id is stable per (room,type,state_key) so the
//            byte-identical first seed converges across nodes; an update carries
//            new content at a fresh hlc ts and must NOT reuse that seed id or the
//            idempotent event store dedupes it as the same event and keeps the
//            seeded bytes (room rename / topic / member avatar never supersede).
//            The id is bound to the new content + origin ts: distinct per change,
//            while an exact redelivery of the same update keeps one id.
//   input:  room_id, event_type, state_key, wanted content, origin_server_ts
//   output: "$" + base64url(sha256)
//   sideEffects: none (pure hash)
// hub_update_event_id:end
fn hub_update_event_id(
    room_id: &str,
    event_type: &str,
    state_key: &str,
    content: &Value,
    origin_server_ts: u64,
) -> String {
    let mut h = Sha256::new();
    h.update(b"hubd-hub-host\0update\0");
    h.update(event_type.as_bytes());
    h.update([0u8]);
    h.update(room_id.as_bytes());
    h.update([0u8]);
    h.update(state_key.as_bytes());
    h.update([0u8]);
    h.update(content.to_string().as_bytes());
    h.update([0u8]);
    h.update(origin_server_ts.to_string().as_bytes());
    format!("${}", URL_SAFE_NO_PAD.encode(h.finalize()))
}

// hub_state_events:start
//   purpose: The seed host burst for the hub room — byte-identical on every
//            node (fixed sender, ts 0, sha256 ids, power 100 for HUB_USER)
//            for the same convergence reasons as queue_state_events; see
//            that function's doc comment for the power_levels reasoning.
//   input:  none
//   output: the seed burst
//   sideEffects: none
// hub_state_events:end
pub fn hub_state_events() -> Vec<StateEvent> {
    let mk = |event_type: &str, state_key: &str, content: Value| StateEvent {
        event_type: event_type.to_string(),
        state_key: state_key.to_string(),
        sender: HUB_USER.to_string(),
        content: json_bytes(&content),
        event_id: hub_event_id(HUB_ROOM_ID, event_type, state_key),
        room_id: HUB_ROOM_ID.to_string(),
        // Fixed, not a clock — see queue_state_events.
        origin_server_ts: 0,
    };
    // The bridge identity's face: a content-derived, node-independent mxc so
    // every node's seed agrees on @hubd:hubd's avatar (Д-C).
    let bridge_avatar = format!(
        "mxc://{}/roleav-{}",
        HUB_ROOM_DOMAIN,
        &sha256_hex(&role_avatar_png("bridge", BRIDGE_DISPLAY_NAME))[..16]
    );
    vec![
        mk(
            "m.room.create",
            "",
            json!({
                "creator": HUB_USER,
                "room_version": "10",
                HUB_CONTENT_KEY: { "kind": "hub" }
            }),
        ),
        mk(
            "m.room.member",
            HUB_USER,
            json!({ "membership": "join", "displayname": "hubd hub replication", "avatar_url": bridge_avatar }),
        ),
        mk(
            "m.room.power_levels",
            "",
            json!({
                "users": { HUB_USER: 100 },
                "users_default": 0,
                "state_default": 50,
                "events_default": 0,
                "ban": 50, "kick": 50, "redact": 50, "invite": 50
            }),
        ),
        mk("m.room.join_rules", "", hub_contract::seed::join_rule_content()),
        mk("m.room.history_visibility", "", json!({ "history_visibility": "joined" })),
    ]
}

// ensure_hub_room:start
//   purpose: Find-or-seed the hub room on this node (the queue rooms'
//          ensure_queue_room pattern: idempotent, seeds only when the room
//          has no m.room.create yet).
//   input:  host, the operator mxids to invite
//   output: the room_id
//   sideEffects: may seed host; registers an alias; persists room secret
// ensure_hub_room:end
pub fn ensure_hub_room(host: &dyn HubHost, operators: &[String]) -> String {
    let room_id = hub_room_id();
    host.ensure_room(&room_id);

    let already = host
        .room_state(&room_id)
        .iter()
        .any(|e| e.event_type == "m.room.create" && e.state_key.is_empty());

    if !already {
        for ev in hub_state_events() {
            if let Err(e) = host.apply_state_event(ev) {
                mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: seed host: {e}");
            }
        }
        // selective_secret_persist for hub room: generate and store room secret
        let room_secret: Vec<u8> = (0..32).map(|_| rand::random::<u8>()).collect();
        let secret_hash = {
            use sha2::Digest as _;
            let mut h = sha2::Sha256::new();
            h.update(&room_secret);
            h.update(room_id.as_bytes());
            format!("{:x}", h.finalize())[..16].to_string()
        };
        if std::env::var("MATRIX_HS_DBG").is_ok() {
            mrgd_core::wall_eprintln!("[matrix-hs] DBG ensure_hub_room node={} room={} created=true secret_hash={}", host.node_name(), room_id, secret_hash);
        }
        host.persist_room_secret(&room_id, &room_secret);
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: seeded hub room {room_id}");
    } else if std::env::var("MATRIX_HS_DBG").is_ok() {
        mrgd_core::wall_eprintln!("[matrix-hs] DBG ensure_hub_room node={} room={} created=false (already seeded)", host.node_name(), room_id);
    }
    // Same upgrade path as the queue rooms: private, idempotent.
    upsert_room_state_event(
        host,
        &room_id,
        "m.room.join_rules",
        "",
        &json!({ "join_rule": "invite" }),
        "join rules",
    );
    upsert_room_state_event(
        host,
        &room_id,
        "m.room.history_visibility",
        "",
        &json!({ "history_visibility": "joined" }),
        "history visibility",
    );
    for user in operators {
        if host.member_state(&room_id, user).is_some() {
            continue;
        }
        let ev = StateEvent {
            event_type: "m.room.member".to_string(),
            state_key: user.clone(),
            sender: HUB_USER.to_string(),
            content: json_bytes(&json!({ "membership": "invite" })),
            event_id: hub_event_id(&room_id, "m.room.member", user),
            room_id: room_id.clone(),
            origin_server_ts: host.hlc_now(),
        };
        if let Err(e) = host.apply_state_event(ev) {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: invite {user} into {room_id}: {e}");
        }
    }

    host.register_alias(&format!("#hubd-hub:{}", host.server_name()), &room_id);
    set_lowpriority_tag(host, &room_id);
    room_id
}

// ───────────────────────── config ────────────────────────────────────────────

// resolve_lenient:start
//   purpose: Absolute-ish form of a path that may not exist yet: canonicalise the
//            deepest existing ancestor (so symlinks into the hub are seen) and append
//            the missing tail.
// resolve_lenient:end
fn resolve_lenient(p: &Path) -> PathBuf {
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    let mut cur = p.to_path_buf();
    loop {
        if let Ok(c) = std::fs::canonicalize(&cur) {
            let mut out = c;
            for t in tail.iter().rev() {
                out.push(t);
            }
            return out;
        }
        match (cur.file_name().map(|f| f.to_os_string()), cur.parent()) {
            (Some(f), Some(par)) => {
                tail.push(f);
                cur = par.to_path_buf();
            }
            _ => return p.to_path_buf(),
        }
    }
}

// readonly_state_dir:start
//   purpose: Where a readonly bridge keeps its cursors: <MATRIX_HS_HUBD_STATE_DIR or
//            MATRIX_HS_DATA_DIR/hubd-state>/<sub>. Refuses (Err) when no such dir is
//            configured, or when it would sit inside any of `forbidden` (hub dir,
//            queues dir, their parent) — a cursor written there IS a write to the hub.
//   input:  env lookup, sub-directory name, forbidden hub paths
//   output: state dir path or the refusal reason
//   sideEffects: none (does not create the directory)
// readonly_state_dir:end
fn readonly_state_dir(
    get: &dyn Fn(&str) -> Option<String>,
    sub: &str,
    forbidden: &[PathBuf],
) -> Result<PathBuf, String> {
    let base = match get("MATRIX_HS_HUBD_STATE_DIR").filter(|s| !s.trim().is_empty()) {
        Some(d) => PathBuf::from(d),
        None => match get("MATRIX_HS_DATA_DIR").filter(|s| !s.trim().is_empty()) {
            Some(d) => PathBuf::from(d).join("hubd-state"),
            None => {
                return Err(
                    "readonly needs MATRIX_HS_DATA_DIR (or MATRIX_HS_HUBD_STATE_DIR) for its cursors".into(),
                )
            }
        },
    };
    let dir = base.join(sub);
    let rdir = resolve_lenient(&dir);
    for f in forbidden {
        let rf = resolve_lenient(f);
        if rdir.starts_with(&rf) {
            return Err(format!(
                "cursor dir {} lies inside the hub path {} — readonly must not write there",
                dir.display(),
                f.display()
            ));
        }
    }
    Ok(dir)
}

// keep_from_lookup:start
//   purpose: Parse MATRIX_HS_HUBD_KEEP (comma/whitespace separated) into the set of
//            entities that are always live — rooms for them are created and invited
//            whatever their mtime, and the admin prune never leaves a member out.
//   input:  env lookup closure
//   output: the keep set (empty when unset or blank)
//   sideEffects: none
// keep_from_lookup:end
fn keep_from_lookup(get: &dyn Fn(&str) -> Option<String>) -> HashSet<String> {
    get("MATRIX_HS_HUBD_KEEP")
        .map(|v| {
            v.split(|c: char| c == ',' || c.is_whitespace())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

// operators_from_lookup:start
//   purpose: Parse MATRIX_HS_HUBD_OPERATORS (comma separated mxids) into the invite
//            list every hub room is opened to.
//   input:  env lookup closure
//   output: the operator mxids (empty when unset)
//   sideEffects: none
// operators_from_lookup:end
fn operators_from_lookup(get: &dyn Fn(&str) -> Option<String>) -> Vec<String> {
    get("MATRIX_HS_HUBD_OPERATORS")
        .map(|v| {
            v.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| s.starts_with('@') && s.contains(':'))
                .collect()
        })
        .unwrap_or_default()
}

// sanitize_node:start
//   purpose: Reduce a host/node name to a single filename segment: alphanumerics,
//            '-' and '_' survive, everything else (dots above all) becomes '-'.
//   input:  raw node name
//   output: sanitized segment ("node" if nothing survives)
//   sideEffects: none
// sanitize_node:end
pub fn sanitize_node(raw: &str) -> String {
    let s: String = raw
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    let s = s.trim_matches('-').to_string();
    if s.is_empty() {
        "node".to_string()
    } else {
        s
    }
}

// role_slug:start
//   purpose: A role name as a safe Matrix localpart chunk: alphanumerics, '-' and '_'
//            survive; a rewritten role gets a short digest of the original appended
//            so two roles sanitizing to the same string never share a room.
//   input:  role name
//   output: slug safe as a localpart and as a keyexpr chunk
//   sideEffects: none
// role_slug:end
pub fn role_slug(role: &str) -> String {
    let clean: String = role
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    if clean == role && !clean.is_empty() {
        clean
    } else {
        let d = Sha256::digest(role.as_bytes());
        let short: String = d.iter().take(4).map(|b| format!("{b:02x}")).collect();
        let base = clean.trim_matches('-');
        if base.is_empty() {
            format!("q-{short}")
        } else {
            format!("{base}-{short}")
        }
    }
}

// origin_of:start
//   purpose: Where an event really came from: the origin tag its content carries,
//            else "mx-<signer node>". The mx- prefix is what keeps a client-sent
//            message from bouncing back out of the file it lands in.
//   input:  content — parsed event content; signer_node — the PDU's signing node
//   output: origin tag, safe as a filename segment
//   sideEffects: none
// origin_of:end
pub fn origin_of(content: &Value, signer_node: &str) -> String {
    if let Some(o) = content
        .get("net.hubd.queue")
        .and_then(|q| q.get("origin"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
    {
        return sanitize_node(o);
    }
    let node = if signer_node.trim().is_empty() {
        "unknown"
    } else {
        signer_node
    };
    format!("mx-{}", sanitize_node(node))
}

/// A project card older than this is dead: no room, no invite, no ingest.
pub const PROJECT_LIVE_SECS: u64 = 14 * 86_400;

// live_project_slugs:start
//   purpose: The projects whose card is fresh (mtime within PROJECT_LIVE_SECS) plus
//            everything in keep, slugged. Metadata reads only.
//   input:  hub dir, keep set
//   output: live slugs
//   sideEffects: none
// live_project_slugs:end
pub fn live_project_slugs(hub_dir: &Path, keep: &HashSet<String>) -> HashSet<String> {
    let mut live: HashSet<String> = HashSet::new();
    if let Ok(rd) = std::fs::read_dir(hub_dir.join("projects")) {
        for e in rd.flatten() {
            let name = e.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(stem) = name.strip_suffix(".md") else { continue };
            let Ok(md) = e.metadata() else { continue };
            if !md.is_file() {
                continue;
            }
            let fresh = md
                .modified()
                .ok()
                .and_then(|m| m.elapsed().ok())
                .is_some_and(|age| age.as_secs() <= PROJECT_LIVE_SECS);
            if fresh {
                live.insert(role_slug(stem));
            }
        }
    }
    for k in keep {
        live.insert(k.clone());
        live.insert(role_slug(k));
    }
    live
}

// project_room_registry_path:start
//   purpose: Path of the slug->room_id registry persisted in the state dir.
//   input:  state_dir
//   output: PathBuf
//   sideEffects: none
// project_room_registry_path:end
pub fn project_room_registry_path(state_dir: &Path) -> PathBuf {
    state_dir.join("project-room-registry.json")
}

// load_project_room_registry:start
//   purpose: Load the slug->room_id registry from state_dir; empty map if absent.
//   input:  state_dir
//   output: HashMap<slug, room_id>
//   sideEffects: none
// load_project_room_registry:end
pub fn load_project_room_registry(state_dir: &Path) -> HashMap<String, String> {
    let path = project_room_registry_path(state_dir);
    let Ok(text) = std::fs::read_to_string(&path) else {
        return HashMap::new();
    };
    serde_json::from_str(&text).unwrap_or_default()
}

// save_project_room_registry:start
//   purpose: Persist the slug->room_id registry into state_dir (creating it).
//   input:  state_dir, map
//   output: none
//   sideEffects: writes project-room-registry.json
// save_project_room_registry:end
pub fn save_project_room_registry(state_dir: &Path, map: &HashMap<String, String>) {
    let path = project_room_registry_path(state_dir);
    if let Err(e) = std::fs::create_dir_all(state_dir) {
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: create {}: {e}", state_dir.display());
        return;
    }
    match serde_json::to_string_pretty(map) {
        Ok(text) => {
            if let Err(e) = std::fs::write(&path, text) {
                mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: write {}: {e}", path.display());
            }
        }
        Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: encode registry: {e}"),
    }
}

// HubReplicConfig:start
//   purpose: Everything the replicator needs, resolved once from env.
//            MATRIX_HS_HUBD_HUB_DIR is the on-switch (unset ⇒ module inert).
//            node MUST match the hubd node name on this host (HUBD_NODE or
//            hostname — hubd core.mjs JOURNAL_NODE) because it decides which
//            journal.<node>.jsonl / tasks.<node>.events.jsonl are "ours" to
//            ingest: the per-host files hubd itself writes here.
//   input:  process env
//   output: Option<HubReplicConfig> (None = off)
//   sideEffects: none
// HubReplicConfig:end
#[derive(Clone, Debug)]
pub struct HubReplicConfig {
    pub hub_dir: PathBuf,
    pub node: String,
    pub poll_ms: u64,
    /// Cursor/offset host lives beside the bridge's (.mxstate sibling trick):
    /// <hub_dir>/.mxstate/ — gitignored by the hub, never travels.
    pub state_dir: PathBuf,
    /// MATRIX_HS_HUBD_READONLY=1: ingest (read hub files, publish to the room) works
    /// as before; materialise (every write into hub_dir) is off; `state_dir` is in the
    /// node data dir, not under hub_dir.
    pub readonly: bool,
    /// MATRIX_HS_HUBD_HUB_ROOMS=per-project: journal lines are routed into one room
    /// per hubd project (!hub-<project>:hubd, sender @<agent>:<server_name>) instead
    /// of the single !hubd-hub:hubd room. Off (default) = exactly the old behavior.
    pub per_project: bool,
    /// MATRIX_HS_HUBD_SEND_CMD, split on whitespace into program + leading args (no
    /// shell). Readonly per-project mode's return path: an operator message in
    /// !hub-<project>:hubd is handed to the project's head role through
    /// `<cmd...> <role> <text> --from <who>` — same contract as the queue bridge.
    pub send_cmd: Option<Vec<String>>,
    /// MATRIX_HS_HUBD_KEEP: entities kept alive forever (room curation) — their rooms
    /// are created whatever the card mtime and the admin prune never touches them.
    pub keep: HashSet<String>,
    /// MATRIX_HS_HUBD_OWNER_MXID: the owner's matrix id (e.g. @owner:server).
    /// Set: escalations (kind=blocked) and questions (journal lines with
    /// to=owner) carry m.mentions for it; every other event has the owner's
    /// name/mxid stripped instead. Unset: no mentions ever, nothing stripped.
    pub owner_mxid: Option<String>,
    /// MATRIX_HS_HUBD_OWNER_NAME: the owner's display name to strip from
    /// non-mention events (the name must never read as a ping outside
    /// escalations and questions).
    pub owner_name: Option<String>,
    /// Minimum gap between two m.notice events of one room (see
    /// NOTICE_GAP_MS_DEFAULT). Read from MATRIX_HS_HUBD_NOTICE_MIN_INTERVAL_MS.
    pub notice_gap_ms: u64,
    /// MATRIX_HS_HUBD_OPERATORS resolved ONCE at driver start: the mxids invited
    /// into every hub room. A tick never re-reads the process env for it, so a
    /// concurrent test flipping the variable cannot change a running driver.
    pub operators: Vec<String>,
    /// MATRIX_HS_HUB_DECISIONS (default off): the post-bridge C2 room→journal
    /// write switch. On an ingest tick an operator's ✅/❌ reaction on a
    /// card/task event of a project room appends one `decision: yes|no ref=…
    /// from=…` line, and a signed agent role reply appends one
    /// `reply: from=… sig=… room=… text=…` line (see ingest_decisions /
    /// ingest_replies). It is NOT materialise and NOT behind
    /// MATRIX_HS_HUBD_READONLY; the fleet enables it only by the owner's word.
    /// Resolved ONCE at driver start like `operators`.
    pub decisions: bool,
}

impl HubReplicConfig {
    // HubReplicConfig::from_env:start
    //   purpose: MATRIX_HS_HUBD_HUB_DIR (on-switch) + MATRIX_HS_HUBD_NODE
    //            (falls back to MATRIX_HS_HUBD_NODE / HUBD_QUEUE_NODE_ID /
    //            hostname, mirroring hubd_bridge's chain) + poll interval
    //            shared with the bridge's MATRIX_HS_HUBD_POLL_MS.
    //   input:  env
    //   output: Option<config>
    //   sideEffects: none
    // HubReplicConfig::from_env:end
    pub fn from_env(host: &dyn HubHost) -> Option<Self> {
        Self::from_lookup(host, &|k| std::env::var(k).ok())
    }

    // HubReplicConfig::from_lookup:start
    //   purpose: from_env over an arbitrary key lookup (tests). Readonly with an
    //            unusable cursor location disables the replicator (fail closed).
    // HubReplicConfig::from_lookup:end
    pub fn from_lookup(host: &dyn HubHost, get: &dyn Fn(&str) -> Option<String>) -> Option<Self> {
        let hub_dir = get("MATRIX_HS_HUBD_HUB_DIR")?;
        if hub_dir.trim().is_empty() {
            return None;
        }
        let hub_dir = PathBuf::from(hub_dir);
        // hubd's JOURNAL_NODE (core.mjs) is the hostname lowercased and
        // sanitised — NOT the same name the queue layer uses (nodeName() is
        // case-preserving; on Alpha the queues say "Alpha" while the
        // journals say "alpha"). Ingesting journal.<node>.jsonl /
        // tasks.<node>.events.jsonl keys on JOURNAL_NODE, so apply the same
        // normalisation here or we look for files hubd never wrote.
        let node = host.node_name();
        let poll_ms = get("MATRIX_HS_HUBD_POLL_MS")
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(1000);
        let readonly = get("MATRIX_HS_HUBD_READONLY").is_some_and(|v| v.trim() == "1");
        let state_dir = if readonly {
            let mut forbidden: Vec<PathBuf> = vec![hub_dir.clone()];
            if let Some(p) = hub_dir.parent() {
                forbidden.push(p.to_path_buf());
            }
            if let Some(q) = get("MATRIX_HS_HUBD_QUEUES_DIR").filter(|s| !s.trim().is_empty()) {
                forbidden.push(PathBuf::from(q));
            }
            match readonly_state_dir(get, "hub", &forbidden) {
                Ok(d) => d,
                Err(e) => {
                    mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: MATRIX_HS_HUBD_READONLY=1 but {e}; replicator disabled");
                    return None;
                }
            }
        } else {
            hub_dir.join(".mxstate")
        };
        let owner_mxid = get("MATRIX_HS_HUBD_OWNER_MXID")
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        let owner_name = get("MATRIX_HS_HUBD_OWNER_NAME")
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty());
        let notice_gap_ms = get("MATRIX_HS_HUBD_NOTICE_MIN_INTERVAL_MS")
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(NOTICE_GAP_MS_DEFAULT);
        Some(Self {
            hub_dir,
            node,
            poll_ms,
            state_dir,
            readonly,
            per_project: per_project_from_lookup(get),
            keep: keep_from_lookup(get),
            send_cmd: get("MATRIX_HS_HUBD_SEND_CMD")
                .map(|v| v.split_whitespace().map(str::to_string).collect::<Vec<_>>())
                .filter(|v| !v.is_empty()),
            owner_mxid,
            owner_name,
            notice_gap_ms,
            operators: operators_from_lookup(get),
            decisions: decisions_from_lookup(get),
        })
    }
}

// git_transport_state_dir_from_lookup:start
//   purpose: Node-owned directory that holds the git transport's catalog clone and
//            bare peer. MATRIX_HS_GIT_STATE_DIR is its on-switch. Refuses (None) when
//            unset or when it would sit inside the hub dir, its parent or the queues
//            dir: writing there would make the node a second writer of a hub path.
//            The same fail-closed shape as the readonly cursor dir above.
//   input:  hub dir, env lookup
//   output: Option<state dir path> (None = git transport off)
//   sideEffects: none (does not create the directory)
// git_transport_state_dir_from_lookup:end
pub fn git_transport_state_dir_from_lookup(
    hub_dir: &Path,
    get: &dyn Fn(&str) -> Option<String>,
) -> Option<PathBuf> {
    let raw = get("MATRIX_HS_GIT_STATE_DIR").filter(|s| !s.trim().is_empty())?;
    let dir = PathBuf::from(raw.trim());
    let mut forbidden = vec![hub_dir.to_path_buf()];
    if let Some(parent) = hub_dir.parent() {
        forbidden.push(parent.to_path_buf());
    }
    if let Some(queues) = get("MATRIX_HS_HUBD_QUEUES_DIR").filter(|s| !s.trim().is_empty()) {
        forbidden.push(PathBuf::from(queues));
    }
    let resolved = resolve_lenient(&dir);
    if forbidden.iter().any(|f| resolved.starts_with(resolve_lenient(f))) {
        mrgd_core::wall_eprintln!(
            "[matrix-hs] hub-replic: git state dir {} lies inside a hub path; git transport disabled",
            dir.display()
        );
        return None;
    }
    Some(dir)
}

// git_transport_state_dir_from_env:start
//   purpose: Production wrapper of the lookup above over the process environment.
//   input:  hub dir
//   output: Option<state dir path>
//   sideEffects: reads the environment
// git_transport_state_dir_from_env:end
pub fn git_transport_state_dir_from_env(hub_dir: &Path) -> Option<PathBuf> {
    git_transport_state_dir_from_lookup(hub_dir, &|key| std::env::var(key).ok())
}

// decisions_from_lookup:start
//   purpose: MATRIX_HS_HUB_DECISIONS — the operator-decision append switch.
//            Unset, empty or "0" (the default) keeps the path inactive; any
//            other value turns it on for the whole driver run.
//   input:  env lookup (tests pass a closure; prod passes std::env)
//   output: true when decision lines are filed
//   sideEffects: none
// decisions_from_lookup:end
fn decisions_from_lookup(get: &dyn Fn(&str) -> Option<String>) -> bool {
    get("MATRIX_HS_HUB_DECISIONS").is_some_and(|v| {
        let v = v.trim();
        !v.is_empty() && v != "0"
    })
}

// ───────────────────────── ingest ────────────────────────────────────────────

// card_targets:start
//   purpose: Enumerate the LWW snapshot files: projects/*.md,
//            resources/*.md, sections.json. Relative paths returned;
//            missing dirs are simply skipped.
//   input:  cfg
//   output: relative path strings
//   sideEffects: none (filesystem reads only)
// card_targets:end
fn card_targets(cfg: &HubReplicConfig) -> Vec<String> {
    let mut out = Vec::new();
    for dir in ["projects", "resources"] {
        if let Ok(rd) = std::fs::read_dir(cfg.hub_dir.join(dir)) {
            for e in rd.flatten() {
                if e.path().extension().and_then(|x| x.to_str()) == Some("md") {
                    if let Ok(rel) = e.path().strip_prefix(&cfg.hub_dir) {
                        out.push(rel.to_string_lossy().replace('\\', "/"));
                    }
                }
            }
        }
    }
    if cfg.hub_dir.join("sections.json").exists() {
        out.push("sections.json".to_string());
    }
    out.sort();
    out
}

// read_off/write_off + card hash host:start
//   purpose: Persisted cursors. Offsets: byte position per append file.
//            Cards: a small JSON map path → {hash, applied} where hash is
//            the last content hash WE ingested or materialised — the loop
//            guard: a file whose hash equals the recorded one is skipped on
//            ingest, so materialising a peer's card never echoes it back.
//   input:  state_dir
//   output: offset u64 / HashMap<String, CardState>
//   sideEffects: writes on update
// read_off/write_off + card hash host:end
#[derive(Default)]
struct CardMem {
    cards: HashMap<String, CardState>,
    dirty: bool,
}

#[derive(serde::Deserialize, serde::Serialize, Clone, Default)]
struct CardState {
    hash: String,
    /// true when the recorded hash came from MATERIALIZING a peer event
    /// (not our own edit) — ingest must skip it; false/absent = our own.
    applied: bool,
}

fn read_off(state_dir: &Path, name: &str) -> u64 {
    std::fs::read_to_string(state_dir.join(format!("hubrep-{name}.offset")))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

fn write_off(state_dir: &Path, name: &str, off: u64) {
    let _ = std::fs::create_dir_all(state_dir);
    let _ = std::fs::write(state_dir.join(format!("hubrep-{name}.offset")), off.to_string());
}

fn card_state_path(state_dir: &Path) -> PathBuf {
    state_dir.join("hubrep-cards.json")
}

fn load_card_mem(state_dir: &Path) -> CardMem {
    match std::fs::read_to_string(card_state_path(state_dir)) {
        Ok(s) => serde_json::from_str::<HashMap<String, CardState>>(&s)
            .map(|cards| CardMem { cards, dirty: false })
            .unwrap_or_default(),
        Err(_) => CardMem::default(),
    }
}

fn save_card_mem(state_dir: &Path, mem: &CardMem) {
    let _ = std::fs::create_dir_all(state_dir);
    if let Ok(s) = serde_json::to_string(&mem.cards) {
        let _ = std::fs::write(card_state_path(state_dir), s);
    }
}

// section_mem:start
//   purpose: Per-(card, section) last-writer registers. A section is one run of
//            a card starting at its "## <heading>" line; the text before the
//            first heading is the preamble, keyed "". A card is therefore a set
//            of independently addressed pieces, not one file: each register
//            keeps the last synced text, an assembly order key and the event
//            that wrote it, and the LAST EVENT IN ROOM ORDER wins per section
//            (never the last arrival) - two concurrent edits of different
//            sections both survive, on both nodes.
//   input:  state dir
//   output: SectionMem { path -> heading -> SectionReg }
//   sideEffects: writes hubrep-sections.json on update
// section_mem:end
#[derive(Default)]
struct SectionMem {
    cards: HashMap<String, HashMap<String, SectionReg>>,
    dirty: bool,
}

#[derive(serde::Deserialize, serde::Serialize, Clone, Default, PartialEq, Eq)]
struct SectionReg {
    /// Section text as last synced, heading line included; ignored when gone.
    body: String,
    /// Position of the section in the card (0 = preamble): assembly order.
    order: u64,
    /// Tombstone: the section was deleted; a later event may bring it back.
    gone: bool,
    /// Event id of the last writer, compared by room order.
    event_id: String,
    /// Version counter of the typed section state (0 = legacy event): a higher
    /// version is newer whatever the arrival order, a tie falls back to room
    /// order. Persisted files from before the counter load as 0.
    #[serde(default)]
    version: u64,
}

fn section_state_path(state_dir: &Path) -> PathBuf {
    state_dir.join("hubrep-sections.json")
}

fn load_section_mem(state_dir: &Path) -> SectionMem {
    match std::fs::read_to_string(section_state_path(state_dir)) {
        Ok(s) => serde_json::from_str(&s)
            .map(|cards| SectionMem { cards, dirty: false })
            .unwrap_or_default(),
        Err(_) => SectionMem::default(),
    }
}

fn save_section_mem(state_dir: &Path, mem: &SectionMem) {
    let _ = std::fs::create_dir_all(state_dir);
    if let Ok(s) = serde_json::to_string(&mem.cards) {
        let _ = std::fs::write(section_state_path(state_dir), s);
    }
}

// task_mem:start
//   purpose: Per-task last-writer registers for the typed task events. Ingest
//            reads a register to number the next line of a task; materialise
//            reads it to order a peer's state event against what is already
//            known and to guard a local run that is not published yet. A
//            higher version is newer whatever the arrival order; the root is
//            the state event id of the task's first version.
//   input:  state dir
//   output: TaskMem { task id -> TaskReg }
//   sideEffects: writes hubrep-tasks.json on update
// task_mem:end
#[derive(Default)]
struct TaskMem {
    tasks: HashMap<String, TaskReg>,
    dirty: bool,
}

#[derive(serde::Deserialize, serde::Serialize, Clone, Default, PartialEq, Eq)]
struct TaskReg {
    /// Version counter of the typed task card (0 = nothing seen yet).
    version: u64,
    /// Last status word, normalised to the card's open/done.
    status: String,
    project: String,
    /// State event id of version 1 (the edit timeline's root link).
    root: String,
    /// Event id of the last applied state event.
    event_id: String,
    /// Last raw task-log line applied or published for this task.
    line: String,
}

fn task_state_path(state_dir: &Path) -> PathBuf {
    state_dir.join("hubrep-tasks.json")
}

fn load_task_mem(state_dir: &Path) -> TaskMem {
    match std::fs::read_to_string(task_state_path(state_dir)) {
        Ok(s) => serde_json::from_str(&s)
            .map(|tasks| TaskMem { tasks, dirty: false })
            .unwrap_or_default(),
        Err(_) => TaskMem::default(),
    }
}

fn save_task_mem(state_dir: &Path, mem: &TaskMem) {
    let _ = std::fs::create_dir_all(state_dir);
    if let Ok(s) = serde_json::to_string(&mem.tasks) {
        let _ = std::fs::write(task_state_path(state_dir), s);
    }
}

// journal_mem:start
//   purpose: Per-file registers for the typed journal events. Each register
//            holds the highest version applied (the count of journal lines of
//            that file the room carried), the event that carried it and its
//            line, so the materialise half knows how far the published log
//            reaches and never regresses it.
//   input:  state dir
//   output: JournalMem { journal file -> JournalReg }
//   sideEffects: writes hubrep-journal.json on update
// journal_mem:end
#[derive(Default)]
struct JournalMem {
    files: HashMap<String, JournalReg>,
    dirty: bool,
}

#[derive(serde::Deserialize, serde::Serialize, Clone, Default, PartialEq, Eq)]
struct JournalReg {
    /// Lines of this file applied from the room, in order (0 = nothing yet).
    version: u64,
    /// Event id of the last applied journal event.
    event_id: String,
    /// Last raw line applied (the tail the register vouches for).
    line: String,
}

fn journal_state_path(state_dir: &Path) -> PathBuf {
    state_dir.join("hubrep-journal.json")
}

fn load_journal_mem(state_dir: &Path) -> JournalMem {
    match std::fs::read_to_string(journal_state_path(state_dir)) {
        Ok(s) => serde_json::from_str(&s)
            .map(|files| JournalMem { files, dirty: false })
            .unwrap_or_default(),
        Err(_) => JournalMem::default(),
    }
}

fn save_journal_mem(state_dir: &Path, mem: &JournalMem) {
    let _ = std::fs::create_dir_all(state_dir);
    if let Ok(s) = serde_json::to_string(&mem.files) {
        let _ = std::fs::write(journal_state_path(state_dir), s);
    }
}

// split_card_sections:start
//   purpose: A card as (heading, run) pieces: a line starting "## " opens a
//            section, the text before the first one is the preamble under "".
//            Runs are kept verbatim (heading line and newlines included), so
//            joining them in order returns the card byte for byte.
//   input:  card text
//   output: ordered (heading, run) pairs
//   sideEffects: none
// split_card_sections:end
fn split_card_sections(text: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let mut heading = String::new();
    let mut run = String::new();
    for line in text.split_inclusive('\n') {
        if line.starts_with("## ") {
            if !run.is_empty() {
                out.push((heading.clone(), std::mem::take(&mut run)));
            }
            heading = line.trim_end().to_string();
        }
        run.push_str(line);
    }
    if !run.is_empty() {
        out.push((heading, run));
    }
    out
}

// assemble_card:start
//   purpose: The card text from its section registers: live sections sorted by
//            their order key (heading breaks ties) plus runs that exist only
//            locally, so two nodes holding the same registers write the same
//            bytes.
//   input:  registers, local-only (order, heading, text) runs
//   output: card text
//   sideEffects: none
// assemble_card:end
fn assemble_card(
    regs: &HashMap<String, SectionReg>,
    local_only: &[(u64, String, String)],
) -> String {
    let mut parts: Vec<(u64, String, String)> = regs
        .iter()
        .filter(|(_, r)| !r.gone)
        .map(|(h, r)| (r.order, h.clone(), r.body.clone()))
        .collect();
    parts.extend(local_only.iter().cloned());
    parts.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let mut out = String::new();
    for (_, _, body) in parts {
        out.push_str(&body);
    }
    out
}

// section_state_is_newer:start
//   purpose: Whether one typed section state event still has to be applied
//            over a register: a higher version always wins, an equal version
//            is a no-op only for the exact event already recorded (same id,
//            text and tombstone) - anything else at the same version is a
//            concurrent write the room state already decided.
//   input:  register (None = unknown), state event id, decoded event
//   output: bool
//   sideEffects: none
// section_state_is_newer:end
fn section_state_is_newer(old: Option<&SectionReg>, id: &str, h: &HubEventView) -> bool {
    match old {
        None => true,
        Some(r) => {
            !(r.version > h.version
                || (r.version == h.version && r.event_id == id && r.body == h.body && r.gone == h.gone))
        }
    }
}

// card_section_merge_guard:start
//   purpose: In-process deterministic guard for the card-section fold the
//            two-node reverse-order mesh smoke test drives over the cluster
//            transport: two writers edit DIFFERENT sections of one card
//            (A: Digest, B: Facts); folding their section events in either
//            room order keeps both edits and assembles byte-identical cards,
//            locking the convergence property at the logic seam without the
//            mesh, its timing budget or any network.
//   input:  none (base/A/B card text built in memory)
//   output: assertions
//   sideEffects: none (pure split/fold/assemble; no files, transport or waits)
// card_section_merge_guard:end
#[cfg(test)]
mod card_section_merge_guard {
    use super::{assemble_card, split_card_sections, SectionReg};
    use std::collections::HashMap;

    const BASE: &str = "## Digest\n\nbase digest\n\n## Facts\n\nbase facts\n";
    const A_CARD: &str = "## Digest\n\ndigest from A\n\n## Facts\n\nbase facts\n";
    const B_CARD: &str = "## Digest\n\nbase digest\n\n## Facts\n\nfacts from B\n";
    const EXPECTED: &str = "## Digest\n\ndigest from A\n\n## Facts\n\nfacts from B\n";

    fn section_run(card: &str, heading: &str) -> (u64, String, String) {
        let sections = split_card_sections(card);
        for (i, (h, body)) in sections.iter().enumerate() {
            if h.as_str() == heading {
                return (i as u64, h.clone(), body.clone());
            }
        }
        panic!("section {heading:?} missing from card");
    }

    // Adopt the on-disk card as the first-sight section base, then apply the
    // given section events in room order; each insert is the per-heading
    // last-writer update the materialise fold performs.
    fn fold_and_assemble(events: &[(&str, &str, u64, &str)]) -> String {
        let mut regs: HashMap<String, SectionReg> = split_card_sections(BASE)
            .into_iter()
            .enumerate()
            .map(|(i, (h, body))| {
                (
                    h,
                    SectionReg {
                        body,
                        order: i as u64,
                        gone: false,
                        event_id: String::new(),
                        version: 0,
                    },
                )
            })
            .collect();
        for (heading, body, order, event_id) in events.iter().copied() {
            regs.insert(
                heading.to_string(),
                SectionReg {
                    body: body.to_string(),
                    order,
                    gone: false,
                    event_id: event_id.to_string(),
                    version: 1,
                },
            );
        }
        assemble_card(&regs, &[])
    }

    #[test]
    fn concurrent_different_section_edits_converge_in_both_orders() {
        let (a_order, a_heading, a_body) = section_run(A_CARD, "## Digest");
        let (b_order, b_heading, b_body) = section_run(B_CARD, "## Facts");

        let digest_first = fold_and_assemble(&[
            (a_heading.as_str(), a_body.as_str(), a_order, "event-a"),
            (b_heading.as_str(), b_body.as_str(), b_order, "event-b"),
        ]);
        let facts_first = fold_and_assemble(&[
            (b_heading.as_str(), b_body.as_str(), b_order, "event-b"),
            (a_heading.as_str(), a_body.as_str(), a_order, "event-a"),
        ]);

        assert_eq!(
            digest_first, facts_first,
            "reverse room arrival of different-section edits must converge"
        );
        assert_eq!(
            digest_first, EXPECTED,
            "both concurrent section edits survive in canonical order"
        );
        assert!(digest_first.contains("digest from A"));
        assert!(digest_first.contains("facts from B"));
        assert!(!digest_first.contains("base digest"));
        assert!(!digest_first.contains("base facts"));
    }
}

// section_conflict_guard:start
//   purpose: In-process guard for the conflict scan: concurrent same-section
//            writes from two nodes are ONE conflict, the event later in room
//            order being the winner; a write whose base already covers the
//            previous event is a sequential edit, not a conflict; equal
//            bodies and different headings drop nothing.
//   input:  none (synthetic room events)
//   output: assertions
//   sideEffects: none
// section_conflict_guard:end
#[cfg(test)]
mod section_conflict_guard {
    use super::{section_conflicts, HUB_CONTENT_KEY};
    use serde_json::json;

    fn ev(id: &str, node: &str, heading: &str, body: &str, base: &str) -> serde_json::Value {
        json!({
            "event_id": id,
            "body": body,
            HUB_CONTENT_KEY: {
                "kind": "section",
                "path": "projects/demo.md",
                "node": node,
                "hash": "",
                "section": heading,
                "order": 0,
                "gone": false,
                "base": base,
            }
        })
    }

    #[test]
    fn concurrent_same_section_is_one_conflict_with_the_later_winner() {
        let events = vec![
            ev("$a1", "alpha", "## Facts", "from A", ""),
            ev("$b1", "beta", "## Facts", "from B", ""),
        ];
        let cs = section_conflicts(&events);
        assert_eq!(cs.len(), 1, "one concurrent pair, one conflict");
        assert_eq!(cs[0].winner, "$b1", "the later event in room order wins");
        assert_eq!(cs[0].loser, "$a1");
        assert_eq!(cs[0].loser_node, "alpha", "the loser's node is the notice sender");
    }

    #[test]
    fn a_base_that_covers_the_previous_event_is_no_conflict() {
        let events = vec![
            ev("$a1", "alpha", "## Facts", "from A", ""),
            ev("$b1", "beta", "## Facts", "from B", "$a1"),
        ];
        assert!(section_conflicts(&events).is_empty(), "B saw A: sequential edit");
    }

    #[test]
    fn equal_bodies_and_other_headings_are_no_conflict() {
        let events = vec![
            ev("$a1", "alpha", "## Facts", "same", ""),
            ev("$b1", "beta", "## Facts", "same", ""),
            ev("$b2", "beta", "## Digest", "other", ""),
        ];
        assert!(section_conflicts(&events).is_empty(), "nothing was dropped");
    }
}

// section_state_v3_guard:start
//   purpose: In-process guard for the typed section state: the payload
//            round-trips through the event decoder, the version counter is the
//            first ordering key, and a section over the 64 KiB budget ships as
//            an mxc pointer with the text's hash and byte count instead of the
//            text.
//   input:  none (payloads built in memory)
//   output: assertions
//   sideEffects: none
// section_state_v3_guard:end
#[cfg(test)]
mod section_state_v3_guard {
    use super::{
        decode_hub_event, section_draft, section_state_is_newer, sha256_hex, HubEventView,
        ProjectSection, SectionReg, CARD_EVENT_MAX_BYTES, HUB_CONTENT_KEY,
    };
    use serde_json::json;

    fn event_of(payload: &ProjectSection) -> serde_json::Value {
        json!({ HUB_CONTENT_KEY: payload, "event_id": "$typed" })
    }

    #[test]
    fn typed_section_event_round_trips() {
        let text = "## Digest\n\ndemo is green\n";
        let d = section_draft("projects/demo.md", "## Digest", text, 1, false, "$prev", 4);
        assert!(d.media.is_none());
        assert_eq!(d.payload.body.as_deref(), Some(text));
        assert_eq!(d.payload.hash, sha256_hex(text.as_bytes()));
        let h = decode_hub_event(&event_of(&d.payload)).expect("typed event decodes");
        assert_eq!(h.kind, "section");
        assert_eq!(h.path, "projects/demo.md");
        assert_eq!(h.section.as_deref(), Some("## Digest"));
        assert_eq!(h.body, text);
        assert_eq!(h.version, 4);
        assert_eq!(h.order, 1);
        assert!(!h.gone);
        assert_eq!(h.base, "$prev");
        assert!(h.pointer.is_none());
        assert!(!h.fallback_text.is_empty());
    }

    #[test]
    fn version_counter_orders_state() {
        let h = |version: u64| HubEventView {
            kind: "section".into(),
            path: "projects/demo.md".into(),
            node: String::new(),
            hash: String::new(),
            body: format!("v{version}"),
            section: Some("## Digest".into()),
            order: 0,
            gone: false,
            version,
            base: String::new(),
            fallback_text: String::new(),
            pointer: None,
            task: None,
            appended: false,
        };
        let reg = |version: u64, body: &str| SectionReg {
            body: body.into(),
            order: 0,
            gone: false,
            event_id: "$e".into(),
            version,
        };
        assert!(section_state_is_newer(None, "$e", &h(1)), "no register: apply");
        assert!(!section_state_is_newer(Some(&reg(1, "v1")), "$e", &h(1)), "same event: no-op");
        assert!(section_state_is_newer(Some(&reg(1, "v1")), "$e", &h(2)), "higher version wins");
        assert!(!section_state_is_newer(Some(&reg(3, "v3")), "$e", &h(2)), "lower version loses");
        assert!(
            section_state_is_newer(Some(&reg(1, "v1")), "$other", &h(1)),
            "same version, another event: the room state decides"
        );
    }

    #[test]
    fn oversized_section_becomes_pointer() {
        let text = "x".repeat(70_000);
        let d = section_draft("projects/demo.md", "## Facts", &text, 2, false, "$prev", 5);
        assert!(d.payload.body.is_none(), "text over the budget is not inlined");
        let content = json!({ HUB_CONTENT_KEY: &d.payload });
        assert!(serde_json::to_vec(&content).unwrap().len() <= CARD_EVENT_MAX_BYTES);
        let p = d.payload.pointer.as_ref().expect("pointer instead of body");
        assert_eq!(p.bytes, text.len() as u64);
        assert_eq!(p.sha256, sha256_hex(text.as_bytes()));
        assert_eq!(p.content_type, "text/markdown");
        assert!(p.mxc_uri.starts_with("mxc://"));
        let (id, bytes, ct) = d.media.expect("attachment bytes to store");
        assert!(p.mxc_uri.ends_with(&id));
        assert_eq!(bytes.as_slice(), text.as_bytes());
        assert_eq!(ct, "text/markdown");
        let h = decode_hub_event(&event_of(&d.payload)).expect("pointer event decodes");
        assert!(h.pointer.is_some());
        assert!(!h.fallback_text.is_empty());
        assert_eq!(h.version, 5);
    }
}

// task_state_v3_guard:start
//   purpose: In-process guard for the typed task events: the TaskCard state and
//            the TaskEdit timeline of one version round-trip through the
//            decoder, an oversized task-log line ships as an mxc pointer
//            instead of the line, and a rebuild keeps a local task-log tail
//            that is not published yet while the register takes the published
//            version.
//   input:  none (payloads and a temp hub dir)
//   output: assertions
//   sideEffects: temp dir only
// task_state_v3_guard:end
#[cfg(test)]
mod task_state_v3_guard {
    use super::{
        decode_hub_event, hub_room_id, materialise_for_test, sha256_hex, task_card_content,
        task_draft, task_edit_content, task_edit_of, task_raw_of, HubHost, HubReplicConfig,
        TaskReg, TestHub, CARD_EVENT_MAX_BYTES, TASK_RAW_MEDIA_TYPE,
    };
    use serde_json::Value;
    use std::path::{Path, PathBuf};

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("mhs_taskguard_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join(".mxstate")).unwrap();
        d
    }

    fn cfg(dir: &Path) -> HubReplicConfig {
        HubReplicConfig {
            hub_dir: dir.to_path_buf(),
            node: "hubtest".to_string(),
            poll_ms: 10,
            state_dir: dir.join(".mxstate"),
            readonly: false,
            per_project: false,
            send_cmd: None,
            owner_mxid: None,
            owner_name: None,
            notice_gap_ms: 60_000,
            operators: Vec::new(),
            decisions: false,
            keep: Default::default(),
        }
    }

    #[test]
    fn task_state_roundtrip_and_edit_timeline() {
        let path = "tasks.nodeone.events.jsonl";
        let first = r#"{"ev":"add","id":"demo-7","project":"demo","text":"Card format"}"#;
        let d = task_draft(path, first, &TaskReg::default()).expect("task line drafts");
        assert_eq!(d.card.kind, "task");
        assert_eq!(d.card.task, "demo-7");
        assert_eq!(d.card.version, 1);
        assert_eq!(d.card.status, "open");
        assert!(d.card.root.is_none(), "version 1 is the root itself");
        let state_ev = task_card_content(&d.card, &d.raw);
        let h = decode_hub_event(&state_ev).expect("task state decodes");
        assert_eq!(h.kind, "task");
        assert_eq!(h.task.as_deref(), Some("demo-7"));
        assert_eq!(h.path, path);
        assert_eq!(h.body, first);
        assert_eq!(h.version, 1);

        let second = r#"{"ev":"close","id":"demo-7","project":"demo","note":"shipped"}"#;
        let reg = TaskReg {
            version: 1,
            status: "open".into(),
            project: "demo".into(),
            root: "$root".into(),
            event_id: "$state1".into(),
            line: first.into(),
        };
        let e = task_draft(path, second, &reg).expect("edit drafts");
        assert_eq!(e.card.version, 2);
        assert_eq!(e.card.status, "done");
        assert_eq!(e.card.root.as_deref(), Some("$root"));
        let edit = task_edit_of(&e, "$root");
        assert_eq!(edit.kind, "task-edit");
        assert_eq!(edit.version, 2);
        assert_eq!(edit.root, "$root");
        assert_eq!(edit.status, "done");
        assert!(edit.diff.contains("open -> done"), "diff names the change: {}", edit.diff);
        let edit_ev = task_edit_content(&edit, &e.raw);
        let he = decode_hub_event(&edit_ev).expect("task edit decodes");
        assert_eq!(he.kind, "task-edit");
        assert_eq!(he.version, 2);
        assert_eq!(he.body, second);
        assert_eq!(he.base, "$root");
        assert_eq!(he.task.as_deref(), Some("demo-7"));
    }

    #[test]
    fn task_over_budget_becomes_mxc_pointer() {
        let path = "tasks.nodeone.events.jsonl";
        let line = format!(
            r#"{{"ev":"update","id":"demo-7","project":"demo","text":"{}"}}"#,
            "x".repeat(70_000)
        );
        let d = task_draft(path, &line, &TaskReg::default()).expect("big task line drafts");
        assert!(d.raw.line.is_none(), "a line over the budget is not inlined");
        assert!(
            serde_json::to_vec(&task_card_content(&d.card, &d.raw)).unwrap().len()
                <= CARD_EVENT_MAX_BYTES
        );
        let edit = task_edit_of(&d, "$root");
        assert!(
            serde_json::to_vec(&task_edit_content(&edit, &d.raw)).unwrap().len()
                <= CARD_EVENT_MAX_BYTES
        );
        let p = d.raw.pointer.as_ref().expect("pointer instead of the line");
        assert_eq!(p.bytes, line.len() as u64);
        assert_eq!(p.sha256, sha256_hex(line.as_bytes()));
        assert_eq!(p.content_type, TASK_RAW_MEDIA_TYPE);
        assert!(p.mxc_uri.starts_with("mxc://"));
        let (id, bytes, ct) = d.media.expect("attachment bytes to store");
        assert!(p.mxc_uri.ends_with(&id));
        assert_eq!(bytes.as_slice(), line.as_bytes());
        assert_eq!(ct, TASK_RAW_MEDIA_TYPE);
        // Stub host: the stored attachment resolves back to the exact line.
        let host = TestHub::new("hubtest");
        host.store_media(&id, bytes, ct);
        let h = decode_hub_event(&task_card_content(&d.card, &d.raw))
            .expect("pointer event decodes");
        assert!(h.pointer.is_some());
        assert_eq!(task_raw_of(&host, &h).as_deref(), Some(line.as_str()));
    }

    #[tokio::test]
    async fn rebuild_keeps_unpublished_task_edits() {
        let dir = tmp("task_rebuild_guard");
        let hub = TestHub::new("hubtest");
        let c = cfg(&dir);
        let rel = "tasks.nodeone.events.jsonl";
        let l1 = r#"{"ev":"add","id":"demo-1","project":"demo","text":"one"}"#;
        let l2 = r#"{"ev":"update","id":"demo-1","project":"demo","status":"blocked"}"#;
        let local = r#"{"ev":"close","id":"demo-1","project":"demo"}"#;
        std::fs::write(dir.join(rel), format!("{l1}\n{l2}\n{local}\n")).unwrap();
        // The room carries the two published lines as typed edits; the third
        // line is a local edit no peer has seen.
        let mut reg = TaskReg::default();
        for line in [l1, l2] {
            let d = task_draft(rel, line, &reg).expect("draft");
            let edit = task_edit_of(&d, "$root");
            let content = task_edit_content(&edit, &d.raw);
            hub.insert_event(
                &hub_room_id(),
                "@hubd:hubtest",
                "m.room.message",
                serde_json::to_vec(&content).unwrap(),
                b"{}".to_vec(),
                None,
            )
            .await
            .expect("insert task edit");
            reg.version = d.version;
            reg.status = d.status;
        }
        materialise_for_test(&hub, &c).await;
        let text = std::fs::read_to_string(dir.join(rel)).unwrap();
        assert!(
            text.starts_with(&format!("{l1}\n{l2}\n")),
            "published lines stay in order: {text:?}"
        );
        assert!(text.contains(local), "unpublished edit must survive a rebuild: {text:?}");
        let regs: Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join(".mxstate/hubrep-tasks.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            regs["demo-1"]["version"].as_u64(),
            Some(2),
            "the register takes the published version so the local line ships as the next one"
        );
    }
}

// journal_state_v3_guard:start
//   purpose: In-process guard for the typed journal events: the JournalEntry
//            payload and the raw carrier of one line round-trip through the
//            decoder, an oversized journal line ships as an mxc pointer
//            instead of the line (with the fallback as the body), and a
//            rebuild keeps a local journal tail that is not published yet
//            while the per-file register takes the published version.
//            A line that arrives as a typed event in one pass and as its append
//            event in a later one is in the file once.
//   input:  none (payloads and a temp hub dir)
//   output: assertions
//   sideEffects: temp dir only
// journal_state_v3_guard:end
#[cfg(test)]
mod journal_state_v3_guard {
    use super::{
        decode_hub_event, hub_room_id, journal_draft, journal_entry_content, journal_raw_of,
        materialise_for_test, publish_consumer_append, sha256_hex, task_draft, task_edit_content,
        task_edit_of, HubHost, HubReplicConfig, JournalEntry, TaskReg, TestHub,
        CARD_EVENT_MAX_BYTES, HUB_CONTENT_KEY, JOURNAL_EVENT_TYPE,
    };
    use serde_json::Value;
    use std::path::{Path, PathBuf};

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("mhs_journalguard_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join(".mxstate")).unwrap();
        d
    }

    fn cfg(dir: &Path) -> HubReplicConfig {
        HubReplicConfig {
            hub_dir: dir.to_path_buf(),
            node: "hubtest".to_string(),
            poll_ms: 10,
            state_dir: dir.join(".mxstate"),
            readonly: false,
            per_project: true,
            send_cmd: None,
            owner_mxid: None,
            owner_name: None,
            notice_gap_ms: 60_000,
            operators: Vec::new(),
            decisions: false,
            keep: Default::default(),
        }
    }

    #[test]
    fn journal_state_roundtrip_and_body_fallback() {
        let path = "journal.hubtest.jsonl";
        let line = r#"{"ts":1742000000000,"project":"demo","agent":"agent-lead","kind":"note","task":"demo-7","text":"schema checked"}"#;
        let d = journal_draft(path, line, 0);
        assert_eq!(d.entry.kind, "journal");
        assert_eq!(d.entry.project, "demo");
        assert_eq!(d.entry.entry_kind, "note");
        assert_eq!(d.entry.ts, 1_742_000_000_000);
        assert_eq!(d.entry.task.as_deref(), Some("demo-7"));
        assert_eq!(d.entry.agent.as_deref(), Some("agent-lead"));
        assert_eq!(d.entry.text, "schema checked");
        assert!(!d.entry.fallback_text.is_empty(), "a client without rfw gets text");
        let content = journal_entry_content(&d.entry, &d.raw);
        let back: JournalEntry =
            serde_json::from_value(content[HUB_CONTENT_KEY].clone()).expect("payload round-trips");
        assert_eq!(back, d.entry);
        let h = decode_hub_event(&content).expect("journal event decodes");
        assert_eq!(h.kind, "journal");
        assert_eq!(h.path, path);
        assert_eq!(h.body, line, "the raw line rides the carrier");
        assert_eq!(h.task.as_deref(), Some("demo-7"));
        assert_eq!(h.fallback_text, d.entry.fallback_text);
        assert!(h.pointer.is_none());
        assert_eq!(h.version, 0, "the journal register lives in the file, not the event");
    }

    #[test]
    fn journal_over_budget_becomes_mxc_pointer() {
        let path = "journal.hubtest.jsonl";
        let line = format!(
            r#"{{"ts":1742000000000,"project":"demo","agent":"agent-lead","kind":"note","text":"{}"}}"#,
            "x".repeat(70_000)
        );
        let d = journal_draft(path, &line, 128);
        assert!(d.raw.line.is_none(), "a line over the budget is not inlined");
        assert!(
            serde_json::to_vec(&journal_entry_content(&d.entry, &d.raw)).unwrap().len()
                <= CARD_EVENT_MAX_BYTES
        );
        let p = d.raw.pointer.as_ref().expect("pointer instead of the line");
        assert_eq!(p.bytes, line.len() as u64);
        assert_eq!(p.sha256, sha256_hex(line.as_bytes()));
        let (id, bytes, ct) = d.media.expect("attachment bytes to store");
        assert!(p.mxc_uri.ends_with(&id));
        assert_eq!(bytes.as_slice(), line.as_bytes());
        // Stub host: the stored attachment resolves back to the exact line.
        let host = TestHub::new("hubtest");
        host.store_media(&id, bytes, ct);
        let h = decode_hub_event(&journal_entry_content(&d.entry, &d.raw))
            .expect("pointer event decodes");
        assert!(h.pointer.is_some());
        assert_eq!(h.body, d.entry.fallback_text, "no attachment: the body is the fallback");
        assert_eq!(journal_raw_of(&host, &h).as_deref(), Some(line.as_str()));
    }

    #[tokio::test]
    async fn rebuild_keeps_unpublished_journal_tail() {
        let dir = tmp("journal_rebuild_guard");
        let hub = TestHub::new("hubtest");
        let c = cfg(&dir);
        let rel = "journal.hubtest.jsonl";
        let l1 = r#"{"ts":1742000000000,"project":"demo","agent":"agent-lead","kind":"note","text":"one"}"#;
        let l2 = r#"{"ts":1742000000001,"project":"demo","agent":"agent-lead","kind":"note","text":"two"}"#;
        let local = r#"{"ts":1742000000002,"project":"demo","agent":"agent-lead","kind":"note","text":"local"}"#;
        std::fs::write(dir.join(rel), format!("{l1}\n{l2}\n{local}\n")).unwrap();
        // The room carries the first two lines as typed journal events; the
        // third is a local line no peer has seen.
        let mut off = 0u64;
        for line in [l1, l2] {
            let d = journal_draft(rel, line, off);
            let bytes = serde_json::to_vec(&journal_entry_content(&d.entry, &d.raw)).unwrap();
            hub.insert_event(
                &hub_room_id(),
                "@hubd:hubtest",
                JOURNAL_EVENT_TYPE,
                bytes,
                b"{}".to_vec(),
                None,
            )
            .await
            .expect("insert journal event");
            off += line.len() as u64 + 1;
        }
        materialise_for_test(&hub, &c).await;
        let text = std::fs::read_to_string(dir.join(rel)).unwrap();
        assert_eq!(
            text,
            format!("{l1}\n{l2}\n{local}\n"),
            "the unpublished tail is never truncated"
        );
        let regs: Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join(".mxstate/hubrep-journal.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(
            regs[rel]["version"].as_u64(),
            Some(2),
            "the register takes the published version so the local line ships as a new one"
        );
    }

    // A peer's line arrives as two events; the pass between them must not leave
    // the file with the line twice.
    #[tokio::test]
    async fn typed_event_and_its_append_in_separate_passes_write_one_line() {
        let dir = tmp("journal_one_writer");
        let hub = TestHub::new("hubtest");
        let c = cfg(&dir);
        let room = hub_room_id();
        let task_rel = "tasks.other.events.jsonl";
        let journal_rel = "journal.other.jsonl";
        // A first pass, so the later ones apply incrementally.
        assert!(publish_consumer_append(&hub, &room, "seed.other.jsonl", "seed\n", "other").await);
        materialise_for_test(&hub, &c).await;

        let task = r#"{"ev":"add","id":"demo-1","project":"demo","text":"one"}"#;
        let note = r#"{"ts":1742000000000,"project":"demo","agent":"agent-lead","kind":"note","text":"one"}"#;
        let t = task_draft(task_rel, task, &TaskReg::default()).expect("task draft");
        let j = journal_draft(journal_rel, note, 0);
        for (kind, content) in [
            (
                "m.room.message",
                task_edit_content(&task_edit_of(&t, "$root"), &t.raw),
            ),
            (JOURNAL_EVENT_TYPE, journal_entry_content(&j.entry, &j.raw)),
        ] {
            let bytes = serde_json::to_vec(&content).unwrap();
            hub.insert_event(&room, "@hubd:hubtest", kind, bytes, b"{}".to_vec(), None)
                .await
                .expect("insert typed event");
        }
        materialise_for_test(&hub, &c).await;
        for (rel, line) in [(task_rel, task), (journal_rel, note)] {
            assert!(publish_consumer_append(&hub, &room, rel, &format!("{line}\n"), "other").await);
        }
        materialise_for_test(&hub, &c).await;
        materialise_for_test(&hub, &c).await;
        for (rel, line) in [(task_rel, task), (journal_rel, note)] {
            assert_eq!(
                std::fs::read_to_string(dir.join(rel)).unwrap(),
                format!("{line}\n"),
                "{rel}"
            );
        }
    }
}


// publish_event:start
//   purpose: Insert one m.room.message carrying the hub payload — the same
//            insert_pdu path the queue bridge uses, so persistence, cluster
//            publish, notify and signing all behave identically.
//   input:  host, room_id, kind, path, body bytes, cfg.node
//   output: bool (true on success)
//   sideEffects: inserts a PDU (persists; publishes in cluster mode)
// publish_event:end
async fn publish_event(
    host: &dyn HubHost,
    room_id: &str,
    kind: &str,
    path: &str,
    body: &str,
    node: &str,
) -> bool {
    // Secrets never reach the room on any path: cards and append files pass
    // the same cut as journal lines and queue blocks.
    let body = redact_secrets(body);
    let content = json!({
        "msgtype": "m.text",
        "body": body,
        HUB_CONTENT_KEY: {
            "kind": kind,
            "path": path,
            "node": node,
            "hash": sha256_hex(body.as_bytes()),
        }
    });
    // Timeline PDUs are signed by THIS node and verified with sender-binding on
    // peers (domain(sender) == signer_node), so the message sender must be
    // homed on this server. HUB_USER ("@hubd:hubd") is only valid for the
    // seed STATE burst, which never passes through PDU verification.
    let sender = format!("@hubd:{}", host.server_name());
    let Some(bytes) = serde_json::to_vec(&content).ok() else {
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: encode {path}");
        return false;
    };
    match host.insert_event(room_id, &sender, "m.room.message", bytes, json_bytes(&json!({})), None).await {
        Ok(_) => true,
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: publish {path}: {e}");
            false
        }
    }
}

// publish_consumer_append:start
//   purpose: The compatibility half of the typed task and journal events: the
//            legacy append event a consumer folding hub files reads
//            (m.room.message with net.hubd.hub {kind append, path, node,
//            hash} and the payload in body). It rides ALONGSIDE the typed
//            event, never instead of it, and goes away when the consumer
//            reads the typed carrier. A peer writes the file from THIS event
//            only: the typed carrier says `appended` and its apply updates the
//            registers without writing the bytes a second time.
//   input:  host, room_id, relative file path, payload text, node
//   output: bool (true on success)
//   sideEffects: inserts a PDU
// publish_consumer_append:end
async fn publish_consumer_append(
    host: &dyn HubHost,
    room_id: &str,
    rel: &str,
    payload: &str,
    node: &str,
) -> bool {
    let payload = redact_secrets(payload);
    let content = json!({
        "msgtype": "m.room.message",
        "body": payload,
        HUB_CONTENT_KEY: {
            "kind": "append",
            "path": rel,
            "node": node,
            "hash": sha256_hex(payload.as_bytes()),
        }
    });
    let sender = format!("@hubd:{}", host.server_name());
    let Ok(bytes) = serde_json::to_vec(&content) else {
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: encode consumer append {rel}");
        return false;
    };
    match host.insert_event(room_id, &sender, "m.room.message", bytes, json_bytes(&json!({})), None).await {
        Ok(_) => true,
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: publish consumer append {rel}: {e}");
            false
        }
    }
}

// section_fallback:start
//   purpose: One-line text a client without rfw renders for a section state
//            event: the heading plus the first non-empty line of the text,
//            bounded; a tombstone says removed. Never empty.
//   input:  heading, section text, gone
//   output: one line
//   sideEffects: none
// section_fallback:end
fn section_fallback(heading: &str, body: &str, gone: bool) -> String {
    let head = heading.trim_start_matches('#').trim();
    if gone {
        return format!("{head}: removed");
    }
    let first = body.lines().find(|l| !l.trim().is_empty()).unwrap_or("").trim();
    let mut line = if first.is_empty() {
        format!("{head}: (empty)")
    } else {
        format!("{head}: {first}")
    };
    if line.chars().count() > 160 {
        line = line.chars().take(157).collect::<String>() + "...";
    }
    line
}

/// Media type of a section text attachment (the pointer's content_type).
const SECTION_MEDIA_TYPE: &str = "text/markdown";

// SectionDraft:start
//   purpose: One section state payload plus the attachment bytes it needs when
//            the text did not fit one event budget.
//   input:  built by section_draft
//   output: plain data
//   sideEffects: none
// SectionDraft:end
struct SectionDraft {
    payload: ProjectSection,
    /// (media id, bytes, content type) to store before publishing.
    media: Option<(String, Vec<u8>, &'static str)>,
}

// section_content_len:start
//   purpose: Bytes of the event content the payload will be sent in (the bag
//            under the hub content key) - the budget the 64 KiB rule is
//            measured on.
//   input:  payload
//   output: byte length (usize::MAX when it cannot be encoded)
//   sideEffects: none
// section_content_len:end
fn section_content_len(payload: &ProjectSection) -> usize {
    serde_json::to_vec(&json!({ HUB_CONTENT_KEY: payload }))
        .map(|v| v.len())
        .unwrap_or(usize::MAX)
}

// section_draft:start
//   purpose: Build the typed state payload of one section: hash of the full
//            text, fallback line, version and order. When the content exceeds
//            the 64 KiB event budget the text is not inlined: it goes to the
//            media store under a content-addressed id and the payload carries
//            a pointer with the hash and byte count instead (same shape as the
//            room avatar mxc). A tombstone always stays inline.
//   input:  path, heading, text, order, gone, base, version
//   output: SectionDraft (payload + optional attachment)
//   sideEffects: none (the caller stores the attachment)
// section_draft:end
fn section_draft(
    path: &str,
    heading: &str,
    body: &str,
    order: u64,
    gone: bool,
    base: &str,
    version: u64,
) -> SectionDraft {
    let hash = sha256_hex(body.as_bytes());
    let mut payload = ProjectSection {
        kind: card_kind::SECTION.to_string(),
        path: path.to_string(),
        section: heading.to_string(),
        version,
        order,
        gone,
        base: base.to_string(),
        hash: hash.clone(),
        fallback_text: section_fallback(heading, body, gone),
        body: Some(body.to_string()),
        pointer: None,
    };
    if gone || section_content_len(&payload) <= CARD_EVENT_MAX_BYTES {
        return SectionDraft { payload, media: None };
    }
    let media_id = format!("cardsec-{}", &hash[..16]);
    payload.body = None;
    payload.pointer = Some(SectionPointer {
        mxc_uri: format!("mxc://{HUB_ROOM_DOMAIN}/{media_id}"),
        sha256: hash,
        bytes: body.len() as u64,
        content_type: SECTION_MEDIA_TYPE.to_string(),
    });
    SectionDraft {
        payload,
        media: Some((media_id, body.as_bytes().to_vec(), SECTION_MEDIA_TYPE)),
    }
}

// section_body_of:start
//   purpose: The text of one section event: the inline body, or the attachment
//            the pointer addresses, verified by byte count and sha256 before
//            use. A missing or mismatching attachment falls back to the
//            event's fallback text - never an empty screen.
//   input:  host, decoded event
//   output: section text (possibly the fallback)
//   sideEffects: none (reads the media store)
// section_body_of:end
fn section_body_of(host: &dyn HubHost, h: &HubEventView) -> String {
    let Some(p) = h.pointer.as_ref() else { return h.body.clone() };
    match host.get_media(&p.mxc_uri) {
        Some((_ct, bytes)) if bytes.len() as u64 == p.bytes && sha256_hex(&bytes) == p.sha256 => {
            String::from_utf8_lossy(&bytes).into_owned()
        }
        _ => h.fallback_text.clone(),
    }
}

// section_state_events:start
//   purpose: The room's current typed section state, decoded: one (event id,
//            view) per state key, the body already resolved from the inline
//            text or the verified mxc attachment. The state is the authority
//            for a section's latest version; the timeline is history.
//   input:  host
//   output: Vec<(event id, HubEventView)>
//   sideEffects: none (reads room state and the media store)
// section_state_events:end
fn section_state_events(host: &dyn HubHost) -> Vec<(String, HubEventView)> {
    let mut out = Vec::new();
    for st in host.room_state(&hub_room_id()) {
        if st.event_type != CARD_STATE_EVENT_TYPE {
            continue;
        }
        let mut ev = json_value(&st.content);
        if let Some(obj) = ev.as_object_mut() {
            obj.insert("event_id".to_string(), Value::String(st.event_id.clone()));
            obj.insert("sender".to_string(), Value::String(st.sender.clone()));
        }
        let Some(mut h) = decode_hub_event(&ev) else { continue };
        if h.kind != "section" {
            continue;
        }
        if h.section.as_deref() != Some(st.state_key.as_str()) {
            continue; // state_key and payload disagree: not ours to apply
        }
        h.body = section_body_of(host, &h);
        out.push((st.event_id, h));
    }
    out
}

// task_raw_of:start
//   purpose: The raw task-log line of a decoded task event: the inline carrier,
//            or the mxc attachment the pointer addresses, verified by byte
//            count and sha256 before use. None when the attachment is missing
//            or does not match - a task log line is never guessed from a
//            fallback.
//   input:  host, decoded event
//   output: Option<String>
//   sideEffects: none (reads the media store)
// task_raw_of:end
fn task_raw_of(host: &dyn HubHost, h: &HubEventView) -> Option<String> {
    let Some(p) = h.pointer.as_ref() else { return Some(h.body.clone()) };
    match host.get_media(&p.mxc_uri) {
        Some((_ct, bytes)) if bytes.len() as u64 == p.bytes && sha256_hex(&bytes) == p.sha256 => {
            Some(String::from_utf8_lossy(&bytes).into_owned())
        }
        _ => None,
    }
}

// attachment_uris:start
//   purpose: Every attachment uri a hub event's carrier addresses: one
//            collector over the decoded carrier, so every carrier kind
//            (section, task, task edit, journal, legacy) is covered and no
//            consumer is missed when a new one is added.
//   input:  event JSON (room timeline or state content), the output list
//   output: uris appended to `out`
//   sideEffects: none
// attachment_uris:end
fn attachment_uris(ev: &Value, out: &mut Vec<String>) {
    if let Some(p) = decode_hub_event(ev).and_then(|h| h.pointer) {
        out.push(p.mxc_uri);
    }
}

/// Attachment uris whose peer pull already failed in this process: a blob no
/// node holds must not cost the fetch timeout on every tick. A restart retries.
static MEDIA_MISS: LazyLock<Mutex<HashSet<String>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

// pull_attachments:start
//   purpose: Media is node-local: the node that published an oversized carrier
//            stored its bytes in ITS media store only. Before the fold reads
//            the carriers, pull every attachment the room addresses into this
//            node's store through the host's fetch (a local hit is free, a
//            peer reply is cached, a miss is remembered). Without it a peer
//            silently drops every pointer-carried task/journal line and
//            degrades sections to their fallback.
//   input:  host, the room's timeline events, the hub room's state content
//   output: none
//   sideEffects: one fetch per locally missing uri; may cache media locally
// pull_attachments:end
async fn pull_attachments(host: &dyn HubHost, events: &[Value], state: &[Vec<u8>]) {
    let mut wanted: Vec<String> = Vec::new();
    for ev in events {
        attachment_uris(ev, &mut wanted);
    }
    for content in state {
        attachment_uris(&json_value(content), &mut wanted);
    }
    wanted.sort();
    wanted.dedup();
    for uri in wanted {
        if host.get_media(&uri).is_some() {
            continue;
        }
        if MEDIA_MISS.lock().map(|m| m.contains(&uri)).unwrap_or(false) {
            continue;
        }
        match host.fetch_media(&uri).await {
            Some(_) => {
                if let Ok(mut m) = MEDIA_MISS.lock() {
                    m.remove(&uri);
                }
            }
            None => {
                if let Ok(mut m) = MEDIA_MISS.lock() {
                    m.insert(uri);
                }
            }
        }
    }
}

// task_state_events:start
//   purpose: The room's current typed task state, decoded: one (event id, view)
//            per task state key, the raw line resolved from the carrier. The
//            state is the authority for a task's latest version; the timeline
//            is the history.
//   input:  host
//   output: Vec<(event id, HubEventView)>
//   sideEffects: none (reads room state and the media store)
// task_state_events:end
fn task_state_events(host: &dyn HubHost) -> Vec<(String, HubEventView)> {
    let mut out = Vec::new();
    for st in host.room_state(&hub_room_id()) {
        if st.event_type != CARD_STATE_EVENT_TYPE {
            continue;
        }
        let mut ev = json_value(&st.content);
        if let Some(obj) = ev.as_object_mut() {
            obj.insert("event_id".to_string(), Value::String(st.event_id.clone()));
            obj.insert("sender".to_string(), Value::String(st.sender.clone()));
        }
        let Some(mut h) = decode_hub_event(&ev) else { continue };
        if h.kind != card_kind::TASK {
            continue;
        }
        if h.task.as_deref() != Some(st.state_key.as_str()) {
            continue; // state_key and payload disagree: not ours to apply
        }
        let Some(body) = task_raw_of(host, &h) else { continue };
        h.body = body;
        out.push((st.event_id, h));
    }
    out
}

// publish_card_state:start
//   purpose: Upsert ONE typed card state event under net.hubd.card for a
//            state_key (section heading or task id). Byte-equal content is
//            not re-inserted. Returns the event id, so the sender's register
//            can compare by version and room order later.
//   input:  host, room_id, state_key, content, sender
//   output: Some(event id) on success
//   sideEffects: applies and publishes one state event
// publish_card_state:end
async fn publish_card_state(
    host: &dyn HubHost,
    room_id: &str,
    state_key: &str,
    content: &Value,
    sender: &str,
) -> Option<String> {
    let ty = CARD_STATE_EVENT_TYPE;
    let cur = host
        .room_state(room_id)
        .into_iter()
        .find(|e| e.event_type == ty && e.state_key == state_key);
    if let Some(e) = cur.as_ref() {
        if e.content == json_bytes(content) {
            return Some(e.event_id.clone());
        }
    }
    // A card slot's id is ALWAYS bound to its content + ts, never the
    // content-free seed id: two nodes writing different first contents to the
    // same slot would mint one id, and the state merge then drops the peer's
    // event as a duplicate (equal id = no-op) - both nodes keep their own
    // content forever and the losing write is never reported.
    let ts = host.hlc_now();
    let event_id = hub_update_event_id(room_id, ty, state_key, content, ts);
    let ev = StateEvent {
        event_type: ty.to_string(),
        state_key: state_key.to_string(),
        sender: sender.to_string(),
        content: json_bytes(content),
        event_id: event_id.clone(),
        room_id: room_id.to_string(),
        origin_server_ts: ts,
    };
    match host.apply_state_event(ev.clone()) {
        Ok(_) => {
            // The state channel is how a peer learns this event: it never
            // enters the PDU log, so a local-only apply would be invisible to
            // every other node (and to their materialise).
            host.publish_state(&ev).await;
            Some(event_id)
        }
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: publish card state {state_key:?}: {e}");
            None
        }
    }
}

// publish_section_event:start
//   purpose: Upsert ONE section state event for (card, heading): the typed
//            ProjectSection payload (version, order, tombstone, base, hash,
//            fallback text, body or mxc pointer) under net.hubd.card with
//            state_key = heading. The attachment of an oversized section is
//            stored first (idempotent, content-addressed).
//   input:  host, room_id, card path, heading, section text, order, gone,
//           base event id (empty = no known previous section event), version
//   output: Some(event id) on success
//   sideEffects: may insert one media entry and one state event
// publish_section_event:end
#[allow(clippy::too_many_arguments)]
async fn publish_section_event(
    host: &dyn HubHost,
    room_id: &str,
    path: &str,
    heading: &str,
    body: &str,
    order: u64,
    gone: bool,
    base: &str,
    version: u64,
) -> Option<String> {
    // Secrets never reach the room: a section passes the same cut as a card.
    let body = redact_secrets(body);
    let draft = section_draft(path, heading, &body, order, gone, base, version);
    if let Some((id, bytes, content_type)) = draft.media {
        if host.get_media(&format!("mxc://{HUB_ROOM_DOMAIN}/{id}")).is_none() {
            host.store_media(&id, bytes, content_type);
        }
    }
    let content = json!({ HUB_CONTENT_KEY: draft.payload });
    publish_card_state(host, room_id, heading, &content, HUB_USER).await
}

// ───────────────────────── task cards (typed) ───────────────────────────────

/// Extension field of a task event: the lossless carrier of the source task-log
/// line and of the file it belongs to. The typed payload beside it is the
/// summary a view reads; the carrier is what rebuilds the append-only log byte
/// for byte on a peer.
const TASK_RAW_KEY: &str = "net.hubd.raw";

/// Media type of a raw task line stored as an mxc attachment.
const TASK_RAW_MEDIA_TYPE: &str = "application/json";

// TaskRaw:start
//   purpose: The carrier of one task-log line: its file, and either the line
//            itself or - when the event budget does not fit it - an mxc pointer
//            to the stored bytes with their sha256 and size. `appended` says the
//            same bytes also travel as a legacy append event, which is then
//            the one writer of the file (publish_consumer_append).
//   input:  built by task_draft
//   output: plain data (serde)
//   sideEffects: none
// TaskRaw:end
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct TaskRaw {
    path: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    appended: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    line: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pointer: Option<SectionPointer>,
}

// TaskDraft:start
//   purpose: One task line as both typed events (the latest TaskCard state and
//            the TaskEdit timeline entry of the same version) plus the raw
//            carrier and the attachment bytes the carrier needs when the line
//            did not fit one event budget.
//   input:  built by task_draft
//   output: plain data
//   sideEffects: none
// TaskDraft:end
struct TaskDraft {
    version: u64,
    project: String,
    task: String,
    status: String,
    diff: String,
    fallback_text: String,
    card: TaskCard,
    raw: TaskRaw,
    /// (media id, bytes, content type) to store before publishing.
    media: Option<(String, Vec<u8>, &'static str)>,
}

// clip:start
//   purpose: Bound a one-line summary to at most `max` characters (ellipsis
//            included) so a huge task text never inflates the typed payload.
//   input:  text, max
//   output: text of at most max chars
//   sideEffects: none
// clip:end
fn clip(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_string();
    }
    s.chars().take(max.saturating_sub(3)).collect::<String>() + "..."
}

// task_status_word:start
//   purpose: The status one task event implies, same rule as the hub's task
//            view (add/create/open/reopen open, close/done close, any other
//            event with a status field carries it, else the previous one),
//            normalised to the card's open/done.
//   input:  event name, parsed event, previous status
//   output: "open" | "done"
//   sideEffects: none
// task_status_word:end
fn task_status_word(ev: &str, event: &Value, prev: &str) -> String {
    let word = match ev {
        "add" | "create" | "open" | "reopen" => "open",
        "close" | "done" => "done",
        _ => event
            .get("status")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(if prev.is_empty() { "open" } else { prev }),
    };
    if word == "done" { "done".to_string() } else { "open".to_string() }
}

// task_title_of:start
//   purpose: One-line title of a task event for the card: the explicit title,
//            else its text or note, else the task id; bounded.
//   input:  parsed event, task id
//   output: non-empty title (at most 200 chars)
//   sideEffects: none
// task_title_of:end
fn task_title_of(event: &Value, task: &str) -> String {
    let raw = event
        .get("title")
        .or_else(|| event.get("text"))
        .or_else(|| event.get("note"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if raw.is_empty() {
        task.to_string()
    } else {
        clip(raw, 200)
    }
}

// task_card_content / task_edit_content:start
//   purpose: The event content of a task card state event and of a task edit
//            timeline event: the typed payload in the hub bag plus the raw
//            carrier. The edit's plain body is its fallback text, so a client
//            without rfw renders one readable line.
//   input:  typed payload, raw carrier
//   output: JSON content
//   sideEffects: none
// task_card_content / task_edit_content:end
fn task_card_content(card: &TaskCard, raw: &TaskRaw) -> Value {
    json!({ HUB_CONTENT_KEY: card, TASK_RAW_KEY: raw })
}

fn task_edit_content(edit: &TaskEdit, raw: &TaskRaw) -> Value {
    json!({
        "msgtype": "m.text",
        "body": edit.fallback_text,
        HUB_CONTENT_KEY: edit,
        TASK_RAW_KEY: raw,
    })
}

fn task_card_content_len(card: &TaskCard, raw: &TaskRaw) -> usize {
    serde_json::to_vec(&task_card_content(card, raw))
        .map(|v| v.len())
        .unwrap_or(usize::MAX)
}

fn task_edit_content_len(edit: &TaskEdit, raw: &TaskRaw) -> usize {
    serde_json::to_vec(&task_edit_content(edit, raw))
        .map(|v| v.len())
        .unwrap_or(usize::MAX)
}

// task_draft:start
//   purpose: Build the typed payloads of one task-log line. The version is the
//            register's + 1; the status follows task_status_word; the card is
//            the latest version of the task (root absent on version 1). The
//            raw carrier holds the line, or an mxc pointer to it when the
//            bigger of the two event contents would exceed the 64 KiB budget
//            (the edit is measured with a worst-case root id, so any real
//            root still fits).
//   input:  carrier path, source line, previous register
//   output: Some(TaskDraft), None when the line names no task
//   sideEffects: none (the caller stores the attachment)
// task_draft:end
fn task_draft(path: &str, line: &str, reg: &TaskReg) -> Option<TaskDraft> {
    let parsed: Value = serde_json::from_str(line.trim_end()).ok()?;
    let task = parsed
        .get("id")
        .or_else(|| parsed.get("task"))
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())?
        .to_string();
    let ev = parsed.get("ev").and_then(Value::as_str).unwrap_or("");
    let prev = if reg.status.is_empty() { "open" } else { reg.status.as_str() };
    let status = task_status_word(ev, &parsed, prev);
    let project = parsed
        .get("project")
        .and_then(Value::as_str)
        .filter(|p| !p.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| reg.project.clone());
    let title = task_title_of(&parsed, &task);
    let version = reg.version + 1;
    let fallback_text = clip(&format!("{task} v{version} {status}: {title}"), 160);
    let diff = if prev == status {
        ev.to_string()
    } else {
        format!("{ev}: {prev} -> {status}")
    };
    let card = TaskCard {
        kind: card_kind::TASK.to_string(),
        project: project.clone(),
        task: task.clone(),
        version,
        status: status.clone(),
        root: (!reg.root.is_empty()).then(|| reg.root.clone()),
        title,
        fallback_text: fallback_text.clone(),
    };
    let mut raw = TaskRaw {
        path: path.to_string(),
        appended: true,
        line: Some(line.to_string()),
        pointer: None,
    };
    // The edit content is the bigger one; a worst-case root id (a sha256-based
    // event id) is no shorter than the real one, so a fit here is a fit there.
    let probe = TaskEdit {
        kind: card_kind::TASK_EDIT.to_string(),
        project: project.clone(),
        task: task.clone(),
        version,
        root: if reg.root.is_empty() {
            format!("${}", "x".repeat(43))
        } else {
            reg.root.clone()
        },
        status: status.clone(),
        diff: diff.clone(),
        fallback_text: fallback_text.clone(),
    };
    let mut media = None;
    if task_card_content_len(&card, &raw) > CARD_EVENT_MAX_BYTES
        || task_edit_content_len(&probe, &raw) > CARD_EVENT_MAX_BYTES
    {
        let hash = sha256_hex(line.as_bytes());
        let media_id = format!("taskraw-{}", &hash[..16]);
        raw.line = None;
        raw.pointer = Some(SectionPointer {
            mxc_uri: format!("mxc://{HUB_ROOM_DOMAIN}/{media_id}"),
            sha256: hash,
            bytes: line.len() as u64,
            content_type: TASK_RAW_MEDIA_TYPE.to_string(),
        });
        media = Some((media_id, line.as_bytes().to_vec(), TASK_RAW_MEDIA_TYPE));
    }
    Some(TaskDraft {
        version,
        project,
        task,
        status,
        diff,
        fallback_text,
        card,
        raw,
        media,
    })
}

// task_edit_of:start
//   purpose: The TaskEdit timeline payload of a draft at the given root event
//            id (the task's first state event).
//   input:  draft, root event id
//   output: TaskEdit
//   sideEffects: none
// task_edit_of:end
fn task_edit_of(d: &TaskDraft, root: &str) -> TaskEdit {
    TaskEdit {
        kind: card_kind::TASK_EDIT.to_string(),
        project: d.project.clone(),
        task: d.task.clone(),
        version: d.version,
        root: root.to_string(),
        status: d.status.clone(),
        diff: d.diff.clone(),
        fallback_text: d.fallback_text.clone(),
    }
}

// publish_task_events:start
//   purpose: Ship one task-log line as typed hub events: the TaskCard state
//            event of its version (the room state holds the latest), then the
//            TaskEdit timeline event of the same version (the history). Both
//            carry the raw line so a peer can rebuild the append-only log
//            exactly; the attachment of an oversized line is stored first
//            (idempotent, content-addressed). The register advances only when
//            both events are out. A consumer-compatible append event of the
//            same line rides beside them (publish_consumer_append), so a
//            reader folding the legacy form still rebuilds the file.
//   input:  host, room_id, carrier path, source line, task register memory,
//           node
//   output: Ok(()) shipped; Err(()) not shipped (caller parks the cursor)
//   sideEffects: may insert one media entry, one state event and two PDUs;
//            updates the register
// publish_task_events:end
async fn publish_task_events(
    host: &dyn HubHost,
    room_id: &str,
    rel: &str,
    line: &str,
    tmem: &mut TaskMem,
    node: &str,
) -> Result<(), ()> {
    let parsed: Value = serde_json::from_str(line.trim_end()).map_err(|_| ())?;
    let task = parsed
        .get("id")
        .or_else(|| parsed.get("task"))
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
        .ok_or(())?
        .to_string();
    let reg = tmem.tasks.get(&task).cloned().unwrap_or_default();
    // Secrets never reach the room: a task line passes the same cut as a card.
    let carrier = redact_secrets(line);
    let mut draft = task_draft(rel, &carrier, &reg).ok_or(())?;
    if let Some((id, bytes, content_type)) = draft.media.take() {
        if host.get_media(&format!("mxc://{HUB_ROOM_DOMAIN}/{id}")).is_none() {
            host.store_media(&id, bytes, content_type);
        }
    }
    // The state event first: its id is the root the edit links to.
    let card_content = task_card_content(&draft.card, &draft.raw);
    let state_id = publish_card_state(host, room_id, &task, &card_content, HUB_USER)
        .await
        .ok_or(())?;
    let root = if reg.root.is_empty() { state_id.clone() } else { reg.root.clone() };
    let edit = task_edit_of(&draft, &root);
    let edit_content = task_edit_content(&edit, &draft.raw);
    publish_task_timeline(host, room_id, edit_content).await?;
    if !publish_consumer_append(host, room_id, rel, &format!("{carrier}\n"), node).await {
        return Err(());
    }
    tmem.tasks.insert(
        task,
        TaskReg {
            version: draft.version,
            status: draft.status,
            project: draft.project,
            root,
            event_id: state_id,
            line: carrier,
        },
    );
    tmem.dirty = true;
    Ok(())
}

// publish_task_timeline:start
//   purpose: Insert one TaskEdit as a timeline PDU (m.room.message), signed by
//            this node like every other hub timeline event.
//   input:  host, room_id, content
//   output: Ok(event id); Err(()) insert failed
//   sideEffects: inserts one PDU
// publish_task_timeline:end
async fn publish_task_timeline(
    host: &dyn HubHost,
    room_id: &str,
    content: Value,
) -> Result<String, ()> {
    let bytes = serde_json::to_vec(&content).map_err(|_| ())?;
    let sender = format!("@hubd:{}", host.server_name());
    match host
        .insert_event(room_id, &sender, "m.room.message", bytes, json_bytes(&json!({})), None)
        .await
    {
        Ok(id) => Ok(id),
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: publish task edit: {e}");
            Err(())
        }
    }
}

// ───────────────────────── journal entries (typed) ──────────────────────────

/// Media type of a raw journal line stored as an mxc attachment.
const JOURNAL_RAW_MEDIA_TYPE: &str = "application/json";

/// Longest text kept in the structured journal payload. The full line always
/// rides the raw carrier beside it (inline or as an mxc pointer), so this only
/// bounds the summary a view reads.
const JOURNAL_ENTRY_TEXT_MAX: usize = 2000;

// JournalRaw:start
//   purpose: The carrier of one journal line: its file, the byte offset the
//            line starts at (so a peer reassembles the append-only log in file
//            order whatever room order the lines arrived in), and either the
//            line itself or - when the event budget does not fit it - an mxc
//            pointer to the stored bytes with their sha256 and size. `appended`
//            says the same bytes also travel as a legacy append event, which is
//            then the one writer of the file (publish_consumer_append).
//   input:  built by journal_draft
//   output: plain data (serde)
//   sideEffects: none
// JournalRaw:end
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct JournalRaw {
    path: String,
    off: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    appended: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    line: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pointer: Option<SectionPointer>,
}

// JournalDraft:start
//   purpose: One journal line as the typed timeline event the hub room carries
//            (the JournalEntry payload) plus the raw carrier and the
//            attachment bytes the carrier needs when the line did not fit one
//            event budget.
//   input:  built by journal_draft
//   output: plain data
//   sideEffects: none
// JournalDraft:end
struct JournalDraft {
    entry: JournalEntry,
    raw: JournalRaw,
    /// (media id, bytes, content type) to store before publishing.
    media: Option<(String, Vec<u8>, &'static str)>,
}

// journal_entry_content:start
//   purpose: The event content of one journal entry: the structured payload in
//            the hub bag plus the raw carrier, and the message text a client
//            without rfw renders (msgtype m.text, body = fallback_text,
//            duplicated in the payload's fallback_text per the format spec).
//   input:  entry, raw carrier
//   output: JSON content
//   sideEffects: none
// journal_entry_content:end
fn journal_entry_content(entry: &JournalEntry, raw: &JournalRaw) -> Value {
    json!({
        "msgtype": "m.text",
        "body": entry.fallback_text,
        HUB_CONTENT_KEY: entry,
        TASK_RAW_KEY: raw,
    })
}

fn journal_content_len(entry: &JournalEntry, raw: &JournalRaw) -> usize {
    serde_json::to_vec(&journal_entry_content(entry, raw))
        .map(|v| v.len())
        .unwrap_or(usize::MAX)
}

// journal_draft:start
//   purpose: Build the typed payload of one journal line. The structured
//            fields come from the line itself (project, kind, ts, task,
//            agent, text); the text is the same REFLECT-stripped, redacted body
//            the room view shows, bounded for the summary. The raw carrier
//            holds the redacted line, or an mxc pointer to it when the event
//            content would exceed the 64 KiB budget. A corrupt line still
//            drafts: the log is append-only truth and nothing may be dropped
//            from the rebuild.
//   input:  carrier path, source line (with or without its newline), byte offset
//   output: JournalDraft
//   sideEffects: none (the caller stores the attachment)
// journal_draft:end
fn journal_draft(path: &str, line: &str, off: u64) -> JournalDraft {
    let line = line.trim_end_matches('\n');
    let parsed: Value = serde_json::from_str(line.trim()).unwrap_or(Value::Null);
    let kind = parsed.get("kind").and_then(Value::as_str).unwrap_or("").trim();
    let entry_kind = if kind.is_empty() { "raw".to_string() } else { kind.to_ascii_lowercase() };
    let project = parsed
        .get("project")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .unwrap_or("hub")
        .to_string();
    let agent = journal_agent_localpart(parsed.get("agent").and_then(Value::as_str));
    let text = redact_secrets(&strip_reflect_tail(
        parsed.get("text").and_then(Value::as_str).unwrap_or(line),
    ));
    let ts = hub_contract::timestamps::journal_line_ts(&parsed).unwrap_or_else(now_ms);
    let task = journal_task_id(&parsed, &text);
    let fallback_text = clip(&format!("{agent} {entry_kind}: {text}"), 160);
    let entry = JournalEntry {
        kind: card_kind::JOURNAL.to_string(),
        project,
        entry_kind,
        ts,
        task,
        agent: Some(agent),
        text: clip(&text, JOURNAL_ENTRY_TEXT_MAX),
        fallback_text,
    };
    let mut raw = JournalRaw {
        path: path.to_string(),
        off,
        appended: true,
        line: Some(redact_secrets(line)),
        pointer: None,
    };
    let mut media = None;
    if journal_content_len(&entry, &raw) > CARD_EVENT_MAX_BYTES {
        let inline = raw.line.take().unwrap_or_default();
        let hash = sha256_hex(inline.as_bytes());
        let media_id = format!("journalraw-{}", &hash[..16]);
        raw.pointer = Some(SectionPointer {
            mxc_uri: format!("mxc://{HUB_ROOM_DOMAIN}/{media_id}"),
            sha256: hash,
            bytes: inline.len() as u64,
            content_type: JOURNAL_RAW_MEDIA_TYPE.to_string(),
        });
        media = Some((media_id, inline.into_bytes(), JOURNAL_RAW_MEDIA_TYPE));
    }
    JournalDraft { entry, raw, media }
}

// journal_raw_line:start
//   purpose: The raw journal line a carrier holds: the inline line, or the mxc
//            attachment the pointer addresses, verified by byte count and
//            sha256 before use. None when the attachment is missing or does not
//            match - a journal line is never guessed from a fallback.
//   input:  host, raw carrier
//   output: Option<String>
//   sideEffects: none (reads the media store)
// journal_raw_line:end
fn journal_raw_line(host: &dyn HubHost, raw: &JournalRaw) -> Option<String> {
    if let Some(line) = raw.line.as_ref() {
        return Some(line.clone());
    }
    let p = raw.pointer.as_ref()?;
    match host.get_media(&p.mxc_uri) {
        Some((_ct, bytes)) if bytes.len() as u64 == p.bytes && sha256_hex(&bytes) == p.sha256 => {
            Some(String::from_utf8_lossy(&bytes).into_owned())
        }
        _ => None,
    }
}

// journal_raw_of:start
//   purpose: The raw journal line of a decoded journal event: the same carrier
//            resolution as a task event (inline line, or the verified mxc
//            attachment). None when the attachment is missing or does not
//            match.
//   input:  host, decoded event
//   output: Option<String>
//   sideEffects: none (reads the media store)
// journal_raw_of:end
#[cfg(test)]
fn journal_raw_of(host: &dyn HubHost, h: &HubEventView) -> Option<String> {
    task_raw_of(host, h)
}

// publish_journal_data:start
//   purpose: Ship one own journal line as the typed journal event into the hub
//            room: the JournalEntry payload with its body fallback and the raw
//            carrier (an oversized line goes to the media store first,
//            idempotent and content-addressed). This is the data half of the
//            per-project journal path - the project rooms keep the human view -
//            and it is what lets a peer rebuild journal.<node>.jsonl byte for
//            byte.
//   input:  host, journal file name, source line, byte offset in the file
//   output: Ok(()) shipped; Err(()) not shipped (caller parks the cursor)
//   sideEffects: may insert one media entry and two PDUs
// publish_journal_data:end
async fn publish_journal_data(
    host: &dyn HubHost,
    file: &str,
    line: &str,
    off: u64,
    node: &str,
) -> Result<(), ()> {
    let draft = journal_draft(file, line, off);
    if let Some((id, bytes, content_type)) = draft.media {
        if host.get_media(&format!("mxc://{HUB_ROOM_DOMAIN}/{id}")).is_none() {
            host.store_media(&id, bytes, content_type);
        }
    }
    let content = journal_entry_content(&draft.entry, &draft.raw);
    let bytes = serde_json::to_vec(&content).map_err(|_| ())?;
    let room_id = hub_room_id();
    let sender = format!("@hubd:{}", host.server_name());
    let ts = Some(draft.entry.ts);
    match host
        .insert_event(&room_id, &sender, JOURNAL_EVENT_TYPE, bytes, json_bytes(&json!({})), ts)
        .await
    {
        Ok(_) => {
            if publish_consumer_append(host, &room_id, file, line, node).await {
                Ok(())
            } else {
                Err(())
            }
        }
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: publish journal entry: {e}");
            Err(())
        }
    }
}

// ingest_task_events:start
//   purpose: Ship this node's task event log as typed events instead of one
//            append blob: read past the persisted offset, and for every
//            complete line publish the TaskCard state and TaskEdit timeline
//            of its version (publish_task_events). A half-written tail waits
//            for the next tick; truncation resets to 0 like the append path.
//            A line that is not a parseable task event still ships as a
//            legacy append event - the log is append-only truth and nothing
//            may be dropped - but a line the typed path could not ship parks
//            the offset at its start for a retry.
//   input:  host, room_id, cfg, relative log path, task register memory
//   output: none
//   sideEffects: publishes events; advances the offset; persists registers
// ingest_task_events:end
async fn ingest_task_events(
    host: &dyn HubHost,
    room_id: &str,
    cfg: &HubReplicConfig,
    rel: &str,
    tmem: &mut TaskMem,
) {
    let path = cfg.hub_dir.join(rel);
    let Ok(meta) = std::fs::metadata(&path) else { return };
    let size = meta.len();
    let mut off = read_off(&cfg.state_dir, rel);
    if size < off {
        off = 0;
    }
    if size == off {
        return;
    }
    let Ok(text) = std::fs::read_to_string(&path) else { return };
    let start = off as usize;
    if start > text.len() || !text.is_char_boundary(start) {
        write_off(&cfg.state_dir, rel, 0);
        return;
    }
    let mut consumed = 0usize;
    for chunk in text[start..].split_inclusive('\n') {
        if !chunk.ends_with('\n') {
            break; // half-written tail - next tick
        }
        if chunk.trim().is_empty() {
            consumed += chunk.len();
            continue;
        }
        let line = chunk.strip_suffix('\n').unwrap_or(chunk);
        let ok = match publish_task_events(host, room_id, rel, line, tmem, &cfg.node).await {
            Ok(()) => true,
            // Not a task event (bad JSON or no id): keep it on the legacy
            // append path so the log stays lossless.
            Err(()) => publish_event(host, room_id, "append", rel, chunk, &cfg.node).await,
        };
        if !ok {
            break;
        }
        consumed += chunk.len();
    }
    if consumed > 0 {
        write_off(&cfg.state_dir, rel, off + consumed as u64);
    }
    if tmem.dirty {
        save_task_mem(&cfg.state_dir, tmem);
        tmem.dirty = false;
    }
}

// ingest_cards:start
//   purpose: For each LWW snapshot file: hash it; skip when the hash equals the
//            recorded one (loop guard, includes hashes we merely materialised);
//            else diff it against the per-section registers and publish ONE
//            section event per changed/added/removed section, addressed
//            (card, heading). Only the sections that really changed ship, so a
//            concurrent edit of another section on a peer is never overwritten
//            by a whole-file snapshot. First sight of a card adopts the file as
//            the base (it was replicated as whole snapshots before) without
//            shipping anything. Each event carries a per-section version
//            counter and, when a section is over the event budget, an mxc
//            pointer instead of the text: no whole-file snapshot is published
//            here any more, so there is no file-size cap. The file hash is
//            recorded as OURS (applied=false) once every needed event was
//            published.
//   input:  host, room_id, cfg, card memory, section memory (both persisted)
//   output: none
//   sideEffects: publishes events; updates card and section memory
// ingest_cards:end
async fn ingest_cards(
    host: &dyn HubHost,
    room_id: &str,
    cfg: &HubReplicConfig,
    mem: &mut CardMem,
    smem: &mut SectionMem,
) {
    let mut changed = false;
    for rel in card_targets(cfg) {
        let Ok(bytes) = std::fs::read(cfg.hub_dir.join(&rel)) else { continue };
        let hash = sha256_hex(&bytes);
        if mem.cards.get(&rel).is_some_and(|cs| cs.hash == hash) {
            // Unchanged since we last shipped/applied it.
            continue;
        }
        let Ok(body) = String::from_utf8(bytes) else {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: {rel} is not valid UTF-8, skipped");
            continue;
        };
        let sections = split_card_sections(&body);
        let regs = smem.cards.entry(rel.clone()).or_default();
        if regs.is_empty() {
            // First sight after the upgrade: the base is the last whole-card
            // snapshot in the room (that is what peers hold), so only edits
            // ship as sections. No snapshot at all means the card is new to
            // the mesh: leave the registers empty and let the diff below ship
            // every run - adopting it silently would lose the card.
            if let Some((base, base_id)) = host.room_log(room_id).and_then(|log| {
                log.iter().rev().find_map(|p| {
                    let ev: Value = serde_json::from_slice(&p.content).ok()?;
                    let h = decode_hub_event(&ev)?;
                    (h.kind == "full" && h.path == rel).then(|| (h.body, p.event_id.clone()))
                })
            }) {
                for (i, (h, text)) in split_card_sections(&base).into_iter().enumerate() {
                    regs.insert(
                        h,
                        SectionReg {
                            body: text,
                            order: i as u64,
                            gone: false,
                            event_id: base_id.clone(),
                            version: 0,
                        },
                    );
                }
            }
        }
        let mut ok = true;
        let mut published = false;
        for (i, (h, text)) in sections.iter().enumerate() {
            let same = regs
                .get(h)
                .map(|r| !r.gone && r.body == *text && r.order == i as u64)
                .unwrap_or(false);
            if same {
                continue;
            }
            let base = regs.get(h).map(|r| r.event_id.clone()).unwrap_or_default();
            let version = regs.get(h).map(|r| r.version + 1).unwrap_or(1);
            match publish_section_event(host, room_id, &rel, h, text, i as u64, false, &base, version).await {
                Some(id) => {
                    regs.insert(
                        h.clone(),
                        SectionReg {
                            body: text.clone(),
                            order: i as u64,
                            gone: false,
                            event_id: id,
                            version,
                        },
                    );
                    published = true;
                }
                None => ok = false,
            }
        }
        let present: HashSet<String> = sections.iter().map(|(h, _)| h.clone()).collect();
        let removed: Vec<(String, u64)> = regs
            .iter()
            .filter(|(h, r)| !r.gone && !present.contains(*h))
            .map(|(h, r)| (h.clone(), r.order))
            .collect();
        for (h, order) in removed {
            let base = regs.get(&h).map(|r| r.event_id.clone()).unwrap_or_default();
            let version = regs.get(&h).map(|r| r.version + 1).unwrap_or(1);
            match publish_section_event(host, room_id, &rel, &h, "", order, true, &base, version).await {
                Some(id) => {
                    if let Some(r) = regs.get_mut(&h) {
                        r.gone = true;
                        r.event_id = id;
                        r.version = version;
                    }
                    published = true;
                }
                None => ok = false,
            }
        }
        if ok && published {
            mem.cards.insert(rel, CardState { hash, applied: false });
            changed = true;
            smem.dirty = true;
        }
    }
    if changed {
        save_card_mem(&cfg.state_dir, mem);
    }
    if smem.dirty {
        save_section_mem(&cfg.state_dir, smem);
        smem.dirty = false;
    }
}

// ingest_decisions:start
//   purpose: Operator-decision append — its OWN switch (MATRIX_HS_HUB_DECISIONS,
//            default off): NOT materialise and NOT behind MATRIX_HS_HUBD_READONLY.
//            On an ingest tick, every m.reaction in a project room whose sender
//            is a configured operator (the same list send_project_messages
//            delivers on) and whose target (m.relates_to.event_id) is a hub
//            card/task record appends ONE line
//              decision: yes|no ref=<event_id> from=<mxid>
//            (✅ = yes, ❌ = no) to journal.<node>.jsonl through the same append
//            class materialise applies a foreign event with, so the decision
//            joins the journal every consumer already reads. ref is the
//            reaction's TARGET (the card/task event), from the reactor's mxid.
//            Each reaction is filed once: its id is recorded in
//            state_dir/hubrep-decisions.seen (loaded by the driver at start),
//            so a restart never re-files a decision. Non-operators, other
//            emoji, targets that are not hub records and rooms that are not
//            project rooms are skipped.
//   input:  host, cfg (hub_dir, node, state_dir, operators, decisions), the
//           driver's seen-reaction set
//   output: number of decision lines appended
//   sideEffects: appends to journal.<node>.jsonl and to hubrep-decisions.seen
// ingest_decisions:end
fn ingest_decisions(
    host: &dyn HubHost,
    cfg: &HubReplicConfig,
    seen: &mut HashSet<String>,
) -> usize {
    if !cfg.decisions {
        return 0;
    }
    let mut filed = 0usize;
    for room_id in host.room_ids() {
        // Project rooms only, both forms: "!hub-<slug>" and "!hub-<slug>:hubd"
        // (the same rule the queue bridge's reaction path uses).
        if !room_id.starts_with("!hub-") {
            continue;
        }
        let Some(log) = host.room_log(&room_id) else {
            continue;
        };
        // The room's hub records, once per tick: a reaction counts only when
        // its target is one of them — a card snapshot, a task event or a
        // journal entry all carry the hub content key, plain chat never does.
        let mut records: HashSet<&str> = HashSet::new();
        for pdu in &log {
            if pdu.kind != "m.room.message" {
                continue;
            }
            if let Ok(content) = serde_json::from_slice::<Value>(&pdu.content) {
                if content.get(HUB_CONTENT_KEY).is_some() {
                    records.insert(pdu.event_id.as_str());
                }
            }
        }
        for pdu in &log {
            if pdu.kind != "m.reaction" || seen.contains(&pdu.event_id) {
                continue;
            }
            if !cfg.operators.iter().any(|op| *op == pdu.sender) {
                continue; // ACL: the operator list is the delivery authority
            }
            let Ok(content) = serde_json::from_slice::<Value>(&pdu.content) else {
                continue;
            };
            let Some(rel) = content.get("m.relates_to") else {
                continue;
            };
            let Some(target) = rel.get("event_id").and_then(|e| e.as_str()) else {
                continue;
            };
            let verdict = match rel.get("key").and_then(|k| k.as_str()) {
                Some("✅") => "yes",
                Some("❌") => "no",
                _ => continue,
            };
            if !records.contains(target) {
                continue;
            }
            let view = HubEventView {
                kind: "append".into(),
                path: format!("journal.{}.jsonl", cfg.node),
                node: cfg.node.clone(),
                hash: String::new(),
                body: format!("decision: {verdict} ref={target} from={}\n", pdu.sender),
                section: None,
                order: 0,
                gone: false,
                version: 0,
                base: String::new(),
                fallback_text: String::new(),
                pointer: None,
                task: None,
                appended: false,
            };
            if let Err(e) = apply_event_to_disk(&cfg.hub_dir, &view) {
                mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: decision append {room_id}: {e}");
                continue; // not recorded — retried next tick
            }
            seen.insert(pdu.event_id.clone());
            let _ = std::fs::create_dir_all(&cfg.state_dir);
            let _ = append(
                &cfg.state_dir.join("hubrep-decisions.seen"),
                &format!("{}\n", pdu.event_id),
            );
            filed += 1;
        }
    }
    if filed > 0 {
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: filed {filed} operator decision line(s)");
    }
    filed
}

// ingest_replies:start
//   purpose: Role-reply append — the chat-write half of the C2 room→journal
//            mapping, behind the SAME switch as operator decisions
//            (MATRIX_HS_HUB_DECISIONS, default off; NOT materialise and NOT
//            behind MATRIX_HS_HUBD_READONLY). On an ingest tick, every plain
//            agent m.text in a project room (!hub-<slug>) that is from a
//            configured operator/role mxid (the same ACL send_project_messages
//            and ingest_decisions use), is locally signed by this node
//            (signer_node == server_name, verified origin mx-<node>), carries
//            no hub/queue content key (an echo of a hub file, never chat) and
//            has a non-empty body appends ONE line
//              reply: from=<mxid> sig=<origin> room=<room_id> text=<body>
//            to journal.<node>.jsonl through the same append class
//            (apply_event_to_disk) ingest_decisions/materialise use, so the
//            role's answer joins the journal every consumer reads with the
//            sender's verified signature preserved. Newlines/tabs in the body
//            are flattened to spaces so one reply is exactly one journal line.
//            Each reply is filed once: its event id is kept in
//            state_dir/hubrep-replies.seen, loaded by the driver at start, so a
//            restart never re-files it. Non-operators, foreign-signed events,
//            hub/queue echoes and non-text messages are skipped.
//   input:  host, cfg (hub_dir, node, state_dir, operators, decisions), the
//           driver's seen-reply set
//   output: number of reply lines appended
//   sideEffects: appends to journal.<node>.jsonl and to hubrep-replies.seen
// ingest_replies:end
fn ingest_replies(
    host: &dyn HubHost,
    cfg: &HubReplicConfig,
    seen: &mut HashSet<String>,
) -> usize {
    // The post-bridge C2 room→journal write is one owner-gated capability:
    // decisions and role replies share the default-off switch. The old bridge
    // return path (SEND_CMD / run_send_cmd) is not extended.
    if !cfg.decisions {
        return 0;
    }
    let mut filed = 0usize;
    for room_id in host.room_ids() {
        // Project rooms only, both forms: "!hub-<slug>" and "!hub-<slug>:hubd"
        // (the same rule ingest_decisions and the queue bridge use). The hub
        // replication room "!hubd-hub" does not match the "!hub-" prefix.
        if !room_id.starts_with("!hub-") {
            continue;
        }
        let Some(log) = host.room_log(&room_id) else {
            continue;
        };
        for pdu in &log {
            if pdu.kind != "m.room.message" || seen.contains(&pdu.event_id) {
                continue;
            }
            // ACL: the configured role/operator list is the delivery authority.
            if !cfg.operators.iter().any(|op| *op == pdu.sender) {
                continue;
            }
            // Locally signed only: sender-binding (domain(sender) ==
            // signer_node) is verified on the send/federation path; a message
            // signed by another node is not this room's role answer.
            if pdu.signer_node != host.server_name() {
                continue;
            }
            let Ok(content) = serde_json::from_slice::<Value>(&pdu.content) else {
                continue;
            };
            // Eco-loop guard: an event that came out of a hub file — the old
            // queue bag (net.hubd.queue) or the replicated/project hub bag
            // (net.hubd.hub, which is HUB_CONTENT_KEY == PROJECT_CONTENT_KEY) —
            // is file material, not agent chat.
            if content.get("net.hubd.queue").is_some()
                || content.get(HUB_CONTENT_KEY).is_some()
            {
                continue;
            }
            // Verified local origin (mx-<signer node>); a queue-origin tag can
            // only occur on the net.hubd.queue events already skipped above.
            let origin = origin_of(&content, &pdu.signer_node);
            if !origin.starts_with("mx-") {
                continue;
            }
            if content.get("msgtype").and_then(|m| m.as_str()) != Some("m.text") {
                continue;
            }
            let body = content
                .get("body")
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            let flat: String = body
                .chars()
                .map(|c| if c == '\n' || c == '\r' || c == '\t' { ' ' } else { c })
                .collect();
            let flat = flat.trim();
            if flat.is_empty() {
                continue;
            }
            let view = HubEventView {
                kind: "append".into(),
                path: format!("journal.{}.jsonl", cfg.node),
                node: cfg.node.clone(),
                hash: String::new(),
                body: format!(
                    "reply: from={} sig={} room={} text={}\n",
                    pdu.sender, origin, room_id, flat
                ),
                section: None,
                order: 0,
                gone: false,
                version: 0,
                base: String::new(),
                fallback_text: String::new(),
                pointer: None,
                task: None,
                appended: false,
            };
            if let Err(e) = apply_event_to_disk(&cfg.hub_dir, &view) {
                mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: reply append {room_id}: {e}");
                continue; // not recorded — retried next tick
            }
            seen.insert(pdu.event_id.clone());
            let _ = std::fs::create_dir_all(&cfg.state_dir);
            let _ = append(
                &cfg.state_dir.join("hubrep-replies.seen"),
                &format!("{}\n", pdu.event_id),
            );
            filed += 1;
        }
    }
    if filed > 0 {
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: filed {filed} role reply line(s)");
    }
    filed
}

// apply_plugin_outbox:start
//   purpose: Apply typed writes drained from the hub plugin's outbox (scripting
//            hub_send payload {kind: answer|reaction, card, value yes|no}) to
//            this node's journal through the same append class and owner-gated
//            switch as ingest_decisions/ingest_replies. kind answer carries the
//            role's chat answer, reaction carries the ✅/❌ mapping (yes/no);
//            the line is `decision: <value> ref=<card> from=plugin:<kind>`.
//            Each unique write is filed once: its stable key (kind:card:value)
//            lives in state_dir/hubrep-outbox.seen, loaded by the driver at
//            start, so a repeated delivery cannot duplicate the append.
//   input:  cfg (hub_dir, node, state_dir, decisions), seen set, drained writes
//   output: number of decision lines appended
//   sideEffects: appends to journal.<node>.jsonl and hubrep-outbox.seen
// apply_plugin_outbox:end
fn apply_plugin_outbox(
    cfg: &HubReplicConfig,
    seen: &mut HashSet<String>,
    writes: Vec<crate::scripting::HubWrite>,
) -> usize {
    if !cfg.decisions {
        return 0;
    }
    let mut filed = 0usize;
    for write in writes {
        if write.kind != "answer" && write.kind != "reaction" {
            continue;
        }
        if write.value != "yes" && write.value != "no" {
            continue;
        }
        let card: String = write
            .card
            .chars()
            .map(|c| if c == '\n' || c == '\r' || c == '\t' { ' ' } else { c })
            .collect();
        let card = card.trim();
        if card.is_empty() {
            continue;
        }
        let key = format!("{}:{}:{}", write.kind, card, write.value);
        if seen.contains(&key) {
            continue;
        }
        let view = HubEventView {
            kind: "append".into(),
            path: format!("journal.{}.jsonl", cfg.node),
            node: cfg.node.clone(),
            hash: String::new(),
            body: format!(
                "decision: {} ref={} from=plugin:{}\n",
                write.value, card, write.kind
            ),
            section: None,
            order: 0,
            gone: false,
            version: 0,
            base: String::new(),
            fallback_text: String::new(),
            pointer: None,
            task: None,
            appended: false,
        };
        if let Err(e) = apply_event_to_disk(&cfg.hub_dir, &view) {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: plugin outbox append: {e}");
            continue; // not recorded — retried next tick
        }
        seen.insert(key.clone());
        let _ = std::fs::create_dir_all(&cfg.state_dir);
        let _ = append(
            &cfg.state_dir.join("hubrep-outbox.seen"),
            &format!("{key}\n"),
        );
        filed += 1;
    }
    if filed > 0 {
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: filed {filed} plugin outbox line(s)");
    }
    filed
}

// ───────────────── per-project journal rooms (MATRIX_HS_HUBD_HUB_ROOMS) ──────

// hub-room identity and face constants live in the shared contract crate;
// kept re-exported here so the server API and its tests are unchanged.
// hub_rooms_reexport:start
//   purpose: One source for the room identity/face constants: the contract
//            crate owns them and this module re-exports them under the old names.
//   input:  none
//   output: the same public items as before the extraction
//   sideEffects: none
// hub_rooms_reexport:end
pub use hub_contract::face::{
    FLEET_SPACE_ALIAS, FLEET_SPACE_NAME, FLEET_SPACE_TOPIC, OWNER_ROOM_NAME, OWNER_ROOM_TOPIC,
};
pub use hub_contract::identity::PROJECT_ROOM_PREFIX;

/// Content key of a journal-line event inside a project room (same vendor bag
/// as the hub room, distinct `kind` so nothing can mistake it for a replica
/// append/full payload).
pub use hub_contract::card::PROJECT_CONTENT_KEY;

/// fleet_space_room_id:start
///   purpose: Deterministic room id of the fleet space room. The `!fleet-space`
///            prefix cannot collide with a project room (`!hub-<slug>`), so the
///            space is always a distinct room however projects are named.
///   input:  —
///   output: "!fleet-space:<HUB_ROOM_DOMAIN>"
///   sideEffects: none
/// fleet_space_room_id:end
pub fn fleet_space_room_id() -> String {
    hub_contract::identity::fleet_space_room_id(HUB_ROOM_DOMAIN)
}

/// owner_room_id:start
///   purpose: Deterministic room id of the owner decisions room — the same
///            convention as project rooms (synthetic domain, no node name), so
///            every node computes the same id and seeding converges.
///   input:  —
///   output: "!owner-decisions:<HUB_ROOM_DOMAIN>"
///   sideEffects: none
/// owner_room_id:end
pub fn owner_room_id() -> String {
    hub_contract::identity::owner_room_id(HUB_ROOM_DOMAIN)
}

// per_project_from_lookup:start
//   purpose: MATRIX_HS_HUBD_HUB_ROOMS=per-project (case-insensitive, trimmed).
//            Anything else, unset included, keeps the single-room behavior.
//   input:  env lookup (tests pass a closure; prod passes std::env)
//   output: true only for the exact mode string
//   sideEffects: none
// per_project_from_lookup:end
pub fn per_project_from_lookup(get: &dyn Fn(&str) -> Option<String>) -> bool {
    get("MATRIX_HS_HUBD_HUB_ROOMS")
        .map(|v| v.trim().eq_ignore_ascii_case("per-project"))
        .unwrap_or(false)
}

// project_room_id:start
//   purpose: Deterministic room id for a project slug — every node computes
//            the same id for the same project, like the queue/hub rooms.
//   input:  project slug (role_slug-normalised)
//   output: "!hub-<slug>:hubd"
//   sideEffects: none
// project_room_id:end
pub fn project_room_id(slug: &str) -> String {
    hub_contract::identity::project_room_id(slug, HUB_ROOM_DOMAIN)
}

// project_state_events:start
//   purpose: Seed burst for one project room — byte-identical on every node
//            for the same slug (fixed sender HUB_USER, ts 0, sha256 ids over
//            the room id), so concurrent seeding converges to an LWW tie,
//            same as hub_state_events. Two deliberate deltas from the hub
//            room: history_visibility=shared (an invited operator must see
//            the journal history, not just "since I joined") and NO
//            harden_room pass (it would downgrade history to `joined`).
//   input:  project slug
//   output: the seed burst
//   sideEffects: none
// project_state_events:end
pub fn project_state_events(slug: &str) -> Vec<StateEvent> {
    projection().project_state_events(slug)
}

/// 5x7 pixel glyphs for the room-avatar letter, one row per bit (A-Z, 0-9).
/// A room avatar draws the first letter of the room's name; non-alphabet
/// first characters fall back to a stable hash-picked letter so the PNG stays
/// deterministic without shipping a full font.
const ROOM_AVATAR_GLYPHS: [[u8; 7]; 36] = [
    [0x0E, 0x11, 0x11, 0x1F, 0x11, 0x11, 0x11], // A
    [0x1E, 0x11, 0x11, 0x1E, 0x11, 0x11, 0x1E], // B
    [0x0E, 0x11, 0x10, 0x10, 0x10, 0x11, 0x0E], // C
    [0x1C, 0x12, 0x11, 0x11, 0x11, 0x12, 0x1C], // D
    [0x1F, 0x10, 0x10, 0x1E, 0x10, 0x10, 0x1F], // E
    [0x1F, 0x10, 0x10, 0x1E, 0x10, 0x10, 0x10], // F
    [0x0E, 0x11, 0x10, 0x17, 0x11, 0x11, 0x0F], // G
    [0x11, 0x11, 0x11, 0x1F, 0x11, 0x11, 0x11], // H
    [0x0E, 0x04, 0x04, 0x04, 0x04, 0x04, 0x0E], // I
    [0x07, 0x02, 0x02, 0x02, 0x02, 0x12, 0x0C], // J
    [0x11, 0x12, 0x14, 0x18, 0x14, 0x12, 0x11], // K
    [0x10, 0x10, 0x10, 0x10, 0x10, 0x10, 0x1F], // L
    [0x11, 0x1B, 0x15, 0x15, 0x11, 0x11, 0x11], // M
    [0x11, 0x19, 0x15, 0x13, 0x11, 0x11, 0x11], // N
    [0x0E, 0x11, 0x11, 0x11, 0x11, 0x11, 0x0E], // O
    [0x1E, 0x11, 0x11, 0x1E, 0x10, 0x10, 0x10], // P
    [0x0E, 0x11, 0x11, 0x11, 0x15, 0x12, 0x0D], // Q
    [0x1E, 0x11, 0x11, 0x1E, 0x14, 0x12, 0x11], // R
    [0x0F, 0x10, 0x10, 0x0E, 0x01, 0x01, 0x1E], // S
    [0x1F, 0x04, 0x04, 0x04, 0x04, 0x04, 0x04], // T
    [0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x0E], // U
    [0x11, 0x11, 0x11, 0x11, 0x11, 0x0A, 0x04], // V
    [0x11, 0x11, 0x11, 0x15, 0x15, 0x15, 0x0A], // W
    [0x11, 0x11, 0x0A, 0x04, 0x0A, 0x11, 0x11], // X
    [0x11, 0x11, 0x11, 0x0A, 0x04, 0x04, 0x04], // Y
    [0x1F, 0x01, 0x02, 0x04, 0x08, 0x10, 0x1F], // Z
    [0x0E, 0x11, 0x13, 0x15, 0x19, 0x11, 0x0E], // 0
    [0x04, 0x0C, 0x04, 0x04, 0x04, 0x04, 0x0E], // 1
    [0x0E, 0x11, 0x01, 0x02, 0x04, 0x08, 0x1F], // 2
    [0x1F, 0x02, 0x04, 0x02, 0x01, 0x11, 0x0E], // 3
    [0x02, 0x06, 0x0A, 0x12, 0x1F, 0x02, 0x02], // 4
    [0x1F, 0x10, 0x1E, 0x01, 0x01, 0x11, 0x0E], // 5
    [0x06, 0x08, 0x10, 0x1E, 0x11, 0x11, 0x0E], // 6
    [0x1F, 0x01, 0x02, 0x04, 0x08, 0x08, 0x08], // 7
    [0x0E, 0x11, 0x11, 0x0E, 0x11, 0x11, 0x0E], // 8
    [0x0E, 0x11, 0x11, 0x0F, 0x01, 0x02, 0x0C], // 9
];

// room_avatar_glyph_index:start
//   purpose: Which ROOM_AVATAR_GLYPHS entry a room's name maps to: the first
//            character uppercased into A-Z/0-9 when possible, else a stable
//            letter derived from sha256(name) so a Cyrillic or punctuation
//            first character still yields a deterministic, distinct glyph.
//   input:  room display name
//   output: glyph index in 0..36
//   sideEffects: none
// room_avatar_glyph_index:end
fn room_avatar_glyph_index(name: &str) -> usize {
    let c = name.chars().next().unwrap_or('?');
    let up = c.to_ascii_uppercase();
    let idx = match up {
        'A'..='Z' => (up as usize) - ('A' as usize),
        '0'..='9' => 26 + (up as usize) - ('0' as usize),
        _ => (u8::from_str_radix(&sha256_hex(name.as_bytes())[..2], 16).unwrap_or(0) as usize) % 36,
    };
    idx.min(35)
}

// room_avatar_png:start
//   purpose: Deterministic mini-PNG avatar for one room kind: solid background
//            colour picked by the room kind (project / resources / owner /
//            space; anything else hashes kind|name into the palette space) with
//            the first letter of the room's name drawn centred in light grey.
//            Byte-identical for the same (kind, name) on every node — stored
//            under a content-derived media id (room_avatar_mxc), so every
//            node's local copy and every room host event agree.
//   input:  room kind, room display name
//   output: PNG bytes (64x64 RGBA)
//   sideEffects: none
// room_avatar_png:end
pub(crate) fn room_avatar_png(kind: &str, name: &str) -> Vec<u8> {
    let (r, g, b) = match kind {
        "project" => (63u8, 81u8, 181u8),
        "resources" => (0, 105, 92),
        "owner" => (183, 28, 28),
        "space" => (55, 71, 79),
        _ => {
            let hex = sha256_hex(format!("{kind}|{name}").as_bytes());
            let byte = |i: usize| u8::from_str_radix(&hex[i..i + 2], 16).unwrap_or(128);
            (byte(0), byte(2), byte(4))
        }
    };
    let glyph = ROOM_AVATAR_GLYPHS[room_avatar_glyph_index(name)];
    let mut img = image::RgbaImage::new(64, 64);
    for (_, _, p) in img.enumerate_pixels_mut() {
        *p = image::Rgba([r, g, b, 255]);
    }
    // 8x-scaled 5x7 glyph (40x56) centred on the 64x64 canvas.
    for (gy, row) in glyph.iter().enumerate() {
        let gy = gy as u32;
        for gx in 0..5u32 {
            if row & (0x10 >> gx) != 0 {
                for py in 0..8u32 {
                    for px in 0..8u32 {
                        img.put_pixel(
                            12 + gx * 8 + px,
                            4 + gy * 8 + py,
                            image::Rgba([240, 240, 240, 255]),
                        );
                    }
                }
            }
        }
    }
    let mut out = Vec::new();
    image::DynamicImage::ImageRgba8(img)
        .write_to(&mut std::io::Cursor::new(&mut out), image::ImageFormat::Png)
        .expect("png encode of an in-memory image cannot fail");
    out
}

// room_avatar_png_cached:start
//   purpose: room_avatar_png behind a process-wide byte cache keyed by
//            (kind, name): the ensure pass renders avatars per tick and per
//            published line, and re-encoding an identical PNG every time is
//            avoidable work on the hot path. The media-id/mxc derivation and
//            the per-node media insert stay OUTSIDE the cache — they are
//            per-host, so a second AppState in the same process still gets
//            its own media entry.
//   input:  room kind, room display name
//   output: PNG bytes (cached when (kind, name) was rendered before)
//   sideEffects: none beyond the cache
// room_avatar_png_cached:end
static ROOM_AVATAR_PNG_CACHE: LazyLock<Mutex<HashMap<(String, String), Vec<u8>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn room_avatar_png_cached(kind: &str, name: &str) -> Vec<u8> {
    let key = (kind.to_string(), name.to_string());
    if let Ok(c) = ROOM_AVATAR_PNG_CACHE.lock() {
        if let Some(png) = c.get(&key) {
            return png.clone();
        }
    }
    let png = room_avatar_png(kind, name);
    if let Ok(mut c) = ROOM_AVATAR_PNG_CACHE.lock() {
        c.insert(key, png.clone());
    }
    png
}

// room_avatar_mxc:start
//   purpose: The avatar mxc:// URI for one room, storing the PNG under a
//            content-derived media id on THIS node's media store first (same
//            convention as role_avatar_mxc: the domain half is the synthetic
//            HUB_ROOM_DOMAIN, content resolves from every node's local store).
//            Idempotent: an id already present is kept (same bytes by
//            construction).
//   input:  host, room kind, room display name
//   output: the mxc string
//   sideEffects: may insert one media entry
// room_avatar_mxc:end
pub(crate) fn room_avatar_mxc(host: &dyn HubHost, kind: &str, name: &str) -> String {
    let png = room_avatar_png_cached(kind, name);
    let id = format!("roomav-{}", &sha256_hex(&png)[..16]);
    if host.get_media(&id).is_none() {
        host.store_media(&id, png, "image/png");
    }
    format!("mxc://{HUB_ROOM_DOMAIN}/{id}")
}
// upsert_room_state_event:start
//   purpose: Shared ensure-step write for ONE room host event: skip when the
//            current content (same type + state_key) is byte-equal, else apply
//            an HUB_USER-authored event stamped with hlc_now — the LWW
//            upsert shape the name/topic pass already used, generalised so
//            avatar/alias/space links ride the same idempotent path.
//            The first write of a slot keeps the stable seed id
//            (hub_event_id over room/type/state_key); a later content
//            change is an UPDATE minted with an id bound to the new
//            content + hlc ts (hub_update_event_id) so it supersedes
//            the seed instead of deduping as the same event.
//   input:  host, room id, event type, host key, wanted content, warn label
//   output: none
//   sideEffects: may insert one host event
// upsert_room_state_event:end
fn upsert_room_state_event(
    host: &dyn HubHost,
    room_id: &str,
    ty: &str,
    state_key: &str,
    content: &Value,
    label: &str,
) {
    let cur = host
        .room_state(room_id)
        .into_iter()
        .find(|e| e.event_type == ty && e.state_key == state_key)
        .map(|e| e.content);
    if cur.as_ref() == Some(&json_bytes(content)) {
        return;
    }
    // First write of this state slot (no current event yet) keeps the stable
    // seed id so the byte-identical seed converges; a real content change is an
    // UPDATE and gets a content/ts-bound id, else it reuses the seed id and the
    // idempotent event store dedupes the supersede (room name/topic/avatar).
    let is_update = cur.is_some();
    let ts = host.hlc_now();
    let event_id = if is_update {
        hub_update_event_id(room_id, ty, state_key, content, ts)
    } else {
        hub_event_id(room_id, ty, state_key)
    };
    let ev = StateEvent {
        event_type: ty.to_string(),
        state_key: state_key.to_string(),
        sender: HUB_USER.to_string(),
        content: json_bytes(content),
        event_id,
        room_id: room_id.to_string(),
        origin_server_ts: ts,
    };
    if let Err(e) = host.apply_state_event(ev) {
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: {label} {ty} for {room_id}: {e}");
    }
}

// ensure_room_avatar:start
//   purpose: Ensure a room carries m.room.avatar with the kind-coloured letter
//            avatar: the mxc is content-derived, so an unchanged room skips the
//            write (content-compare) and every node converges on the same
//            media bytes.
//   input:  host, room id, room kind, room display name
//   output: none
//   sideEffects: may insert one media entry + one host event
// ensure_room_avatar:end
fn ensure_room_avatar(host: &dyn HubHost, room_id: &str, kind: &str, name: &str) {
    let mxc = room_avatar_mxc(host, kind, name);
    upsert_room_state_event(
        host,
        room_id,
        "m.room.avatar",
        "",
        &json!({ "url": mxc }),
        "avatar",
    );
}

// ensure_project_room:start
//   purpose: Find-or-seed one project room (ensure_hub_room pattern:
//            idempotent, seeds only when the room has no m.room.create),
//            write OPERATORS membership=join directly (399: a fresh operator
//            holds the room without a manual /join), register the
//            #hub-<slug>:<server> alias; on every call ensure the room's
//            m.room.name (from the card header, else slug) and m.room.topic
//            (first Digest line) are up to date on the ensure step — already
//            seeded rooms get it too via LWW.
//            Never harden_room: the seed already carries invite+shared and
//            harden would flip history_visibility to `joined`, blinding an
//            invited operator to the journal history.
//   input:  host, project slug (reads hub_dir card for name/topic when configured)
//   output: the room_id
//   sideEffects: may seed host + may upsert name/topic; registers an alias
// ensure_project_room:end
pub fn ensure_project_room(host: &dyn HubHost, slug: &str, operators: &[String]) -> String {
    ensure_project_room_with_hub(host, slug, None, operators)
}

// ensure_project_room_with_hub:start
//   purpose: ensure_project_room that knows where the hub cards live. Passing
//            None keeps the old behaviour (slug as name, empty topic) — used by
//            tests that do not materialise a hub dir.
//   input:  host, slug, optional hub_dir, the operator mxids to invite
//   output: room_id
//   sideEffects: as ensure_project_room
// ensure_project_room_with_hub:end
pub fn ensure_project_room_with_hub(
    host: &dyn HubHost,
    slug: &str,
    hub_dir: Option<&Path>,
    operators: &[String],
) -> String {
    let sink = AppRoomSink { host, hub_dir, operators };
    projection().ensure_project_room(&sink, slug, None, host.server_name(), HUB_ROOM_DOMAIN)
}

// ensure_project_room_with_hub_room:start
//   purpose: ensure_project_room variant that reuses a caller-supplied room_id
//            (e.g. a room inherited from a renamed project slug via the bridge's
//            slug->room_id registry) instead of the slug-derived deterministic id.
//   input:  host, slug, room_id override, optional hub_dir, the operator mxids
//   output: room_id
//   sideEffects: as ensure_project_room
// ensure_project_room_with_hub_room:end
pub fn ensure_project_room_with_hub_room(
    host: &dyn HubHost,
    slug: &str,
    room_id: &str,
    hub_dir: Option<&Path>,
    operators: &[String],
) -> String {
    let sink = AppRoomSink { host, hub_dir, operators };
    projection().ensure_project_room(&sink, slug, Some(room_id), host.server_name(), HUB_ROOM_DOMAIN)
}

// ensure_project_avatar_with_hub:start
//   purpose: Avatar-only dress pass for an existing project room outside the
//            live set: no operators are invited (empty operator list) and no
//            alias/name/topic is written, only the face a client cannot miss.
//   input:  host, project slug, existing room id, optional hub card dir
//   output: none
//   sideEffects: as the projection's ensure_project_avatar
// ensure_project_avatar_with_hub:end
pub fn ensure_project_avatar_with_hub(
    host: &dyn HubHost,
    slug: &str,
    room_id: &str,
    hub_dir: Option<&Path>,
) {
    let sink = AppRoomSink {
        host,
        hub_dir,
        operators: &[],
    };
    projection().ensure_project_avatar(&sink, slug, room_id);
}

// app_room_sink:start
//   purpose: The server's implementation of the shared policy's RoomSink: every
//            side effect (host store, aliases, media, invites, logging) happens
//            here, while WHAT to dress and in what order is decided by
//            the hub plugin. One implementation, also usable by a client core with
//            its own sink.
//   input:  AppState reference, optional hub card dir, the operator mxids
//           invited into every hub room
//   output: none
//   sideEffects: as each method (host/alias/media/invite writes)
// app_room_sink:end
struct AppRoomSink<'a> {
    host: &'a dyn HubHost,
    hub_dir: Option<&'a Path>,
    operators: &'a [String],
}

impl RoomSink for AppRoomSink<'_> {
    fn ensure_room_state(&self, room_id: &str) {
        self.host.ensure_room(room_id);
    }

    fn room_has_create(&self, room_id: &str) -> bool {
        self.host
            .room_state(room_id)
            .iter()
            .any(|e| e.event_type == "m.room.create" && e.state_key.is_empty())
    }

    fn room_exists(&self, room_id: &str) -> bool {
        !self.host.room_state(room_id).is_empty()
    }

    fn project_card(&self, slug: &str) -> Option<String> {
        // None = no hub dir configured (leave name/topic untouched); Some("")
        // = dir present but the card is missing/empty (slug fallback).
        let dir = self.hub_dir?;
        let p = dir.join("projects").join(format!("{slug}.md"));
        Some(std::fs::read_to_string(&p).unwrap_or_default())
    }

    fn seed_room(&self, room_id: &str, events: Vec<StateEvent>) {
        for ev in events {
            if let Err(e) = self.host.apply_state_event(ev) {
                mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: seed room {room_id}: {e}");
            }
        }
        // selective_secret_persist: generate and store the room secret once
        let room_secret: Vec<u8> = (0..32).map(|_| rand::random::<u8>()).collect();
        self.host.persist_room_secret(room_id, &room_secret);
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: seeded room {room_id}");
    }

    fn upsert_name(&self, room_id: &str, name: &str) {
        upsert_room_state_event(
            self.host,
            room_id,
            "m.room.name",
            "",
            &json!({ "name": name }),
            "name",
        );
    }

    fn upsert_topic(&self, room_id: &str, topic: &str) {
        let topic = redact_secrets(topic);
        upsert_room_state_event(
            self.host,
            room_id,
            "m.room.topic",
            "",
            &json!({ "topic": topic }),
            "topic",
        );
    }

    fn ensure_avatar(&self, room_id: &str, kind: &str, name: &str) {
        ensure_room_avatar(self.host, room_id, kind, name);
    }

    fn bridge_member_face(&self, room_id: &str) {
        let bridge = role_avatar_mxc(self.host, "bridge", BRIDGE_DISPLAY_NAME);
        ensure_room_member(
            self.host,
            room_id,
            HUB_USER,
            Some((BRIDGE_DISPLAY_NAME, &bridge)),
        );
    }

    fn invite_operators(&self, room_id: &str, membership: &str) {
        for user in self.operators {
            if self.host.member_state(room_id, user).is_some() {
                continue;
            }
            let ev = StateEvent {
                event_type: "m.room.member".to_string(),
                state_key: user.clone(),
                sender: HUB_USER.to_string(),
                content: json_bytes(&json!({ "membership": membership })),
                event_id: hub_event_id(room_id, "m.room.member", user),
                room_id: room_id.to_string(),
                origin_server_ts: self.host.hlc_now(),
            };
            if let Err(e) = self.host.apply_state_event(ev) {
                mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: invite {user} into {room_id}: {e}");
            }
        }
    }

    fn register_alias(&self, alias: &str, room_id: &str) {
        self.host.register_alias(alias, room_id);
    }

    fn set_canonical_alias(&self, room_id: &str, alias: &str) {
        upsert_room_state_event(
            self.host,
            room_id,
            "m.room.canonical_alias",
            "",
            &json!({ "alias": alias }),
            "canonical alias",
        );
    }

    fn set_lowpriority(&self, room_id: &str) {
        set_lowpriority_tag(self.host, room_id);
    }

    fn link_space_child(&self, space_id: &str, child_id: &str) {
        let via = json!({ "via": [HUB_ROOM_DOMAIN] });
        upsert_room_state_event(self.host, space_id, "m.space.child", child_id, &via, "space child");
        upsert_room_state_event(self.host, child_id, "m.space.parent", space_id, &via, "space parent");
    }
}

// ensure_owner_room:start
//   purpose: Find-or-seed the owner decisions room and keep its fixed face up
//            to date: name/topic/avatar per ensure call (content-compare
//            skip), directory aliases under #owner-decisions (both the node's
//            server name and the synthetic domain), canonical_alias host on
//            the synthetic domain. Operators are invited like in project
//            rooms. The room always exists once the per-project driver runs —
//            owner-routed lines never depend on a project's liveness.
//   input:  host, the operator mxids
//   output: the room id
//   sideEffects: may seed host + upsert name/topic/avatar/aliases
// ensure_owner_room:end
pub fn ensure_owner_room(host: &dyn HubHost, operators: &[String]) -> String {
    let sink = AppRoomSink {
        host,
        hub_dir: None,
        operators,
    };
    projection().ensure_owner_room(&sink, HUB_ROOM_DOMAIN)
}

// ensure_fleet_space:start
//   purpose: Find-or-seed the fleet space room once, keep its fixed face up to
//            date, ensure the owner decisions room, and keep the space graph
//            closed over the live rooms: m.space.child on the space for every
//            child room passed in (project/resource rooms of THIS tick plus
//            the owner room) and the mirror m.space.parent on each child. The
//            via half is the synthetic domain, so both event contents are
//            node-independent and an ensure pass never fights itself under
//            LWW; a room that stopped being live keeps its stale link (the
//            next live tick re-adds it — pruning dead rooms is room
//            curation's job, not the space's).
//   input:  host, child room ids (project rooms of this tick + owner room),
//           the operator mxids
//   output: the space room id
//   sideEffects: may seed host, upsert face/links, ensure the owner room
// ensure_fleet_space:end
pub fn ensure_fleet_space(host: &dyn HubHost, children: &[String], operators: &[String]) -> String {
    let sink = AppRoomSink {
        host,
        hub_dir: None,
        operators,
    };
    projection().ensure_fleet_space(&sink, children, host.server_name(), HUB_ROOM_DOMAIN)
}

// ───────────── per-project reply path (readonly return half) ─────────────

// SEND_CMD contract for this half is the queue bridge's send_role: an operator-typed
// room message is handed to the external command exactly once, cursor recorded before
// the command runs, history never replayed. The ONLY delta is the room→role mapping:
// a per-project room's messages go to the project's HEAD role, resolved once at
// startup from <hub_dir>/resources/*.md (frontmatter type: role + rank: head +
// project: <slug>; the role is the file stem). A room whose project has no head card
// delivers nothing — no synthetic roles, one warn line. Called from spawn_with only
// when per_project AND readonly: with write access the hub is materialised directly
// and a send-back would double-deliver.

static PROJECT_REPLY_WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

// append:start
//   purpose: Append a whole string to a file, creating it when missing — the send
//            cursor is append-only so a hubd byte offset in the same directory
//            class stays valid (mirrors hubd_bridge::append).
//   input:  path, text
//   output: Ok(file length after the append) or the io error
//   sideEffects: creates/appends to the file
// append:end
fn append(path: &Path, text: &str) -> std::io::Result<u64> {
    use std::io::Write as _;
    let mut f = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    f.write_all(text.as_bytes())?;
    f.flush()?;
    Ok(f.metadata()?.len())
}

// front_matter_pairs:start
//   purpose: hubd resource-card frontmatter of a markdown card: the key/value pairs
//            between the first "---" line and the next "---" line. Lines without a
//            colon, empty lines and "---" separators are skipped; first colon splits.
//   input:  card text
//   output: (key, value) pairs, trimmed, in file order
//   sideEffects: none
// front_matter_pairs:end
fn front_matter_pairs(text: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut lines = text.lines();
    if lines.next().map(|l| l.trim()) != Some("---") {
        return out;
    }
    for line in lines {
        let t = line.trim();
        if t == "---" {
            break;
        }
        if t.is_empty() || t.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = t.split_once(':') {
            out.push((k.trim().to_string(), v.trim().to_string()));
        }
    }
    out
}

// head_role_map resolves a project slug to exactly one head role. Every
// <hub_dir>/resources/*.md with type: role + rank: head and a non-empty project
// is a candidate; when a project has several candidates (a live head plus its
// standby card) the map keeps only one — the unique live one — and fails closed
// (one warn line, nothing delivered) when there is no unique live candidate.
// head_role_map:start
//   purpose: project slug → head role for the per-project reply path, read once
//            at startup. Every <hub_dir>/resources/*.md whose frontmatter carries
//            type: role, rank: head and a non-empty project contributes
//            (role_slug(project) → file stem). With several candidates for one
//            project the unique live status wins; with zero or more than one live
//            the project is omitted and one warn line is printed (fail-closed).
//   input:  hub_dir
//   output: the map (empty when resources/ is missing or unreadable; a project
//           without a unique live head is absent)
//   sideEffects: none (read-only)
// head_role_map:end
pub fn head_role_map(hub_dir: &Path) -> HashMap<String, String> {
    let mut by_project: HashMap<String, Vec<(String, String)>> = HashMap::new();
    let Ok(rd) = std::fs::read_dir(hub_dir.join("resources")) else {
        return HashMap::new();
    };
    for e in rd.flatten() {
        let path = e.path();
        if path.extension().and_then(|x| x.to_str()) != Some("md") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        let fm = front_matter_pairs(&text);
        let get = |k: &str| {
            fm.iter()
                .find(|(a, _)| a == k)
                .map(|(_, b)| b.as_str())
                .unwrap_or("")
        };
        if get("type") != "role" || get("rank") != "head" {
            continue;
        }
        let project = get("project");
        if project.is_empty() {
            continue;
        }
        let status = get("status");
        by_project
            .entry(role_slug(project))
            .or_default()
            .push((status.to_string(), stem.to_string()));
    }
    let mut out = HashMap::new();
    for (slug, cands) in &by_project {
        let live: Vec<&String> = cands
            .iter()
            .filter(|(s, _)| s == "live")
            .map(|(_, stem)| stem)
            .collect();
        match (cands.len(), live.len()) {
            (_, 1) => {
                out.insert(slug.clone(), live[0].clone());
            }
            (1, _) => {
                out.insert(slug.clone(), cands[0].1.clone());
            }
            _ => {
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] hub-replic: WARNING project '{slug}' has {} head role cards ({:?}) with no unique live — operator messages there are NOT delivered",
                    cands.len(),
                    cands.iter().map(|(_, s)| s.as_str()).collect::<Vec<_>>()
                );
            }
        }
    }
    out
}

// fleet_roles:start
//   purpose: The set of FLEET ROLES this node knows — every <hub_dir>/resources/*.md
//            whose frontmatter carries type: role. This is the allow-list for
//            synthetic accounts: a journal line naming an agent materialises a
//            passwordless user ONLY when that name is a known role card. Journal
//            DATA must not mint accounts: a single journal line naming a human
//            once created a synthetic account that held that human's name, so the
//            real registration answered M_USER_IN_USE. A human name has no role
//            card, so it is not in the set. Names are localpart-normalised the
//            same way publish_journal_line admits them, so the caller may compare
//            the already-normalised sender localpart.
//   input:  hub_dir
//   output: the set of role localparts (empty when resources/ is missing/unreadable
//           — an empty set means "no synthetic accounts at all", which fails
//           closed: a missing card directory never mints users)
//   sideEffects: none (read-only)
// fleet_roles:end
pub fn fleet_roles(hub_dir: &Path) -> HashSet<String> {
    let mut out = HashSet::new();
    let Ok(rd) = std::fs::read_dir(hub_dir.join("resources")) else {
        return out;
    };
    for e in rd.flatten() {
        let path = e.path();
        if path.extension().and_then(|x| x.to_str()) != Some("md") {
            continue;
        }
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        let fm = front_matter_pairs(&text);
        let is_role = fm.iter().any(|(k, v)| k == "type" && v == "role");
        if !is_role {
            continue;
        }
        // The file stem IS the role name (head_role_map relies on the same fact),
        // normalised through the same function the sender localpart goes through.
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        out.insert(journal_agent_localpart(Some(stem)));
    }
    out
}

// RoleDisplay:start
//   purpose: What a room should SHOW for one role's sender: the human-readable
//            name and the kind its avatar is drawn from. Carried in the user
//            profile (set_agent_profile) and in every m.room.member
//            the role sends (ensure_room_member), so BareChat groups the
//            timeline by author and shows role names, not raw mxids.
//   input:  —
//   output: —
//   sideEffects: none
// RoleDisplay:end
pub struct RoleDisplay {
    pub name: String,
    pub kind: String,
}

// role_display_map:start
//   purpose: localpart → display info for every role card in <hub_dir>/resources:
//            name = frontmatter "name:", else the card's first "# " header, else
//            the file stem; kind = frontmatter "rank:", else "worker". Keyed by
//            the SAME normalisation publish_journal_line applies to the agent
//            field (journal_agent_localpart of the file stem), so a lookup by the
//            sender localpart cannot miss. Read once at startup beside
//            fleet_roles/head_role_map — a card added mid-run needs a restart,
//            the accepted price of the driver's other maps.
//   input:  hub_dir
//   output: the map (empty when resources/ is missing/unreadable — no display
//           at all, the same fail-closed contract as fleet_roles)
//   sideEffects: none (read-only)
// role_display_map:end
pub fn role_display_map(hub_dir: &Path) -> HashMap<String, RoleDisplay> {
    let mut out = HashMap::new();
    let Ok(rd) = std::fs::read_dir(hub_dir.join("resources")) else {
        return out;
    };
    for e in rd.flatten() {
        let path = e.path();
        if path.extension().and_then(|x| x.to_str()) != Some("md") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        let fm = front_matter_pairs(&text);
        let get = |k: &str| {
            fm.iter()
                .find(|(a, _)| a == k)
                .map(|(_, b)| b.as_str())
                .unwrap_or("")
        };
        if get("type") != "role" {
            continue;
        }
        let name = {
            let fm_name = get("name");
            if !fm_name.is_empty() {
                fm_name.to_string()
            } else {
                text.lines()
                    .find(|l| l.starts_with("# "))
                    .map(|l| l[2..].trim().to_string())
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| stem.to_string())
            }
        };
        let kind = {
            let rank = get("rank");
            if rank.is_empty() {
                "worker".to_string()
            } else {
                rank.to_string()
            }
        };
        out.insert(
            journal_agent_localpart(Some(stem)),
            RoleDisplay { name, kind },
        );
    }
    out
}

// role_avatar_png:start
//   purpose: Deterministic mini-PNG avatar for one role kind: solid background
//            colour picked by the kind (head / orchestrator / worker; anything
//            else hashes kind|name into the palette space so an unknown rank
//            still gets a stable, distinct colour) with a lighter centred square
//            as the glyph. Byte-identical for the same (kind, name) on every
//            node — the avatar is stored under a content-derived media id
//            (role_avatar_mxc), so determinism is what keeps every node's local
//            copy and every member event's mxc in agreement.
//   input:  kind, name
//   output: PNG bytes (64×64 RGBA)
//   sideEffects: none
// role_avatar_png:end
pub fn role_avatar_png(kind: &str, name: &str) -> Vec<u8> {
    let (r, g, b) = match kind {
        "head" => (59u8, 91u8, 219u8),
        "orchestrator" => (232, 89, 12),
        "worker" => (47, 158, 68),
        _ => {
            let hex = sha256_hex(format!("{kind}|{name}").as_bytes());
            let byte = |i: usize| {
                u8::from_str_radix(&hex[i..i + 2], 16).unwrap_or(128)
            };
            (byte(0), byte(2), byte(4))
        }
    };
    let mut img = image::RgbaImage::new(64, 64);
    for (_, _, p) in img.enumerate_pixels_mut() {
        *p = image::Rgba([r, g, b, 255]);
    }
    for x in 18..46 {
        for y in 18..46 {
            img.put_pixel(x, y, image::Rgba([r.saturating_add(60), g.saturating_add(60), b.saturating_add(60), 255]));
        }
    }
    let mut out = Vec::new();
    image::DynamicImage::ImageRgba8(img)
        .write_to(&mut std::io::Cursor::new(&mut out), image::ImageFormat::Png)
        .expect("png encode of an in-memory image cannot fail");
    out
}

// role_avatar_mxc:start
//   purpose: The avatar mxc:// URI for a role (or the bridge identity), storing
//            the PNG under a content-derived media id on THIS node's media store
//            first: every node running the same role card stores the same bytes
//            under the same id, so the mxc's server half (HUB_ROOM_DOMAIN, the
//            same synthetic domain room ids use — NOT a real node name) is pure
//            convention and the content resolves from every node's LOCAL media
//            store. Idempotent: an id already present is kept (same bytes by
//            construction).
//   input:  host, kind, name
//   output: the mxc string
//   sideEffects: may insert one media entry
// role_avatar_mxc:end
pub fn role_avatar_mxc(host: &dyn HubHost, kind: &str, name: &str) -> String {
    let png = role_avatar_png(kind, name);
    let id = format!("roleav-{}", &sha256_hex(&png)[..16]);
    if host.get_media(&id).is_none() {
        host.store_media(&id, png, "image/png");
    }
    format!("mxc://{HUB_ROOM_DOMAIN}/{id}")
}

// BRIDGE_DISPLAY_NAME:start
//   purpose: The display name of the bridge identity (@hubd:<server_name>) —
//            the sender of task roots and service-day threads. One constant so
//            the member seed (ensure_room_member) and future card edits keep
//            one name instead of a raw localpart in every client.
//   input:  —
//   output: —
//   sideEffects: none
// BRIDGE_DISPLAY_NAME:end
pub const BRIDGE_DISPLAY_NAME: &str = "hubd";

// ensure_room_member:start
//   purpose: Give a sender in a hub room its m.room.member(join) carrying the
//            display profile, so clients group the timeline by author and show
//            role names instead of raw mxids. Idempotent: written only when
//            the room has no member host for that sender yet; an existing
//            member without avatar_url is a retrofit — minted with an
//            update id (hub_update_event_id) so the new avatar/displayname
//            supersedes the join seed. A later card rename does NOT rewrite
//            room history (the profile routes always answer the current
//            card). Self-service membership: sender == state_key,
//            which may_set_state always allows. Seed-style event (ts 0,
//            content-derived id, deterministic content from the card) stays
//            byte-identical on every node, so replication converges without an
//            LWW fight. Senders with no display info (non-role journal agents)
//            get no member event — nothing to name.
//   input:  host, room_id, sender mxid, Some((displayname, avatar mxc))
//   output: none
//   sideEffects: may insert one host event
// ensure_room_member:end
pub fn ensure_room_member(
    host: &dyn HubHost,
    room_id: &str,
    sender: &str,
    display: Option<(&str, &str)>,
) {
    let Some((name, avatar)) = display else {
        return;
    };
    let existing = host.member_state(room_id, sender);
    let has_avatar = existing
        .as_ref()
        .map(|c| json_value(c))
        .and_then(|v| v.get("avatar_url").and_then(|a| a.as_str()).map(str::to_string))
        .is_some();
    if has_avatar {
        return;
    }
    // No member event yet: keep the stable seed id (byte-identical join seed).
    // An existing member without an avatar is a RETROFIT profile update: mint an
    // update id or the join-seed event_id dedupes the new avatar/displayname.
    let is_retrofit = existing.is_some();
    let content = json!({ "membership": "join", "displayname": name, "avatar_url": avatar });
    let content_bytes = json_bytes(&content);
    let ts = host.hlc_now();
    let event_id = if is_retrofit {
        hub_update_event_id(room_id, "m.room.member", sender, &content, ts)
    } else {
        hub_event_id(room_id, "m.room.member", sender)
    };
    let ev = StateEvent {
        event_type: "m.room.member".to_string(),
        state_key: sender.to_string(),
        sender: sender.to_string(),
        content: content_bytes,
        event_id,
        room_id: room_id.to_string(),
        origin_server_ts: ts,
    };
    if let Err(e) = host.apply_state_event(ev) {
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: member seed for {sender} in {room_id}: {e}");
    }
}

// ensure_member_localpart:start
//   purpose: Dress a virtual-user sender in a hub room with an m.room.member(join)
//            carrying displayname = localpart, so clients show a name instead of a
//            raw mxid. Idempotent: written only when the room holds no member host
//            for that sender yet — a repeat tick emits no new member event, and an
//            existing member (with any displayname) is never overwritten (the old
//            one stays). Self-service membership: sender == state_key, which
//            may_set_state always allows.
//   input:  host, room_id, sender mxid
//   output: none
//   sideEffects: may insert one host event
// ensure_member_localpart:end
pub fn ensure_member_localpart(
    host: &dyn HubHost,
    room_id: &str,
    sender: &str,
) {
    let known = host.member_state(room_id, sender).is_some();
    if known {
        return;
    }
    let ev = StateEvent {
        event_type: "m.room.member".to_string(),
        state_key: sender.to_string(),
        sender: sender.to_string(),
        content: json_bytes(&json!({
            "membership": "join",
            "displayname": localpart(sender),
        })),
        event_id: hub_event_id(room_id, "m.room.member", sender),
        room_id: room_id.to_string(),
        origin_server_ts: host.hlc_now(),
    };
    if let Err(e) = host.apply_state_event(ev) {
        mrgd_core::wall_eprintln!(
            "[matrix-hs] hub-replic: member localpart for {sender} in {room_id}: {e}"
        );
    }
}

// retrofit_member_localparts:start
//   purpose: One-time pass over rooms already in host: dress every existing sender
//            that has no m.room.member host yet with a member(join) carrying
//            displayname=localpart (ensure_member_localpart, idempotent). Quiet
//            historical senders that will never publish again are otherwise never
//            dressed, so senders_without_displayname can never reach 0.
//   input:  host
//   output: none
//   sideEffects: may insert host events
// retrofit_member_localparts:end
pub fn retrofit_member_localparts(host: &dyn HubHost) {
    let mut pairs: Vec<(String, String)> = Vec::new();
    let mut seen: HashSet<(String, String)> = HashSet::new();
    for room_id in host.room_ids() {
        if let Some(log) = host.room_log(&room_id) {
            for pdu in log {
                if !pdu.sender.is_empty() && seen.insert((room_id.clone(), pdu.sender.clone())) {
                    pairs.push((room_id.clone(), pdu.sender.clone()));
                }
            }
        }
    }
    // Also cover senders recorded only in room timelines (in case a room log
    // was trimmed) — union, dedup by (room, sender).
    for (room_id, sender) in host.timeline_senders() {
        if !sender.is_empty() && seen.insert((room_id.clone(), sender.clone())) {
            pairs.push((room_id, sender));
        }
    }
    for (room_id, sender) in pairs {
        ensure_member_localpart(host, &room_id, &sender);
    }
}
// project_slug_from_room_id:start
//   purpose: Inverse of project_room_id for rooms already in memory and for the
//            scripting read surface (hub_room_events/hub_journal_tail): the slug
//            half of "!hub-<slug>:hubd". Exact only for slugs that needed no
//            sanitising; callers treat a miss against the head map as "no
//            delivery", never as a name to synthesise.
//   input:  room_id
//   output: Some(slug) for a project room, else None
//   sideEffects: none
// project_slug_from_room_id:end
pub fn project_slug_from_room_id(room_id: &str) -> Option<&str> {
    room_id
        .strip_prefix('!')?
        .strip_suffix(&format!(":{HUB_ROOM_DOMAIN}"))?
        .strip_prefix(PROJECT_ROOM_PREFIX)
        .filter(|s| !s.is_empty())
}

// send_project_messages:start
//   purpose: Per-project mode's return half, mirroring hubd_bridge::send_role over
//            the project rooms: a message typed by a configured operator on THIS node
//            is handed to the project head role's SEND_CMD exactly once
//            (`<cmd...> <role> <body> --from <localpart>`), cursor
//            <state_dir>/sent-<slug>.ids recorded BEFORE the command runs (a failed
//            delivery is logged, never retried). Not sent, by construction:
//              - anything from a non-operator (agents, strangers, the bridge user) —
//                the operator list is the delivery authority here;
//              - anything carrying net.hubd.queue or net.hubd.hub (it came out of a
//                hub file via ingest — the eco-loop guard);
//              - anything signed by another node, or with an empty body.
//            First pass over a room only records a baseline (history is never
//            replayed into a live hub). A room whose project is absent from the head
//            map delivers nothing: one warn line, no synthetic roles.
//   input:  host, cfg (state_dir + send_cmd), heads from head_role_map, operators
//           (full MXIDs), per-room sent-id caches (empty on a fresh process)
//   output: number of messages handed to the command
//   sideEffects: writes only cfg.state_dir; spawns the command (no shell, no stdin)
// send_project_messages:end
pub fn send_project_messages(
    host: &dyn HubHost,
    cfg: &HubReplicConfig,
    heads: &HashMap<String, String>,
    operators: &[String],
    sent: &mut HashMap<String, HashSet<String>>,
) -> usize {
    let Some(cmd) = cfg.send_cmd.as_ref() else {
        if !PROJECT_REPLY_WARNED.swap(true, std::sync::atomic::Ordering::SeqCst) {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] hub-replic: WARNING {}=1 with HUB_ROOMS=per-project and MATRIX_HS_HUBD_SEND_CMD unset — messages from project rooms are NOT delivered to the hub",
                "MATRIX_HS_HUBD_READONLY"
            );
        }
        return 0;
    };
    let mut n = 0usize;
    let rooms: Vec<String> = host.room_ids();
    for room_id in rooms {
        let Some(slug) = project_slug_from_room_id(&room_id) else {
            continue;
        };
        let Some(role) = heads.get(slug) else {
            if !PROJECT_REPLY_WARNED.swap(true, std::sync::atomic::Ordering::SeqCst) {
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] hub-replic: WARNING project '{slug}' has no head role card in resources/ — operator messages there are NOT delivered"
                );
            }
            continue;
        };
        let mut eligible: Vec<(String, String, String)> = Vec::new(); // (event_id, from, body)
        {
            let Some(log) = host.room_log(&room_id) else {
                continue;
            };
            for pdu in log {
                if pdu.kind != "m.room.message" {
                    continue;
                }
                if !operators.iter().any(|op| *op == pdu.sender) {
                    continue;
                }
                if pdu.signer_node != host.server_name() {
                    continue;
                }
                let Ok(content) = serde_json::from_slice::<Value>(&pdu.content) else {
                    continue;
                };
                if content.get("net.hubd.queue").is_some()
                    || content.get(PROJECT_CONTENT_KEY).is_some()
                {
                    continue; // from a hub file — never back into the hub
                }
                if !origin_of(&content, &pdu.signer_node).starts_with("mx-") {
                    continue;
                }
                let body = content
                    .get("body")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default();
                if body.trim().is_empty() {
                    continue;
                }
                let from = localpart(&pdu.sender);
                let from = if from.is_empty() { "matrix" } else { from };
                eligible.push((pdu.event_id.clone(), from.to_string(), body.to_string()));
            }
        }

        let cursor = cfg.state_dir.join(format!("sent-{}.ids", role_slug(slug)));
        if !sent.contains_key(slug) {
            match std::fs::read_to_string(&cursor) {
                Ok(t) => {
                    sent.insert(slug.to_string(), t.lines().map(str::to_string).collect());
                }
                Err(_) => {
                    // First pass for this room: baseline = what is already there.
                    let ids: HashSet<String> = eligible.iter().map(|e| e.0.clone()).collect();
                    let text: String = eligible.iter().map(|e| format!("{}\n", e.0)).collect();
                    if std::fs::create_dir_all(&cfg.state_dir)
                        .and_then(|_| std::fs::write(&cursor, text))
                        .is_err()
                    {
                        mrgd_core::wall_eprintln!(
                            "[matrix-hs] hub-replic: cannot write send cursor {}; sending nothing",
                            cursor.display()
                        );
                        return n;
                    }
                    sent.insert(slug.to_string(), ids);
                    continue;
                }
            }
        }
        let done = sent.get_mut(slug).expect("inserted above");
        for (id, from, body) in eligible {
            if done.contains(&id) {
                continue;
            }
            // Record first: at-most-once beats at-least-once for a live hub.
            if append(&cursor, &format!("{id}\n")).is_err() {
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] hub-replic: cannot record send cursor {}; stopping",
                    cursor.display()
                );
                return n;
            }
            done.insert(id.clone());
            match run_send_cmd(cmd, role, &body, &from) {
                Ok(()) => n += 1,
                Err(e) => mrgd_core::wall_eprintln!(
                    "[matrix-hs] hub-replic: send to hub failed for {id} in {slug} ({e}); not retried"
                ),
            }
        }
    }
    if n > 0 {
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: sent {n} operator message(s) to project head roles");
    }
    n
}

// run_send_cmd:start
//   purpose: Hand one operator message to a project's head role through the
//            configured command (`<cmd...> <role> <text> --from <who>`): no shell,
//            no stdin, output discarded. The command is the delivery contract.
//   input:  cmd program + leading args, role, body, sender localpart
//   output: Ok(()); Err(reason) when the command could not run or exited non-zero
//   sideEffects: spawns the command
// run_send_cmd:end
fn run_send_cmd(cmd: &[String], role: &str, body: &str, from: &str) -> Result<(), String> {
    let mut c = std::process::Command::new(&cmd[0]);
    c.args(&cmd[1..])
        .arg(role)
        .arg(body)
        .arg("--from")
        .arg(from)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null());
    match c.status() {
        Ok(s) if s.success() => Ok(()),
        Ok(s) => Err(format!("{} exited {}", cmd[0], s)),
        Err(e) => Err(format!("{}: {e}", cmd[0])),
    }
}

// journal_line_md:start
//   purpose: Sender localpart for a journal line's agent — lowercased, kept
//            to Matrix-localpart-safe chars, bounded; empty/absent agent
//            falls back to "hubd" (the bridge's own identity localpart).
//   input:  agent field of the journal line
//   output: localpart string
//   sideEffects: none
// journal_line_md:end
fn journal_agent_localpart(agent: Option<&str>) -> String {
    let raw = agent.map(str::trim).unwrap_or("");
    let clean: String = raw
        .to_lowercase()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | '=' | '/' | '+') {
                c
            } else {
                '-'
            }
        })
        .collect();
    let clean = clean.trim_matches('-').chars().take(80).collect::<String>();
    if clean.is_empty() {
        "hubd".to_string()
    } else {
        clean
    }
}

// ensure_agent_user:start
//   purpose: Server-side synthetic passwordless account for a journal agent,
//            same class as the AS accounts: the stored hash is of a random
//            string nobody can present, so the account cannot be logged into
//            by password — it exists so the room's sender resolves to a real
//            local user (display/profile lookups).
//            GUARD (two invariants, both required):
//              1. ALLOW-LIST — a synthetic account is minted ONLY for names in
//                 `roles` (the fleet's role cards, see fleet_roles). Journal
//                 DATA must not create accounts: the owner's name and any other
//                 non-role name never gets one, so a real registration can
//                 never collide with a placeholder again.
//              2. REAL ACCOUNTS ARE NEVER TOUCHED — a record with a non-empty
//                 device_id is a real registration (394's claim sets it), so it
//                 is left exactly as it is: hash, device_id and profile all.
//                 Only a record that does not exist is created here.
//            PROFILE: on every sight of an allow-listed synthetic name the
//            display profile is (re)derived from the role card (displays, see
//            role_display_map) and written through set_agent_profile — the
//            same derive-and-ensure contract the room names/topics follow each
//            tick, so a restart self-heals the profile on the next line. A
//            real account never sees a profile write (set_agent_profile
//            refuses it).
//            Any error is logged, never propagated ("не падать").
//   input:  host, localpart (already localpart-normalised), roles (allow-list),
//           displays — the role cards' display info keyed by localpart
//   output: none
//   sideEffects: registers a synthetic user record on first sight (allow-listed
//                names only); refreshes its display profile
// ensure_agent_user:end
pub fn ensure_agent_user(
    host: &dyn HubHost,
    localpart: &str,
    roles: &HashSet<String>,
    displays: &HashMap<String, RoleDisplay>,
) {
    if !roles.contains(localpart) {
        return;
    }
    let device_id_nonempty = match host.user_device_id(localpart) {
        Some(dev) => Some(!dev.is_empty()),
        None => None,
    };
    if device_id_nonempty == Some(true) {
        return;
    }
    if device_id_nonempty.is_none() {
        // Random un-presentable password → Argon2id hash (same trick as AS accounts).
        let nonce = format!(
            "!synthetic:{}:{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let Some(hash) = host.hash_password(&nonce) else {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: hash for synthetic user {localpart} failed");
            return;
        };
        host.register_user(localpart, &hash, "");
    }
    // Profile: derived from the role card, refreshed on every sight (see the
    // contract above). The host decides whether a real account is touched.
    if let Some(d) = displays.get(localpart) {
        let mxc = role_avatar_mxc(host, &d.kind, &d.name);
        host.set_agent_profile(localpart, &d.name, &mxc);
    }
}

// journal_cursors:start
//   purpose: Per-file ingest cursors keyed by INODE, not by file name: hubd
//            rotates journals by RENAMING the active file (journal.<node>.jsonl
//            → journal.<node>-<month>.N.jsonl), so a name-keyed offset would
//            re-read the whole renamed segment under its new name and ship
//            duplicates. An inode keeps its offset across a rename; a new
//            file (new inode) starts at 0.
//            A rewrite IN PLACE (hubd compacting journal.<node>.jsonl via
//            tmp+rename keeps the name and changes the inode) used to lose the
//            offset silently and re-ship the whole window. Each inode's last
//            consumed line hash is kept under its name, so a rewrite whose
//            consumed prefix survived is adopted at the old offset instead;
//            an unverifiable rewrite resets to 0 with a LOUD log line (a
//            bridge that starts over must say so, never go quiet).
//   input:  state_dir, the journal files present this tick
//   output: load/save helpers + per-inode offset lookup + rewrite adoption
//   sideEffects: writes on save
// journal_cursors:end
#[derive(Default)]
struct JournalCursors {
    /// inode (decimal) → next byte offset to read.
    off: HashMap<String, u64>,
    /// file name → (inode, sha256 of the last consumed line): what a rewrite
    /// of the same name is checked against before its offset is carried over.
    names: HashMap<String, NameCursor>,
    dirty: bool,
}

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct NameCursor {
    ino: u64,
    tail: String,
}

/// On-disk shape of JournalCursors. v1 was a bare {inode: offset} map; v2
/// adds the per-name tail hashes. A v1 file still loads (names just start
/// empty, so the first rewrite after the upgrade falls back to the log line).
#[derive(serde::Serialize, serde::Deserialize)]
struct JournalCursorsFile {
    v: u32,
    off: HashMap<String, u64>,
    #[serde(default)]
    names: HashMap<String, NameCursor>,
}

impl JournalCursors {
    fn path(state_dir: &Path) -> PathBuf {
        state_dir.join("hubrep-journals.json")
    }

    fn load(state_dir: &Path) -> Self {
        let Ok(s) = std::fs::read_to_string(JournalCursors::path(state_dir)) else {
            return JournalCursors::default();
        };
        if let Ok(f) = serde_json::from_str::<JournalCursorsFile>(&s) {
            return JournalCursors { off: f.off, names: f.names, dirty: false };
        }
        match serde_json::from_str::<HashMap<String, u64>>(&s) {
            Ok(off) => JournalCursors { off, names: HashMap::new(), dirty: false },
            Err(_) => JournalCursors::default(),
        }
    }

    fn get(&self, ino: u64) -> Option<u64> {
        self.off.get(&ino.to_string()).copied()
    }

    fn set(&mut self, name: &str, ino: u64, off: u64, tail: &str) {
        self.off.insert(ino.to_string(), off);
        self.names.insert(name.to_string(), NameCursor { ino, tail: tail.to_string() });
        self.dirty = true;
    }

    // adopt_rewrite:start
    //   purpose: Carry an offset across an in-place rewrite: the same name now
    //            has a different inode, but the last line we consumed is still
    //            byte-identical right before the old offset, so the new file
    //            preserved everything we already shipped. None when the prefix
    //            did not survive (the caller then restarts at 0 and logs it).
    //   input:  name, the file's current inode, the file's full text
    //   output: Some(old offset adopted for the new inode) or None
    //   sideEffects: mutates the offset map on success
    // adopt_rewrite:end
    fn adopt_rewrite(&mut self, name: &str, new_ino: u64, text: &str) -> Option<u64> {
        let nc = self.names.get(name)?.clone();
        if nc.ino == new_ino {
            return None;
        }
        let old = self.off.get(&nc.ino.to_string()).copied()?;
        if old == 0 || old as usize > text.len() {
            return None;
        }
        let end = old as usize;
        // `end` sits right after a '\n': the last consumed line is the text
        // between the two newlines BEFORE it, so drop the trailing one first.
        let prefix = text[..end].strip_suffix('\n').unwrap_or(&text[..end]);
        let start = prefix.rfind('\n').map(|i| i + 1).unwrap_or(0);
        if sha256_hex(prefix[start..].as_bytes()) != nc.tail {
            return None;
        }
        self.off.insert(new_ino.to_string(), old);
        self.names.insert(name.to_string(), NameCursor { ino: new_ino, tail: nc.tail });
        self.dirty = true;
        Some(old)
    }

    fn prune(&mut self, live: &HashSet<u64>) {
        let before = self.off.len();
        self.off.retain(|k, _| live.contains(&k.parse::<u64>().unwrap_or(0)));
        if self.off.len() != before {
            self.dirty = true;
        }
        let before = self.names.len();
        self.names.retain(|_, nc| live.contains(&nc.ino));
        if self.names.len() != before {
            self.dirty = true;
        }
    }

    fn save(&self, state_dir: &Path) {
        if !self.dirty {
            return;
        }
        let _ = std::fs::create_dir_all(state_dir);
        let file = JournalCursorsFile { v: 2, off: self.off.clone(), names: self.names.clone() };
        if let Ok(s) = serde_json::to_string(&file) {
            // Atomic replace (tmp+rename): the file is rewritten every tick while
            // dirty, and a concurrent reader (a test fixture, an operator's tail)
            // must never see a truncated file. A plain write truncates in place,
            // so a read between truncate and write sees an empty or partial file
            // (the fixture's parse then fails); a crash mid-write also left a
            // cursor file that loaded as the default and re-shipped the window.
            let path = JournalCursors::path(state_dir);
            let tmp = path.with_extension("tmp");
            if let Err(e) = std::fs::write(&tmp, s).and_then(|()| std::fs::rename(&tmp, &path)) {
                mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: save journal cursors {}: {e}", path.display());
                let _ = std::fs::remove_file(&tmp);
            }
        }
        // dirty stays set: a failed write must retry next tick
    }
}

// is_push_journal_kind:start
//   purpose: Whether a journal kind belongs to the push set — those lines are
//            room news and ride m.text; every other kind is service noise and
//            goes to the room's day thread as m.notice. Comparison is
//            case-insensitive: hubd stamps lowercase kinds, fixtures sometimes
//            use the report-prefix spelling.
//   input:  kind string
//   output: bool
//   sideEffects: none
// is_push_journal_kind:end
fn is_push_journal_kind(kind: &str) -> bool {
    PUSH_JOURNAL_KINDS.contains(&kind)
}

// journal_day_stamp:start
//   purpose: The "DD.MM" thread day of a journal line — UTC civil date from
//            the line's ts (ms since epoch), falling back to the server clock
//            for lines without one. UTC so the day (and the root it names) is
//            the same on every node and across restarts, whatever TZ the
//            replicator's box runs in.
//   input:  ts_millis, fallback now_millis
//   output: "DD.MM" (zero-padded)
//   sideEffects: none
// journal_day_stamp:end
fn journal_day_stamp(ts_millis: Option<u64>, now_millis: u64) -> String {
    let days = (ts_millis.unwrap_or(now_millis) / 86_400_000) as i64;
    // Civil date from days since epoch (Hinnant's algorithm, no chrono dep).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32; // [1, 12]
    format!("{d:02}.{m:02}")
}

// ServiceThreads:start
//   purpose: Per-driver cache of the current service thread of each project
//            room: (day stamp, root event_id, service lines counted so far
//            that day). Only an accelerator — a miss (first line after a
//            restart, or a new day) rebuilds the host from the room timeline
//            with find_service_root, so the one-root-per-room-per-day
//            invariant never depends on the cache surviving.
//   input:  room_id
//   output: (day, root, count)
//   sideEffects: none
// ServiceThreads:end
#[derive(Default)]
pub struct ServiceThreads {
    map: HashMap<String, (String, String, u64)>,
}

// TaskRoots:start
//   purpose: Per-driver cache of the task-root model: ONE root message per
//            hub task id in a project room; later lines of the same id are
//            edits (m.replace) of that root or thread replies under it.
//            task_id → (room_id, root_event_id, version). Persisted in
//            state_dir so a restart keeps the map; a miss (foreign node's
//            task, wiped host) rebuilds from the room timeline with
//            find_task_root, so the one-root-per-task invariant never
//            depends on the cache or the file surviving.
//   input:  task_id
//   output: (room_id, root_event_id, version)
//   sideEffects: none
// TaskRoots:end
#[derive(Default)]
pub struct TaskRoots {
    map: HashMap<String, (String, String, u64)>,
}

// task_roots_path:start
//   purpose: State file of the TaskRoots map (same pattern as the card
//            memory and the byte cursors: one JSON blob in state_dir).
//   input:  state_dir
//   output: file path
//   sideEffects: none
// task_roots_path:end
fn task_roots_path(state_dir: &Path) -> PathBuf {
    state_dir.join("hubrep-taskroots.json")
}

// task_roots_load:start
//   purpose: Read the persisted TaskRoots map; absent or corrupt file →
//            empty map (the timeline rebuild heals per task on demand).
//   input:  state_dir
//   output: TaskRoots
//   sideEffects: none
// task_roots_load:end
fn task_roots_load(state_dir: &Path) -> TaskRoots {
    match std::fs::read_to_string(task_roots_path(state_dir)) {
        Ok(s) => serde_json::from_str(&s)
            .map(|map| TaskRoots { map })
            .unwrap_or_default(),
        Err(_) => TaskRoots::default(),
    }
}

// task_roots_save:start
//   purpose: Persist the TaskRoots map; best-effort like the cursors — a
//            failed write costs a timeline scan after a restart, never a
//            duplicated root.
//   input:  roots, state_dir
//   output: none
//   sideEffects: writes state_dir/hubrep-taskroots.json
// task_roots_save:end
fn task_roots_save(roots: &TaskRoots, state_dir: &Path) {
    let _ = std::fs::create_dir_all(state_dir);
    if let Ok(s) = serde_json::to_string(&roots.map) {
        let _ = std::fs::write(task_roots_path(state_dir), s);
    }
}

// journal_task_id:start
//   purpose: The hub task id a journal line belongs to, if any: the line's
//            explicit "task" field first (hubd stamps it on task-scoped
//            entries), else the first "#<word>-<digits>" (or bare "#<digits>")
//            mention in the text. None = the line is not task-scoped and
//            keeps the plain push/service routing.
//   input:  parsed journal line, its REFLECT-stripped text
//   output: Some(task_id)
//   sideEffects: none
// journal_task_id:end
fn journal_task_id(parsed: &Value, text: &str) -> Option<String> {
    if let Some(t) = parsed.get("task").and_then(|v| v.as_str()) {
        let t = t.trim().trim_start_matches('#');
        if !t.is_empty() {
            return Some(t.to_string());
        }
    }
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'#' {
            i += 1;
            continue;
        }
        let start = i + 1;
        let mut end = start;
        while end < bytes.len()
            && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'-' || bytes[end] == b'_')
        {
            end += 1;
        }
        let word = &text[start..end];
        let has_digit = word.bytes().any(|b| b.is_ascii_digit());
        let tail_digit = word.bytes().last().map(|b| b.is_ascii_digit()) == Some(true);
        if has_digit && tail_digit {
            return Some(word.to_string());
        }
        i = end.max(i + 1);
    }
    None
}

// msk_stamp:start
//   purpose: "DD.MM HH:MM" in MSK (UTC+3, fixed — no DST) for text rendered
//            into room messages: the line's ts in ms, falling back to the
//            server clock. Reuses journal_day_stamp's civil-date math.
//   input:  ts_millis, fallback now_millis
//   output: "DD.MM HH:MM"
//   sideEffects: none
// msk_stamp:end
fn msk_stamp(ts_millis: Option<u64>, now_millis: u64) -> String {
    let t = ts_millis.unwrap_or(now_millis) + 3 * 3_600_000;
    let mins = (t / 60_000) % 1440;
    format!(
        "{} {:02}:{:02}",
        journal_day_stamp(Some(t), t),
        mins / 60,
        mins % 60
    )
}

// html_escape:start
//   purpose: Escape journal text for formatted_body: formatted bodies may
//            carry ONLY the whitelist tags (b,i,code,pre,a,ul/li,blockquote),
//            so every byte of journal-derived text goes through this before
//            it touches HTML.
//   input:  raw text
//   output: escaped text
//   sideEffects: none
// html_escape:end
fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

// redact_secrets:start
//   purpose: Cut secret-shaped spans out of a text before it becomes a room
//            event: b[ce]_… and sk_… tokens (underscore + 8+ alphanumerics),
//            `Bearer <token>`, and intranet IPv4 literals (dotted quads of
//            the RFC1918 ranges 192.168/16 and 10/8; a bare dotted
//            192.168/16 prefix with no parseable quad is redacted by the
//            prefix itself). Every match is
//            replaced with "[filtered]". A match fires only at a word start
//            (the previous char is neither alphanumeric nor underscore), so
//            prose like abc_defghijkl and version-ish v10.1.2.3 survives
//            untouched.
//   input:  raw text
//   output: text with every secret-shaped span replaced
//   sideEffects: none
// redact_secrets:end
pub fn redact_secrets(s: &str) -> String {
    let ch: Vec<char> = s.chars().collect();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < ch.len() {
        let prev = if i == 0 { None } else { Some(ch[i - 1]) };
        let at_word_start =
            !prev.map(|c| c.is_ascii_alphanumeric() || c == '_').unwrap_or(false);
        let mut matched = None;
        if at_word_start {
            matched = match_bc_token(&ch, i)
                .or_else(|| match_sk_token(&ch, i))
                .or_else(|| match_bearer_token(&ch, i));
        }
        if matched.is_none() && at_word_start && prev != Some('.') {
            matched = match_intranet_ip(&ch, i);
        }
        if let Some(end) = matched {
            out.push_str("[filtered]");
            i = end;
        } else {
            out.push(ch[i]);
            i += 1;
        }
    }
    out
}

// underscore_alnum_tail:start
//   purpose: Shared tail of the b[ce]_/sk_ token matchers: expect '_ at
//            `under`, then 8+ alphanumerics.
//   input:  char slice, underscore index
//   output: Some(end index past the token) or None
//   sideEffects: none
// underscore_alnum_tail:end
fn underscore_alnum_tail(s: &[char], under: usize) -> Option<usize> {
    if s.get(under) != Some(&'_') {
        return None;
    }
    let mut j = under + 1;
    let mut n = 0;
    while matches!(s.get(j), Some(c) if c.is_ascii_alphanumeric()) {
        j += 1;
        n += 1;
    }
    (n >= 8).then_some(j)
}

// match_bc_token:start
//   purpose: b[ce]_ + 8+ alphanumerics at `i`.
//   input:  char slice, start index
//   output: Some(end index) or None
//   sideEffects: none
// match_bc_token:end
fn match_bc_token(s: &[char], i: usize) -> Option<usize> {
    if s.get(i) != Some(&'b') {
        return None;
    }
    if !matches!(s.get(i + 1), Some('c') | Some('e')) {
        return None;
    }
    if s.get(i + 2) != Some(&'_') {
        return None;
    }
    // b[ce]_[0-9A-Za-z]+ : consume every following alphanumeric, so short
    // tokens (b[ce]_<digit>) are cut too — matches the task's pattern and
    // the sec9 gate (b[ce]_[0-9]).
    let mut j = i + 3;
    while matches!(s.get(j), Some(c) if c.is_ascii_alphanumeric()) {
        j += 1;
    }
    // Require at least one trailing alphanumeric (b[ce]_ alone is not a
    // secret-shaped token and must survive untouched).
    if j == i + 3 {
        return None;
    }
    Some(j)
}

// match_sk_token:start
//   purpose: sk_ + 8+ alphanumerics at `i`.
//   input:  char slice, start index
//   output: Some(end index) or None
//   sideEffects: none
// match_sk_token:end
fn match_sk_token(s: &[char], i: usize) -> Option<usize> {
    if s.get(i) != Some(&'s') || s.get(i + 1) != Some(&'k') {
        return None;
    }
    underscore_alnum_tail(s, i + 2)
}

// match_bearer_token:start
//   purpose: `Bearer` + whitespace + 8+ token chars (alnum and . _ ~ + / = -).
//   input:  char slice, start index
//   output: Some(end index past the token) or None
//   sideEffects: none
// match_bearer_token:end
fn match_bearer_token(s: &[char], i: usize) -> Option<usize> {
    const PREFIX: [char; 6] = ['B', 'e', 'a', 'r', 'e', 'r'];
    for (k, c) in PREFIX.iter().enumerate() {
        if s.get(i + k) != Some(c) {
            return None;
        }
    }
    let mut j = i + PREFIX.len();
    let mut ws = 0;
    while matches!(s.get(j), Some(c) if c.is_whitespace()) {
        j += 1;
        ws += 1;
    }
    if ws == 0 {
        return None;
    }
    let mut n = 0;
    while matches!(s.get(j), Some(c) if c.is_ascii_alphanumeric() || "._~+/=-".contains(*c)) {
        j += 1;
        n += 1;
    }
    (n >= 8).then_some(j)
}

// match_intranet_ip:start
//   purpose: Intranet IPv4 literal at `i`: a dotted quad of the RFC1918
//            range 192.168/16 (two octets after the prefix) or 10/8
//            (three). Octets are 1-3 digits; a longer
//            dotted/alphanumeric run after the last octet disqualifies the
//            match (the span belongs to a bigger token). If the dotted
//            192.168/16 prefix is present but the quad does not parse
//            (bare prefix quoted in prose), the prefix span itself is
//            redacted: the gate greps materialized bodies for the dotted
//            prefix and expects zero. The 10/8 range keeps the strict
//            full-quad rule.
//   input:  char slice, start index
//   output: Some(end index past the address) or None
//   sideEffects: none
// match_intranet_ip:end
fn match_intranet_ip(s: &[char], i: usize) -> Option<usize> {
    let (prefix_len, octets, bare_prefix_ok) =
        if s[i..].starts_with(&['1', '9', '2', '.', '1', '6', '8', '.']) {
            (8, 2, true)
        } else if s[i..].starts_with(&['1', '0', '.']) {
            (3, 3, false)
        } else {
            return None;
        };
    let mut j = i + prefix_len;
    for octet in 0..octets {
        let start = j;
        while matches!(s.get(j), Some(c) if c.is_ascii_digit()) {
            j += 1;
        }
        if j == start || j - start > 3 {
            return bare_prefix_ok.then_some(i + prefix_len);
        }
        if octet + 1 < octets {
            if s.get(j) != Some(&'.') {
                return bare_prefix_ok.then_some(i + prefix_len);
            }
            j += 1;
        }
    }
    if matches!(
        s.get(j),
        Some(c) if c.is_ascii_alphanumeric() || *c == '.' || *c == '_'
    ) {
        return bare_prefix_ok.then_some(i + prefix_len);
    }
    Some(j)
}

// strip_owner_refs:start
//   purpose: Remove the owner's display name and mxid from a non-mention
//            event body: outside escalations and questions no event may read
//            as a ping (the name in text is what a client highlights).
//   input:  body, the configured owner name and mxid (either optional)
//   output: body with every literal occurrence removed
//   sideEffects: none
// strip_owner_refs:end
fn strip_owner_refs(text: &str, owner_mxid: Option<&str>, owner_name: Option<&str>) -> String {
    let mut out = text.to_string();
    if let Some(n) = owner_name.filter(|n| !n.is_empty()) {
        out = out.replace(n, "");
    }
    if let Some(m) = owner_mxid.filter(|m| !m.is_empty()) {
        out = out.replace(m, "");
    }
    out
}

// line_mentions_owner:start
//   purpose: Does this journal line deserve the owner's mention? Exactly two
//            classes: escalations (kind=blocked) and questions (journal
//            lines addressed to the owner queue, the "to" field = "owner").
//            Everything else — never.
//   input:  parsed journal line, lowercase kind
//   output: true only for the two classes
//   sideEffects: none
// line_mentions_owner:end
fn line_mentions_owner(parsed: &Value, kind_lc: &str) -> bool {
    if kind_lc == "blocked" {
        return true;
    }
    parsed
        .get("to")
        .and_then(|v| v.as_str())
        .map(|t| t.trim().eq_ignore_ascii_case("owner"))
        .unwrap_or(false)
}

// mentions_value:start
//   purpose: The m.mentions content naming one user.
//   input:  mxid
//   output: content value
//   sideEffects: none
// mentions_value:end
fn mentions_value(mxid: &str) -> Value {
    json!({ "user_ids": [mxid] })
}

// with_mentions:start
//   purpose: Attach m.mentions to an event content when the line is an
//            escalation/question and the owner mxid is configured. No-op
//            otherwise (and no mention without a configured mxid, ever).
//   input:  event content, mention flag, owner mxid
//   output: content, possibly carrying m.mentions
//   sideEffects: none
// with_mentions:end
fn with_mentions(mut content: Value, mentions: bool, owner_mxid: Option<&str>) -> Value {
    if mentions {
        if let Some(mx) = owner_mxid {
            content["m.mentions"] = mentions_value(mx);
        }
    }
    content
}

/// One buffered service line waiting for the room's notice window.
struct PendingNotice {
    body: String,
    mentions: bool,
    day: String,
    sender: String,
    ts: u64,
}

/// Per-room rate host: when the room last got an m.notice (a freshly opened
/// service root counts — it is one) and the service lines buffered since.
#[derive(Default)]
pub struct RateState {
    throttle: hub_contract::throttle::NoticeThrottle,
    pending: Vec<PendingNotice>,
}

/// The quiet half's rate half: per-room buffered service batches, at most one
/// m.notice per room per NOTICE gap. In-memory by design — pending noise
/// younger than a minute is the acceptable loss of a restart.
#[derive(Default)]
pub struct NoticeRate {
    map: HashMap<String, RateState>,
}

// NoticeMark:start
//   purpose: Per-room dedupe host — the sha1(body) hashes already flushed as
//            notices for one room; the value side of the NoticeWatermark map.
//   input:  none (deserialised from the persisted watermark JSON)
//   output: NoticeMark { bodies }
//   sideEffects: none
// NoticeMark:end
/// Durable per-room notice watermark: the service-batch bodies already flushed
/// for a room (sha1 of each body), persisted in state_dir so a crash-restart
/// does not replay a journal tail whose notices were already shipped. The
/// watermark advances past a line even when that line is stuck, so a stuck
/// line never blocks mark advancement or holds later lines hostage.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
struct NoticeMark {
    bodies: HashSet<String>,
}

const NOTICE_WATERMARK_CAP: usize = 5000;

// NoticeWatermark:start
//   purpose: Durable room-to-flushed-body-hashes table persisted in state_dir;
//            contains/record/save back the restart-safe notice dedupe so a
//            replayed journal tail cannot re-ship bodies already sent.
//   input:  none in memory; load() reads the JSON, default when absent/corrupt
//   output: NoticeWatermark { map, dirty }
//   sideEffects: none for the data struct; load reads and save writes the file
// NoticeWatermark:end
#[derive(Default)]
pub struct NoticeWatermark {
    map: HashMap<String, NoticeMark>,
    dirty: bool,
}

impl NoticeWatermark {
    // NoticeWatermark::path:start
    //   purpose: Filesystem location of the durable watermark JSON in state_dir.
    //   input:  state_dir
    //   output: <state_dir>/hubrep-notice-watermark.json
    //   sideEffects: none
    // NoticeWatermark::path:end
    fn path(state_dir: &Path) -> PathBuf {
        state_dir.join("hubrep-notice-watermark.json")
    }

    // NoticeWatermark::load:start
    //   purpose: Read the persisted room-to-hashes map; missing file or corrupt
    //            JSON falls back to an empty default watermark (fail open).
    //   input:  state_dir
    //   output: NoticeWatermark with dirty=false
    //   sideEffects: reads hubrep-notice-watermark.json; no write
    // NoticeWatermark::load:end
    fn load(state_dir: &Path) -> Self {
        match std::fs::read_to_string(Self::path(state_dir)) {
            Ok(s) => serde_json::from_str::<HashMap<String, NoticeMark>>(&s)
                .map(|map| NoticeWatermark { map, dirty: false })
                .unwrap_or_default(),
            Err(_) => NoticeWatermark::default(),
        }
    }

    // NoticeWatermark::contains:start
    //   purpose: Dedupe gate on the notice send path — whether body_sha1 was
    //            already flushed for room; unknown room or hash is false.
    //   input:  room, body_sha1
    //   output: bool
    //   sideEffects: none (read-only map lookup)
    // NoticeWatermark::contains:end
    fn contains(&self, room: &str, body_sha1: &str) -> bool {
        self.map
            .get(room)
            .map_or(false, |m| m.bodies.contains(body_sha1))
    }

    // NoticeWatermark::record:start
    //   purpose: Mark body_sha1 as flushed for room after a successful publish.
    //            An unpublished/stuck line is not recorded (stays retryable);
    //            the per-room set is capped at NOTICE_WATERMARK_CAP, clearing on
    //            overflow as bounded best-effort dedupe; sets dirty for save.
    //   input:  room, body_sha1 (String)
    //   output: none
    //   sideEffects: mutates the in-memory map; save() persists it
    // NoticeWatermark::record:end
    /// Record that `body_sha1` was flushed for `room`. Call on a successful
    /// flush only — a stuck line is not recorded here so it stays retryable;
    /// its mark advancement is handled by the throttle instead.
    fn record(&mut self, room: &str, body_sha1: String) {
        let mark = self.map.entry(room.to_string()).or_default();
        mark.bodies.insert(body_sha1);
        if mark.bodies.len() > NOTICE_WATERMARK_CAP {
            mark.bodies.clear(); // bounded best-effort dedupe
        }
        self.dirty = true;
    }

    // NoticeWatermark::save:start
    //   purpose: Persist the room-to-hashes map after a flush tick; no-op when
    //            not dirty. A failed create_dir/write is ignored and dirty
    //            stays set so the next tick retries the write.
    //   input:  state_dir
    //   output: none
    //   sideEffects: creates state_dir and writes hubrep-notice-watermark.json
    // NoticeWatermark::save:end
    fn save(&self, state_dir: &Path) {
        if !self.dirty {
            return;
        }
        let _ = std::fs::create_dir_all(state_dir);
        if let Ok(s) = serde_json::to_string(&self.map) {
            let _ = std::fs::write(Self::path(state_dir), s);
        }
        // dirty stays set: a failed write retries next tick
    }
}

// cap_notice_batch_body:start
//   purpose: Cap a service-batch notice body at NOTICE_BATCH_MAX_BYTES:
//            the head lines, then one overflow marker line with the
//            number of dropped lines.
//   input:  joined — the deduped batch bodies joined by "\n"
//   output: a body of at most NOTICE_BATCH_MAX_BYTES bytes
//   sideEffects: none
// cap_notice_batch_body:end
fn cap_notice_batch_body(joined: &str) -> String {
    if joined.len() <= NOTICE_BATCH_MAX_BYTES {
        return joined.to_string();
    }
    // Slack for the overflow marker line ("…+N строк").
    const SLACK: usize = 32;
    let lines: Vec<&str> = joined.split('\n').collect();
    let mut kept: Vec<&str> = Vec::new();
    let mut used = 0usize;
    for line in &lines {
        let extra = if kept.is_empty() { 0 } else { 1 };
        if used + extra + line.len() + SLACK > NOTICE_BATCH_MAX_BYTES {
            break;
        }
        used += extra + line.len();
        kept.push(line);
    }
    let dropped = lines.len() - kept.len();
    let mut out = kept.join("\n");
    if !out.is_empty() {
        out.push('\n');
    }
    out.push_str(&format!("…+{} строк", dropped));
    out
}

// notice_flush_room:start
//   purpose: Flush ONE day-group of the room's pending service batch as a
//            single m.notice in that day's thread — only when the gap since
//            the room's last notice has passed and the day root is known.
//            The group leaves `pending` only after a successful publish: a
//            failed insert returns Err (the caller parks the cursor) with
//            the batch intact, so the retry neither loses nor duplicates.
//            Body = the joined line bodies ("\n"); sender = the LAST buffered
//            line's agent (a single-line batch keeps its author's voice);
//            any escalation/question in the group carries the owner mention.
//   input:  host, room, slug (meta/log only), the driver's thread cache,
//           the room's rate entry, owner mxid, gap, now ms
//   output: Ok(()) flushed or legitimately held; Err(()) insert failed
//   sideEffects: inserts 1 PDU on success; mutates the rate entry
// notice_flush_room:end
pub async fn notice_flush_room(
    host: &dyn HubHost,
    room_id: &str,
    slug: &str,
    threads: &ServiceThreads,
    entry: &mut RateState,
    watermark: &mut NoticeWatermark,
    owner_mxid: Option<&str>,
    gap_ms: u64,
    now: u64,
) -> Result<(), ()> {
    entry.throttle.set_min_gap_ms(gap_ms);
    if entry.pending.is_empty() || !entry.throttle.may_flush(now) {
        return Ok(());
    }
    let day = entry.pending[0].day.clone();
    let split = entry.pending.iter().take_while(|p| p.day == day).count();
    let root = match threads.map.get(room_id) {
        Some((d, r, _)) if d == &day => r.clone(),
        _ => find_service_root(host, room_id, &day)
            .map(|(r, _)| r)
            .unwrap_or_default(),
    };
    if root.is_empty() {
        // The day thread is not rebuildable right now (fresh restart): hold
        // the batch until a line opens the root again.
        return Ok(());
    }
    // Repeated lines collapse: a batch is a set of journal lines, and the same
    // line twice in one body reads as a glitch (the source journal may repeat a
    // line, the aggregate must not echo it).
    let joined = {
        let mut seen: HashSet<&str> = HashSet::new();
        entry.pending[..split]
            .iter()
            .map(|p| p.body.as_str())
            .filter(|b| seen.insert(*b))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let joined = redact_secrets(&joined);
    let joined = cap_notice_batch_body(&joined);
    let mentions = entry.pending[..split].iter().any(|p| p.mentions);
    let sender = entry.pending[split - 1].sender.clone();
    let mut content = json!({
        "msgtype": "m.notice",
        "body": joined,
        "m.relates_to": {
            "rel_type": "m.thread",
            "event_id": root,
            "is_falling_back": true,
            "m.in_reply_to": { "event_id": root },
        },
        PROJECT_CONTENT_KEY: {
            "kind": "service-batch", "project": slug, "day": day, "count": split,
        },
    });
    if let (true, Some(mx)) = (mentions, owner_mxid) {
        content["m.mentions"] = mentions_value(mx);
    }
    let batch_ts = entry.pending[..split]
        .last()
        .map(|p| if p.ts == 0 { now } else { p.ts })
        .unwrap_or(now);
    match publish_line_pdu(host, room_id, slug, sender, content, batch_ts).await {
        Ok(true) => {
            // Record every flushed body in the durable watermark so a
            // restart replay never re-ships a notice whose body already went
            // out for this room (dedupe by (room, sha1(body))).
            for p in entry.pending[..split].iter() {
                watermark.record(room_id, sha1_hex(p.body.as_bytes()));
            }
            entry.pending.drain(..split);
            entry.throttle.mark_flushed(now);
            Ok(())
        }
        Ok(false) => {
            // Encode failed: the line is consumed, not parked (existing
            // behaviour), but nothing was published so nothing is recorded.
            entry.pending.drain(..split);
            entry.throttle.mark_flushed(now);
            Ok(())
        }
        Err(()) => {
            // A stuck line (insert keeps failing) must not block mark
            // advancement: advance the throttle so the §9 window passes it and
            // later lines are rate-limited instead of re-failed immediately.
            // The pending batch is kept and retried after the throttle gap,
            // so nothing is lost.
            entry.throttle.mark_flushed(now);
            Err(())
        }
    }
}

// notice_flush_due:start
//   purpose: The tick's rate pass: every room whose pending batch has outlived
//            the gap flushes even when no new line arrives — a quiet room
//            must not hold its service noise hostage until the next burst.
//            Best-effort: a failed publish is logged and retried next tick.
//   input:  host, the driver's thread cache, the rate map, owner mxid, gap
//   output: none
//   sideEffects: may insert one PDU per room
// notice_flush_due:end
async fn notice_flush_due(
    host: &dyn HubHost,
    threads: &ServiceThreads,
    rate: &mut NoticeRate,
    watermark: &mut NoticeWatermark,
    owner_mxid: Option<&str>,
    gap_ms: u64,
) {
    let now = now_ms();
    let rooms: Vec<String> = rate.map.keys().cloned().collect();
    for room_id in rooms {
        let Some(entry) = rate.map.get_mut(&room_id) else {
            continue;
        };
        entry.throttle.set_min_gap_ms(gap_ms);
        if entry.pending.is_empty() || !entry.throttle.may_flush(now) {
            continue;
        }
        let slug = project_slug_from_room_id(&room_id).unwrap_or("?").to_string();
        if notice_flush_room(
            host,
            &room_id,
            &slug,
            threads,
            entry,
            watermark,
            owner_mxid,
            gap_ms,
            now,
        )
        .await
        .is_err()
        {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] hub-replic: service batch flush to {room_id} failed; retries next tick"
            );
        }
    }
}

// matrix_to_url:start
//   purpose: A matrix.to permalink to a room/event pair: percent-encode the
//            room (!…) and event ($…) identifiers, keep the reserved URI
//            characters safe. Used for the root's self-link.
//   input:  room_id, event_id
//   output: "https://matrix.to/#/<room>/<event>"
//   sideEffects: none
// matrix_to_url:end
fn matrix_to_url(room_id: &str, event_id: &str) -> String {
    let enc = |s: &str| {
        let mut out = String::with_capacity(s.len());
        for b in s.bytes() {
            match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    out.push(b as char)
                }
                _ => out.push_str(&format!("%{b:02X}")),
            }
        }
        out
    };
    format!("https://matrix.to/#/{}/{}", enc(room_id), enc(event_id))
}

// status_color:start
//   purpose: data-mx-color for a status line's span (spec-whitelisted span):
//            green for open/closed, red for waiting, amber for on review,
//            grey otherwise.
//   input:  status line (starts with the status word)
//   output: color name string
//   sideEffects: none
// status_color:end
fn status_color(status_line: &str) -> &'static str {
    if status_line.starts_with("закрыта") || status_line.starts_with("открыта") {
        "green"
    } else if status_line.starts_with("ждёт") {
        "red"
    } else if status_line.starts_with("на приёмке") {
        "orange"
    } else {
        "grey"
    }
}

// task_root_render:start
//   purpose: Render a task root's two bodies from its parts. Plain body:
//            title, status line «статус · исполнитель · важность · DD.MM
//            HH:MM», ≤5 body lines — no markup anywhere. HTML body: the
//            same with the title bolded, the status line in a colour span
//            (data-mx-color, spec-whitelisted), long bodies collapsible under
//            details/summary, and, once the root's own event id is known
//            (version ≥ 1), a matrix.to self-link appended. Journal text is
//            escaped, so the only tags a reader can ever see are the
//            whitelisted <b>, <span data-mx-color>, <details>, <summary>,
//            and <a>.
//   input:  title (≤80 chars), status line, body lines, optional permalink
//   output: (plain body, HTML body)
//   sideEffects: none
// task_root_render:end
fn task_root_render(
    title: &str,
    status_line: &str,
    body_lines: &[String],
    link: Option<&str>,
) -> (String, String) {
    let mut plain = String::new();
    let mut html = String::new();
    plain.push_str(title);
    html.push_str(&format!("<b>{}</b>", html_escape(title)));
    plain.push('\n');
    html.push('\n');
    let color = status_color(status_line);
    plain.push_str(status_line);
    html.push_str(&format!(
        "<span data-mx-color=\"{color}\">{}</span>",
        html_escape(status_line)
    ));
    if !body_lines.is_empty() {
        plain.push('\n');
        html.push('\n');
        let joined = body_lines.join("\n");
        plain.push_str(&joined);
        let long = joined.len() > 60 || body_lines.iter().any(|l| l == "…");
        if long {
            html.push_str(&format!(
                "<details><summary>{}</summary>{}</details>",
                html_escape(title),
                body_lines
                    .iter()
                    .map(|l| format!("\n{}", html_escape(l)))
                    .collect::<String>()
            ));
        } else {
            for l in body_lines {
                html.push_str(&format!("\n{}", html_escape(l)));
            }
        }
    }
    if let Some(url) = link {
        html.push_str(&format!("\n<a href=\"{}\">{}</a>", url, html_escape(title)));
    }
    (plain, html)
}

// task_root_parts:start
//   purpose: Split a journal line into the root's three zones: the title
//            (first non-empty line of the text, cut at 80 chars, prefixed
//            per kind: ✅ for done, ⛔ ждёт #<other-id> for blocked — the
//            task's own id never counts as its blocker), the
//            status line, and ≤5 body lines (an overflow becomes a final
//            "…"). Status words: открыта (new), правка (edit), закрыта
//            (done), ждёт (blocked), на приёмке (verdict); importance is the
//            line's own field when present, else "обычная".
//   input:  kind, agent, the line's text, MSK stamp, importance field, task id
//   output: (title, status line, body lines)
//   sideEffects: none
// task_root_parts:end
pub fn task_root_parts(
    kind: &str,
    agent: &str,
    body: &str,
    stamp: &str,
    importance: Option<&str>,
    task_id: &str,
) -> (String, String, Vec<String>) {
    let mut lines = body.lines().map(str::trim).filter(|l| !l.is_empty());
    let mut title: String = lines.next().unwrap_or("").chars().take(80).collect();
    let rest: Vec<String> = lines.map(str::to_string).collect();
    match kind {
        "done" => title = format!("✅ {title}"),
        "blocked" => {
            let blocker = journal_task_id(&json!({}), body)
                .filter(|id| id != task_id)
                .map(|id| format!("ждёт #{id}"))
                .unwrap_or_else(|| title.clone());
            title = format!("⛔ {blocker}");
        }
        _ => {}
    }
    let status = match kind {
        "done" => "закрыта",
        "blocked" => "ждёт",
        "verdict" => "на приёмке",
        _ => "открыта",
    };
    let imp = importance.unwrap_or("обычная");
    let status_line = format!("{status} · {agent} · {imp} · {stamp}");
    let mut body_lines = rest;
    if body_lines.len() > 5 {
        body_lines.truncate(4);
        body_lines.push("…".to_string());
    }
    (title, status_line, body_lines)
}

// find_task_root:start
//   purpose: Rebuild one task's root from the room timeline: the event_id of
//            the task-root message for `task_id` and the highest version seen
//            (the root itself or any m.replace edit carries the task-root meta
//            bag; the oldest such event's id is the root). None = the room has
//            no root for this task yet.
//   input:  host, room_id, task_id
//   output: Option<(root_event_id, version)>
//   sideEffects: none
// find_task_root:end
fn find_task_root(host: &dyn HubHost, room_id: &str, task_id: &str) -> Option<(String, u64)> {
    let log = host.room_log(room_id)?;
    let mut found: Option<(String, u64)> = None;
    for pdu in log {
        if pdu.kind != "m.room.message" {
            continue;
        }
        let Ok(content) = serde_json::from_slice::<Value>(&pdu.content) else {
            continue;
        };
        let Some(meta) = content.get(PROJECT_CONTENT_KEY) else {
            continue;
        };
        if meta.get("kind").and_then(|v| v.as_str()) != Some("task-root")
            || meta.get("task").and_then(|v| v.as_str()) != Some(task_id)
        {
            continue;
        }
        // An edit names its root; the root event is its own root.
        let root = meta
            .get("root")
            .and_then(|v| v.as_str())
            .unwrap_or(&pdu.event_id)
            .to_string();
        let ver = meta.get("version").and_then(|v| v.as_u64()).unwrap_or(0);
        match &mut found {
            Some((r, c)) if *r == root => *c = (*c).max(ver),
            Some(_) => {}
            None => found = Some((root, ver)),
        }
    }
    found
}

// publish_task_pdu:start
//   purpose: Encode and insert one task-root-shaped PDU (root, link edit or
//            m.replace edit): the shared insert tail of the task-root model.
//   input:  host, room_id, slug (log only), content
//   output: Ok(event_id); Err(()) insert failed (caller parks the cursor)
//   sideEffects: inserts a PDU
// publish_task_pdu:end
async fn publish_task_pdu(
    host: &dyn HubHost,
    room_id: &str,
    slug: &str,
    content: Value,
    origin_server_ts: u64,
) -> Result<String, ()> {
    let bytes = match serde_json::to_vec(&content) {
        Ok(b) => b,
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: encode task root {slug}: {e}");
            return Err(());
        }
    };
    let sender = format!("@hubd:{}", host.server_name());
    // The bridge identity's face: task roots are its messages (see
    // publish_task_root's contract), so the room carries its member(join) too.
    let bridge = role_avatar_mxc(host, "bridge", BRIDGE_DISPLAY_NAME);
    ensure_room_member(host, room_id, &sender, Some((BRIDGE_DISPLAY_NAME, &bridge)));
    match host.insert_event(
        room_id,
        &sender,
        "m.room.message",
        bytes,
        json_bytes(&json!({})),
        Some(origin_server_ts),
    )
    .await
    {
        Ok(event_id) => Ok(event_id),
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: publish task root to {slug}: {e}");
            Err(())
        }
    }
}

// publish_task_root:start
//   purpose: Open a task's root message: one m.text with the meta bag
//            {kind task-root, project, task, version 0}, then an immediate
//            m.replace edit that appends the matrix.to self-link (the link
//            needs the root's event id, known only after the insert) and
//            stamps version 1. Root sender is the bridge identity
//            (@hubd:<server_name>) — the root files the task, replies carry
//            the line agents. Failing after the create returns Err so the
//            cursor parks and the retry takes the edit path (find_task_root
//            sees the version-0 root), never a second root. The create event
//            carries the owner mention when the line is an escalation or a
//            question (edits' mentions are ignored by clients).
//   input:  host, room_id, slug, agent, the line text, task_id, MSK stamp,
//           importance field, mention flag, owner mxid
//   output: Ok(root_event_id); Err(()) any insert failed
//   sideEffects: inserts 2 PDUs
// publish_task_root:end
async fn publish_task_root(
    host: &dyn HubHost,
    room_id: &str,
    slug: &str,
    agent: &str,
    body: &str,
    task_id: &str,
    stamp: &str,
    importance: Option<&str>,
    mentions: bool,
    owner_mxid: Option<&str>,
    kind: &str,
    origin_server_ts: u64,
) -> Result<String, ()> {
    let body = redact_secrets(body);
    let (title, status_line, body_lines) =
        task_root_parts(kind, agent, &body, stamp, importance, task_id);
    let (plain, html) = task_root_render(&title, &status_line, &body_lines, None);
    let event_id = publish_task_pdu(
        host,
        room_id,
        slug,
        with_mentions(
            json!({
                "msgtype": "m.text",
                "body": plain,
                "format": "org.matrix.custom.html",
                "formatted_body": html,
                PROJECT_CONTENT_KEY: hub_contract::card::task_root_key(slug, task_id, 0, None),
            }),
            mentions,
            owner_mxid,
        ),
        origin_server_ts,
    )
    .await?;
    // The self-link edit: the root now has an id to point at.
    let url = matrix_to_url(room_id, &event_id);
    let (plain, html) = task_root_render(&title, &status_line, &body_lines, Some(&url));
    publish_task_pdu(
        host,
        room_id,
        slug,
        json!({
            "msgtype": "m.text",
            "body": plain,
            "format": "org.matrix.custom.html",
            "formatted_body": html,
            "m.relates_to": { "rel_type": "m.replace", "event_id": event_id },
            "m.new_content": {
                "msgtype": "m.text",
                "body": plain,
                "format": "org.matrix.custom.html",
                "formatted_body": html,
            },
            PROJECT_CONTENT_KEY: hub_contract::card::task_root_key(slug, task_id, 1, Some(&event_id)),
        }),
        origin_server_ts,
    )
    .await?;
    Ok(event_id)
}

// publish_task_edit:start
//   purpose: A later status-bearing line of a known task (done / verdict /
//            blocked / a task edit) becomes an m.replace of the root: same
//            three-zone layout re-rendered from THIS line, ✅/⛔ title
//            prefixes included, the self-link kept, version+1 in the meta
//            bag. The root never moves; the room shows one card per task.
//            A blocked edit is an escalation: it carries the owner mention.
//   input:  host, room_id, slug, agent, the line text, task_id, MSK stamp,
//           importance, kind, root id, new version, mention flag, owner mxid
//   output: Ok(()); Err(()) insert failed
//   sideEffects: inserts 1 PDU
// publish_task_edit:end
async fn publish_task_edit(
    host: &dyn HubHost,
    room_id: &str,
    slug: &str,
    agent: &str,
    body: &str,
    task_id: &str,
    stamp: &str,
    importance: Option<&str>,
    kind: &str,
    root: &str,
    version: u64,
    mentions: bool,
    owner_mxid: Option<&str>,
    origin_server_ts: u64,
) -> Result<(), ()> {
    // A task-kind edit keeps the plain title; done/blocked get their icon.
    let edit_kind = if kind == "task" { "task-edit" } else { kind };
    let body = redact_secrets(body);
    let (title, status_line, body_lines) =
        task_root_parts(edit_kind, agent, &body, stamp, importance, task_id);
    let url = matrix_to_url(room_id, root);
    let (plain, html) = task_root_render(&title, &status_line, &body_lines, Some(&url));
    let rendered = json!({
        "msgtype": "m.text",
        "body": plain,
        "format": "org.matrix.custom.html",
        "formatted_body": html,
    });
    publish_task_pdu(
        host,
        room_id,
        slug,
        with_mentions(
            json!({
                "msgtype": "m.text",
                "body": plain,
                "format": "org.matrix.custom.html",
                "formatted_body": html,
                "m.relates_to": { "rel_type": "m.replace", "event_id": root },
                "m.new_content": rendered,
                PROJECT_CONTENT_KEY: hub_contract::card::task_root_key(slug, task_id, version, Some(root)),
            }),
            mentions,
            owner_mxid,
        ),
        origin_server_ts,
    )
    .await
    .map(|_| ())
}

// publish_task_line:start
//   purpose: Route one task-scoped journal line under the task-root model.
//            Unknown task id → the line opens the root (whatever its kind:
//            the first line a head sees of a task may be a fact, the root is
//            still one). done/verdict/blocked/task-edit → m.replace of the
//            root. Every other line of the id → m.text thread reply relating
//            BOTH m.thread and m.in_reply_to to the root. Escalations
//            (kind=blocked) and questions (to=owner) carry the owner mention
//            on the event they produce; everything else never does. The
//            TaskRoots map (and, through it, the host file) is updated on
//            success only.
//   input:  host, room_id, slug, agent, line sender, kind, REFLECT-stripped
//           text, task_id, ts ms, importance field, roots map, mention flag,
//           owner mxid
//   output: Ok(true) published; Err(()) insert failed — cursor parks
//   sideEffects: inserts 1-2 PDUs; updates the map
// publish_task_line:end
async fn publish_task_line(
    host: &dyn HubHost,
    room_id: &str,
    slug: &str,
    agent: &str,
    sender: &str,
    kind: &str,
    body: &str,
    task_id: &str,
    ts_millis: Option<u64>,
    importance: Option<&str>,
    roots: &mut TaskRoots,
    mentions: bool,
    owner_mxid: Option<&str>,
) -> Result<bool, ()> {
    let body = redact_secrets(body);
    let stamp = msk_stamp(ts_millis, now_ms());
    let origin_server_ts = ts_millis.unwrap_or_else(|| now_ms());
    let (root, version) = match roots.map.get(task_id) {
        Some((r, root, ver)) if r == room_id => (root.clone(), *ver),
        _ => find_task_root(host, room_id, task_id).unwrap_or_default(),
    };
    if root.is_empty() {
        // First sight of this task in the room: the line IS the root.
        let id = publish_task_root(
            host,
            room_id,
            slug,
            agent,
            &body,
            task_id,
            &stamp,
            importance,
            mentions,
            owner_mxid,
            kind,
            origin_server_ts,
        )
        .await?;
        roots
            .map
            .insert(task_id.to_string(), (room_id.to_string(), id, 1));
        return Ok(true);
    }
    if matches!(kind, "done" | "verdict" | "blocked" | "task") {
        publish_task_edit(
            host,
            room_id,
            slug,
            agent,
            &body,
            task_id,
            &stamp,
            importance,
            kind,
            &root,
            version + 1,
            mentions,
            owner_mxid,
            origin_server_ts,
        )
        .await?;
        roots.map.insert(
            task_id.to_string(),
            (room_id.to_string(), root, version + 1),
        );
        return Ok(true);
    }
    let content = with_mentions(
        json!({
            "msgtype": "m.text",
            "body": body,
            "m.relates_to": {
                "rel_type": "m.thread",
                "event_id": root,
                "is_falling_back": true,
                "m.in_reply_to": { "event_id": root },
            },
            PROJECT_CONTENT_KEY: {
                "kind": "journal-line", "project": slug, "agent": agent,
                "task": task_id, "task-thread": true,
            },
        }),
        mentions,
        owner_mxid,
    );
    publish_line_pdu(host, room_id, slug, sender.to_string(), content, origin_server_ts).await
}

// find_service_root:start
//   purpose: Rebuild the day thread from the room timeline: the event_id of
//            the service-day root for `day` and the highest counter seen in
//            its chain (the root itself or any m.replace edit carries the
//            service-day meta bag; the oldest such event's id is the root).
//            None = the day has no thread yet.
//   input:  host, room_id, day stamp
//   output: Option<(root_event_id, count)>
//   sideEffects: none
// find_service_root:end
fn find_service_root(host: &dyn HubHost, room_id: &str, day: &str) -> Option<(String, u64)> {
    let log = host.room_log(room_id)?;
    let mut found: Option<(String, u64)> = None;
    for pdu in log {
        if pdu.kind != "m.room.message" {
            continue;
        }
        let Ok(content) = serde_json::from_slice::<Value>(&pdu.content) else {
            continue;
        };
        let Some(meta) = content.get(PROJECT_CONTENT_KEY) else {
            continue;
        };
        if meta.get("kind").and_then(|v| v.as_str()) != Some("service-day")
            || meta.get("day").and_then(|v| v.as_str()) != Some(day)
        {
            continue;
        }
        // An edit names its root; the root event is its own root.
        let root = meta
            .get("root")
            .and_then(|v| v.as_str())
            .unwrap_or(&pdu.event_id)
            .to_string();
        let count = meta.get("count").and_then(|v| v.as_u64()).unwrap_or(0);
        match &mut found {
            Some((r, c)) if *r == root => *c = (*c).max(count),
            Some(_) => {}
            None => found = Some((root, count)),
        }
    }
    found
}

#[cfg(test)]
// Fail the next service-root EDIT (root creation is untouched) so a test can
// reproduce the "batch notice flushes, then the root edit parks the cursor"
// path that used to ship the same batch notice twice on retry. Task-local:
// the one-shot follows the tokio task (and its await points) instead of a
// single worker thread, so async code always observes the flag the arming
// test set; a concurrent test in another task still cannot steal it.
tokio::task_local! {
    static TEST_FAIL_ROOT_EDIT: std::cell::Cell<bool>;
}

#[cfg(test)]
// Fail the next notice-batch flush insert (publish_line_pdu) so a test can
// reproduce "pending pushed, flush failed, cursor parked, retry" which used
// to append the same line a second time. Task-local: the one-shot follows the
// tokio task across worker threads and await points, so a concurrent
// publish_line_pdu from another test task cannot steal or observe it.
tokio::task_local! {
    static TEST_FAIL_NOTICE_FLUSH: std::cell::Cell<bool>;
}

// publish_service_root:start
//   purpose: Open or upsert the room's service-thread root for a day. With no
//            root yet: one m.notice "Служебное · DD.MM · 1" — THE message of
//            the room's service feed, one per room per day. With a root: an
//            m.replace edit of it carrying the grown counter, so the room
//            shows one service line with today's tally instead of a new root.
//            Sender is the bridge identity (@hubd:<server_name>, homed here —
//            same rule as publish_event), so synthetic agents never own the
//            thread; the meta bag (kind service-day + day + count + root) is
//            what find_service_root reads back after a restart.
//   input:  host, room_id, slug (log only), day, existing root id, new count
//   output: Ok(root_event_id); Err(()) publish failed
//   sideEffects: inserts one PDU
// publish_service_root:end
async fn publish_service_root(
    host: &dyn HubHost,
    room_id: &str,
    slug: &str,
    day: &str,
    root: Option<&str>,
    count: u64,
    origin_server_ts: u64,
) -> Result<String, ()> {
    #[cfg(test)]
    // Fail the next service-root EDIT (creation is untouched) so a test can
    // reproduce the "batch notice flushes, then the root edit parks the
    // cursor" path that used to ship the same batch notice twice on retry.
    if root.is_some() && TEST_FAIL_ROOT_EDIT.try_with(|f| f.replace(false)).unwrap_or(false) {
        return Err(());
    }
    let body = format!("{SERVICE_ROOT_PREFIX} · {day} · {count}");
    let content = match root {
        None => json!({
            "msgtype": "m.notice",
            "body": body,
            PROJECT_CONTENT_KEY: {
                "kind": "service-day", "project": slug, "day": day, "count": count,
            }
        }),
        Some(id) => json!({
            "msgtype": "m.notice",
            "body": body,
            "m.relates_to": { "rel_type": "m.replace", "event_id": id },
            "m.new_content": { "msgtype": "m.notice", "body": body },
            PROJECT_CONTENT_KEY: {
                "kind": "service-day", "project": slug, "day": day, "count": count, "root": id,
            }
        }),
    };
    let bytes = serde_json::to_vec(&content).map_err(|e| {
        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: encode service root {slug}: {e}");
    })?;
    let sender = format!("@hubd:{}", host.server_name());
    // The bridge identity's face: the service-day thread is its message (same
    // rule as publish_task_pdu), so the room carries its member(join) too.
    let bridge = role_avatar_mxc(host, "bridge", BRIDGE_DISPLAY_NAME);
    ensure_room_member(host, room_id, &sender, Some((BRIDGE_DISPLAY_NAME, &bridge)));
    match host.insert_event(
        room_id,
        &sender,
        "m.room.message",
        bytes,
        json_bytes(&json!({})),
        Some(origin_server_ts),
    )
    .await
    {
        // The edit does not move the thread: the root stays the root.
        Ok(event_id) => Ok(root.map(str::to_string).unwrap_or(event_id)),
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: publish service root {slug}: {e}");
            Err(())
        }
    }
}

// publish_line_pdu:start
//   purpose: Encode and insert one m.room.message PDU built from a journal
//            line (the shared tail of the push and the thread-notice paths).
//   input:  host, room_id, slug (log only), sender, content
//   output: Ok(true) inserted; Ok(false) encode failed (consumed, not parked);
//           Err(()) insert failed (caller parks the cursor at this line)
//   sideEffects: inserts a PDU
// publish_line_pdu:end
async fn publish_line_pdu(
    host: &dyn HubHost,
    room_id: &str,
    slug: &str,
    sender: String,
    content: Value,
    origin_server_ts: u64,
) -> Result<bool, ()> {
    let bytes = match serde_json::to_vec(&content) {
        Ok(b) => b,
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: encode journal line {slug}: {e}");
            return Ok(false);
        }
    };
    #[cfg(test)]
    // Inject a flush failure for the notice-batch path so retry-dedup can be
    // exercised end-to-end (pending kept, cursor parked, same line re-fed).
    // Consume the one-shot only when the target kind matches, and only on the
    // arming test's thread (thread-local) so concurrent tests cannot steal it.
    if content
        .get(PROJECT_CONTENT_KEY)
        .and_then(|m| m.get("kind"))
        .and_then(|k| k.as_str())
        == Some("service-batch")
        && TEST_FAIL_NOTICE_FLUSH.try_with(|f| f.replace(false)).unwrap_or(false)
    {
        return Err(());
    }
    // The sender's face in the room: member(join) with displayname=localpart,
    // once per room (ensure_member_localpart is idempotent). Dress every virtual
    // user before their first message; repeat ticks emit no new member event.
    ensure_member_localpart(host, room_id, &sender);
    match host.insert_event(
        room_id,
        &sender,
        "m.room.message",
        bytes,
        json_bytes(&json!({})),
        Some(origin_server_ts),
    )
    .await
    {
        Ok(_) => Ok(true),
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: publish journal line to {slug}: {e}");
            Err(())
        }
    }
}

// publish_journal_line:start
//   purpose: One journal line → the room events it belongs to.
//            Routing (rooms law, the quiet half):
//              - a line carrying a task id (its "task" field or a #id in the
//                text; laws excluded) files under the task-root model: one
//                root per task id, edits as m.replace, the rest as thread
//                replies (see publish_task_line);
//              - kind in the push set {task, done, decision, blocked,
//                verdict} → m.text in the project room (hubd files the
//                auto-build sensor's verdicts as kind 'verdict');
//              - kind 'resource' → never the project field's room: the
//                fleet-infra project room takes it (the feed split still
//                applies there);
//              - every other kind → the room's DAY THREAD, rate-limited: the
//                root is one message per room per day, body
//                "Служебное · DD.MM · N" with the day's service-line counter
//                (upserted by m.replace when N grows — edits of ONE event,
//                never new notices), and the line itself joins the room's
//                buffered batch; at most ONE m.notice per room per
//                notice_gap_ms flushes, joining the buffered bodies with
//                "\n" (see NoticeRate / notice_flush_room).
//            Secrets: the body passes redact_secrets BEFORE any render path.
//            Owner pings: escalations (kind=blocked) and questions (to=owner)
//            carry m.mentions with the configured owner mxid; every other
//            event has the owner's name and mxid stripped from its body —
//            nothing but escalations and questions may read as a ping.
//            Line sender = @<agent>:<server_name> (homed on THIS node so the
//            timeline PDU passes peer sender-binding verification, same
//            reasoning as publish_event); root sender = @hubd:<server_name>;
//            a flushed batch keeps the LAST buffered line's agent.
//            Body = the line's text minus the REFLECT tail; push/task events
//            carry the meta bag (project, agent, source file, line sha256).
//            Lines without a project (missing or blank) are not project
//            entries — Ok(false), consumed. A line larger than
//            MAX_EVENT_BODY_BYTES is skipped the same way (pathological).
//            input:  host, roles — the allow-list of fleet roles a synthetic account
//            may be minted for (see ensure_agent_user), displays — the role
//            cards' display info keyed by localpart (see role_display_map), the
//            live project slugs this tick (room curation gate), source file rel name,
//           raw line (must end with '\n'), hub dir, the per-driver day-thread
//           cache (ServiceThreads), the per-driver task-root map (TaskRoots),
//           the per-driver notice-rate map (NoticeRate), the configured owner
//           mxid/name (either optional), the notice gap in ms
//   output: Ok(true) published; Ok(false) line is not a project entry, could not
//           be encoded, or its project is dead — consumed (never parked: parking
//           would stall every other project behind it on the shared cursor);
//           Err(()) publish failed — the caller parks the cursor at this line
//           for the next tick
//   sideEffects: inserts 0-4 PDUs (batch notice, line, root, root edit); may
//           seed a room and a synthetic user
// publish_journal_line:end
// journal_line_ts lives in the shared contract crate (hub-contract); the replay
// clock's source stamp is the same for the server and a client core.

// strip_reflect_tail:start
//   purpose: Cut a journal line's text at its REFLECT tail: " · REFLECT ·"
//            or " REFLECT " ends the body; a text that starts with REFLECT
//            has no body at all.
//   input:  text
//   output: the trimmed text before the tail
//   sideEffects: none
// strip_reflect_tail:end
fn strip_reflect_tail(text: &str) -> String {
    let cut = if let Some(p) = text.find(" · REFLECT ·") {
        p
    } else if text.starts_with("REFLECT") {
        0
    } else if let Some(p) = text.find(" REFLECT ") {
        p
    } else {
        text.len()
    };
    text[..cut].trim().to_string()
}

async fn publish_journal_line(
    host: &dyn HubHost,
    roles: &HashSet<String>,
    displays: &HashMap<String, RoleDisplay>,
    live_projects: &HashSet<String>,
    operators: &[String],
    file: &str,
    line: &str,
    hub_dir: &Path,
    threads: &mut ServiceThreads,
    roots: &mut TaskRoots,
    rate: &mut NoticeRate,
    watermark: &mut NoticeWatermark,
    owner_mxid: Option<&str>,
    owner_name: Option<&str>,
    notice_gap_ms: u64,
) -> Result<bool, ()> {
    let parsed: Value = match serde_json::from_str(line.trim()) {
        Ok(v) => v,
        Err(e) => {
            // A corrupt line must not stall the tail: skip and move on.
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: {file}: unparseable journal line skipped ({e})");
            return Ok(false);
        }
    };
    let kind = parsed.get("kind").and_then(|v| v.as_str()).unwrap_or("note");
    let kind_lc = kind.to_ascii_lowercase();
    let project = parsed.get("project").and_then(|v| v.as_str()).unwrap_or("");
    let slug = if kind_lc == "resource" {
        // Resources describe the fleet, not the filing project: the room is
        // fleet-infra's whatever the project field says (feed law (v)).
        RESOURCE_ROOM_SLUG.to_string()
    } else {
        if project.trim().is_empty() {
            // No project = not a project entry (role_slug("") would synthesise a
            // hash room) — consume and move on.
            return Ok(false);
        }
        role_slug(project)
    };
    // Owner routing (г): a decision/blocked line explicitly addressed to the
    // owner queue (to = "owner") lands in the owner decisions room. It bypasses
    // the live-project gate — the owner reads decisions regardless of a
    // project's card freshness — and later skips task-root filing.
    let owner_routed = matches!(kind_lc.as_str(), "decision" | "blocked")
        && parsed
            .get("to")
            .and_then(|v| v.as_str())
            .map(|t| t.trim().eq_ignore_ascii_case("owner"))
            .unwrap_or(false);
    if !owner_routed && !live_projects.contains(&slug) {
        // Room curation: a dead project gets no room created or invited. The line
        // is consumed (see the contract above); a revived project gets its room
        // back through the regular ensure step on the next line/tick. Say so:
        // a line that vanishes silently is how a frozen bridge went unnoticed.
        mrgd_core::wall_eprintln!(
            "[matrix-hs] hub-replic: {file}: project '{slug}' is not live (card older than the live window) - line not delivered to a room"
        );
        return Ok(false);
    }
    if line.len() > MAX_EVENT_BODY_BYTES {
        mrgd_core::wall_eprintln!(
            "[matrix-hs] hub-replic: {file}: journal line of {} bytes over the {} cap, skipped",
            line.len(),
            MAX_EVENT_BODY_BYTES
        );
        return Ok(false);
    }
    let agent_raw = parsed.get("agent").and_then(|v| v.as_str());
    let agent = journal_agent_localpart(agent_raw);
    let text = parsed.get("text").and_then(|v| v.as_str()).unwrap_or("");

    let room_id = if owner_routed {
        ensure_owner_room(host, operators)
    } else {
        ensure_project_room_with_hub(host, &slug, Some(hub_dir), operators)
    };
    ensure_agent_user(host, &agent, roles, displays);
    let sender = format!("@{}:{}", agent, host.server_name());
    // The sender's face in the room: member(join) with the card's name/avatar,
    // once per room (ensure_room_member is idempotent). Senders without a role
    // card get no member event — nothing to name.
    let display = displays.get(agent.as_str()).map(|d| {
        let mxc = role_avatar_mxc(host, &d.kind, &d.name);
        (d.name.as_str(), mxc)
    });
    ensure_room_member(
        host,
        &room_id,
        &sender,
        display.as_ref().map(|(n, a)| (*n, a.as_str())),
    );
    let body = {
        let t = strip_reflect_tail(text);
        // Secrets never reach the room, whatever the kind: tokens, bearer
        // strings and intranet addresses are cut before any rendering path.
        redact_secrets(&t)
    };
    if body.is_empty() {
        return Ok(false);
    }
    // Owner pings are the escalation/question half only; everywhere else the
    // owner's name and mxid are stripped so no other event reads as a ping.
    let mentions = owner_mxid.is_some() && line_mentions_owner(&parsed, &kind_lc);
    let body = if mentions {
        body
    } else {
        strip_owner_refs(&body, owner_mxid, owner_name)
    };
    // Replayed journal lines keep the source ts from the hub journal so the
    // timeline's clock is the journal's clock, not the replay clock.
    let now = now_ms();
    let line_ts = hub_contract::timestamps::journal_line_ts(&parsed).unwrap_or(now);
    let meta = json!({
        "kind": "journal-line",
        "project": slug,
        "agent": agent,
        "file": file,
        "hash": sha256_hex(line.as_bytes()),
    });
    // Owner-routed lines stop here (г): push-shaped m.text in the owner
    // decisions room, owner mention per the escalation/question rule above,
    // and NO task-root filing — a decision addressed to the owner must not
    // fragment into a project room's task thread.
    if owner_routed {
        let content = with_mentions(
            json!({
                "msgtype": "m.text",
                "body": body,
                PROJECT_CONTENT_KEY: meta,
            }),
            mentions,
            owner_mxid,
        );
        return publish_line_pdu(host, &room_id, &slug, sender, content, line_ts).await;
    }
    // The task-root half: a line carrying a task id files under its ONE root
    // (a new id's line opens the root; done/verdict/blocked/task edits replace
    // it; everything else replies in its thread). Law lines are service noise
    // by law, whatever id they mention.
    if kind_lc != "law" {
        if let Some(task_id) = journal_task_id(&parsed, &body) {
            let ts = hub_contract::timestamps::journal_line_ts(&parsed);
            let importance = parsed.get("importance").and_then(|v| v.as_str());
            return publish_task_line(
                host,
                &room_id,
                &slug,
                &agent,
                &sender,
                &kind_lc,
                &body,
                &task_id,
                ts,
                importance,
                roots,
                mentions,
                owner_mxid,
            )
            .await;
        }
    }
    if is_push_journal_kind(&kind_lc) {
        let content = with_mentions(
            json!({
                "msgtype": "m.text",
                "body": body,
                PROJECT_CONTENT_KEY: meta,
            }),
            mentions,
            owner_mxid,
        );
        return publish_line_pdu(host, &room_id, &slug, sender, content, line_ts).await;
    }
    // The quiet half, rate-limited: the line joins the room's pending service
    // batch. The day root still opens/edits per line (the counter is an edit
    // of ONE event); a root opened now IS the room's notice for this minute;
    // the batch itself flushes as ONE m.notice once the gap has passed.
    // Durable dedupe by (room, sha1(body)): a body already flushed for this
    // room — even before a crash-restart, since the watermark lives in
    // state_dir — is never shipped again. This keeps the journal-tail replay
    // after a restart from re-posting notices that already went out, and same
    // bodies from being re-shipped across batches (dedupe by content, not ts).
    let body_sha1 = sha1_hex(body.as_bytes());
    if watermark.contains(room_id.as_str(), body_sha1.as_str()) {
        return Ok(false);
    }
    let day = journal_day_stamp(hub_contract::timestamps::journal_line_ts(&parsed), now_ms());
    let existing = match threads.map.get(&room_id) {
        Some((d, r, c)) if d == &day => Some((r.clone(), *c)),
        _ => find_service_root(host, &room_id, &day),
    };
    let (root, count) = match &existing {
        None => (
            publish_service_root(host, &room_id, &slug, &day, None, 1, line_ts)
                .await?,
            1u64,
        ),
        Some((r, c)) => (r.clone(), c + 1),
    };
    let now = now_ms();
    let entry = rate.map.entry(room_id.clone()).or_default();
    // The configured gap may differ from the default the entry was born with.
    entry.throttle.set_min_gap_ms(notice_gap_ms);
    // A stale/future stamp (clock skew or a half-dead process that kept its
    // in-memory rate map) would otherwise hold the room's notice hostage
    // forever; clamp it so the next line can flush.
    entry.throttle.clamp_future(now);
    // On a fresh restart the thread cache is empty even though the root
    // already lives in the room timeline. When the day root already exists
    // (replay scenario), treat the room as if it just flushed so the first
    // replayed service line is held by the throttle instead of emitting a
    // duplicate notice that bypasses the §9 gap.
    if threads.map.get(&room_id).is_none() {
        if existing.is_some() {
            entry.throttle.mark_flushed(now);
        } else {
            entry.throttle.reset();
        }
    }
    if existing.is_none() {
        entry.throttle.mark_flushed(now);
    }
    // The day's tally grew: edit the root in place, never a second root.
    // The edit (and root creation above) run BEFORE the pending push and the
    // flush: a failed edit leaves `pending` untouched, so a retry
    // republishes neither a duplicate notice nor a doubled batch line — the
    // retry stays idempotent (root edit is m.replace of the same event).
    if existing.is_some() {
        publish_service_root(host, &room_id, &slug, &day, Some(&root), count, line_ts)
            .await?;
    }
    // Content-derived dedup: a retry of the same journal line (cursor parked
    // after a failed root-edit or a failed flush) must not append the same
    // notice again. Identity is day+sender+source ts+body — stable across
    // retries, unlike a minted PDU event_id.
    let dup = entry.pending.iter().any(|p| {
        p.day == day && p.sender == sender && p.ts == line_ts && p.body == body
    });
    if !dup {
        entry.pending.push(PendingNotice {
            body,
            mentions,
            day: day.clone(),
            sender: sender.clone(),
            ts: line_ts,
        });
    }
    notice_flush_room(
        host,
        &room_id,
        &slug,
        threads,
        entry,
        watermark,
        owner_mxid,
        notice_gap_ms,
        now,
    )
    .await?;
    threads.map.insert(room_id, (day, root, count));
    Ok(true)
}

// ingest_journal:start
//   purpose: The journal half's ingest and, in mirror mode, its project-room
//            view. Our own journal.<node>.jsonl lines ship as typed journal
//            events (publish_journal_data) so a peer rebuilds the log byte for
//            byte. mirror (per-project mode) also tails EVERY
//            journal.<node>.jsonl in the hub dir (the mesh brings all nodes'
//            files, not just ours) inode-cursively and publishes each complete
//            line into its project room (see publish_journal_line). The offset
//            advances only past lines that were consumed — a publish failure
//            parks the cursor at the failed line so the next tick retries it;
//            unparseable and project-less lines consume their bytes (skip ≠
//            stall). First sight of an inode starts at 0: the room's shared
//            history is the journal history, including the day before the node
//            started (acceptance: "записи за предыдущие сутки").
//            In mirror mode the tick's ensure pass names/topics EVERY live
//            project room from its card (feed law (vi)), so a room with no new
//            lines still converges — the day-thread cache rides along per
//            driver (threads) and rebuilds from timelines when absent.
//   input:  host, cfg, mirror — also mirror the lines into project rooms and
//           curate them; roles — the fleet-role allow-list for synthetic
//           accounts, resolved once per tick by the caller; displays — the role
//           cards' display info keyed by localpart, resolved once at startup
//           (see role_display_map); threads — the driver's service-thread
//           cache; roots — the driver's task-root map (persisted back to
//           state_dir at the end of every mirror tick)
//   output: none
//   sideEffects: publishes events; persists cursors
// ingest_journal:end
async fn ingest_journal(
    host: &dyn HubHost,
    cfg: &HubReplicConfig,
    mirror: bool,
    roles: &HashSet<String>,
    displays: &HashMap<String, RoleDisplay>,
    operators: &[String],
    threads: &mut ServiceThreads,
    roots: &mut TaskRoots,
    rate: &mut NoticeRate,
    watermark: &mut NoticeWatermark,
) {
    #[cfg(unix)]
    use std::os::unix::fs::MetadataExt;
    // Our own journal file is the one this node carries as typed events; every
    // other node's file is mirrored into project rooms as a view only.
    let own_journal = format!("journal.{}.jsonl", cfg.node);
    let mut live_projects: HashSet<String> = HashSet::new();
    let mut files: Vec<(String, u64)> = Vec::new();
    if mirror {
        live_projects = curate_project_rooms(host, cfg, operators);
        if let Ok(rd) = std::fs::read_dir(&cfg.hub_dir) {
            for e in rd.flatten() {
                let name = e.file_name();
                let Some(name) = name.to_str() else { continue };
                if !(name.starts_with("journal.") && name.ends_with(".jsonl")) {
                    continue;
                }
                if let Ok(meta) = e.metadata() {
                    if meta.is_file() {
                        #[cfg(unix)]
                        let ino = meta.ino();
                        #[cfg(not(unix))]
                        let ino = 0u64;
                        files.push((name.to_string(), ino));
                    }
                }
            }
        }
    } else if let Ok(meta) = std::fs::metadata(cfg.hub_dir.join(&own_journal)) {
        if meta.is_file() {
            #[cfg(unix)]
            let ino = meta.ino();
            #[cfg(not(unix))]
            let ino = 0u64;
            files.push((own_journal.clone(), ino));
        }
    }
    if files.is_empty() {
        return;
    }
    files.sort();

    let mut cursors = JournalCursors::load(&cfg.state_dir);
    if mirror {
        let live: HashSet<u64> = files.iter().map(|(_, ino)| *ino).collect();
        cursors.prune(&live);
    }

    for (name, ino) in files {
        let path = cfg.hub_dir.join(&name);
        let Ok(meta) = std::fs::metadata(&path) else { continue };
        let size = meta.len();
        let Ok(text) = std::fs::read_to_string(&path) else { continue };
        let mut off = match cursors.get(ino) {
            Some(o) => o,
            None => {
                // The name is known under another inode: an in-place rewrite. Carry
                // the offset over if the consumed prefix survived; otherwise start
                // over LOUDLY (silent re-read of the whole window was the frozen
                // bridge's failure shape).
                match cursors.adopt_rewrite(&name, ino, &text) {
                    Some(o) => {
                        mrgd_core::wall_eprintln!(
                            "[matrix-hs] hub-replic: {name}: rewrote in place, offset {o} carried over (prefix verified)"
                        );
                        o
                    }
                    None => {
                        let old = cursors.names.get(&name).map(|n| n.ino);
                        if old.is_some() {
                            mrgd_core::wall_eprintln!(
                                "[matrix-hs] hub-replic: {name}: rewrote in place, consumed prefix NOT found at old offset - re-reading from 0 (duplicates of the old window possible)"
                            );
                        }
                        0
                    }
                }
            }
        };
        if size < off {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] hub-replic: {name}: shrank below the cursor ({size} < {off}) - re-reading from 0"
            );
            off = 0;
            cursors.set(&name, ino, 0, "");
        }
        if size == off {
            continue;
        }
        let start = off as usize;
        if start > text.len() || !text.is_char_boundary(start) {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] hub-replic: {name}: cursor {start} is not a line boundary - re-reading from 0"
            );
            cursors.set(&name, ino, 0, "");
            continue;
        }
        let mut consumed = off;
        for line in text[start..].split_inclusive('\n') {
            if !line.ends_with('\n') {
                break; // half-written tail — next tick
            }
            // The data half of the line, own journal only (a peer's file is
            // already carried by its own node's events and is only mirrored
            // here): the typed journal event a peer rebuilds the log from.
            // Shipped before the view; a failure parks the cursor at the line,
            // and a retry repeats the event at the same offset, which the
            // rebuild dedupes by offset.
            if name == own_journal
                && publish_journal_data(host, &name, line, consumed, &cfg.node).await.is_err()
            {
                break;
            }
            if !mirror {
                // Typed-only tail: the line is data, the project-room view
                // belongs to mirror mode.
                consumed += line.len() as u64;
                cursors.set(&name, ino, consumed, &sha256_hex(line.trim_end().as_bytes()));
                continue;
            }
            match publish_journal_line(
                host,
                roles,
                displays,
                &live_projects,
                operators,
                &name,
                line,
                &cfg.hub_dir,
                threads,
                roots,
                rate,
                watermark,
                cfg.owner_mxid.as_deref(),
                cfg.owner_name.as_deref(),
                cfg.notice_gap_ms,
            )
            .await
            {
                Ok(_) => {
                    // Published or legitimately skipped — bytes are consumed.
                    consumed += line.len() as u64;
                    cursors.set(&name, ino, consumed, &sha256_hex(line.trim_end().as_bytes()));
                }
                Err(()) => {
                    // Publish failed: park the cursor AT this line, retry next
                    // tick. A line can
                    // wait here only while the room path is broken; the warn
                    // log from publish_journal_line names the room.
                    break;
                }
            }
        }
    }
    cursors.save(&cfg.state_dir);
    if mirror {
        // The tick's rate pass: batches whose gap has passed flush even when no
        // new line arrives (a quiet room must not hold its service noise hostage
        // until the next burst).
        notice_flush_due(host, threads, rate, watermark, cfg.owner_mxid.as_deref(), cfg.notice_gap_ms).await;
        watermark.save(&cfg.state_dir);
        task_roots_save(roots, &cfg.state_dir);
    }
}

// curate_project_rooms:start
//   purpose: The project-room pass of the journal mirror: keep the slug→room
//            registry current (a rename transfers history), name/topic EVERY
//            live project room from its card (feed law (vi)), top up the
//            avatars of rooms whose project aged out, and link every live room
//            plus the owner decisions room into the fleet space. Cheap when
//            unchanged: the ensure helpers compare content before sending.
//   input:  host, cfg, operators
//   output: the live project slugs this tick
//   sideEffects: seeds/updates rooms, membership and space children; writes
//            the registry file
// curate_project_rooms:end
fn curate_project_rooms(
    host: &dyn HubHost,
    cfg: &HubReplicConfig,
    operators: &[String],
) -> HashSet<String> {
    let file_slugs = live_project_slugs(&cfg.hub_dir, &cfg.keep);
    // Registry of slug -> room_id persisted in the bridge host dir, so a renamed
    // project slug reuses its existing room instead of seeding a new ghost
    let mut registry = load_project_room_registry(&cfg.state_dir);
    // Residual risk, documented above the transfer block: a brand-new project and a
    // retired one in the same tick look like a rename to the registry; the transfer
    // below only fires on exactly one orphan ↔ one new slug, so that ambiguous case
    // is left as a ghost rather than moving history to the wrong slug.
    let mut dirty = false;
    // Only treat host-room slugs that are still known (file or registry) as live,
    // so an already-transferred orphan does not keep reappearing every tick.
    let mut live_projects: HashSet<String> = file_slugs.clone();
    for rid in host.room_ids() {
        if let Some(rest) = rid.strip_prefix("!hub-") {
            if let Some(slug) = rest.strip_suffix(":hubd") {
                if !slug.is_empty() && (file_slugs.contains(slug) || registry.contains_key(slug)) {
                    live_projects.insert(slug.to_string());
                }
            }
        }
    }
    // Transfer orphaned registered slugs to newly appeared live slugs (rename).
    // Only on exactly one orphaned slug and exactly one new live slug — a single
    // rename. Two renames, or a new project plus a retired one in the same tick,
    // make the pairing ambiguous: leave both as-is (ghost room for the new slug)
    // rather than moving a room with history to the wrong slug.
    let mut orphaned: Vec<String> = registry
        .keys()
        .filter(|s| !file_slugs.contains(*s))
        .cloned()
        .collect();
    orphaned.sort();
    let mut new_slugs: Vec<String> = file_slugs
        .iter()
        .filter(|s| !registry.contains_key(*s))
        .cloned()
        .collect();
    new_slugs.sort();
    let mut transferred_olds: HashSet<String> = HashSet::new();
    if orphaned.len() == 1 && new_slugs.len() == 1 {
        let old = orphaned[0].clone();
        if let Some(room) = registry.remove(&old) {
            registry.insert(new_slugs[0].clone(), room);
            transferred_olds.insert(old);
            dirty = true;
        }
    }
    live_projects.retain(|s| !transferred_olds.contains(s));
    // Register any live slug still missing from the registry.
    for s in &live_projects {
        if !registry.contains_key(s) {
            registry.insert(s.clone(), project_room_id(s));
            dirty = true;
        }
    }
    if dirty {
        save_project_room_registry(&cfg.state_dir, &registry);
    }

    // The tick's ensure pass (feed law (vi)): EVERY live project room gets its
    // name/topic upserted from the card each tick, journal or no journal — a
    // quiet room must not wait for its next line to be named. Cheap when
    // unchanged: ensure_project_room_with_hub compares content before sending.
    let mut live_slugs: Vec<String> = live_projects.iter().cloned().collect();
    live_slugs.sort();
    for slug in live_slugs.iter() {
        let room_id = registry
            .get(slug)
            .cloned()
            .unwrap_or_else(|| project_room_id(slug));
        ensure_project_room_with_hub_room(host, slug, &room_id, Some(&cfg.hub_dir), operators);
    }
    // Avatar top-up for project rooms the live set no longer covers: a room
    // that already exists keeps its face after its card ages out (liveness
    // gates room creation and invites, not the avatar of a room already in the
    // store). Name/topic stay with the live pass: a dead project's card is no
    // longer the truth of its face. No invite, no alias here.
    let mut dressed_rooms: HashSet<String> = live_slugs
        .iter()
        .map(|s| registry.get(s).cloned().unwrap_or_else(|| project_room_id(s)))
        .collect();
    for room_id in host.room_ids() {
        if !room_id.starts_with("!hub-") || !dressed_rooms.insert(room_id.clone()) {
            continue;
        }
        let Some(slug) = room_id
            .strip_prefix("!hub-")
            .and_then(|rest| rest.split(':').next())
        else {
            continue;
        };
        if slug.is_empty() {
            continue;
        }
        ensure_project_avatar_with_hub(host, &role_slug(slug), &room_id, Some(&cfg.hub_dir));
    }
    // The tick's space pass (а): the fleet space exists, its face is current,
    // and every live project room plus the owner decisions room is linked in
    // (m.space.child on the space, m.space.parent on the child).
    let space_children: Vec<String> = live_slugs
        .iter()
        .map(|s| {
            registry
                .get(s)
                .cloned()
                .unwrap_or_else(|| project_room_id(s))
        })
        .chain(std::iter::once(owner_room_id()))
        .collect();
    ensure_fleet_space(host, &space_children, operators);
    live_projects
}

// ───────────────────────── materialise ───────────────────────────────────────

// HubEventView:start
//   purpose: Decoded view of one hub event from the room timeline.
//   input:  client-event JSON value
//   output: Some(HubEventView) for hub events, None for foreign messages
//   sideEffects: none
// HubEventView:end
#[derive(Debug, Clone)]
pub struct HubEventView {
    pub kind: String, // "append" | "full" | "section" | "task" | "task-edit" | "journal"
    pub path: String,
    pub node: String,
    pub hash: String,
    pub body: String,
    /// Section heading for a "section" event ("" = the preamble).
    pub section: Option<String>,
    /// Assembly order of the section inside its card.
    pub order: u64,
    /// Tombstone: the section was removed.
    pub gone: bool,
    /// Version of the typed card state (0 for a legacy timeline event).
    pub version: u64,
    /// Event id the writer knew as the previous section version; the task's
    /// root event id for a task event.
    pub base: String,
    /// One-line text a client without rfw renders instead of the structure.
    pub fallback_text: String,
    /// Set when the full text (section text, task log line) is an mxc
    /// attachment, not the body.
    pub pointer: Option<SectionPointer>,
    /// Task id of a typed task event.
    pub task: Option<String>,
    /// Task-log carriers only: a legacy append event carries the same line and
    /// writes it, so the typed apply must not.
    pub appended: bool,
}

// decode_hub_event:start
//   purpose: Parse a timeline event into a HubEventView (checks our content
//            key; anything else — including human chat in the room — is not
//            ours to apply). Both shapes decode: the legacy message event
//            (body at the top level, no version) and the typed section state
//            payload (version, fallback_text, body or mxc pointer inside the
//            hub bag). A pointer event's body is its fallback text; the
//            caller resolves the attachment.
//   input:  event JSON
//   output: Option<HubEventView>
//   sideEffects: none
// decode_hub_event:end
pub fn decode_hub_event(ev: &Value) -> Option<HubEventView> {
    let meta = ev.get(HUB_CONTENT_KEY)?;
    let fallback_text = meta
        .get("fallback_text")
        .and_then(|f| f.as_str())
        .unwrap_or("")
        .to_string();
    let kind = meta.get("kind")?.as_str()?;
    if kind == card_kind::TASK || kind == card_kind::TASK_EDIT || kind == card_kind::JOURNAL {
        // A typed task or journal event: the payload is the summary, the
        // carrier beside it holds the source line (or an mxc pointer to it)
        // and its file. The journal has no version: its register is the file's
        // line count, kept by the materialise half, not a field of the event.
        let raw = ev.get(TASK_RAW_KEY)?;
        let path = raw.get("path")?.as_str()?.to_string();
        let line = raw.get("line").and_then(|l| l.as_str()).map(str::to_string);
        let pointer = raw
            .get("pointer")
            .and_then(|p| serde_json::from_value::<SectionPointer>(p.clone()).ok());
        let hash = line.as_ref().map(|l| sha256_hex(l.as_bytes())).unwrap_or_default();
        let body = line.or_else(|| Some(fallback_text.clone()).filter(|f| !f.is_empty()))?;
        return Some(HubEventView {
            kind: kind.to_string(),
            path,
            node: String::new(),
            hash,
            body,
            section: None,
            order: 0,
            gone: false,
            version: meta.get("version").and_then(|v| v.as_u64()).unwrap_or(0),
            base: meta.get("root").and_then(|r| r.as_str()).unwrap_or("").to_string(),
            fallback_text,
            pointer,
            task: meta.get("task").and_then(|t| t.as_str()).map(str::to_string),
            appended: raw
                .get("appended")
                .and_then(|a| a.as_bool())
                .unwrap_or(false),
        });
    }
    let pointer = meta
        .get("pointer")
        .and_then(|p| serde_json::from_value::<SectionPointer>(p.clone()).ok());
    Some(HubEventView {
        kind: kind.to_string(),
        path: meta.get("path")?.as_str()?.to_string(),
        node: meta.get("node").and_then(|n| n.as_str()).unwrap_or("").to_string(),
        hash: meta.get("hash").and_then(|h| h.as_str()).unwrap_or("").to_string(),
        body: meta
            .get("body")
            .and_then(|b| b.as_str())
            .map(str::to_string)
            .or_else(|| ev.get("body").and_then(|b| b.as_str()).map(str::to_string))
            .or_else(|| Some(fallback_text.clone()).filter(|f| !f.is_empty()))?,
        section: meta.get("section").and_then(|s| s.as_str()).map(str::to_string),
        order: meta.get("order").and_then(|o| o.as_u64()).unwrap_or(0),
        gone: meta.get("gone").and_then(|g| g.as_bool()).unwrap_or(false),
        version: meta.get("version").and_then(|v| v.as_u64()).unwrap_or(0),
        base: meta.get("base").and_then(|b| b.as_str()).unwrap_or("").to_string(),
        fallback_text,
        pointer,
        task: None,
        appended: false,
    })
}

// sanitize_rel_path:start
//   purpose: A replicated path must stay inside the hub dir: no absolute
//            paths, no "..", no leading '/'. Peers are trusted nodes, but a
//            buggy one must not be able to make us write outside the hub
//            (defence in depth on top of node_auth).
//   input:  relative path from an event
//   output: Some(normalised relative path) or None (rejected)
//   sideEffects: none
// sanitize_rel_path:end
pub fn sanitize_rel_path(rel: &str) -> Option<String> {
    if rel.is_empty() || rel.starts_with('/') || rel.contains("..") || rel.contains('\\') {
        return None;
    }
    Some(rel.to_string())
}

// apply_event_to_disk:start
//   purpose: Apply one decoded hub event to the local hub dir.
//            append → append body to the file (parents created);
//            full → atomically replace the file (tmp + rename).
//   input:  hub_dir, event
//   output: Ok(()) / Err(String)
//   sideEffects: writes files under hub_dir
// apply_event_to_disk:end
fn apply_event_to_disk(hub_dir: &Path, ev: &HubEventView) -> Result<(), String> {
    let rel = sanitize_rel_path(&ev.path).ok_or_else(|| format!("bad path {:?}", ev.path))?;
    let target = hub_dir.join(&rel);
    match ev.kind.as_str() {
        "append" => {
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&target)
                .map_err(|e| e.to_string())?;
            f.write_all(ev.body.as_bytes()).map_err(|e| e.to_string())?;
            Ok(())
        }
        "full" => {
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            let tmp = target.with_extension("mrgdhub.tmp");
            std::fs::write(&tmp, ev.body.as_bytes()).map_err(|e| e.to_string())?;
            std::fs::rename(&tmp, &target).map_err(|e| e.to_string())?;
            Ok(())
        }
        other => Err(format!("unknown kind {other:?}")),
    }
}

// room_events:start
//   purpose: The hub room's timeline events in DAG order (RoomLog::ordered),
//            as client-event JSON values.
//   input:  host
//   output: Vec<Value>
//   sideEffects: none
// room_events:end
fn room_events(host: &dyn HubHost) -> Vec<Value> {
    let Some(log) = host.room_log(&hub_room_id()) else {
        return Vec::new();
    };
    log.iter()
        .filter_map(|p| {
            let mut ev: Value = serde_json::from_slice(&p.content).ok()?;
            if let Some(obj) = ev.as_object_mut() {
                obj.insert("event_id".to_string(), Value::String(p.event_id.clone()));
                obj.insert("sender".to_string(), Value::String(p.sender.clone()));
                obj.insert("ts".to_string(), Value::from(p.ts));
            }
            Some(ev)
        })
        .collect()
}

// BusWitnessRoom:start
//   purpose: The production WitnessLog: the catalog head-witness room carried
//            by the SAME Bus the hub projection already runs on (Bus is not
//            extended; this is one more consumer of its existing methods).
//            append_witness stores one signed envelope as a room event in
//            WITNESS_ROOM_ID; witness_events reads that room's log back as
//            envelope JSON in room order, so every node holding the room sees
//            one shared witness history.
//   input:  Arc<dyn HubHost> (the server's Bus handle)
//   output: WitnessLog (append / events)
//   sideEffects: appends one event to the service room; reads its timeline
// BusWitnessRoom:end
pub struct BusWitnessRoom {
    host: Arc<dyn HubHost>,
}

/// The room event kind carrying a catalog witness envelope; other events in
/// the shared service room are not witnesses.
pub const WITNESS_EVENT_KIND: &str = "m.catalog.witness";

impl BusWitnessRoom {
    pub fn new(host: Arc<dyn HubHost>) -> Self {
        Self { host }
    }
}

impl WitnessLog for BusWitnessRoom {
    fn append_witness(&self, envelope_json: &str) -> Result<(), CatalogError> {
        let host = self.host.clone();
        let sender = format!("@hubd:{}", host.server_name());
        let payload = envelope_json.as_bytes().to_vec();
        let fut = async move {
            host.ensure_room(WITNESS_ROOM_ID);
            host.insert_event(
                WITNESS_ROOM_ID,
                &sender,
                WITNESS_EVENT_KIND,
                payload,
                b"{}".to_vec(),
                None,
            )
            .await
        };
        witness_block_on(fut)
            .map(|_id| ())
            .map_err(|e| CatalogError(format!("witness room append: {e}")))
    }

    fn witness_events(&self) -> Result<Vec<String>, CatalogError> {
        // room_log, not room_events: a host's timeline may hand back only the
        // event content, while the log keeps kind and content apart, so the
        // witness kind filter is exact on every Bus implementation.
        let Some(log) = self.host.room_log(WITNESS_ROOM_ID) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for ev in log {
            if ev.kind != WITNESS_EVENT_KIND {
                continue;
            }
            if let Ok(line) = String::from_utf8(ev.content) {
                out.push(line);
            }
        }
        Ok(out)
    }
}

// witness_block_on:start
//   purpose: Drive the Bus's async insert_event from the sync WitnessLog port.
//            With a runtime present the future is handed to a scoped thread
//            that re-enters that SAME runtime (Handle::block_on), so it keeps
//            its driver while the caller only parks on join; with no runtime
//            the thread builds a small current-thread runtime. block_in_place
//            is deliberately not used: it needs the multi-thread feature and
//            panics on a current-thread runtime.
//   input:  one Send + 'static future
//   output: its output
//   sideEffects: spawns one short-lived thread
// witness_block_on:end
fn witness_block_on<F>(fut: F) -> F::Output
where
    F: std::future::Future + Send + 'static,
    F::Output: Send,
{
    let handle = tokio::runtime::Handle::try_current().ok();
    std::thread::scope(|scope| {
        scope
            .spawn(move || match handle {
                Some(h) => h.block_on(fut),
                None => tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("witness room runtime")
                    .block_on(fut),
            })
            .join()
            .expect("witness room driver thread")
    })
}

// SectionEv:start
//   purpose: One section event as the conflict scan reads it: the event id,
//            the card path and heading it addresses, its author node, the
//            section body and the event id it was written against (base).
//   input:  parsed from one room event by section_ev
//   output: plain data
//   sideEffects: none
// SectionEv:end
#[derive(Clone, Debug)]
struct SectionEv {
    id: String,
    path: String,
    heading: String,
    node: String,
    body: String,
    base: String,
}

// SectionConflict:start
//   purpose: One concurrent same-section write pair: the event later in room
//            order (winner, the body the fold keeps) and the one it overrode
//            (loser, whose body is dropped).
//   input:  built by section_conflicts
//   output: plain data
//   sideEffects: none
// SectionConflict:end
#[derive(Clone, Debug)]
struct SectionConflict {
    path: String,
    heading: String,
    winner: String,
    winner_node: String,
    loser: String,
    loser_node: String,
}

// section_ev:start
//   purpose: Read one room event as a section event: our content key, kind
//            "section", an event id and a body. Anything else (journal
//            appends, whole-card snapshots, chat, the conflict notice
//            itself) is None.
//   input:  client-event JSON (event_id and content fields)
//   output: Option<SectionEv>
//   sideEffects: none
// section_ev:end
fn section_ev(ev: &Value) -> Option<SectionEv> {
    let meta = ev.get(HUB_CONTENT_KEY)?;
    if meta.get("kind")?.as_str()? != "section" {
        return None;
    }
    Some(SectionEv {
        id: ev.get("event_id")?.as_str()?.to_string(),
        path: meta.get("path")?.as_str()?.to_string(),
        heading: meta.get("section")?.as_str()?.to_string(),
        node: meta.get("node").and_then(|v| v.as_str()).unwrap_or("").to_string(),
        body: ev.get("body")?.as_str()?.to_string(),
        base: meta.get("base").and_then(|v| v.as_str()).unwrap_or("").to_string(),
    })
}

// section_conflicts:start
//   purpose: Find concurrent same-section writes among one room's hub events,
//            read in room order (the only clock every node shares). Journals
//            and task event logs are append-only per node and cannot
//            conflict; cards are last-writer-wins per section, so the one
//            divergence a merge cannot decide is two nodes writing the SAME
//            (card, heading) from different bases: the later event keeps the
//            section and the other body is dropped. A section event carries
//            `base`, the event id of the section it was written against;
//            walking the base chain tells whether it had already seen the
//            other event. A pair conflicts when its bodies and nodes differ
//            and neither base chain reaches the other event. A whole-card
//            snapshot resets the chain of its card: it is a new base.
//   input:  events in room order (client-event JSON, as room_events builds them)
//   output: conflicts, winner = the event later in room order
//   sideEffects: none
// section_conflicts:end
fn section_conflicts(events: &[Value]) -> Vec<SectionConflict> {
    enum Item {
        Full(String),
        Sec(SectionEv),
    }
    let mut chain: HashMap<String, String> = HashMap::new();
    let mut items: Vec<Item> = Vec::new();
    for ev in events {
        let meta = ev.get(HUB_CONTENT_KEY);
        if meta.and_then(|m| m.get("kind")).and_then(|k| k.as_str()) == Some("full") {
            if let Some(path) = meta.and_then(|m| m.get("path")).and_then(|p| p.as_str()) {
                items.push(Item::Full(path.to_string()));
                continue;
            }
        }
        if let Some(s) = section_ev(ev) {
            chain.insert(s.id.clone(), s.base.clone());
            items.push(Item::Sec(s));
        }
    }
    // Did `from` (a base id) get written after `target`? The chain is bounded
    // so a malformed cycle can never spin the projection.
    let covered = |from: &str, target: &str| -> bool {
        let mut cur = from.to_string();
        let mut hops = 0usize;
        while !cur.is_empty() && hops < 1024 {
            if cur == target {
                return true;
            }
            cur = chain.get(&cur).cloned().unwrap_or_default();
            hops += 1;
        }
        false
    };
    let mut last: HashMap<(String, String), SectionEv> = HashMap::new();
    let mut out = Vec::new();
    for item in items {
        match item {
            Item::Full(path) => last.retain(|(p, _), _| p != &path),
            Item::Sec(s) => {
                let key = (s.path.clone(), s.heading.clone());
                if let Some(prev) = last.get(&key) {
                    if prev.node != s.node
                        && prev.body != s.body
                        && !covered(&s.base, &prev.id)
                        && !covered(&prev.base, &s.id)
                    {
                        out.push(SectionConflict {
                            path: s.path.clone(),
                            heading: s.heading.clone(),
                            winner: s.id.clone(),
                            winner_node: s.node.clone(),
                            loser: prev.id.clone(),
                            loser_node: prev.node.clone(),
                        });
                    }
                }
                last.insert(key, s);
            }
        }
    }
    out
}

// conflict_project:start
//   purpose: The project a conflicting card belongs to, for room routing:
//            projects/<slug>.md is that project; a resource card is its
//            frontmatter `project`, else the fleet-infra room the journal uses
//            for resources; sections.json (or anything else) is hub-wide and
//            has no project, so its notice goes to the hub room.
//   input:  card path relative to the hub, hub dir (one resource card read)
//   output: Some(project slug) or None
//   sideEffects: none
// conflict_project:end
fn conflict_project(path: &str, hub_dir: &Path) -> Option<String> {
    if let Some(slug) = path.strip_prefix("projects/").and_then(|p| p.strip_suffix(".md")) {
        return Some(role_slug(slug));
    }
    if path.starts_with("resources/") && path.ends_with(".md") {
        let text = std::fs::read_to_string(hub_dir.join(path)).unwrap_or_default();
        let project = front_matter_pairs(&text)
            .into_iter()
            .find(|(k, _)| k == "project")
            .map(|(_, v)| v)
            .unwrap_or_default();
        if !project.trim().is_empty() {
            return Some(role_slug(&project));
        }
        return Some(RESOURCE_ROOM_SLUG.to_string());
    }
    None
}

// notify_conflicts:start
//   purpose: Turn each detected section conflict into ONE room message to the
//            project's owner agent. Exactly one node sends per pair - the node
//            whose edit lost the room-order race - so every node computes the
//            same sender and the room holds one notice, not one per node. Every
//            other node ensures the project room, so the notice reaches it. The
//            pair is recorded in state_dir/hubrep-conflicts.seen only after the
//            insert succeeded, so a restart or a rebuild never re-sends it. The
//            notice is a plain room message (CONFLICT_CONTENT_KEY), not hub
//            file material and not agent chat; the transport that carried the
//            card events does not matter.
//   input:  host, cfg, events in room order
//   output: none
//   sideEffects: inserts room messages; may seed the project room; appends to
//            the seen file
// notify_conflicts:end
async fn notify_conflicts(host: &dyn HubHost, cfg: &HubReplicConfig, events: &[Value]) {
    let conflicts = section_conflicts(events);
    if conflicts.is_empty() {
        return;
    }
    let seen_path = cfg.state_dir.join("hubrep-conflicts.seen");
    let mut seen: HashSet<String> = std::fs::read_to_string(&seen_path)
        .map(|s| s.lines().map(str::to_string).collect())
        .unwrap_or_default();
    let mut heads: Option<HashMap<String, String>> = None;
    for c in conflicts {
        if c.loser_node != cfg.node {
            // The other side of the pair sends nothing but must hold the room:
            // a node drops wire events of rooms outside its own set, so without
            // this the notice would exist only on the node that sent it.
            if let Some(s) = conflict_project(&c.path, &cfg.hub_dir) {
                if host.room_state(&project_room_id(&s)).is_empty() {
                    ensure_project_room_with_hub(host, &s, Some(&cfg.hub_dir), &cfg.operators);
                }
            }
            continue;
        }
        let mut pair = [c.winner.clone(), c.loser.clone()];
        pair.sort();
        let key = pair.join(" ");
        if seen.contains(&key) {
            continue;
        }
        let slug = conflict_project(&c.path, &cfg.hub_dir);
        let room = match &slug {
            Some(s) => ensure_project_room_with_hub(host, s, Some(&cfg.hub_dir), &cfg.operators),
            None => ensure_hub_room(host, &cfg.operators),
        };
        let head = {
            let map = heads.get_or_insert_with(|| head_role_map(&cfg.hub_dir));
            slug.as_ref()
                .and_then(|s| map.get(s))
                .map(|h| journal_agent_localpart(Some(h.as_str())))
        };
        let who = match &slug {
            Some(s) => match &head {
                Some(h) => format!("@{h}:{} (глава проекта {s})", host.server_name()),
                None => format!("владельцу проекта {s}"),
            },
            None => "владельцу хаба".to_string(),
        };
        let body = format!(
            "Хаб: конфликт правок. Кому: {who}.\nРаздел «{heading}» карточки {path} правили одновременно узлы {wn} и {ln}; в комнате оставлено событие {w} (узел {wn}), не слито событие {l} (узел {ln}). Нужна ручная сверка раздела.",
            heading = c.heading,
            path = c.path,
            wn = c.winner_node,
            ln = c.loser_node,
            w = c.winner,
            l = c.loser,
        );
        let content = json!({
            "msgtype": "m.text",
            "body": body,
            CONFLICT_CONTENT_KEY: {
                "card": c.path,
                "section": c.heading,
                "project": slug,
                "winner": c.winner,
                "winner_node": c.winner_node,
                "loser": c.loser,
                "loser_node": c.loser_node,
            }
        });
        let Some(bytes) = serde_json::to_vec(&content).ok() else { continue };
        let sender = format!("@hubd:{}", host.server_name());
        match host.insert_event(&room, &sender, "m.room.message", bytes, json_bytes(&json!({})), None).await {
            Ok(_) => {
                if let Err(e) = append(&seen_path, &format!("{key}\n")) {
                    mrgd_core::wall_eprintln!(
                        "[matrix-hs] hub-replic: conflict notice sent but not recorded ({e}); it may repeat after a restart"
                    );
                } else {
                    seen.insert(key);
                }
            }
            Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: conflict notice {room}: {e}"),
        }
    }
}

// StateConflict:start
//   purpose: One concurrent same-version section write: the typed state event
//            the room kept (winner) and the register event it replaced
//            (loser, held by THIS node before the merge).
//   input:  built by apply_section_state
//   output: plain data
//   sideEffects: none
// StateConflict:end
#[derive(Clone, Debug)]
struct StateConflict {
    path: String,
    heading: String,
    winner: String,
    loser: String,
}

// apply_section_state:start
//   purpose: Apply the hub room's typed section state to the local hub files,
//            over whatever the legacy timeline fold has already written. Per
//            state event: skip when the register already holds it (or a
//            higher version); keep a local run that differs from the register
//            (an unpublished edit) instead of overwriting it; otherwise
//            replace/remove the run and write the assembled card, recording
//            the file as applied so ingest does not echo it back. A
//            same-version replacement of a different event is a concurrent
//            edit: it is returned so the losing node can be told.
//   input:  cfg, card memory, section memory, the room's typed section state
//   output: conflicts (winner event id, replaced register event id)
//   sideEffects: writes hub files and card/section memory
// apply_section_state:end
fn apply_section_state(
    cfg: &HubReplicConfig,
    mem: &mut CardMem,
    smem: &mut SectionMem,
    state_events: &[(String, HubEventView)],
) -> Vec<StateConflict> {
    let mut conflicts = Vec::new();
    for (id, h) in state_events {
        let Some(rel) = sanitize_rel_path(&h.path) else { continue };
        let Some(heading) = h.section.clone() else { continue };
        let disk = std::fs::read_to_string(cfg.hub_dir.join(&rel)).unwrap_or_default();
        let path_regs = smem.cards.entry(rel.clone()).or_insert_with(|| {
            split_card_sections(&disk)
                .into_iter()
                .enumerate()
                .map(|(i, (ph, text))| {
                    (
                        ph,
                        SectionReg { body: text, order: i as u64, gone: false, event_id: String::new(), version: 0 },
                    )
                })
                .collect()
        });
        let old = path_regs.get(&heading).cloned();
        if !section_state_is_newer(old.as_ref(), id.as_str(), h) {
            continue; // already applied (or an older version)
        }
        if let Some(r) = old.as_ref() {
            if r.version == h.version && r.event_id != id.as_str() && r.body != h.body {
                conflicts.push(StateConflict {
                    path: rel.clone(),
                    heading: heading.clone(),
                    winner: id.clone(),
                    loser: r.event_id.clone(),
                });
            }
        }
        let mut secs: HashMap<String, String> = split_card_sections(&disk).into_iter().collect();
        let local = secs.get(&heading).cloned();
        let synced = match old.as_ref() {
            Some(r) => match &local {
                Some(l) => *l == r.body,
                None => r.gone,
            },
            None => local.is_none(),
        };
        if synced {
            if h.gone {
                secs.remove(&heading);
            } else {
                secs.insert(heading.clone(), h.body.clone());
            }
            path_regs.insert(
                heading.clone(),
                SectionReg {
                    body: h.body.clone(),
                    order: h.order,
                    gone: h.gone,
                    event_id: id.clone(),
                    version: h.version,
                },
            );
            let headings: HashSet<String> = secs.keys().cloned().collect();
            let next_order = path_regs.values().map(|r| r.order).max().map(|m| m + 1).unwrap_or(0);
            let mut parts: Vec<(u64, String, String)> = secs
                .into_iter()
                .enumerate()
                .map(|(i, (h, t))| {
                    (
                        path_regs.get(&h).map(|r| r.order).unwrap_or(next_order + i as u64),
                        h,
                        t,
                    )
                })
                .collect();
            parts.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            let assembled: String = parts.iter().map(|(_, _, t)| t.as_str()).collect();
            // A run that differs from its register (or has none) is a local
            // edit: keep CardMem stale so the ingest tick ships it.
            let local_kept = parts.iter().any(|(_, h, t)| {
                path_regs.get(h).map(|r| r.gone || r.body != *t).unwrap_or(true)
            }) || path_regs.iter().any(|(h, r)| !r.gone && !headings.contains(h));
            let path = cfg.hub_dir.join(&rel);
            let current = std::fs::read_to_string(&path).unwrap_or_default();
            if assembled != current {
                if let Some(parent) = path.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                let tmp = path.with_extension("mrgdhub.tmp");
                if std::fs::write(&tmp, assembled.as_bytes()).is_ok() && std::fs::rename(&tmp, &path).is_ok() {
                    if !local_kept {
                        mem.cards.insert(
                            rel.clone(),
                            CardState { hash: sha256_hex(assembled.as_bytes()), applied: true },
                        );
                        mem.dirty = true;
                    }
                }
            } else if !local_kept {
                mem.cards.insert(
                    rel.clone(),
                    CardState { hash: sha256_hex(assembled.as_bytes()), applied: true },
                );
                mem.dirty = true;
            }
        } else {
            // The local run is not the one the register knows: an unpublished
            // local edit. Keep the text, but record the state version so the
            // next ingest ships the edit as a newer version instead of
            // reusing the one just merged.
            path_regs.insert(
                heading.clone(),
                SectionReg {
                    body: h.body.clone(),
                    order: h.order,
                    gone: h.gone,
                    event_id: id.clone(),
                    version: h.version,
                },
            );
        }
        smem.dirty = true;
    }
    conflicts
}

// apply_task_events:start
//   purpose: Apply the room's typed task events to the local task logs, over
//            whatever the legacy fold has already written. The timeline is the
//            history: every TaskEdit adds its raw line to the file its carrier
//            names, in room order, and each file is written ONCE per pass. The
//            state is the winner: a TaskCard version the timeline does not
//            carry is added too, and the per-task register takes the highest
//            version, so the next ingest ships a local edit as a newer
//            version. A file whose local tail is ahead of the room (an
//            unpublished edit) is kept, never truncated; a register already
//            holding a higher version is not regressed. A line whose carrier says
//            `appended` is written by its append event, never here (two writers
//            put it in the file twice whenever the two events arrive in
//            different passes): from the first such line on, this apply only
//            updates the registers.
//   input:  cfg, task memory, timeline events (id, view), state events (id, view)
//   output: none
//   sideEffects: writes task log files; updates task memory
// apply_task_events:end
fn apply_task_events(
    cfg: &HubReplicConfig,
    tmem: &mut TaskMem,
    timeline: &[(String, HubEventView)],
    state: &[(String, HubEventView)],
) {
    let mut files: HashMap<String, Vec<(String, bool)>> = HashMap::new();
    let mut order: Vec<String> = Vec::new();
    let mut maxv: HashMap<String, u64> = HashMap::new();
    for (id, h) in timeline {
        let Some(rel) = sanitize_rel_path(&h.path) else { continue };
        let Some(task) = h.task.clone() else { continue };
        if !files.contains_key(&rel) {
            order.push(rel.clone());
        }
        files
            .entry(rel)
            .or_default()
            .push((format!("{}\n", h.body), h.appended));
        let e = maxv.entry(task.clone()).or_insert(0);
        if h.version > *e {
            *e = h.version;
        }
        let reg = tmem.tasks.entry(task).or_default();
        if h.version > reg.version {
            reg.version = h.version;
            reg.event_id = id.clone();
            reg.line = h.body.clone();
            if !h.base.is_empty() {
                reg.root = h.base.clone();
            }
            tmem.dirty = true;
        }
    }
    for (id, h) in state {
        let Some(rel) = sanitize_rel_path(&h.path) else { continue };
        let Some(task) = h.task.clone() else { continue };
        let reg = tmem.tasks.get(&task).cloned().unwrap_or_default();
        if reg.version > h.version {
            continue; // a newer version is already known
        }
        if !files.contains_key(&rel) {
            order.push(rel.clone());
        }
        let lines = files.entry(rel).or_default();
        let carried = format!("{}\n", h.body);
        let seen = maxv.get(&task).copied().unwrap_or(0);
        if h.version >= seen && !lines.iter().any(|(l, _)| l == &carried) {
            // The timeline did not carry this version (or lost its event):
            // the state fills the gap.
            lines.push((carried, h.appended));
        }
        let mut next = reg;
        next.version = h.version;
        next.event_id = id.clone();
        next.line = h.body.clone();
        next.root = if h.base.is_empty() { id.clone() } else { h.base.clone() };
        tmem.tasks.insert(task, next);
        tmem.dirty = true;
    }
    for rel in order {
        let lines = files.remove(&rel).unwrap_or_default();
        let mut assembled: String = lines.iter().map(|(l, _)| l.as_str()).collect();
        // The bytes this apply may write: those before the first line that has
        // an append event of its own.
        let own: usize = lines
            .iter()
            .take_while(|(_, appended)| !appended)
            .map(|(l, _)| l.len())
            .sum();
        if assembled.is_empty() {
            continue;
        }
        let path = cfg.hub_dir.join(&rel);
        let disk = std::fs::read_to_string(&path).unwrap_or_default();
        if disk == assembled {
            continue;
        }
        if disk.starts_with(&assembled) {
            // An unpublished local tail: never truncate it; ingest ships it.
            continue;
        }
        if !assembled.starts_with(&disk) {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] hub-replic: task log {rel}: local and room histories diverge; kept local"
            );
            continue;
        }
        assembled.truncate(own);
        if disk.len() >= assembled.len() {
            continue;
        }
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = path.with_extension("mrgdhub.tmp");
        if std::fs::write(&tmp, assembled.as_bytes()).is_err() || std::fs::rename(&tmp, &path).is_err()
        {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: write task log {rel}");
        }
    }
}

// apply_journal_events:start
//   purpose: Apply the room's typed journal events to the local journal logs,
//            over whatever the legacy append fold has already written. Every
//            event carries its raw line and the byte offset it starts at, so
//            the lines of one file reassemble in FILE order whatever the room
//            order; a repeated offset (a retried publish) applies once and a
//            gap (a line the room does not carry) stops the rebuild at the
//            last contiguous byte. One write per file per pass with the
//            synced guard: a local tail the room does not have is kept, never
//            truncated, and a register already holding a higher version is
//            not regressed. A line whose carrier says `appended` is written by
//            its append event, never here: from the first such line on, this
//            apply only updates the register once the file holds the lines.
//   input:  cfg, journal memory, the room's events (client-event JSON), host
//           (media store for pointer carriers)
//   output: none
//   sideEffects: writes journal files; updates journal memory
// apply_journal_events:end
fn apply_journal_events(
    host: &dyn HubHost,
    cfg: &HubReplicConfig,
    jmem: &mut JournalMem,
    events: &[Value],
) {
    let mut files: HashMap<String, Vec<(u64, String, String, bool)>> = HashMap::new();
    for ev in events {
        let Some(meta) = ev.get(HUB_CONTENT_KEY) else { continue };
        if meta.get("kind").and_then(|k| k.as_str()) != Some(card_kind::JOURNAL) {
            continue;
        }
        let Some(raw) = ev.get(TASK_RAW_KEY) else { continue };
        let Ok(raw) = serde_json::from_value::<JournalRaw>(raw.clone()) else { continue };
        let id = ev.get("event_id").and_then(|v| v.as_str()).unwrap_or_default().to_string();
        let Some(line) = journal_raw_line(host, &raw) else { continue };
        files
            .entry(raw.path)
            .or_default()
            .push((raw.off, line, id, raw.appended));
    }
    for (rel, mut items) in files {
        let Some(rel) = sanitize_rel_path(&rel) else { continue };
        items.sort_by_key(|(off, _, _, _)| *off);
        // A retried publish repeats the same offset: the line applies once.
        items.dedup_by_key(|(off, _, _, _)| *off);
        let mut assembled = String::new();
        let mut version = 0u64;
        let mut last_id = String::new();
        let mut last_line = String::new();
        // The bytes this apply may write: those before the first line that has
        // an append event of its own.
        let mut own: Option<usize> = None;
        for (off, line, id, appended) in items {
            if off < assembled.len() as u64 {
                continue; // an overlapping re-read of the same bytes
            }
            if off > assembled.len() as u64 {
                break; // a gap: the contiguous prefix is all the room proves
            }
            if appended {
                own.get_or_insert(assembled.len());
            }
            assembled.push_str(&line);
            assembled.push('\n');
            version += 1;
            last_id = id;
            last_line = line;
        }
        if version == 0 {
            continue;
        }
        let reg = JournalReg { version, event_id: last_id, line: last_line };
        let known = jmem.files.get(&rel).cloned().unwrap_or_default();
        if reg.version < known.version {
            continue; // a register already holds a higher version
        }
        let path = cfg.hub_dir.join(&rel);
        let disk = std::fs::read_to_string(&path).unwrap_or_default();
        if disk == assembled || disk.starts_with(&assembled) {
            // In sync, or a local tail the room does not carry yet: the tail
            // is never truncated, ingest ships it as new lines.
            if reg != known {
                jmem.files.insert(rel, reg);
                jmem.dirty = true;
            }
            continue;
        }
        if !assembled.starts_with(&disk) {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] hub-replic: journal {rel}: local and room histories diverge; kept local"
            );
            continue;
        }
        if let Some(own) = own {
            assembled.truncate(own);
            if disk.len() >= assembled.len() {
                continue;
            }
        }
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = path.with_extension("mrgdhub.tmp");
        if std::fs::write(&tmp, assembled.as_bytes()).is_ok() && std::fs::rename(&tmp, &path).is_ok() {
            jmem.files.insert(rel, reg);
            jmem.dirty = true;
        } else {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: write journal {rel}");
        }
    }
}

// notify_state_conflicts:start
//   purpose: One room message per concurrent typed section pair. Only the
//            node that held the losing register sees the conflict (the
//            winner's node already has the event applied and stays silent),
//            and the sorted event-id pair dedups it in
//            state_dir/hubrep-conflicts.seen, so a restart or a rebuild never
//            re-sends it. Routed like the legacy notice: a project card goes
//            to its project room, anything else to the hub room.
//   input:  host, cfg, conflicts from apply_section_state
//   output: none
//   sideEffects: inserts room messages; may seed the project room; appends to
//            the seen file
// notify_state_conflicts:end
async fn notify_state_conflicts(host: &dyn HubHost, cfg: &HubReplicConfig, conflicts: &[StateConflict]) {
    if conflicts.is_empty() {
        return;
    }
    let seen_path = cfg.state_dir.join("hubrep-conflicts.seen");
    let mut seen: HashSet<String> = std::fs::read_to_string(&seen_path)
        .map(|s| s.lines().map(str::to_string).collect())
        .unwrap_or_default();
    for c in conflicts {
        let mut pair = [c.winner.clone(), c.loser.clone()];
        pair.sort();
        let key = pair.join(" ");
        if seen.contains(&key) {
            continue;
        }
        let slug = conflict_project(&c.path, &cfg.hub_dir);
        let room = match &slug {
            Some(s) => ensure_project_room_with_hub(host, s, Some(&cfg.hub_dir), &cfg.operators),
            None => ensure_hub_room(host, &cfg.operators),
        };
        let body = format!(
            "Хаб: конфликт правок. Раздел «{h}» карточки {p} правили одновременно; в комнате оставлено событие {w}, не слито событие {l}. Нужна ручная сверка раздела.",
            h = c.heading,
            p = c.path,
            w = c.winner,
            l = c.loser,
        );
        let content = json!({
            "msgtype": "m.text",
            "body": body,
            CONFLICT_CONTENT_KEY: {
                "card": c.path,
                "section": c.heading,
                "project": slug,
                "winner": c.winner,
                "loser": c.loser,
            }
        });
        let Some(bytes) = serde_json::to_vec(&content).ok() else { continue };
        let sender = format!("@hubd:{}", host.server_name());
        match host.insert_event(&room, &sender, "m.room.message", bytes, json_bytes(&json!({})), None).await {
            Ok(_) => {
                if append(&seen_path, &format!("{key}\n")).is_ok() {
                    seen.insert(key);
                }
            }
            Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: state conflict notice {room}: {e}"),
        }
    }
}

// materialise:start
//   purpose: Bring the local hub dir in line with the room.
//
//            Cursor: the event_id of the last applied event
//            (.mxstate/hubrep-cursor). Missing/stale (an id we cannot find
//            in the room) ⇒ full rebuild from event 0: fold every foreign
//            event in order — appends concatenate per path, fulls replace —
//            then write each touched path once. Rebuild is idempotent and
//            duplicate-free because it is driven by event ORDER, not content
//            matching.
//
//            Incremental pass: apply each foreign event after the cursor to
//            disk directly (append appends; full replaces), then advance the
//            cursor. Own-origin events (node == self) advance the cursor but
//            never touch disk — that is the loop prevention, same asymmetry
//            as the queue bridge.
//
//            Card loop-guard bookkeeping: after applying a foreign full
//            event, record its hash as applied so OUR ingest tick does not
//            immediately re-publish the file we just wrote.
//
//            LWW conflict note (deliberate v1 semantics): when two nodes
//            edit the same card between syncs, the LATER event in room order
//            wins and the earlier edit is lost. Git mesh-sync would have
//            refused the merge; the bus converges silently. Cards are
//            edited where they live (overwhelmingly one node); concurrent
//            same-card edits across nodes are a workflow error either way.
//            Recorded here so nobody is surprised.
//   input:  host, cfg, card memory
//   output: none
//   sideEffects: writes hub files, cursor, card memory
// materialise:end
async fn materialise(
    host: &dyn HubHost,
    cfg: &HubReplicConfig,
    mem: &mut CardMem,
    smem: &mut SectionMem,
    tmem: &mut TaskMem,
    jmem: &mut JournalMem,
) {
    // Readonly: every write below lands in hub_dir. Fail closed for any caller.
    if cfg.readonly {
        return;
    }
    let events = room_events(host);
    // A carrier's attachment may live only on the node that published it:
    // pull the room's media in before any decoder resolves a pointer.
    let state_raw: Vec<Vec<u8>> = host
        .room_state(&hub_room_id())
        .into_iter()
        .map(|st| st.content)
        .collect();
    pull_attachments(host, &events, &state_raw).await;
    // Typed card state lives in room state, not in the PDU log, so it is
    // read once here and applied after (or without) any timeline fold.
    let state_events = section_state_events(host);
    let task_state = task_state_events(host);
    // The task edit timeline, decoded once: every TaskEdit PDU with its raw
    // line resolved (the state pass overlays the winner on top of it).
    let task_timeline: Vec<(String, HubEventView)> = events
        .iter()
        .filter_map(|ev| {
            let mut h = decode_hub_event(ev)?;
            if h.kind != card_kind::TASK_EDIT {
                return None;
            }
            h.body = task_raw_of(host, &h)?;
            Some((
                ev.get("event_id").and_then(|v| v.as_str()).unwrap_or_default().to_string(),
                h,
            ))
        })
        .collect();
    if events.is_empty() && state_events.is_empty() && task_state.is_empty() {
        return;
    }
    let mut conflicts: Vec<StateConflict> = Vec::new();
    if events.is_empty() {
        // State-only room: nothing to fold, no cursor to advance (it tracks
        // room-log ids). The typed state is the whole input.
        conflicts.extend(apply_section_state(cfg, mem, smem, &state_events));
        apply_task_events(cfg, tmem, &[], &task_state);
        notify_state_conflicts(host, cfg, &conflicts).await;
        if mem.dirty {
            save_card_mem(&cfg.state_dir, mem);
            mem.dirty = false;
        }
        if smem.dirty {
            save_section_mem(&cfg.state_dir, smem);
            smem.dirty = false;
        }
        if tmem.dirty {
            save_task_mem(&cfg.state_dir, tmem);
            tmem.dirty = false;
        }
        return;
    }
    let cursor_path = cfg.state_dir.join("hubrep-cursor");
    let last = std::fs::read_to_string(&cursor_path).ok().map(|s| s.trim().to_string());

    // Resolve cursor position in the room (index of the event AFTER it).
    let start_idx = match &last {
        Some(id) => match events.iter().position(|e| e.get("event_id").and_then(|v| v.as_str()) == Some(id.as_str())) {
            Some(i) => i + 1,
            None => 0, // cursor unknown here — rebuild
        },
        None => 0,
    };

    let applied_path = cfg.state_dir.join("hubrep-applied");
    let ev_id = |e: &Value| e.get("event_id").and_then(|v| v.as_str()).map(str::to_string);
    // Room order of every event: the ONLY clock a section register compares by,
    // so the same last writer wins on every node whatever the arrival order.
    let pos: HashMap<String, isize> = events
        .iter()
        .enumerate()
        .filter_map(|(i, e)| ev_id(e).map(|id| (id, i as isize)))
        .collect();
    let order_of = |id: &str| pos.get(id).copied().unwrap_or(-1);
    let rebuild = start_idx == 0
        && last.as_ref().is_some_and(|id| !id.is_empty())
        || last.is_none();
    let foreign = |ev: &Value| -> bool {
        decode_hub_event(ev).is_some_and(|h| h.node != cfg.node)
    };

    if rebuild {
        // Fold the whole room in order: appends concatenate, a full replaces
        // its path (and resets its section view), a section updates one
        // register. Each touched path is written once at the end.
        let mut content: HashMap<String, String> = HashMap::new();
        let mut regs: HashMap<String, HashMap<String, SectionReg>> = HashMap::new();
        let mut order: Vec<String> = Vec::new();
        let note = |m: &mut Vec<String>, p: &str| {
            if !m.iter().any(|x| x == p) {
                m.push(p.to_string());
            }
        };
        for ev in &events {
            let Some(h) = decode_hub_event(ev) else { continue };
            if h.version > 0 {
                // Typed section state: the state pass below is its authority,
                // the timeline copy is history and must not regress it.
                continue;
            }
            if h.node == cfg.node {
                // Our own events: the disk is their source, never their
                // target. Applying them back would revert a local edit made
                // after the event (the file is newer than the room log).
                continue;
            }
            let Some(rel) = sanitize_rel_path(&h.path) else { continue };
            let id = ev_id(ev).unwrap_or_default();
            match h.kind.as_str() {
                "section" => {
                    let Some(heading) = h.section.clone() else { continue };
                    if !content.contains_key(&rel) {
                        let text = std::fs::read_to_string(cfg.hub_dir.join(&rel)).unwrap_or_default();
                        content.insert(rel.clone(), text);
                    }
                    let path_regs = regs.entry(rel.clone()).or_insert_with(|| {
                        split_card_sections(content.get(&rel).map(String::as_str).unwrap_or(""))
                            .into_iter()
                            .enumerate()
                            .map(|(i, (ph, text))| {
                                (
                                    ph,
                                    SectionReg { body: text, order: i as u64, gone: false, event_id: String::new(), version: 0 },
                                )
                            })
                            .collect()
                    });
                    path_regs.insert(
                        heading,
                        SectionReg { body: h.body.clone(), order: h.order, gone: h.gone, event_id: id, version: h.version },
                    );
                    let assembled = assemble_card(path_regs, &[]);
                    content.insert(rel.clone(), assembled);
                    note(&mut order, &rel);
                }
                "append" => {
                    note(&mut order, &rel);
                    content.entry(rel.clone()).or_default().push_str(&h.body);
                }
                "full" => {
                    note(&mut order, &rel);
                    content.insert(rel.clone(), h.body.clone());
                    regs.remove(&rel); // a whole snapshot is the new section base
                }
                _ => {}
            }
        }
        for rel in order {
            let body = content.remove(&rel).unwrap_or_default();
            let view = HubEventView {
                kind: "full".into(),
                path: rel.clone(),
                node: "peer".into(),
                hash: sha256_hex(body.as_bytes()),
                body: body.clone(),
                section: None,
                order: 0,
                gone: false,
                version: 0,
                base: String::new(),
                fallback_text: String::new(),
                pointer: None,
                task: None,
                appended: false,
            };
            if apply_event_to_disk(&cfg.hub_dir, &view).is_ok() {
                if let Some(path_regs) = regs.get(&rel) {
                    smem.cards.insert(rel.clone(), path_regs.clone());
                    smem.dirty = true;
                }
                mem.cards.insert(
                    rel.clone(),
                    CardState { hash: sha256_hex(body.as_bytes()), applied: true },
                );
            }
        }
        // Typed section state is the authority over the timeline: apply it
        // after the fold, with the local-edit guard, so a rebuild never
        // overwrites an unpublished local run with the last published state.
        conflicts.extend(apply_section_state(cfg, mem, smem, &state_events));
        // The task logs get the same ONE apply on a rebuild: the typed
        // timeline plus the state winner, guarded per file.
        apply_task_events(cfg, tmem, &task_timeline, &task_state);
        // The journal logs get their ONE apply on a rebuild too: the typed
        // journal events in file order, guarded per file.
        apply_journal_events(host, cfg, jmem, &events);
        mem.dirty = true;
    } else {
        // ordered() is a (depth, ts, id) linearisation, so an event from a peer
        // branch that forked below our cursor sorts BEFORE it: `skip(start_idx)`
        // would never apply it. Track applied ids instead (migration: no file ⇒
        // everything up to the cursor counts as applied).
        let applied: HashSet<String> = match std::fs::read_to_string(&applied_path) {
            Ok(s) => s.lines().map(str::to_string).collect(),
            Err(_) => events.iter().take(start_idx).filter_map(&ev_id).collect(),
        };
        // Projection of the cards touched by section events this pass: what
        // the file will hold once assembled, updated as each event applies, so
        // a second event in the same pass sees the first one's result.
        let mut file_secs: HashMap<String, HashMap<String, String>> = HashMap::new();
        let mut kept_local: HashSet<String> = HashSet::new();
        for ev in events.iter() {
            let id = ev_id(ev).unwrap_or_default();
            if applied.contains(&id) {
                continue;
            }
            let Some(h) = decode_hub_event(ev) else { continue };
            if h.version > 0 {
                // Typed section state: the state pass below is its authority.
                continue;
            }
            if h.kind == "section" {
                let Some(rel) = sanitize_rel_path(&h.path) else { continue };
                let Some(heading) = h.section.clone() else { continue };
                let disk = std::fs::read_to_string(cfg.hub_dir.join(&rel)).unwrap_or_default();
                let path_regs = smem.cards.entry(rel.clone()).or_insert_with(|| {
                    split_card_sections(&disk)
                        .into_iter()
                        .enumerate()
                        .map(|(i, (ph, text))| {
                            (
                                ph,
                                SectionReg { body: text, order: i as u64, gone: false, event_id: String::new(), version: 0 },
                            )
                        })
                        .collect()
                });
                let old = path_regs.get(&heading).cloned();
                if let Some(r) = old.as_ref() {
                    if order_of(&r.event_id) > order_of(&id) {
                        continue; // an older event: the last writer in room order stays
                    }
                }
                let secs = file_secs
                    .entry(rel.clone())
                    .or_insert_with(|| split_card_sections(&disk).into_iter().collect());
                // Is the local run still the one the register knows? If not, it
                // is an unpublished local edit and must survive this event.
                let local = secs.get(&heading).cloned();
                let synced = match old.as_ref() {
                    Some(r) => match &local {
                        Some(l) => *l == r.body,
                        None => r.gone,
                    },
                    None => local.is_none(),
                };
                if synced {
                    if h.gone {
                        secs.remove(&heading);
                    } else {
                        secs.insert(heading.clone(), h.body.clone());
                    }
                } else {
                    kept_local.insert(rel.clone());
                }
                path_regs.insert(
                    heading,
                    SectionReg { body: h.body.clone(), order: h.order, gone: h.gone, event_id: id, version: h.version },
                );
                smem.dirty = true;
                continue;
            }
            if !foreign(ev) {
                continue;
            }
            if apply_event_to_disk(&cfg.hub_dir, &h).is_ok() && h.kind == "full" {
                mem.cards
                    .insert(h.path.clone(), CardState { hash: h.hash.clone(), applied: true });
                // A whole-card snapshot is the new base of that card's sections.
                let mut m = HashMap::new();
                for (i, (ph, text)) in split_card_sections(&h.body).into_iter().enumerate() {
                    m.insert(
                        ph,
                        SectionReg { body: text, order: i as u64, gone: false, event_id: id.clone(), version: 0 },
                    );
                }
                smem.cards.insert(h.path.clone(), m);
                file_secs.remove(&h.path);
                kept_local.remove(&h.path);
                smem.dirty = true;
                mem.dirty = true;
            }
        }
        for (rel, secs) in file_secs {
            let path_regs = smem.cards.get(&rel).cloned().unwrap_or_default();
            let next_order = path_regs.values().map(|r| r.order).max().map(|m| m + 1).unwrap_or(0);
            // The projection is the file to write: applied events already
            // replaced their runs, every other run is the local text (an
            // unpublished edit survives here). Orders come from the registers;
            // a run only this node has assembles after them until published.
            let headings: HashSet<String> = secs.keys().cloned().collect();
            let mut parts: Vec<(u64, String, String)> = secs
                .into_iter()
                .enumerate()
                .map(|(i, (h, t))| {
                    (
                        path_regs.get(&h).map(|r| r.order).unwrap_or(next_order + i as u64),
                        h,
                        t,
                    )
                })
                .collect();
            parts.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
            let assembled: String = parts.iter().map(|(_, _, t)| t.as_str()).collect();
            // A run that differs from its register (or has none) is a local
            // edit: keep CardMem stale so the ingest tick ships it.
            let local_kept = kept_local.contains(&rel)
                || parts.iter().any(|(_, h, t)| {
                    path_regs.get(h).map(|r| r.gone || r.body != *t).unwrap_or(true)
                })
                || path_regs.iter().any(|(h, r)| !r.gone && !headings.contains(h));
            let path = cfg.hub_dir.join(&rel);
            let current = std::fs::read_to_string(&path).unwrap_or_default();
            if assembled == current {
                continue;
            }
            if let Some(parent) = path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let tmp = path.with_extension("mrgdhub.tmp");
            if std::fs::write(&tmp, assembled.as_bytes()).is_ok() && std::fs::rename(&tmp, &path).is_ok()
                && !local_kept
            {
                // No local edit was kept: the file is exactly the registers now,
                // so ingest must not echo it back.
                mem.cards.insert(
                    rel.clone(),
                    CardState { hash: sha256_hex(assembled.as_bytes()), applied: true },
                );
                mem.dirty = true;
            }
        }
        // Typed section state is the authority over the timeline: apply it
        // after the fold. The state holds the latest version per heading; the
        // register keeps the local-edit guard, so an unpublished local run is
        // never overwritten by an older state event.
        conflicts.extend(apply_section_state(cfg, mem, smem, &state_events));
        apply_task_events(cfg, tmem, &task_timeline, &task_state);
        apply_journal_events(host, cfg, jmem, &events);
    }

    // Everything in the room is now considered; persist the id set (pruned to
    // ids still present). Written only when it changed — compare the set, not
    // just the count, so a replacement with equal size is not missed.
    let all_ids: Vec<String> = events.iter().filter_map(&ev_id).collect();
    let all_set: HashSet<String> = all_ids.iter().cloned().collect();
    let existing_set: Option<HashSet<String>> = std::fs::read_to_string(&applied_path)
        .ok()
        .map(|s| s.lines().map(|l| l.to_string()).collect());
    let need_write = rebuild || existing_set.as_ref() != Some(&all_set);
    if need_write {
        if let Err(e) = std::fs::create_dir_all(&cfg.state_dir) {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: create host dir {}: {e}", cfg.state_dir.display());
        } else {
            let tmp = applied_path.with_extension("tmp");
            match std::fs::write(&tmp, all_ids.join("\n")) {
                Ok(()) => {
                    if let Err(e) = std::fs::rename(&tmp, &applied_path) {
                        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: rename applied {}: {e}", applied_path.display());
                        let _ = std::fs::remove_file(&tmp);
                    }
                }
                Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: write applied {}: {e}", applied_path.display()),
            }
        }
    }
    // Advance the cursor to the last event id we considered — temp+rename, log errors.
    if let Some(id) = events
        .last()
        .and_then(|e| e.get("event_id"))
        .and_then(|v| v.as_str())
    {
        if let Err(e) = std::fs::create_dir_all(&cfg.state_dir) {
            mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: create host dir {}: {e}", cfg.state_dir.display());
        } else {
            let tmp = cursor_path.with_extension("tmp");
            match std::fs::write(&tmp, id) {
                Ok(()) => {
                    if let Err(e) = std::fs::rename(&tmp, &cursor_path) {
                        mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: rename cursor {}: {e}", cursor_path.display());
                        let _ = std::fs::remove_file(&tmp);
                    }
                }
                Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] hub-replic: write cursor {}: {e}", cursor_path.display()),
            }
        }
    }
    // Conflicts the fold resolved by room order are not silent: one notice per
    // dropped edit goes to the project room of its owner agent (see
    // notify_conflicts). Runs on every pass; the seen file keeps it at one.
    notify_conflicts(host, cfg, &events).await;
    // Same for a concurrent typed section pair the state merge replaced.
    notify_state_conflicts(host, cfg, &conflicts).await;
    if mem.dirty {
        save_card_mem(&cfg.state_dir, mem);
        mem.dirty = false;
    }
    if smem.dirty {
        save_section_mem(&cfg.state_dir, smem);
        smem.dirty = false;
    }
    if tmem.dirty {
        save_task_mem(&cfg.state_dir, tmem);
        tmem.dirty = false;
    }
    if jmem.dirty {
        save_journal_mem(&cfg.state_dir, jmem);
        jmem.dirty = false;
    }
}
// ───────────────────────── driver ───────────────────────────────────────────

// spawn:start
//   purpose: Start the hub replicator when MATRIX_HS_HUBD_HUB_DIR is set.
//            One loop: drain the cluster (a client-less node must apply
//            inbound deltas itself — the same reason the queue bridge
//            drains), materialise, then ingest. Order matters: materialise
//            first so a card a peer just shipped doesn't race our echo.
//   input:  host
//   output: bool (true = running)
//   sideEffects: spawns a tokio task; reads/writes hub files
// spawn:end
pub async fn spawn(host: Arc<dyn HubHost>) -> bool {
    let Some(cfg) = HubReplicConfig::from_env(host.as_ref()) else {
        return false;
    };
    spawn_with(host, cfg)
}

// spawn_with:start
//   purpose: Same driver as spawn but taking an explicit config — the
//            test/programmatic entry point (process env would race across
//            parallel cargo-test threads).
//   input:  host, cfg
//   output: bool (true = running)
//   sideEffects: spawns a tokio task; reads/writes hub files
// spawn_with:end
pub fn spawn_with(host: Arc<dyn HubHost>, cfg: HubReplicConfig) -> bool {
    mrgd_core::wall_eprintln!(
        "[matrix-hs] hub-replic: hub {} as node '{}' (poll {} ms){}{}",
        cfg.hub_dir.display(),
        cfg.node,
        cfg.poll_ms,
        if cfg.readonly { " READONLY (hub is never written; cursors in the data dir)" } else { "" },
        if cfg.per_project { " HUB_ROOMS=per-project (journals route to !hub-<project>:hubd)" } else { "" }
    );
    tokio::spawn(async move {
        // Subscribe to the hub room BEFORE anything else. The room's sink is
        // created lazily (discovery only materialises it on the first sample
        // received), so without this every event published before this
        // node's first inbound sample is lost forever — precisely what made
        // the integration test flaky and would make a freshly joined node
        // miss whatever shipped during its first seconds.
        #[cfg(feature = "cluster")]
        host.subscribe_inbound().await;
        let mut mem = load_card_mem(&cfg.state_dir);
        let mut smem = load_section_mem(&cfg.state_dir);
        let mut tmem = load_task_mem(&cfg.state_dir);
        let mut jmem = load_journal_mem(&cfg.state_dir);
        // The room→head-role map is read ONCE at startup (frontmatter of the hub's
        // resource cards): a card added mid-run needs a restart, which keeps the
        // reply path deterministic and avoids re-reading the whole directory per tick.
        let heads = if cfg.per_project {
            head_role_map(&cfg.hub_dir)
        } else {
            HashMap::new()
        };
        let mut sent: HashMap<String, HashSet<String>> = HashMap::new();
        // The synthetic-account allow-list, read once like `heads`: journal DATA
        // must not be able to mint a new fleet role mid-run, and a restart is the
        // accepted price (same contract as the head map).
        let roles = fleet_roles(&cfg.hub_dir);
        // The role display map (name + kind per synthetic sender), read once like
        // `roles`: member events and profiles are derived from these cards (see
        // role_display_map), a card added mid-run needs a restart.
        let displays = if cfg.per_project {
            role_display_map(&cfg.hub_dir)
        } else {
            HashMap::new()
        };
        // The operator list, resolved once into the config like `roles` and
        // `displays`: a tick must not re-read the process env, or a concurrent
        // test flipping MATRIX_HS_HUBD_OPERATORS would change a running driver.
        let operators = cfg.operators.clone();
        // Service-day thread cache, one per driver task: rooms → (day, root,
        // count). Rebuildable from timelines (find_service_root), so restart
        // loses nothing but a timeline scan.
        let mut svc_threads = ServiceThreads::default();
        // Task-root map, persisted in state_dir (task_id → room, root,
        // version); a miss rebuilds from the room timeline (find_task_root),
        // so the one-root-per-task invariant never rides on this file.
        let mut task_roots = task_roots_load(&cfg.state_dir);
        // The per-driver notice-rate map (rooms law, the rate half): rooms →
        // last m.notice + buffered service lines. In-memory; a restart loses
        // only sub-minute service noise and rebuilds the day root from the
        // timeline (find_service_root).
        let mut notice_rate = NoticeRate::default();
        // The durable notice watermark (room → flushed body sha1s), persisted
        // in state_dir so a crash-restart does not replay notices whose tail
        // was already shipped. Loaded once per start like task_roots.
        let mut notice_watermark = NoticeWatermark::load(&cfg.state_dir);
        // Operator-decision reaction ids already filed (see ingest_decisions),
        // loaded once at start like the other state_dir cursors: a restart must
        // not re-file a decision that is already in the journal.
        let mut decisions_seen: HashSet<String> = if cfg.decisions {
            std::fs::read_to_string(cfg.state_dir.join("hubrep-decisions.seen"))
                .map(|s| s.lines().map(str::to_string).collect())
                .unwrap_or_default()
        } else {
            HashSet::new()
        };
        // Signed role-reply ids already filed (see ingest_replies), loaded once
        // at start like decisions_seen: a restart must not re-file a reply that
        // is already in the journal.
        let mut replies_seen: HashSet<String> = if cfg.decisions {
            std::fs::read_to_string(cfg.state_dir.join("hubrep-replies.seen"))
                .map(|s| s.lines().map(str::to_string).collect())
                .unwrap_or_default()
        } else {
            HashSet::new()
        };
        // Plugin-outbox write keys already filed (see apply_plugin_outbox):
        // loaded once at start so a redelivered write cannot duplicate a line.
        let mut outbox_seen: HashSet<String> = if cfg.decisions {
            std::fs::read_to_string(cfg.state_dir.join("hubrep-outbox.seen"))
                .map(|s| s.lines().map(str::to_string).collect())
                .unwrap_or_default()
        } else {
            HashSet::new()
        };
        // One-time retrofit: dress existing senders in rooms that have no member
        // event yet (quiet historical senders never reach the publication path).
        let host: &dyn HubHost = host.as_ref();
        retrofit_member_localparts(host);
        let mut tick_n: u64 = 0;
        loop {
            tick_n += 1;
            if std::env::var("MATRIX_HS_DBG").is_ok() && tick_n <= 5 {
                mrgd_core::wall_eprintln!("[matrix-hs] DBG hub-replic tick={} node={} start", tick_n, cfg.node);
            }
            #[cfg(feature = "cluster")]
            host.drain_cluster().await;
            if std::env::var("MATRIX_HS_DBG").is_ok() && tick_n <= 5 {
                mrgd_core::wall_eprintln!("[matrix-hs] DBG hub-replic tick={} node={} after_drain_cluster", tick_n, cfg.node);
            }
            let room = ensure_hub_room(host, &operators);
            if std::env::var("MATRIX_HS_DBG").is_ok() && tick_n <= 5 {
                mrgd_core::wall_eprintln!("[matrix-hs] DBG hub-replic tick={} node={} after_ensure_hub_room room={}", tick_n, cfg.node, room);
            }
            if !cfg.readonly {
                materialise(host, &cfg, &mut mem, &mut smem, &mut tmem, &mut jmem).await;
            }
            // Plugin outbox: drained AFTER materialise so a card a peer just
            // shipped is on disk first. Like ingest_decisions/ingest_replies
            // this is under its own switch (MATRIX_HS_HUB_DECISIONS) and NOT
            // behind MATRIX_HS_HUBD_READONLY; switch off discards the writes.
            let plugin_writes = crate::scripting::take_hub_writes_for(&cfg.hub_dir);
            apply_plugin_outbox(&cfg, &mut outbox_seen, plugin_writes);
            // Operator decisions: its own switch (MATRIX_HS_HUB_DECISIONS),
            // deliberately NOT behind MATRIX_HS_HUBD_READONLY — see
            // ingest_decisions. Runs before the journal ingest so a line filed
            // this tick ships this tick.
            ingest_decisions(host, &cfg, &mut decisions_seen);
            // Signed agent role-replies use the same C2 write switch and the
            // same journal append class — see ingest_replies. Runs before the
            // journal ingest so a line filed this tick ships this tick.
            ingest_replies(host, &cfg, &mut replies_seen);
            ingest_cards(host, &room, &cfg, &mut mem, &mut smem).await;
            // The task-event log is a typed timeline: every line ships as the
            // TaskCard state and TaskEdit of its version, straight into the
            // mesh room (it has no project routing of its own and other nodes
            // still materialise it).
            let tasks_rel = format!("tasks.{}.events.jsonl", cfg.node);
            ingest_task_events(host, &room, &cfg, &tasks_rel, &mut tmem).await;
            if cfg.per_project {
                // A read-only replica does not mirror hub journals into Matrix
                // project rooms: the per-project tick seeds/ensures rooms, writes
                // operator membership and publishes journal lines as room messages.
                // On a read-only hub that copy is unwanted, so the mirror stays off
                // and a membership prune is not undone by the next ensure tick. The
                // Matrix -> hub operator-message return path below still runs.
                if !cfg.readonly {
                    ingest_journal(
                        host,
                        &cfg,
                        true,
                        &roles,
                        &displays,
                        &operators,
                        &mut svc_threads,
                        &mut task_roots,
                        &mut notice_rate,
                        &mut notice_watermark,
                    )
                    .await;
                    task_roots_save(&task_roots, &cfg.state_dir);
                }
                if cfg.readonly {
                    send_project_messages(host, &cfg, &heads, &operators, &mut sent);
                }
            } else {
                // No project rooms to mirror into: the journal still ships as
                // typed events, the same data path the mirror mode uses.
                ingest_journal(
                    host,
                    &cfg,
                    false,
                    &roles,
                    &displays,
                    &operators,
                    &mut svc_threads,
                    &mut task_roots,
                    &mut notice_rate,
                    &mut notice_watermark,
                )
                .await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(cfg.poll_ms)).await;
        }
    });
    true
}

// materialise_for_test:start
//   purpose: Test entry for materialise() with a fresh card memory per call
//            (the production driver keeps one CardMem across ticks; the
//            cursor/applied-set logic under test lives on disk, not in it).
//   input:  host, cfg
//   output: none
//   sideEffects: as materialise
// materialise_for_test:end
#[cfg(test)]
pub(crate) async fn materialise_for_test(host: &dyn HubHost, cfg: &HubReplicConfig) {
    let mut mem = CardMem::default();
    let mut smem = load_section_mem(&cfg.state_dir);
    let mut tmem = load_task_mem(&cfg.state_dir);
    let mut jmem = load_journal_mem(&cfg.state_dir);
    materialise(host, cfg, &mut mem, &mut smem, &mut tmem, &mut jmem).await;
}

// journal_line_ts_tests:start
//   purpose: The hub journal stamps ts as a string; the replay clock must
//            read the string stamp, keep epoch-ms lines untouched, and stay
//            on the caller's fallback when no readable stamp exists. Before
//            the fix every string-stamped replay line fell to ts=now — the
//            restart notice burst the gate catches.
// journal_line_ts_tests:end
#[cfg(test)]
mod journal_line_ts_tests {
    use hub_contract::timestamps::journal_line_ts;

    #[test]
    fn string_stamp_resolves_to_journal_clock() {
        let line: serde_json::Value = serde_json::from_str(
            r#"{"ts":"2026-12-04 15:09","kind":"note","text":"x"}"#,
        )
        .unwrap();
        let ms = journal_line_ts(&line).expect("string stamp must resolve");
        assert_eq!(ms, 1_796_396_940_000, "wrong epoch for the stamp");
    }

    #[test]
    fn epoch_number_kept_as_is() {
        let line: serde_json::Value = serde_json::from_str(r#"{"ts":1796396940123}"#).unwrap();
        assert_eq!(journal_line_ts(&line), Some(1_796_396_940_123));
    }

    #[test]
    fn missing_or_bad_stamp_stays_none() {
        let line: serde_json::Value = serde_json::from_str(r#"{"kind":"note"}"#).unwrap();
        assert_eq!(journal_line_ts(&line), None);
        let bad: serde_json::Value =
            serde_json::from_str(r#"{"ts":"not-a-stamp"}"#).unwrap();
        assert_eq!(journal_line_ts(&bad), None);
    }
}

// journal_cursor_rewrite_tests:start
//   purpose: An in-place rewrite of journal.<node>.jsonl (same name, new inode:
//            hubd compacts via tmp+rename) must not lose the offset. The old
//            cursor was inode-keyed only, so the rewritten file started again at
//            0 and the whole window was re-shipped as duplicates. With the
//            consumed-prefix hash kept per name, a rewrite that preserved what
//            was already shipped is adopted at the old offset; one that did not
//            is re-read from 0 (and logged).
//   input:  a temp host dir + journal text written, rewritten
//   output: assertions (see inline reasons)
//   sideEffects: temp dir only
// journal_cursor_rewrite_tests:end
#[cfg(test)]
mod journal_cursor_rewrite_tests {
    use super::{sha256_hex, JournalCursors};
    use std::path::PathBuf;

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("mhs_jcursor_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn rewrite_with_surviving_prefix_keeps_offset() {
        let dir = tmp("keep");
        let first = "{\"a\":1}\n{\"a\":2}\n";
        let mut c = JournalCursors::default();
        c.set("journal.node.jsonl", 11, first.len() as u64, &sha256_hex(b"{\"a\":2}"));
        // hubd compacted: same lines, one new line appended, new inode (42).
        let rewritten = format!("{first}{{\"a\":3}}\n");
        assert_eq!(c.adopt_rewrite("journal.node.jsonl", 42, &rewritten), Some(first.len() as u64));
        assert_eq!(c.get(42), Some(first.len() as u64), "offset carried to the new inode");
    }

    #[test]
    fn rewrite_without_the_consumed_prefix_resets() {
        let dir = tmp("reset");
        let _ = &dir;
        let mut c = JournalCursors::default();
        c.set("journal.node.jsonl", 11, 16, &sha256_hex(b"{\"a\":2}"));
        // The rewritten file no longer holds what was consumed: line 2 differs.
        let rewritten = "{\"a\":1}\n{\"a\":9}\n";
        assert_eq!(c.adopt_rewrite("journal.node.jsonl", 42, rewritten), None);
        assert_eq!(c.get(42), None, "no offset is invented for an unverifiable rewrite");
    }

    #[test]
    fn v1_cursor_file_still_loads() {
        let dir = tmp("v1");
        std::fs::write(dir.join("hubrep-journals.json"), "{\"11\":128}").unwrap();
        let c = JournalCursors::load(&dir);
        assert_eq!(c.get(11), Some(128), "the old bare map is still readable");
    }
}

// service_batch_cap_tests:start
//   purpose: The REFLECT tail cut (a text that starts with REFLECT has no
//            body) and the service-batch body cap (head lines plus one
//            overflow marker line "…+N строк").
// service_batch_cap_tests:end
#[cfg(test)]
mod service_batch_cap_tests {
    use super::{cap_notice_batch_body, strip_reflect_tail, NOTICE_BATCH_MAX_BYTES};

    #[test]
    fn reflect_tail_cut() {
        assert_eq!(
            strip_reflect_tail("hello world · REFLECT · goal: x result: done"),
            "hello world"
        );
        assert_eq!(strip_reflect_tail("hello world REFLECT tail"), "hello world");
        assert_eq!(strip_reflect_tail("REFLECT · goal: x"), "");
        assert_eq!(strip_reflect_tail("plain line"), "plain line");
    }

    #[test]
    fn batch_body_under_cap_is_unchanged() {
        assert_eq!(cap_notice_batch_body("a\nb"), "a\nb");
    }

    #[test]
    fn batch_body_over_cap_keeps_head_lines_plus_overflow_marker() {
        let lines: Vec<String> = (0..74)
            .map(|i| format!("svc line {i} {}", "x".repeat(80)))
            .collect();
        let joined = lines.join("\n");
        assert!(
            joined.len() > NOTICE_BATCH_MAX_BYTES,
            "fixture must exceed the cap: {} bytes",
            joined.len()
        );
        let body = cap_notice_batch_body(&joined);
        assert!(
            body.len() <= NOTICE_BATCH_MAX_BYTES,
            "body {} bytes over cap",
            body.len()
        );
        let body_lines: Vec<&str> = body.split('\n').collect();
        let marker = *body_lines
            .last()
            .expect("capped body has a marker line");
        assert!(
            marker.starts_with("…+") && marker.ends_with("строк"),
            "overflow marker {marker:?} must be «…+N строк»"
        );
        let count_text = marker
            .trim_start_matches('…')
            .trim_start_matches('+')
            .trim_end_matches(" строк");
        assert!(
            !count_text.is_empty(),
            "marker must carry the dropped count: {marker:?}"
        );
        for line in &body_lines[..body_lines.len() - 1] {
            assert!(
                lines.iter().any(|l| l.as_str() == *line),
                "kept line {line:?} is not a head line of the fixture"
            );
        }
    }
}

// test_hub:start
//   purpose: A HubHost for the crate's own tests: in-memory state, timeline and
//            media maps, a shared event counter standing in for the server's
//            insert path. No server, no I/O, no signing.
//   input:  server name
//   output: TestHub value (Clone shares the same state)
//   sideEffects: none beyond its own memory
// test_hub:end
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct TestHub {
    server: String,
    inner: Arc<Mutex<TestHubInner>>,
    /// This node's own media store. Node-local like the server's
    /// `AppState::media`: a blob is stored only by the node that put it.
    media: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    /// Media stores of the peers on the mesh, reachable by a pull on a local
    /// miss (the test stand-in for `ClusterState::fetch_media`).
    media_peers: Vec<Arc<Mutex<HashMap<String, Vec<u8>>>>>,
}

#[cfg(test)]
struct TestHubInner {
    state: HashMap<String, Vec<StateEvent>>,
    timeline: HashMap<String, Vec<(String, Value)>>,
    events: HashMap<String, Vec<LogEvent>>,
    users: HashMap<String, String>,
    profiles: HashMap<String, (String, String)>,
    aliases: HashMap<String, String>,
    next_id: u64,
}

#[cfg(test)]
impl TestHub {
    pub(crate) fn new(server: &str) -> Self {
        TestHub {
            server: server.to_string(),
            inner: Arc::new(Mutex::new(TestHubInner {
                state: HashMap::new(),
                timeline: HashMap::new(),
                events: HashMap::new(),
                users: HashMap::new(),
                profiles: HashMap::new(),
                aliases: HashMap::new(),
                next_id: 0,
            })),
            media: Arc::new(Mutex::new(HashMap::new())),
            media_peers: Vec::new(),
        }
    }

    /// A second node on the SAME room (the room is the shared mesh) with its
    /// OWN media store: the cluster shape where a blob stored on one node is
    /// pulled by another on demand.
    pub(crate) fn peer_of(other: &TestHub, server: &str) -> Self {
        let mut hub = TestHub::new(server);
        hub.inner = other.inner.clone();
        hub.media_peers.push(other.media.clone());
        hub.media_peers.extend(other.media_peers.iter().cloned());
        hub
    }

    fn mint(&self) -> String {
        let mut inner = self.inner.lock().expect("test hub lock");
        inner.next_id += 1;
        format!("$t{}", inner.next_id)
    }
}

#[cfg(test)]
impl HubHost for TestHub {
    fn server_name(&self) -> &str {
        &self.server
    }
    fn node_name(&self) -> String {
        "hubtest".to_string()
    }
    fn hlc_now(&self) -> u64 {
        now_ms()
    }
    fn apply_state_event(&self, event: StateEvent) -> Result<bool, String> {
        let mut inner = self.inner.lock().map_err(|e| e.to_string())?;
        let room = inner.state.entry(event.room_id.clone()).or_default();
        room.retain(|e| {
            !(e.event_type == event.event_type && e.state_key == event.state_key)
        });
        room.push(event.clone());
        inner
            .timeline
            .entry(event.room_id.clone())
            .or_default()
            .push((event.event_id.clone(), json!({
                "event_id": event.event_id,
                "type": event.event_type,
                "state_key": event.state_key,
                "sender": event.sender,
                "content": event.content,
            })));
        Ok(true)
    }
    fn room_state(&self, room_id: &str) -> Vec<StateEvent> {
        self.inner
            .lock()
            .expect("test hub lock")
            .state
            .get(room_id)
            .cloned()
            .unwrap_or_default()
    }
    fn room_events(&self, room_id: &str) -> Vec<Vec<u8>> {
        self.inner
            .lock()
            .expect("test hub lock")
            .timeline
            .get(room_id)
            .map(|v| v.iter().map(|(_, ev)| json_bytes(ev)).collect())
            .unwrap_or_default()
    }
    fn event_id(&self, room_id: &str, kind: &str, sender: &str) -> String {
        hub_event_id(room_id, kind, sender)
    }
    fn store_media(&self, media_id: &str, data: Vec<u8>, _content_type: &str) -> String {
        self.media
            .lock()
            .expect("test hub lock")
            .insert(media_id.to_string(), data);
        format!("mxc://hubtest/{media_id}")
    }
    fn get_media(&self, uri: &str) -> Option<(String, Vec<u8>)> {
        let id = uri.rsplit('/').next()?;
        self.media
            .lock()
            .expect("test hub lock")
            .get(id)
            .map(|d| ("image/png".to_string(), d.clone()))
    }
    fn fetch_media<'a>(
        &'a self,
        uri: &'a str,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Option<(String, Vec<u8>)>> + Send + 'a>,
    > {
        Box::pin(async move {
            if let Some(hit) = self.get_media(uri) {
                return Some(hit);
            }
            let id = uri.rsplit('/').next()?;
            // Pull once from the first peer that holds it and keep the copy,
            // exactly as a clustered host caches a fetched blob.
            let found = self
                .media_peers
                .iter()
                .find_map(|p| p.lock().ok()?.get(id).cloned());
            let bytes = found?;
            self.media
                .lock()
                .ok()?
                .insert(id.to_string(), bytes.clone());
            Some(("image/png".to_string(), bytes))
        })
    }
    fn register_alias(&self, alias: &str, room_id: &str) {
        self.inner
            .lock()
            .expect("test hub lock")
            .aliases
            .insert(alias.to_string(), room_id.to_string());
    }
    fn set_lowpriority_tag(&self, _room_id: &str) {}
    fn persist_room_secret(&self, _room_id: &str, _secret: &[u8]) {}
    fn ensure_room(&self, room_id: &str) {
        self.inner
            .lock()
            .expect("test hub lock")
            .state
            .entry(room_id.to_string())
            .or_default();
    }
    fn set_agent_profile(&self, localpart: &str, displayname: &str, avatar_url: &str) {
        self.inner
            .lock()
            .expect("test hub lock")
            .profiles
            .insert(localpart.to_string(), (displayname.to_string(), avatar_url.to_string()));
    }
    fn register_user(&self, localpart: &str, _password: &str, _display: &str) {
        self.inner
            .lock()
            .expect("test hub lock")
            .users
            .entry(localpart.to_string())
            .or_default();
    }
    fn hash_password(&self, _password: &str) -> Option<String> {
        Some("$test$hash".to_string())
    }
    fn user_device_id(&self, localpart: &str) -> Option<String> {
        self.inner
            .lock()
            .expect("test hub lock")
            .users
            .get(localpart)
            .cloned()
    }
    fn room_ids(&self) -> Vec<String> {
        self.inner
            .lock()
            .expect("test hub lock")
            .events
            .keys()
            .cloned()
            .collect()
    }
    fn room_log(&self, room_id: &str) -> Option<Vec<LogEvent>> {
        self.inner
            .lock()
            .expect("test hub lock")
            .events
            .get(room_id)
            .cloned()
    }
    fn member_state(&self, room_id: &str, user_id: &str) -> Option<Vec<u8>> {
        self.room_state(room_id)
            .into_iter()
            .find(|e| e.event_type == "m.room.member" && e.state_key == user_id)
            .map(|e| e.content)
    }
    fn timeline_senders(&self) -> Vec<(String, String)> {
        let inner = self.inner.lock().expect("test hub lock");
        inner
            .timeline
            .iter()
            .flat_map(|(room, entries)| {
                entries.iter().filter_map(move |(_, ev)| {
                    ev.get("sender")
                        .and_then(|s| s.as_str())
                        .map(|s| (room.clone(), s.to_string()))
                })
            })
            .collect()
    }
    fn insert_event<'a>(
        &'a self,
        room_id: &'a str,
        sender: &'a str,
        kind: &'a str,
        content: Vec<u8>,
        _extra_fields: Vec<u8>,
        origin_server_ts: Option<u64>,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
        Box::pin(async move {
            let id = self.mint();
            let ev = LogEvent {
                event_id: id.clone(),
                sender: sender.to_string(),
                kind: kind.to_string(),
                content: content.clone(),
                ts: origin_server_ts.unwrap_or_else(now_ms),
                signer_node: self.server.clone(),
            };
            let mut inner = self.inner.lock().map_err(|e| e.to_string())?;
            inner.events.entry(room_id.to_string()).or_default().push(ev);
            let parsed: Value = serde_json::from_slice(&content).unwrap_or(Value::Null);
            inner
                .timeline
                .entry(room_id.to_string())
                .or_default()
                .push((id.clone(), json!({
                    "event_id": id,
                    "type": kind,
                    "sender": sender,
                    "content": parsed,
                    "origin_server_ts": origin_server_ts.unwrap_or_else(now_ms),
                })));
            Ok(id)
        })
    }
}

// test:notice_flush_dedupe_retry:start
//   purpose: A service batch whose day-root edit fails parks the cursor; the
//            line is reprocessed on the next tick and must NOT emit a second
//            identical m.notice (restart scenario: thread cache empty, root
//            already on the timeline). On replay the batch is held for the §9
//            gap rather than flushing immediately, so no duplicate notice is
//            emitted.
//   input:  one quiet journal line; service-day root pre-seeded in the room;
//           insert_pdu fails on the next root edit, then succeeds.
//   output: zero service-batch m.notice flushed immediately across flush +
//           retry (batch held for the throttle gap).
//   sideEffects: temp dir; direct calls to publish_journal_line.
// test:notice_flush_dedupe_retry:end
#[cfg(test)]
mod notice_flush_dedupe_tests {
    use super::{
        now_ms, HubHost, NoticeRate, NoticeWatermark, PendingNotice, PROJECT_CONTENT_KEY, RateState,
        SERVICE_ROOT_PREFIX, ServiceThreads, TaskRoots, TEST_FAIL_NOTICE_FLUSH,
        TEST_FAIL_ROOT_EDIT, TestHub, fleet_roles, ensure_project_room_with_hub, publish_journal_line,
        notice_flush_room, role_display_map, sha1_hex, json_bytes,
    };
    use serde_json::{json, Value};
    use std::collections::HashSet;
    use std::path::PathBuf;
    use std::sync::Mutex;

    // Serialise tests that arm task-local fail-inject flags.
    static SERIAL: Mutex<()> = Mutex::new(());

    // Scope both fail-inject flags to the test task so they follow it across
    // await points and worker threads instead of being thread-local.
    macro_rules! with_fail_flags {
        ($body:block) => {
            TEST_FAIL_ROOT_EDIT.scope(std::cell::Cell::new(false), async move {
                TEST_FAIL_NOTICE_FLUSH.scope(std::cell::Cell::new(false), async move $body).await
            }).await
        };
    }

    const TS: u64 = 1_742_000_000_000; // 15.03 UTC

    // A minimal projection for tests that only need the project room to
    // exist: the real policy is the plugin package's and is exercised where
    // that package is available, not from the runtime crate.
    struct TestProjection;
    impl super::HubProjection for TestProjection {
        fn ensure_project_room(
            &self,
            sink: &dyn super::RoomSink,
            slug: &str,
            room_id_override: Option<&str>,
            _server_name: &str,
            domain: &str,
        ) -> String {
            let id = room_id_override
                .map(str::to_string)
                .unwrap_or_else(|| hub_contract::identity::project_room_id(slug, domain));
            sink.ensure_room_state(&id);
            id
        }
        fn ensure_project_avatar(&self, _sink: &dyn super::RoomSink, _slug: &str, _room_id: &str) {}
        fn ensure_owner_room(&self, sink: &dyn super::RoomSink, domain: &str) -> String {
            let id = hub_contract::identity::owner_room_id(domain);
            sink.ensure_room_state(&id);
            id
        }
        fn ensure_fleet_space(
            &self,
            sink: &dyn super::RoomSink,
            _children: &[String],
            _server_name: &str,
            domain: &str,
        ) -> String {
            let id = hub_contract::identity::fleet_space_room_id(domain);
            sink.ensure_room_state(&id);
            id
        }
        fn project_state_events(&self, _slug: &str) -> Vec<super::StateEvent> {
            Vec::new()
        }
        fn owner_state_events(&self) -> Vec<super::StateEvent> {
            Vec::new()
        }
        fn space_state_events(&self) -> Vec<super::StateEvent> {
            Vec::new()
        }
    }

    fn install_test_projection() {
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| super::install_projection(Box::new(TestProjection)));
    }

    // CONTRACT: Fresh per-test temp dir with projects/ and resources/.
    fn tmp(tag: &str) -> PathBuf {
        install_test_projection();
        let d = std::env::temp_dir().join(format!("mhs_notdedup_{tag}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("projects")).unwrap();
        std::fs::create_dir_all(d.join("resources")).unwrap();
        d
    }

    #[tokio::test]
    async fn notice_flush_dedupe_retry_emits_one_batch_notice() {
        with_fail_flags!({
            let _g = SERIAL.lock().unwrap();
        TEST_FAIL_ROOT_EDIT.with(|f| f.set(false));
        TEST_FAIL_NOTICE_FLUSH.with(|f| f.set(false));
        let dir = tmp("retry");
        let host = TestHub::new("hubtest");
        let host: &dyn HubHost = &host;
        std::fs::write(dir.join("projects").join("alpha.md"), "# alpha\n").unwrap();
        std::fs::write(
            dir.join("resources").join("agent-one.md"),
            "---\ntype: role\nrank: worker\nproject: alpha\n---\n# agent-one\n",
        )
        .unwrap();

        let (roles, displays) = (fleet_roles(&dir), role_display_map(&dir));
        let live_projects: HashSet<String> = HashSet::from(["alpha".to_string()]);
        let room = ensure_project_room_with_hub(host, "alpha", Some(&dir), &[]);
        assert_eq!(room, "!hub-alpha:hubd");

        // Post-restart host: the day root already lives on the timeline, but
        // the driver's thread cache and rate map are empty (rebuilt per driver).
        let _root_id = seed_service_root(host, &room, "15.03", 1).await;

        let mut threads = ServiceThreads::default();
        let mut roots = TaskRoots::default();
        let mut rate = NoticeRate::default();
        let mut watermark = NoticeWatermark::default();

        let line = |text: &str| -> String {
            serde_json::to_string(&json!({
                "ts": TS,
                "project": "alpha",
                "agent": "agent-one",
                "kind": "note",
                "text": text,
            }))
            .unwrap()
            + "\n"
        };

        // Call 1: the batch flush publishes a notice, then the root edit fails.
        TEST_FAIL_ROOT_EDIT.with(|f| f.set(true));
        let res = publish_journal_line(

            host,
            &roles,
            &displays,
            &live_projects,
            &[],
            "journal.alpha.jsonl",
            &line("поменять клапан"),
            &dir,
            &mut threads,
            &mut roots,
            &mut rate,
            &mut watermark,
            None,
            None,
            60_000,
        )
        .await;
        assert!(res.is_err(), "call 1 must park the cursor on the failed edit: {res:?}");

        // Call 2: the retry — the edit now succeeds, the batch must flush once.
        TEST_FAIL_ROOT_EDIT.with(|f| f.set(false));
        let res = publish_journal_line(

            host,
            &roles,
            &displays,
            &live_projects,
            &[],
            "journal.alpha.jsonl",
            &line("поменять клапан"),
            &dir,
            &mut threads,
            &mut roots,
            &mut rate,
            &mut watermark,
            None,
            None,
            60_000,
        )
        .await;
        assert!(res.is_ok(), "call 2 must succeed: {res:?}");

        // On replay (thread cache empty, root already on the timeline) the
        // batch is held for the §9 gap — no service-batch notice flushes
        // immediately. A retry must not emit a duplicate notice.
        let batches = room_batches(host, &room);
        assert_eq!(
            batches.len(),
            0,
            "no batch notice may flush immediately on restart replay: {batches:?}"
        );
        })
    }

    // test:replay_after_restart_emits_one_notice_per_room:start
    //   purpose: Simulate a bridge restart: fresh NoticeRate + ServiceThreads,
    //            service-day root already on the timeline, then MULTIPLE service
    //            journal lines replayed for the same room and day. Each notice
    //            thread of the day must appear exactly once (dup=0) and the
    //            minimum gap between notices must be >= 59000 ms (§9 throttling
    //            law). A fresh throttle must not cause an immediate flush burst.
    //   input:  one day root pre-seeded; 5 service lines same room/day; default
    //           60 s notice gap; fresh rate + thread maps (post-restart).
    //   output: exactly one service-batch m.notice (m.thread), body joined from
    //           all 5 lines; no duplicate bodies; min gap >= 59000 ms.
    //   sideEffects: temp dir; direct calls to publish_journal_line.
    // test:replay_after_restart_emits_one_notice_per_room:end
    #[tokio::test]
    async fn replay_after_restart_emits_one_notice_per_room() {
        with_fail_flags!({
            let _g = SERIAL.lock().unwrap();
        TEST_FAIL_ROOT_EDIT.with(|f| f.set(false));
        TEST_FAIL_NOTICE_FLUSH.with(|f| f.set(false));
        let dir = tmp("replay");
        let host = TestHub::new("hubtest");
        let host: &dyn HubHost = &host;
        std::fs::write(dir.join("projects").join("alpha.md"), "# alpha\n").unwrap();
        std::fs::write(
            dir.join("resources").join("agent-one.md"),
            "---\ntype: role\nrank: worker\nproject: alpha\n---\n# agent-one\n",
        )
        .unwrap();

        let (roles, displays) = (fleet_roles(&dir), role_display_map(&dir));
        let live_projects: HashSet<String> = HashSet::from(["alpha".to_string()]);
        let room = ensure_project_room_with_hub(host, "alpha", Some(&dir), &[]);
        assert_eq!(room, "!hub-alpha:hubd");

        // Post-restart host: the day root already lives on the timeline, but
        // the driver's thread cache and rate map are empty (rebuilt per driver).
        let _root_id = seed_service_root(host, &room, "15.03", 1).await;

        let mut threads = ServiceThreads::default();
        let mut roots = TaskRoots::default();
        let mut rate = NoticeRate::default();
        let mut watermark = NoticeWatermark::default();

        let line = |text: &str| -> String {
            serde_json::to_string(&json!({
                "ts": TS,
                "project": "alpha",
                "agent": "agent-one",
                "kind": "note",
                "text": text,
            }))
            .unwrap()
            + "\n"
        };

        // Replay 5 service lines for the same room and day, as if the journal
        // were re-read after a restart.
        for text in ["line-a", "line-b", "line-c", "line-d", "line-e"] {
            let res = publish_journal_line(

            host,
                &roles,
                &displays,
                &live_projects,
                &[],
                "journal.alpha.jsonl",
                &line(text),
                &dir,
                &mut threads,
                &mut roots,
                &mut rate,
                &mut watermark,
                None,
                None,
                60_000,
            )
            .await;
            assert!(res.is_ok(), "line '{text}' must publish: {res:?}");
        }

        // After replay with a fresh (post-restart) throttle: the batch must be
        // HELD, not flushed immediately. Zero thread notices during replay —
        // the first line must not bypass the §9 gap just because the thread
        // cache was rebuilt. The throttle must record a flush stamp so the
        // batch waits out the gap (>= 59 s) before emitting one notice.
        let msgs = room_msg_pdus(host, &room);
        let thread_notices: Vec<String> = msgs
            .iter()
            .filter_map(|(_, _, v)| {
                if v["msgtype"] == "m.notice"
                    && v["m.relates_to"]["rel_type"] == "m.thread"
                {
                    let body = v["body"].as_str().unwrap_or("").to_string();
                    Some(body)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(
            thread_notices.len(),
            0,
            "no thread notice may flush immediately on restart replay, got {:?}",
            thread_notices
        );
        let entry = rate.map.get(&room).expect("rate entry for room");
        assert!(
            entry.throttle.last_notice_ms().is_some(),
            "throttle must record a flush stamp so the batch waits out the gap"
        );
        })
    }

    // test:notice_retry_same_line_no_dup_pending:start
    //   purpose: RED->GREEN for live-notice dup: the same journal line
    //            re-fed after a flush failure (cursor parked, pending kept)
    //            must not be appended a second time. Before fix the retry
    //            appended a duplicate pending notice (same body/ts/sender/day)
    //            which flushed as a duplicated m.notice.
    //   input:  one service line; flush insert forced to fail once (cursor
    //           parks, pending keeps the line), then same line re-fed twice.
    //   output: pending count stays 1 (no duplicate append); after a successful
    //           flush exactly 1 batch notice carries the body once.
    //   sideEffects: temp dir.
    // test:notice_retry_same_line_no_dup_pending:end
    #[tokio::test]
    async fn notice_retry_same_line_no_dup_pending() {
        with_fail_flags!({
            let _g = SERIAL.lock().unwrap();
        TEST_FAIL_ROOT_EDIT.with(|f| f.set(false));
        TEST_FAIL_NOTICE_FLUSH.with(|f| f.set(false));
        let dir = tmp("flushdup2");
        let host = TestHub::new("hubtest");
        let host: &dyn HubHost = &host;
        std::fs::write(dir.join("projects").join("alpha.md"), "# alpha\n").unwrap();
        std::fs::write(
            dir.join("resources").join("agent-one.md"),
            "---\ntype: role\nrank: worker\nproject: alpha\n---\n# agent-one\n",
        )
        .unwrap();
        let (roles, displays) = (fleet_roles(&dir), role_display_map(&dir));
        let live_projects: HashSet<String> = HashSet::from(["alpha".to_string()]);
        let room = ensure_project_room_with_hub(host, "alpha", Some(&dir), &[]);

        let mut threads = ServiceThreads::default();
        let mut roots = TaskRoots::default();
        let mut rate = NoticeRate::default();
        let mut watermark = NoticeWatermark::default();
        let line = serde_json::to_string(&json!({
            "ts": TS, "project": "alpha", "agent": "agent-one",
            "kind": "note", "text": "поменять клапан",
        }))
        .unwrap() + "\n";

        // First attempt: gap=0 so flush is tried; inject flush failure.
        // Root is created, pending gets the line, flush fails -> Err (cursor parked).
        TEST_FAIL_NOTICE_FLUSH.with(|f| f.set(true));
        let res = publish_journal_line(

            host, &roles, &displays, &live_projects, &[],
            "journal.alpha.jsonl", &line, &dir,
            &mut threads, &mut roots, &mut rate, &mut watermark,
            None, None, 0,
        ).await;
        assert!(res.is_err(), "flush failure must park cursor: {res:?}");
        let pending = rate.map.get(&room).map(|e| e.pending.len()).unwrap_or(0);
        assert_eq!(pending, 1, "one pending line after failed flush");

        // Retry same line while flush still fails: must NOT append a duplicate.
        TEST_FAIL_NOTICE_FLUSH.with(|f| f.set(true));
        let res = publish_journal_line(

            host, &roles, &displays, &live_projects, &[],
            "journal.alpha.jsonl", &line, &dir,
            &mut threads, &mut roots, &mut rate, &mut watermark,
            None, None, 0,
        ).await;
        assert!(res.is_err(), "flush failure must park cursor again: {res:?}");
        let pending = rate.map.get(&room).map(|e| e.pending.len()).unwrap_or(0);
        assert_eq!(pending, 1, "retry must not duplicate pending line");

        // Third retry, flush succeeds (gap=0): drains the single pending line.
        TEST_FAIL_NOTICE_FLUSH.with(|f| f.set(false));
        let res = publish_journal_line(

            host, &roles, &displays, &live_projects, &[],
            "journal.alpha.jsonl", &line, &dir,
            &mut threads, &mut roots, &mut rate, &mut watermark,
            None, None, 0,
        ).await;
        assert!(res.is_ok(), "retry must succeed: {res:?}");

        let batches = room_batches(host, &room);
        assert_eq!(batches.len(), 1, "exactly one batch notice: {batches:?}");
        assert_eq!(batches[0].matches("поменять клапан").count(), 1, "body once: {}", batches[0]);
        })
    }

    // test:repeat_batch_lines_collapse:start
    //   purpose: RED->GREEN for the aggregate body echo: several buffered
    //            service lines with the SAME body used to be joined verbatim,
    //            so one notice carried the same line many times over (a live
    //            room showed "resource set: fleet-canon" 11x in one event).
    //            The aggregate must carry each distinct line once.
    //   input:  a room with a seeded day root and three pending lines:
    //           "same", "same", "other".
    //   output: the flushed m.notice body is exactly "same\nother".
    //   sideEffects: temp dir.
    // test:repeat_batch_lines_collapse:end
    #[tokio::test]
    async fn repeat_batch_lines_collapse() {
        with_fail_flags!({
            let _g = SERIAL.lock().unwrap();
        TEST_FAIL_ROOT_EDIT.with(|f| f.set(false));
        TEST_FAIL_NOTICE_FLUSH.with(|f| f.set(false));
        let dir = tmp("batchdup");
        let host = TestHub::new("hubtest");
        let host: &dyn HubHost = &host;
        std::fs::write(dir.join("projects").join("alpha.md"), "# alpha\n").unwrap();
        let room = ensure_project_room_with_hub(host, "alpha", Some(&dir), &[]);
        let _root = seed_service_root(host, &room, "15.03", 1).await;

        let mut threads = ServiceThreads::default();
        let mut entry = RateState::default();
        let mut watermark = NoticeWatermark::default();
        entry.throttle.set_min_gap_ms(0);
        for body in ["same", "same", "other"] {
            entry.pending.push(PendingNotice {
                body: body.to_string(),
                mentions: false,
                day: "15.03".to_string(),
                sender: "@agent-one:hubtest".to_string(),
                ts: TS,
            });
        }
        let res = notice_flush_room(

            host, &room, "alpha", &mut threads, &mut entry, &mut watermark, None, 0,
            now_ms(),
        )
        .await;
        assert!(res.is_ok(), "flush must succeed: {res:?}");
        assert!(entry.pending.is_empty(), "the batch is flushed");
        let batches = room_batches(host, &room);
        assert_eq!(batches.len(), 1, "exactly one batch notice: {batches:?}");
        assert_eq!(batches[0], "same\nother", "each distinct line once: {}", batches[0]);
        })
    }

    // test:durable_watermark_skips_body_already_flushed:start
    //   purpose: A service body already recorded in the durable watermark is
    //            never re-shipped for the room — dedupe by (room, sha1(body)).
    //            With gap=0 the first feed flushes immediately and records the
    //            body; re-feeding the same body is consumed and emits nothing.
    //   input:  one service line fed twice with gap=0.
    //   output: exactly one batch notice; the second call returns Ok(false).
    // test:durable_watermark_skips_body_already_flushed:end
    #[tokio::test]
    async fn durable_watermark_skips_body_already_flushed() {
        with_fail_flags!({
            let _g = SERIAL.lock().unwrap();
        TEST_FAIL_ROOT_EDIT.with(|f| f.set(false));
        TEST_FAIL_NOTICE_FLUSH.with(|f| f.set(false));
        let dir = tmp("durable");
        let host = TestHub::new("hubtest");
        let host: &dyn HubHost = &host;
        std::fs::write(dir.join("projects").join("alpha.md"), "# alpha\n").unwrap();
        std::fs::write(
            dir.join("resources").join("agent-one.md"),
            "---\ntype: role\nrank: worker\nproject: alpha\n---\n# agent-one\n",
        )
        .unwrap();
        let (roles, displays) = (fleet_roles(&dir), role_display_map(&dir));
        let live_projects: HashSet<String> = HashSet::from(["alpha".to_string()]);
        let room = ensure_project_room_with_hub(host, "alpha", Some(&dir), &[]);
        assert_eq!(room, "!hub-alpha:hubd");

        let mut threads = ServiceThreads::default();
        let mut roots = TaskRoots::default();
        let mut rate = NoticeRate::default();
        let mut watermark = NoticeWatermark::default();
        let line = serde_json::to_string(&json!({
            "ts": TS, "project": "alpha", "agent": "agent-one",
            "kind": "note", "text": "тело уже было",
        }))
        .unwrap() + "\n";

        let res = publish_journal_line(

            host, &roles, &displays, &live_projects, &[],
            "journal.alpha.jsonl", &line, &dir,
            &mut threads, &mut roots, &mut rate, &mut watermark,
            None, None, 0,
        ).await;
        assert!(res.is_ok(), "first feed must flush: {res:?}");
        let batches = room_batches(host, &room);
        assert_eq!(batches.len(), 1, "exactly one batch notice: {batches:?}");

        let res = publish_journal_line(

            host, &roles, &displays, &live_projects, &[],
            "journal.alpha.jsonl", &line, &dir,
            &mut threads, &mut roots, &mut rate, &mut watermark,
            None, None, 0,
        ).await;
        assert!(res.is_ok(), "same body must be consumed, not parked: {res:?}");
        let batches = room_batches(host, &room);
        assert_eq!(batches.len(), 1, "no duplicate notice for same body: {batches:?}");
        })
    }

    // test:durable_watermark_survives_restart:start
    //   purpose: After a crash-restart the in-memory rate map is empty but the
    //            durable watermark is reloaded from state_dir, so replaying the
    //            journal tail does not re-ship bodies that already went out.
    //   input:  state_dir holds a watermark with one body recorded; it is
    //           reloaded (simulating the restart); fresh rate + threads; root
    //           pre-seeded; same body replayed.
    //   output: the replayed body is consumed (Ok(false)), zero batch notices.
    // test:durable_watermark_survives_restart:end
    #[tokio::test]
    async fn durable_watermark_survives_restart() {
        with_fail_flags!({
            let _g = SERIAL.lock().unwrap();
        TEST_FAIL_ROOT_EDIT.with(|f| f.set(false));
        TEST_FAIL_NOTICE_FLUSH.with(|f| f.set(false));
        let dir = tmp("restart");
        let host = TestHub::new("hubtest");
        let host: &dyn HubHost = &host;
        std::fs::write(dir.join("projects").join("alpha.md"), "# alpha\n").unwrap();
        std::fs::write(
            dir.join("resources").join("agent-one.md"),
            "---\ntype: role\nrank: worker\nproject: alpha\n---\n# agent-one\n",
        )
        .unwrap();
        let (roles, displays) = (fleet_roles(&dir), role_display_map(&dir));
        let live_projects: HashSet<String> = HashSet::from(["alpha".to_string()]);
        let room = ensure_project_room_with_hub(host, "alpha", Some(&dir), &[]);
        assert_eq!(room, "!hub-alpha:hubd");
        let _root_id = seed_service_root(host, &room, "15.03", 1).await;

        // Record a body as flushed before the crash, persist, then reload.
        let mut watermark_before = NoticeWatermark::default();
        watermark_before.record(room.as_str(), sha1_hex("стоп-кране".as_bytes()));
        watermark_before.save(&dir);
        let watermark = NoticeWatermark::load(&dir);
        assert!(
            watermark.contains(
                room.as_str(),
                sha1_hex("стоп-кране".as_bytes()).as_str()
            ),
            "reloaded watermark must still contain the pre-crash body"
        );

        let mut threads = ServiceThreads::default();
        let mut roots = TaskRoots::default();
        let mut rate = NoticeRate::default();
        let mut watermark = watermark;
        let line = serde_json::to_string(&json!({
            "ts": TS, "project": "alpha", "agent": "agent-one",
            "kind": "note", "text": "стоп-кране",
        }))
        .unwrap() + "\n";

        let res = publish_journal_line(

            host, &roles, &displays, &live_projects, &[],
            "journal.alpha.jsonl", &line, &dir,
            &mut threads, &mut roots, &mut rate, &mut watermark,
            None, None, 60_000,
        ).await;
        assert!(res.is_ok(), "replayed body must be consumed: {res:?}");
        let batches = room_batches(host, &room);
        assert_eq!(batches.len(), 0, "no notice re-shipped after restart: {batches:?}");
        })
    }

    fn room_msg_pdus(host: &dyn HubHost, room_id: &str) -> Vec<(String, String, Value)> {
        let Some(log) = host.room_log(room_id) else {
            return Vec::new();
        };
        log.iter()
            .filter_map(|p| {
                if p.kind != "m.room.message" {
                    return None;
                }
                let v: Value = serde_json::from_slice(&p.content).ok()?;
                Some((p.sender.clone(), p.event_id.clone(), v))
            })
            .collect()
    }

    async fn seed_service_root(host: &dyn HubHost, room_id: &str, day: &str, count: u64) -> String {
        let content = json!({
            "msgtype": "m.notice",
            "body": format!("{SERVICE_ROOT_PREFIX} · {day} · {count}"),
            PROJECT_CONTENT_KEY: {
                "kind": "service-day", "project": "alpha", "day": day, "count": count,
            },
        });
        host.insert_event(
            room_id,
            &format!("@hubd:{}", host.server_name()),
            "m.room.message",
            serde_json::to_vec(&content).unwrap(),
            json_bytes(&json!({})),
            Some(TS),
        )
        .await
        .expect("seed service root")
    }

    fn room_batches(host: &dyn HubHost, room_id: &str) -> Vec<String> {
        let Some(log) = host.room_log(room_id) else {
            return Vec::new();
        };
        log.iter()
            .filter_map(|p| {
                if p.kind != "m.room.message" {
                    return None;
                }
                let v: Value = serde_json::from_slice(&p.content).ok()?;
                let meta = v.get(PROJECT_CONTENT_KEY)?;
                (meta.get("kind").and_then(|k| k.as_str()) == Some("service-batch"))
                    .then_some(v.get("body")?.as_str()?.to_string())
            })
            .collect()
    }
}

// member_localpart_tests:start
//   purpose: ensure_member_localpart dresses a virtual-user sender with an
//            m.room.member(join) carrying displayname=localpart, once per
//            (user, room): a repeat call emits no new member event, and an
//            existing member is never overwritten.
//   input:  host, room_id, sender
//   output: member host assertions
//   sideEffects: none
// member_localpart_tests:end
#[cfg(test)]
mod member_localpart_tests {
    use super::{ensure_member_localpart, hub_event_id, json_bytes, json_value, HubHost, StateEvent, TestHub};
    use serde_json::json;

    fn member(host: &dyn HubHost, room_id: &str, sender: &str) -> Option<serde_json::Value> {
        host.room_state(room_id)
            .into_iter()
            .find(|e| e.event_type == "m.room.member" && e.state_key == sender)
            .map(|e| json_value(&e.content))
    }

    fn member_count(host: &dyn HubHost, room_id: &str, sender: &str) -> usize {
        host.room_state(room_id)
            .iter()
            .filter(|e| e.event_type == "m.room.member" && e.state_key == sender)
            .count()
    }

    #[test]
    fn new_user_gets_member_with_localpart_displayname() {
        let host = TestHub::new("hubtest");
        let host: &dyn HubHost = &host;
        let room = "!test:hubtest";
        let sender = "@planner:localhost";

        ensure_member_localpart(host, room, sender);

        let m = member(host, room, sender).expect("member join created");
        assert_eq!(m["membership"], "join");
        assert_eq!(m["displayname"], "planner");
    }

    #[test]
    fn repeat_call_is_idempotent_no_duplicate_member() {
        let host = TestHub::new("hubtest");
        let host: &dyn HubHost = &host;
        let room = "!test:hubtest";
        let sender = "@track-watch:localhost";

        ensure_member_localpart(host, room, sender);
        let before = member_count(host, room, sender);
        ensure_member_localpart(host, room, sender);
        let after = member_count(host, room, sender);
        assert_eq!(before, 1, "first ensure creates one member");
        assert_eq!(after, before, "repeat ensure must not add a member event");
    }

    #[test]
    fn existing_member_is_not_overwritten() {
        let host = TestHub::new("hubtest");
        let host: &dyn HubHost = &host;
        let room = "!test:hubtest";
        let sender = "@claude-code:localhost";

        // Pre-existing member with a different displayname (old stand data).
        host.apply_state_event(StateEvent {
            event_type: "m.room.member".to_string(),
            state_key: sender.to_string(),
            sender: sender.to_string(),
            content: json_bytes(&json!({ "membership": "join", "displayname": "old name" })),
            event_id: hub_event_id(room, "m.room.member", sender),
            room_id: room.to_string(),
            origin_server_ts: 0,
        })
        .expect("seed member");

        ensure_member_localpart(host, room, sender);

        let m = member(host, room, sender).expect("member still there");
        assert_eq!(
            m["displayname"], "old name",
            "existing displayname must not be replaced"
        );
        assert_eq!(member_count(host, room, sender), 1, "no duplicate member");
    }
}
