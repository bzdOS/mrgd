// START_AI_HEADER
// MODULE: src/hubd_bridge.rs
// PURPOSE: Bridge hubd's per-host queue FILES onto matrix-hs rooms, so a queue entry
//          replicates over the substrate (signed, catch-up, GC, HLC — all of Phase 1/2)
//          instead of over a bespoke fire-and-forget pub/sub with a hand-rolled dedup
//          set. Replaces bsdOS/hubd-queue-repl.
//
//          Off unless MATRIX_HS_HUBD_QUEUES_DIR is set — same shape as
//          MATRIX_HS_SCRIPTS_DIR: unset means the whole module is a no-op.
//
//          ── Why this does not break hubd's MCP tools ──────────────────────────
//          hub_queue_wait tracks a BYTE OFFSET per source file, so a queue file must
//          only ever grow by clean append. hubd already relies on that and gets it by
//          giving every host its own file:
//              queues/<role>.<node>.queue.md   — written ONLY by <node>
//              queues/<role>.queue.md          — legacy shared file, read, never written
//          A reader merges across every file matching ^<role>(\.[^.]+)?\.queue\.md$.
//
//          The bridge keeps that invariant exactly, by splitting the directory into
//          two disjoint halves:
//            INGEST      reads  <role>.<self>.queue.md   (hubd writes it, we only read)
//            MATERIALIZE writes <role>.<other>.queue.md  (we write it, hubd only reads)
//          No file is ever written by both hubd and the bridge on the same host, and
//          every write is an append of a whole block. Byte offsets stay valid, so
//          hub_queue_wait / hub_queue_wait_all / the MCP surface need no changes at
//          all — MCP still talks to files, it just now has files it did not have.
//
//          ── Loop prevention is structural, not a flag ────────────────────────
//          A block ingested on node A is materialised on B, C, … into
//          `<role>.A.queue.md` — a file whose ingest half belongs to A alone. B never
//          reads it, so it cannot re-publish it. There is no suppress set, no content
//          hash, no echo filter: the two halves simply do not overlap. Events that
//          entered from a Matrix client rather than a file (a human typing in
//          Element X) carry no file origin, so they get the synthetic origin
//          "mx-<signer_node>" — again a file nobody ingests, on any node.
//
//          ── Well-known rooms ─────────────────────────────────────────────────
//          A queue's room_id is derived from its role: "!hubd-queue-<slug>:hubd".
//          Every node computes the same id and seeds the same, byte-identical state
//          burst (queue_state_events) — same synthetic sender, ts 0, and sha256
//          event_ids. So two nodes that create the room while partitioned have not
//          collided: they created THE SAME room, and the LWW merge is a tie on every
//          key. That is why this needs no alias barrier and no state replication of
//          its own — convergence is by construction.
//
//          Power levels in that burst are load-bearing: the synthetic creator holds
//          100 so every node's seed passes AppState::may_set_state whatever order it
//          arrives in, and everyone else sits at 0 under state_default 50 so an
//          invited human can talk but cannot reshape a machine-managed room.
//          The rooms are private: join_rule=invite, history_visibility=joined, and
//          the CS-API enforces both for these room ids (routes/room_state.rs
//          require_join_allowed / require_read_access). Operators are invited via
//          MATRIX_HS_HUBD_OPERATORS.
//
//          ── Cursors ──────────────────────────────────────────────────────────
//          INGEST keeps a byte offset per own-file under <queues_dir>/../.mxstate/,
//          mirroring hubd's .qstate. It MUST persist: re-reading a file from 0 after
//          a restart would mint fresh event_ids (ts/depth differ) and duplicate the
//          whole queue into the room.
//          MATERIALIZE keeps no cursor at all — the count of blocks already in the
//          target file IS the cursor. That makes the file self-describing (delete it
//          and it rebuilds from the room), and makes the bridge idempotent alongside
//          hubd's own git mesh-sync: if git delivered a peer's blocks first, the count
//          already covers them and nothing is appended twice.
//
//          That cursor is NOT what prevents the loop, though it looks like it could:
//          in the steady state our own file and the room agree, so an own-origin
//          append would be a no-op anyway. It stops being a no-op the moment the room
//          holds more of our own history than our file does — a trimmed queue, or a
//          node rebuilt from git whose peers hand its old events back on catch-up.
//          Then, without the origin skip, materialise appends our history into the
//          file we ingest, ingest re-reads it as new (fresh depth ⇒ fresh event_id,
//          so content addressing cannot dedup it), and the room grows without bound.
//          The skip is the guard; the cursor merely hides its absence most of the time.
//
//          ── Room curation (liveness) ────────────────────────────────────────
//          The tick creates/invites rooms only for LIVE entities: a queue role whose
//          newest file in queues/ is older than QUEUE_LIVE_SECS (7 days), or a
//          project card older than PROJECT_LIVE_SECS (14 days), is dead — no room,
//          no invite, no ingest on the tick. Touching the file (or listing the
//          entity in MATRIX_HS_HUBD_KEEP) revives it and the regular ensure step
//          brings the room back. Metadata reads only — the hub stays readonly; the
//          admin `mrgd-admin` prune is what removes members from dead rooms.
//
// ENV:
//   MATRIX_HS_HUBD_QUEUES_DIR  hubd queues/ directory (unset ⇒ bridge disabled)
//   MATRIX_HS_HUBD_NODE        this host's hubd node name
//                              (default: HUBD_QUEUE_NODE_ID, else /etc/hostname)
//   MATRIX_HS_HUBD_POLL_MS     poll interval in ms (default 1000)
//   MATRIX_HS_HUBD_KEEP        always-live entities, comma-separated (curation)
//
// DEPENDENCIES: crate::state::{AppState, StateEvent}, crate::routes::send::insert_pdu,
//               crate::substrate::matrix_events::Pdu
// PUBLIC_API: BridgeConfig, spawn, queue_room_id, queue_state_events, parse_blocks,
//             render_block, Block
// NOTE: file I/O here is std::fs on the async task, matching persist.rs. The files are
//       a few KB and the poll is 1 s; if queues ever get big this is the thing to move
//       to spawn_blocking.
// END_AI_HEADER

use runtime::hub::{HUB_ROOM_DOMAIN, BRIDGE_DISPLAY_NAME, redact_secrets, role_avatar_png, sha256_hex};
use crate::routes::send::insert_pdu;
use crate::state::{AppState, StateEvent};
use crate::persist::sanitize_filename;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use rand::Rng;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Synthetic creator of every queue room. Node-independent on purpose: the seed
/// state burst must be byte-identical on every node, and a sender homed on the
/// local server_name would differ per node and turn a tie into an LWW race.
pub const BRIDGE_USER: &str = "@hubd:hubd";
/// Domain half of a queue room_id. Fixed, for the same reason as BRIDGE_USER.
pub const ROOM_DOMAIN: &str = "hubd";
/// Localpart prefix of a queue room_id.
pub const ROOM_PREFIX: &str = "hubd-queue-";
/// Content key carrying hubd metadata on a bridged message.
pub const CONTENT_KEY: &str = "net.hubd.queue";
/// Filename suffix of a hubd queue file.
pub const QUEUE_SUFFIX: &str = ".queue.md";
/// Separator inside a block header: "## <ts> · from <sender>". The middle dot is
/// U+00B7 and is part of hubd's on-disk format — do not "normalise" it.
const BLOCK_SEP: &str = " · from ";
const DEFAULT_POLL_MS: u64 = 1000;

// ═══════════════════════════════════════════════════════════════════════════════
// Config
// ═══════════════════════════════════════════════════════════════════════════════

// BridgeConfig:start
//   purpose: Everything the bridge needs to run, resolved once at startup.
//   input:  built by from_env()
//   output: BridgeConfig
//   sideEffects: none
// BridgeConfig:end
#[derive(Debug, Clone)]
pub struct BridgeConfig {
    /// hubd `queues/` directory — the one holding `<role>.<node>.queue.md`.
    pub queues_dir: PathBuf,
    /// Where ingest byte offsets live. Sibling of queues/, never inside it: hubd's
    /// mesh-sync commits queues/, and a node-local cursor must not travel.
    pub state_dir: PathBuf,
    /// This host's hubd node name — the `<node>` segment of the file we ingest.
    pub node: String,
    pub poll_ms: u64,
    /// MATRIX_HS_HUBD_READONLY=1: the bridge never writes, creates or locks anything
    /// inside the hub (HUB_DIR / QUEUES_DIR / their parents). Ingest still reads and
    /// mirrors into rooms; materialise is off; `state_dir` lives in the node data dir.
    pub readonly: bool,
    /// MATRIX_HS_HUBD_SEND_CMD, split on whitespace into program + leading args (no
    /// shell). Readonly mode's only way into the hub: `<cmd...> <role> <text> --from <who>`.
    pub send_cmd: Option<Vec<String>>,
    /// MATRIX_HS_HUBD_KEEP: entities kept alive forever (room curation) — their rooms
    /// are created on the tick and the admin prune never touches them.
    pub keep: HashSet<String>,
    /// MATRIX_HS_HUBD_OWNER_MXID: the owner's matrix id (e.g. @owner:server).
    /// Owner reactions (✅) on task-root events are spooled for the head's queue.
    pub owner_mxid: Option<String>,
    /// MATRIX_HS_HUBD_HUB_DIR: the hub directory, used to resolve the per-project
    /// head-role map (project slug → head role) for owner-reaction routing.
    pub hub_dir: Option<PathBuf>,
}

/// Env switch for the read-only bridge. Exactly "1" — anything else is off, and the
/// launch gates (stand-lift, rc) test the very same literal.
pub const ENV_READONLY: &str = "MATRIX_HS_HUBD_READONLY";
/// External command that delivers a room message into the hub in readonly mode.
pub const ENV_SEND_CMD: &str = "MATRIX_HS_HUBD_SEND_CMD";
/// Comma/whitespace-separated entities (queue roles, project slugs) that are ALWAYS
/// live: rooms are created for them whatever their mtime, and the admin prune never
/// leaves a member out of their rooms.
pub const ENV_KEEP: &str = "MATRIX_HS_HUBD_KEEP";
/// A queue entity is live while its newest file in queues/ was touched within this
/// window (head's liveness rule: живая очередь — ≤ 7 суток).
pub const QUEUE_LIVE_SECS: u64 = 7 * 86_400;
/// A project entity is live while its newest card in projects/ was touched within
/// this window (живой проект — карточка ≤ 14 суток).
pub const PROJECT_LIVE_SECS: u64 = 14 * 86_400;

// readonly_requested:start
//   purpose: Whether MATRIX_HS_HUBD_READONLY is exactly "1".
//   input:  get: env lookup closure
//   output: bool
//   sideEffects: none
// readonly_requested:end
pub fn readonly_requested(get: &dyn Fn(&str) -> Option<String>) -> bool {
    get(ENV_READONLY).is_some_and(|v| v.trim() == "1")
}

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
pub fn readonly_state_dir(
    get: &dyn Fn(&str) -> Option<String>,
    sub: &str,
    forbidden: &[&Path],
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

impl BridgeConfig {
    // BridgeConfig::from_env:start
    //   purpose: Resolve config from the environment; None disables the bridge.
    //   input:  MATRIX_HS_HUBD_QUEUES_DIR / MATRIX_HS_HUBD_NODE / MATRIX_HS_HUBD_POLL_MS,
    //           falling back to HUBD_QUEUE_NODE_ID then /etc/hostname for the node name
    //   output: Some(BridgeConfig) iff MATRIX_HS_HUBD_QUEUES_DIR is set
    //   sideEffects: reads /etc/hostname when no node name is configured
    // BridgeConfig::from_env:end
    pub fn from_env() -> Option<Self> {
        Self::from_lookup(&|k| std::env::var(k).ok())
    }

    // BridgeConfig::from_lookup:start
    //   purpose: from_env over an arbitrary key lookup (tests: no process-env races).
    //            Readonly with an unusable cursor location disables the bridge
    //            (fail closed) instead of falling back to a cursor inside the hub.
    // BridgeConfig::from_lookup:end
    pub fn from_lookup(get: &dyn Fn(&str) -> Option<String>) -> Option<Self> {
        let queues_dir = PathBuf::from(get("MATRIX_HS_HUBD_QUEUES_DIR")?);
        let readonly = readonly_requested(get);
        let state_dir = if readonly {
            let mut forbidden: Vec<PathBuf> = vec![queues_dir.clone()];
            if let Some(p) = queues_dir.parent() {
                forbidden.push(p.to_path_buf());
            }
            if let Some(h) = get("MATRIX_HS_HUBD_HUB_DIR").filter(|s| !s.trim().is_empty()) {
                let h = PathBuf::from(h);
                if let Some(p) = h.parent() {
                    forbidden.push(p.to_path_buf());
                }
                forbidden.push(h);
            }
            let refs: Vec<&Path> = forbidden.iter().map(|p| p.as_path()).collect();
            match readonly_state_dir(get, "queue", &refs) {
                Ok(d) => d,
                Err(e) => {
                    mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: {ENV_READONLY}=1 but {e}; bridge disabled");
                    return None;
                }
            }
        } else {
            queues_dir
                .parent()
                .map(|p| p.join(".mxstate"))
                .unwrap_or_else(|| PathBuf::from(".mxstate"))
        };
        let send_cmd = get(ENV_SEND_CMD)
            .map(|v| v.split_whitespace().map(str::to_string).collect::<Vec<_>>())
            .filter(|v| !v.is_empty());
        let node = get("MATRIX_HS_HUBD_NODE")
            .or_else(|| get("HUBD_QUEUE_NODE_ID"))
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                std::fs::read_to_string("/etc/hostname")
                    .map(|s| s.trim().to_string())
                    .ok()
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "node".to_string())
            });
        let poll_ms = get("MATRIX_HS_HUBD_POLL_MS")
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_POLL_MS);
        Some(BridgeConfig {
            queues_dir,
            state_dir,
            keep: keep_from_lookup(get),
            // hubd node names carry no dots (see queue.mjs's ^role(\.[^.]+)?\. regex);
            // a dotted one would split the filename into an extra segment and make the
            // file invisible to every reader.
            node: sanitize_node(&node),
            poll_ms,
            readonly,
            send_cmd,
            owner_mxid: get("MATRIX_HS_HUBD_OWNER_MXID").filter(|s| !s.trim().is_empty()),
            hub_dir: get("MATRIX_HS_HUBD_HUB_DIR")
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from),
        })
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// Room curation — entity liveness (READONLY: mtime reads only, nothing is written)
// ═══════════════════════════════════════════════════════════════════════════════

// keep_from_lookup:start
//   purpose: Parse MATRIX_HS_HUBD_KEEP (comma/whitespace separated) into the set of
//            entities that are always live — rooms for them are created and invited
//            whatever their mtime, and the admin prune never leaves a member out.
//   input:  env lookup closure
//   output: the keep set (empty when unset or blank)
//   sideEffects: none
// keep_from_lookup:end
pub fn keep_from_lookup(get: &dyn Fn(&str) -> Option<String>) -> HashSet<String> {
    get(ENV_KEEP)
        .map(|v| {
            v.split(|c: char| c == ',' || c.is_whitespace())
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

// extend_keep:start
//   purpose: Seed a live set with the keep entries, in both spellings (the raw name
//            and its room slug) so a keep-listed entity matches whichever form the
//            hub reports it under.
//   input:  the live set, the keep set
//   output: none
//   sideEffects: none
// extend_keep:end
fn extend_keep(live: &mut HashSet<String>, keep: &HashSet<String>) {
    for k in keep {
        live.insert(k.clone());
        live.insert(role_slug(k));
    }
}

// live_queue_roles:start
//   purpose: The queue entities alive THIS tick — one pass over queues/: every role
//            whose newest file is within QUEUE_LIVE_SECS, plus the keep set. The
//            tick gates on this set: a dead entity's room is neither created nor
//            invited; touching its file (or listing it in keep) makes it live and
//            the regular ensure step brings the room back on the next tick.
//   input:  queues dir, keep set
//   output: the live role set
//   sideEffects: none (reads directory metadata only — readonly to the hub)
// live_queue_roles:end
pub fn live_queue_roles(queues_dir: &Path, keep: &HashSet<String>) -> HashSet<String> {
    let mut live: HashSet<String> = HashSet::new();
    if let Ok(rd) = std::fs::read_dir(queues_dir) {
        for e in rd.flatten() {
            let name = e.file_name();
            let Some(name) = name.to_str() else { continue };
            let Some(role) = role_from_file_name(name) else { continue };
            let Ok(md) = e.metadata() else { continue };
            if !md.is_file() {
                continue;
            }
            let fresh = md
                .modified()
                .ok()
                .and_then(|m| m.elapsed().ok())
                .is_some_and(|age| age.as_secs() <= QUEUE_LIVE_SECS);
            if fresh {
                live.insert(role);
            }
        }
    }
    extend_keep(&mut live, keep);
    live
}

// live_project_slugs:start
//   purpose: The project entities alive THIS tick — one pass over projects/*.md:
//            every slug whose newest card is within PROJECT_LIVE_SECS, plus the keep
//            set. Project rooms are ensured per journal line, so the caller computes
//            the set once per tick and publishes only lines of live projects.
//   input:  hub dir, keep set
//   output: the live slug set
//   sideEffects: none (reads directory metadata only — readonly to the hub)
// live_project_slugs:end
pub fn live_project_slugs(hub_dir: &Path, keep: &HashSet<String>) -> HashSet<String> {
    let mut live: HashSet<String> = HashSet::new();
    let dir = hub_dir.join("projects");
    if let Ok(rd) = std::fs::read_dir(&dir) {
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
    extend_keep(&mut live, keep);
    live
}

// project_room_registry_path:start
//   purpose: Path of the slug->room_id registry persisted in the bridge state dir.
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
//   output: HashMap<String,String>
//   sideEffects: reads file
// load_project_room_registry:end
pub fn load_project_room_registry(state_dir: &Path) -> HashMap<String, String> {
    let path = project_room_registry_path(state_dir);
    let Ok(text) = std::fs::read_to_string(&path) else {
        return HashMap::new();
    };
    serde_json::from_str(&text).unwrap_or_default()
}

// save_project_room_registry:start
//   purpose: Persist the slug->room_id registry to state_dir.
//   input:  state_dir, map
//   output: none
//   sideEffects: writes file
// save_project_room_registry:end
pub fn save_project_room_registry(state_dir: &Path, map: &HashMap<String, String>) {
    let path = project_room_registry_path(state_dir);
    if let Err(e) = std::fs::create_dir_all(state_dir) {
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: create {}: {e}", state_dir.display());
        return;
    }
    match serde_json::to_string_pretty(map) {
        Ok(text) => {
            if let Err(e) = std::fs::write(&path, text) {
                mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: write {}: {e}", path.display());
            }
        }
        Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: serialize registry: {e}"),
    }
}
// PruneCounts:start
//   purpose: Counters the admin prune prints — rooms the user was left out of,
//            entity rooms (alive or keep-listed) where the user stayed, and the
//            journal I/O the pass actually did (the rest-window measure: a pass
//            over unchanged journals must report zero opens and zero bytes).
//   input:  built by prune_dead_rooms
//   output: PruneCounts
//   sideEffects: none
// PruneCounts:end
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PruneCounts {
    /// Dead-entity rooms where a leave event was appended for the user.
    pub left: usize,
    /// Alive/keep-listed entity rooms where the user remains a member.
    pub remaining: usize,
    /// Entity-room journals opened for reading in this pass. A pass whose
    /// journals are unchanged since the last one (the bridge tick's PruneSeen
    /// still matches their stamps) opens none.
    pub journal_opens: usize,
    /// Bytes read from those journals.
    pub journal_read_bytes: u64,
}

// append_leave_event:start
//   purpose: Append one m.room.member "leave" client event for `user_id` to a room's
//            journal — the record replay reads as-is (state is last-wins BY JOURNAL
//            ORDER, so an appended line at the end wins on the next replay/restart).
//            Deterministic id over (room, user, ts): a second prune finds membership
//            "leave" already and skips the room, so ids never collide in the timeline.
//   input:  journal path, room_id, user_id
//   output: Ok on a durable append, Err otherwise
//   sideEffects: one appended line in the room journal (the room itself is untouched)
// append_leave_event:end
fn append_leave_event(path: &Path, room_id: &str, user_id: &str) -> std::io::Result<()> {
    use std::io::Write as _;
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut h = Sha256::new();
    h.update(b"room-curation-leave\0");
    h.update(room_id.as_bytes());
    h.update([0u8]);
    h.update(user_id.as_bytes());
    h.update([0u8]);
    h.update(ts.to_le_bytes());
    let event_id = format!("${}", URL_SAFE_NO_PAD.encode(h.finalize()));
    let ev = json!({
        "event_id": event_id,
        "type": "m.room.member",
        "room_id": room_id,
        "sender": user_id,
        "state_key": user_id,
        "origin_server_ts": ts,
        "content": { "membership": "leave", "reason": "room curation: entity is not alive" },
    });
    let mut f = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
    writeln!(f, "{ev}")?;
    f.flush()
}

// prune_dead_rooms:start
//   purpose: The admin half of room curation (verb `mrgd-admin leave-dead`): append a
//            leave for `user_id` to every room whose ENTITY is dead under the same
//            liveness rules the bridge gate uses (queue file ≤ QUEUE_LIVE_SECS,
//            project card ≤ PROJECT_LIVE_SECS, keep-list always alive). Counters:
//            `left` (leave appended) and `remaining` (user stays — entity alive or
//            keep-listed). NOT touched, NOT counted: rooms of non-entity kinds, rooms
//            the user has already left, rooms whose entity cannot be classified
//            (liveness dir not supplied — fail safe: no proof of death, no leave),
//            and unparseable journals. Rooms and their history are NEVER deleted or
//            rewritten — only the membership line is appended, and it takes effect
//            on the next replay (restart), the same way an appended account record
//            does.
//   input:  data_dir — server data dir; queues_dir/hub_dir — liveness roots (at least
//           one); user_id — full MXID; keep — the always-live set from config
//   output: Ok(PruneCounts); Err(io) on an unreadable/unwritable room journal
//   sideEffects: appends one JSON line per pruned room under <data_dir>/rooms/
// prune_dead_rooms:end
pub fn prune_dead_rooms(
    data_dir: &Path,
    queues_dir: Option<&Path>,
    hub_dir: Option<&Path>,
    user_id: &str,
    keep: &HashSet<String>,
) -> std::io::Result<PruneCounts> {
    prune_dead_rooms_seen(data_dir, queues_dir, hub_dir, user_id, keep, &mut PruneSeen::new())
}

// JournalView:start
//   purpose: What one pass of room curation learned from one room journal for one
//            user, stamped with the journal's size and mtime. While the stamp still
//            matches the file, the next pass decides from the view and does not open
//            the journal: the entity's liveness is re-evaluated every pass, the
//            journal is re-read only after it changed.
//   input:  built by prune_dead_rooms_seen
//   output: JournalView
//   sideEffects: none
// JournalView:end
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalView {
    /// Journal size in bytes when it was read.
    len: u64,
    /// Journal mtime when it was read (None where the platform has none).
    mtime: Option<std::time::SystemTime>,
    /// room_id of the first parseable event; None for a journal without one.
    room_id: Option<String>,
    /// The user's membership read "join" or "invite" (last-wins by journal order).
    member: bool,
}

/// Per-user memory of the curation tick: journal path → what the last read saw.
pub type PruneSeen = HashMap<PathBuf, JournalView>;

// prune_dead_rooms_seen:start
//   purpose: prune_dead_rooms for a caller that repeats the pass (the bridge tick):
//            same decisions, same appended events, but a journal is opened only when
//            it is an entity room by its FILE NAME (the journal is named after the
//            room id, so a client room is never read here, whatever its size) and
//            its size/mtime differ from the last read kept in `seen`. Without this
//            the tick re-read and re-parsed every room journal of the node once per
//            poll interval.
//   input:  as prune_dead_rooms; seen — the caller's memory for THIS user_id
//   output: Ok(PruneCounts); Err(io) on an unreadable/unwritable entity room journal
//   sideEffects: appends one JSON line per pruned room under <data_dir>/rooms/;
//                updates `seen`
// prune_dead_rooms_seen:end
pub fn prune_dead_rooms_seen(
    data_dir: &Path,
    queues_dir: Option<&Path>,
    hub_dir: Option<&Path>,
    user_id: &str,
    keep: &HashSet<String>,
    seen: &mut PruneSeen,
) -> std::io::Result<PruneCounts> {
    let mut counts = PruneCounts::default();
    let live_queue: Option<HashSet<String>> = queues_dir
        .map(|q| live_queue_roles(q, keep).iter().map(|r| role_slug(r)).collect());
    let live_project: Option<HashSet<String>> = hub_dir.map(|h| live_project_slugs(h, keep));
    let qprefix = format!("!{ROOM_PREFIX}");
    let pprefix = format!("!{}", runtime::hub::PROJECT_ROOM_PREFIX);
    let qfile = sanitize_filename(&qprefix);
    let pfile = sanitize_filename(&pprefix);

    let Ok(rd) = std::fs::read_dir(data_dir.join("rooms")) else {
        return Ok(counts); // no rooms persisted — nothing to prune
    };
    for entry in rd.flatten() {
        let fname = entry.file_name();
        let Some(fname) = fname.to_str() else { continue };
        if !fname.ends_with(".jsonl") || fname.ends_with(".pdumeta.jsonl") {
            continue;
        }
        // Only entity rooms are curated, and the journal file is named after the
        // room id: a room of any other kind is told apart here, unopened.
        if !fname.starts_with(&qfile) && !fname.starts_with(&pfile) {
            continue;
        }
        let path = entry.path();
        let meta = entry.metadata()?;
        let (len, mtime) = (meta.len(), meta.modified().ok());
        let fresh = seen.get(&path).is_some_and(|v| v.len == len && v.mtime == mtime);
        if !fresh {
            let text = std::fs::read_to_string(&path)?;
            counts.journal_opens += 1;
            counts.journal_read_bytes += text.len() as u64;
            let mut room_id: Option<String> = None;
            let mut first = true;
            // The user's current membership — same last-wins-by-journal-order rule
            // replay uses, so what prune reads is what the next replay will have seen.
            let mut membership = String::new();
            for ev in text
                .lines()
                .filter(|l| !l.trim().is_empty())
                .filter_map(|l| serde_json::from_str::<Value>(l).ok())
            {
                if first {
                    first = false;
                    room_id = ev.get("room_id").and_then(|v| v.as_str()).map(str::to_string);
                }
                if ev.get("type").and_then(|v| v.as_str()) == Some("m.room.member")
                    && ev.get("state_key").and_then(|v| v.as_str()) == Some(user_id)
                {
                    membership = ev
                        .get("content")
                        .and_then(|c| c.get("membership"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                }
            }
            let member = membership == "join" || membership == "invite";
            seen.insert(path.clone(), JournalView { len, mtime, room_id, member });
        }
        let Some(view) = seen.get(&path) else { continue };
        let member = view.member;
        let Some(room_id) = view.room_id.clone() else {
            continue;
        };
        // Entity kind → the live set that classifies it; anything else is not curated.
        let (slug, live): (String, Option<&HashSet<String>>) = if let Some(rest) =
            room_id.strip_prefix(&qprefix)
        {
            (rest.split(':').next().unwrap_or("").to_string(), live_queue.as_ref())
        } else if let Some(rest) = room_id.strip_prefix(&pprefix) {
            (rest.split(':').next().unwrap_or("").to_string(), live_project.as_ref())
        } else {
            continue;
        };
        let Some(live) = live else { continue }; // dir not supplied — no death proof, skip
        if slug.is_empty() {
            continue;
        }
        if !member {
            continue; // already out (or never in) — neither counter
        }
        if live.contains(&slug) {
            counts.remaining += 1;
            continue;
        }
        append_leave_event(&path, &room_id, user_id)?;
        // The journal just changed under this view: the next pass re-reads it and
        // finds the leave, whatever the filesystem's mtime granularity.
        seen.remove(&path);
        counts.left += 1;
    }
    Ok(counts)
}

// prune_dead_rooms_for_operators:start
//   purpose: Room curation for the configured operator accounts: append a leave
//            for every operator to each room whose entity is dead. Idempotent by
//            tick — prune_dead_rooms skips a room once the operator's membership
//            reads "leave", so a repeated tick emits no second event.
//   input:  data_dir — server data dir; queues_dir/hub_dir — liveness roots;
//           operators — MATRIX_HS_HUBD_OPERATORS mxids; keep — always-live set
//   output: Ok(PruneCounts) summed over the operators
//   sideEffects: appends leave lines under <data_dir>/rooms/
// prune_dead_rooms_for_operators:end
pub fn prune_dead_rooms_for_operators(
    data_dir: &Path,
    queues_dir: Option<&Path>,
    hub_dir: Option<&Path>,
    operators: &[String],
    keep: &HashSet<String>,
) -> std::io::Result<PruneCounts> {
    prune_dead_rooms_for_operators_seen(
        data_dir,
        queues_dir,
        hub_dir,
        operators,
        keep,
        &mut HashMap::new(),
    )
}

// prune_dead_rooms_for_operators_seen:start
//   purpose: prune_dead_rooms_for_operators for the bridge tick: the tick keeps one
//            PruneSeen per operator across passes, so a pass over unchanged journals
//            opens none of them.
//   input:  as prune_dead_rooms_for_operators; seen — operator mxid → its PruneSeen
//   output: Ok(PruneCounts) summed over the operators
//   sideEffects: appends leave lines under <data_dir>/rooms/; updates `seen`
// prune_dead_rooms_for_operators_seen:end
pub fn prune_dead_rooms_for_operators_seen(
    data_dir: &Path,
    queues_dir: Option<&Path>,
    hub_dir: Option<&Path>,
    operators: &[String],
    keep: &HashSet<String>,
    seen: &mut HashMap<String, PruneSeen>,
) -> std::io::Result<PruneCounts> {
    let mut total = PruneCounts::default();
    for op in operators {
        let counts = prune_dead_rooms_seen(
            data_dir,
            queues_dir,
            hub_dir,
            op,
            keep,
            seen.entry(op.clone()).or_default(),
        )?;
        total.left += counts.left;
        total.remaining += counts.remaining;
        total.journal_opens += counts.journal_opens;
        total.journal_read_bytes += counts.journal_read_bytes;
    }
    Ok(total)
}

// JoinCounts:start
//   purpose: Counters the admin join prints — rooms the user was joined into,
//            and rooms where it was already a member, with their ids.
//   input:  built by join_rooms_of_user
//   output: JoinCounts
//   sideEffects: none
// JoinCounts:end
#[derive(Debug, Default, PartialEq, Eq)]
pub struct JoinCounts {
    /// Rooms where a join event was appended for the user.
    pub joined: usize,
    /// Rooms of the source user where the user is already a member.
    pub skipped: usize,
    /// The joined room ids, in journal-file order.
    pub joined_rooms: Vec<String>,
    /// The skipped room ids, in journal-file order.
    pub skipped_rooms: Vec<String>,
}

// append_join_event:start
//   purpose: Append one m.room.member "join" client event for `user_id` to a room's
//            journal — the record replay reads as-is (state is last-wins BY JOURNAL
//            ORDER, so an appended line at the end wins on the next replay/restart,
//            and room_state has no other on-disk source). Deterministic id over
//            (room, user, ts).
//   input:  journal path, room_id, user_id
//   output: Ok on a durable append, Err otherwise
//   sideEffects: one appended line in the room journal (nothing is deleted or rewritten)
// append_join_event:end
fn append_join_event(path: &Path, room_id: &str, user_id: &str) -> std::io::Result<()> {
    use std::io::Write as _;
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut h = Sha256::new();
    h.update(b"room-curation-join\0");
    h.update(room_id.as_bytes());
    h.update([0u8]);
    h.update(user_id.as_bytes());
    h.update([0u8]);
    h.update(ts.to_le_bytes());
    let event_id = format!("$join_{}", URL_SAFE_NO_PAD.encode(h.finalize()));
    let ev = json!({
        "event_id": event_id,
        "type": "m.room.member",
        "room_id": room_id,
        "sender": user_id,
        "state_key": user_id,
        "origin_server_ts": ts,
        "content": { "membership": "join" },
    });
    let mut f = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
    writeln!(f, "{ev}")?;
    f.flush()
}

// join_rooms_of_user:start
//   purpose: The admin half of the writable double (verb `mrgd-admin double
//            --join-of`): for every room journal under <data_dir>/rooms/ where the
//            source user is currently a member (last m.room.member wins, the same
//            rule replay uses), append a join for `user_id` unless it is already
//            joined there. Rooms where the source user is not joined are not part
//            of the set at all; unparseable lines and journals without a room_id
//            are ignored. Nothing is deleted or rewritten.
//   input:  data_dir — server data dir; user_id — full MXID of the double;
//           join_of — full MXID whose rooms are copied
//   output: Ok(JoinCounts) with joined/skipped counters and room ids; Err(io) on
//           an unreadable/unwritable room journal
//   sideEffects: appends one JSON line per joined room under <data_dir>/rooms/
// join_rooms_of_user:end
pub fn join_rooms_of_user(
    data_dir: &Path,
    user_id: &str,
    join_of: &str,
) -> std::io::Result<JoinCounts> {
    let mut counts = JoinCounts::default();
    let Ok(rd) = std::fs::read_dir(data_dir.join("rooms")) else {
        return Ok(counts); // no rooms persisted — nothing to join
    };
    for entry in rd.flatten() {
        let fname = entry.file_name();
        let Some(fname) = fname.to_str() else { continue };
        if !fname.ends_with(".jsonl") || fname.ends_with(".pdumeta.jsonl") {
            continue;
        }
        let text = std::fs::read_to_string(entry.path())?;
        let events: Vec<Value> = text
            .lines()
            .filter(|l| !l.trim().is_empty())
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect();
        let Some(room_id) = events
            .first()
            .and_then(|e| e.get("room_id"))
            .and_then(|v| v.as_str())
            .map(str::to_string)
        else {
            continue;
        };
        // Current membership of both users, last-wins by journal order.
        let mut source = "";
        let mut mine = "";
        for ev in &events {
            if ev.get("type").and_then(|v| v.as_str()) != Some("m.room.member") {
                continue;
            }
            let membership = ev
                .get("content")
                .and_then(|c| c.get("membership"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            match ev.get("state_key").and_then(|v| v.as_str()) {
                Some(k) if k == join_of => source = membership,
                Some(k) if k == user_id => mine = membership,
                _ => {}
            }
        }
        if source != "join" {
            continue; // the owner is not a member here
        }
        if mine == "join" {
            counts.skipped += 1;
            counts.skipped_rooms.push(room_id);
            continue;
        }
        append_join_event(&entry.path(), &room_id, user_id)?;
        counts.joined += 1;
        counts.joined_rooms.push(room_id);
    }
    Ok(counts)
}

// ═══════════════════════════════════════════════════════════════════════════════
// Pure helpers — room identity
// ═══════════════════════════════════════════════════════════════════════════════

// sanitize_node:start
//   purpose: Reduce a host/node name to a single filename segment: alphanumerics,
//            '-' and '_' survive, everything else (dots above all) becomes '-'.
//            A dot here would add a segment to `<role>.<node>.queue.md` and hide the
//            file from hubd's per-role regex.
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
//   purpose: Turn a role name into the localpart chunk of its room_id. Roles in
//            practice are already alphanumeric+dash, and those pass through verbatim
//            so the room_id stays readable. A role that needed rewriting gets an
//            8-hex digest of the ORIGINAL appended, so two roles that sanitize to the
//            same string cannot land in the same room.
//   input:  role name
//   output: slug safe as a Matrix localpart chunk and as a Zenoh keyexpr chunk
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

// queue_room_id:start
//   purpose: The well-known room_id for a role. Deterministic and node-independent —
//            this is the whole point: two partitioned nodes seeding the same queue
//            produce the same room rather than two rooms to reconcile later.
//   input:  role name
//   output: "!hubd-queue-<slug>:hubd"
//   sideEffects: none
// queue_room_id:end
pub fn queue_room_id(role: &str) -> String {
    format!("!{ROOM_PREFIX}{}:{ROOM_DOMAIN}", role_slug(role))
}

// role_from_room_id:start
//   purpose: Recognise a queue room and recover its role from the id alone. Exact
//            only for roles that needed no sanitising (the normal case); callers
//            treat the result as a hint and prefer a role read out of event content.
//   input:  room_id
//   output: Some(slug) for "!hubd-queue-<slug>:hubd", else None
//   sideEffects: none
// role_from_room_id:end
pub fn role_from_room_id(room_id: &str) -> Option<&str> {
    room_id
        .strip_prefix('!')?
        .strip_suffix(ROOM_DOMAIN)?
        .strip_suffix(':')?
        .strip_prefix(ROOM_PREFIX)
        .filter(|s| !s.is_empty())
}

// state_event_id:start
//   purpose: Deterministic event_id for a seeded state event. sha256, NOT the
//            DefaultHasher that routes/rooms.rs uses: DefaultHasher's output is not
//            guaranteed stable across Rust versions, and these ids have to match
//            byte-for-byte between nodes that may be running different builds.
//   input:  event_type, room_id, state_key
//   output: "$" + base64url-nopad(sha256)
//   sideEffects: none
// state_event_id:end
fn state_event_id(event_type: &str, room_id: &str, state_key: &str) -> String {
    let mut h = Sha256::new();
    h.update(b"hubd-queue-state\0");
    h.update(event_type.as_bytes());
    h.update([0u8]);
    h.update(room_id.as_bytes());
    h.update([0u8]);
    h.update(state_key.as_bytes());
    format!("${}", URL_SAFE_NO_PAD.encode(h.finalize()))
}

// queue_state_events:start
//   purpose: The seed state burst for a queue room. Byte-identical on every node —
//            same sender, ts 0, sha256 ids — so seeding it concurrently in a
//            partition converges to a tie instead of an LWW race.
//
//            The power_levels entry is the part to be careful with. BRIDGE_USER holds
//            100 so that this same burst arriving from a peer passes may_set_state
//            regardless of which event lands first (a burst whose creator sat below
//            state_default would deny its own m.room.create when power_levels won the
//            race). Everyone else is users_default 0 against state_default 50: they
//            can join (self-membership carve-out) and send messages (timeline is not
//            power-gated) but cannot rewrite a machine-managed room.
//   input:  role name
//   output: the full seed burst, in no particular order (each is its own LWW key)
//   sideEffects: none
// queue_state_events:end
pub fn queue_state_events(role: &str) -> Vec<StateEvent> {
    let room_id = queue_room_id(role);
    let mk = |event_type: &str, state_key: &str, content: Value| StateEvent {
        event_type: event_type.to_string(),
        state_key: state_key.to_string(),
        sender: BRIDGE_USER.to_string(),
        content,
        event_id: state_event_id(event_type, &room_id, state_key),
        room_id: room_id.clone(),
        // Fixed, not a clock: any node-local timestamp would make these events differ
        // per node and start an LWW race between identical content.
        origin_server_ts: 0,
    };
    // The bridge identity's face: content-derived mxc, node-independent, so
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
                "creator": BRIDGE_USER,
                "room_version": "10",
                CONTENT_KEY: { "role": role }
            }),
        ),
        mk(
            "m.room.power_levels",
            "",
            json!({
                "users": { BRIDGE_USER: 100 },
                "users_default": 0,
                "events": {},
                "events_default": 0,
                "state_default": 50,
                "ban": 50,
                "kick": 50,
                "redact": 50,
                "invite": 50
            }),
        ),
        mk(
            "m.room.member",
            BRIDGE_USER,
            json!({ "membership": "join", "displayname": "hubd", "avatar_url": bridge_avatar }),
        ),
        // Private by construction: a queue holds the fleet's work. Not public/shared —
        // that let any registered user of the node join and read it.
        mk("m.room.join_rules", "", json!({ "join_rule": "invite" })),
        mk(
            "m.room.history_visibility",
            "",
            json!({ "history_visibility": "joined" }),
        ),
        mk("m.room.name", "", json!({ "name": format!("hubd: {role}") })),
        mk(
            "m.room.topic",
            "",
            json!({
                "topic": redact_secrets(&format!(
                    "hubd queue '{role}' — bridged from queues/{role}.*{QUEUE_SUFFIX}"
                ))
            }),
        ),
    ]
}

// ═══════════════════════════════════════════════════════════════════════════════
// Pure helpers — block format
// ═══════════════════════════════════════════════════════════════════════════════

// Block:start
//   purpose: One hubd queue entry: "\n## <ts> · from <sender>\n<body>\n".
//   input:  parsed from a queue file, or rendered back into one
//   output: Block value
//   sideEffects: none
// Block:end
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Block {
    /// hubd's own timestamp string, "YYYY-MM-DD HH:MM". Carried verbatim in both
    /// directions so a block that round-trips through a room is byte-identical.
    pub ts: String,
    pub from: String,
    pub body: String,
}

// looks_like_ts:start
//   purpose: Recognise hubd's "YYYY-MM-DD HH:MM" stamp. Deliberately strict: a
//            message body may legitimately contain a markdown heading with " · from "
//            in it, and only the timestamp shape tells a real block header apart from
//            a line of user text.
//   input:  candidate string
//   output: true iff it is exactly that shape
//   sideEffects: none
// looks_like_ts:end
fn looks_like_ts(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 16 {
        return false;
    }
    let digit = |i: usize| b[i].is_ascii_digit();
    digit(0)
        && digit(1)
        && digit(2)
        && digit(3)
        && b[4] == b'-'
        && digit(5)
        && digit(6)
        && b[7] == b'-'
        && digit(8)
        && digit(9)
        && b[10] == b' '
        && digit(11)
        && digit(12)
        && b[13] == b':'
        && digit(14)
        && digit(15)
}

// parse_header:start
//   purpose: Split a block header line into (ts, from).
//   input:  one line
//   output: Some((ts, from)) iff the line is a well-formed block header
//   sideEffects: none
// parse_header:end
fn parse_header(line: &str) -> Option<(String, String)> {
    let rest = line.strip_prefix("## ")?;
    let (ts, from) = rest.split_once(BLOCK_SEP)?;
    if !looks_like_ts(ts) {
        return None;
    }
    Some((ts.to_string(), from.trim().to_string()))
}

// parse_blocks:start
//   purpose: Parse queue-file text into blocks. Text before the first header is
//            ignored — that is what a mid-file byte offset hands us when a reader
//            resumes, and it belongs to a block already consumed.
//   input:  file text (whole file, or the slice past a byte offset)
//   output: blocks in file order
//   sideEffects: none
// parse_blocks:end
pub fn parse_blocks(text: &str) -> Vec<Block> {
    let mut out: Vec<Block> = Vec::new();
    let mut cur: Option<(String, String, Vec<&str>)> = None;
    for line in text.lines() {
        if let Some((ts, from)) = parse_header(line) {
            if let Some((t, f, body)) = cur.take() {
                out.push(Block {
                    ts: t,
                    from: f,
                    body: body.join("\n").trim().to_string(),
                });
            }
            cur = Some((ts, from, Vec::new()));
        } else if let Some((_, _, body)) = cur.as_mut() {
            body.push(line);
        }
    }
    if let Some((t, f, body)) = cur {
        out.push(Block {
            ts: t,
            from: f,
            body: body.join("\n").trim().to_string(),
        });
    }
    out
}

// render_block:start
//   purpose: Render a block back into hubd's on-disk form, byte-identical to what
//            queueSend writes — leading newline, trailing newline, same separator.
//   input:  block
//   output: the text to append
//   sideEffects: none
// render_block:end
pub fn render_block(b: &Block) -> String {
    format!("\n## {}{}{}\n{}\n", b.ts, BLOCK_SEP, b.from, b.body.trim())
}

// format_ts_ms:start
//   purpose: Render a unix-millis timestamp as hubd's "YYYY-MM-DD HH:MM" in UTC.
//            Used only for events that entered from a Matrix client and so have no
//            hubd stamp of their own. Hand-rolled (Howard Hinnant's civil_from_days)
//            because the crate has no date dependency and this is not worth one.
//   input:  ms since the unix epoch
//   output: "YYYY-MM-DD HH:MM"
//   sideEffects: none
// format_ts_ms:end
pub fn format_ts_ms(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    let (hh, mm) = (rem / 3600, (rem % 3600) / 60);
    format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}")
}

// parse_ts_ms:start
//   purpose: Inverse of format_ts_ms for hubd's "YYYY-MM-DD HH:MM" stamp: returns
//            the unix-millis value whose formatted form is the input, or None
//            when the shape is wrong. Used so replayed queue blocks keep their
//            source stamp instead of the replay clock.
//   input:  ts string
//   output: Option<u64>
//   sideEffects: none
// parse_ts_ms:end
pub fn parse_ts_ms(ts: &str) -> Option<u64> {
    // The stamp parser is policy shared with the client core; delegate so
    // there is one implementation of the "YYYY-MM-DD HH:MM" shape.
    hub_rooms::parse_timestamp_ms(ts)
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32; // [1, 12]
    (if m <= 2 { y + 1 } else { y }, m, d)
}

// queue_file_name:start
//   purpose: The per-host queue filename hubd expects: "<role>.<node>.queue.md".
//   input:  role, node
//   output: filename
//   sideEffects: none
// queue_file_name:end
pub fn queue_file_name(role: &str, node: &str) -> String {
    format!("{role}.{node}{QUEUE_SUFFIX}")
}

// role_from_file_name:start
//   purpose: Recover the role from a queue filename, accepting both hubd shapes:
//            "<role>.<node>.queue.md" and the legacy shared "<role>.queue.md".
//            Mirrors queue.mjs's ^<role>(\.[^.]+)?\.queue\.md$ — a node segment is
//            exactly one dotless chunk, so a role containing dots is unambiguous.
//   input:  file name
//   output: Some(role) for a queue file, else None
//   sideEffects: none
// role_from_file_name:end
pub fn role_from_file_name(name: &str) -> Option<String> {
    let stem = name.strip_suffix(QUEUE_SUFFIX)?;
    if stem.is_empty() {
        return None;
    }
    match stem.rsplit_once('.') {
        // Trailing dotless chunk = the node segment; everything before it is the role.
        Some((role, node)) if !role.is_empty() && !node.is_empty() => Some(role.to_string()),
        _ => Some(stem.to_string()),
    }
}

// origin_of:start
//   purpose: Decide which per-host file an event belongs in. A bridged block carries
//            the hubd node it was ingested from; anything else came in through the
//            CS-API and gets "mx-<signer_node>", a name no ingest half ever reads —
//            which is what keeps a client-sent message from bouncing back out of the
//            file it lands in.
//   input:  content — parsed event content; signer_node — the PDU's signing node
//   output: origin tag, safe as a filename segment
//   sideEffects: none
// origin_of:end
pub fn origin_of(content: &Value, signer_node: &str) -> String {
    if let Some(o) = content
        .get(CONTENT_KEY)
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

// block_from_event:start
//   purpose: Render one room event as the queue block it should appear as. A block
//            that came from a file round-trips verbatim (its own ts and from are
//            carried in content); one from a Matrix client gets a formatted ts and
//            the sender's localpart.
//   input:  content — parsed event content; sender — MXID; ts — origin_server_ts
//   output: Block
//   sideEffects: none
// block_from_event:end
pub fn block_from_event(content: &Value, sender: &str, ts: u64) -> Block {
    let q = content.get(CONTENT_KEY);
    let hub_ts = q
        .and_then(|q| q.get("ts"))
        .and_then(|v| v.as_str())
        .filter(|s| looks_like_ts(s))
        .map(str::to_string)
        .unwrap_or_else(|| format_ts_ms(ts));
    let from = q
        .and_then(|q| q.get("from"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| crate::state::localpart(sender).to_string());
    let body = content
        .get("body")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    Block {
        ts: hub_ts,
        from,
        body,
    }
}

// react_spool_dir:start
//   purpose: Where owner-reaction spools live — a node-local directory outside
//            the hub, so the bridge never writes into shared hub state. The file
//            <role>.owner.react.queue.md holds blocks derived from m.reaction;
//            the head session reads/appends them to the real queue.
//   input:  env lookup closure, forbidden paths
//   output: Ok(path) when writable outside all forbidden dirs, Err otherwise
//   sideEffects: none
// react_spool_dir:end
pub fn react_spool_dir(get: &dyn Fn(&str) -> Option<String>, forbidden: &[&Path]) -> Result<PathBuf, String> {
    let base = match get("MATRIX_HS_HUBD_REACT_SPOOL") {
        Some(d) => PathBuf::from(d),
        None => {
            // Fall back to a temp dir under /var/tmp which is always allowed.
            PathBuf::from("/var/tmp").join("mrgd-owner-react")
        }
    };
    for f in forbidden {
        if base.starts_with(f) {
            return Err(format!("react spool dir {} lies inside forbidden path {}", base.display(), f.display()));
        }
    }
    std::fs::create_dir_all(&base).map_err(|e| e.to_string())?;
    Ok(base)
}

// parse_react_block:start
//   purpose: Parse one owner-reaction spool block (same format as queue blocks):
//            "\n## <ts> · from <sender>\n<body>\n". Body carries JSON with:
//            task_id, room_id, root_event_id, status ("done by owner-matrix").
//   input:  raw text
//   output: blocks in file order
//   sideEffects: none
// parse_react_block:end
pub(crate) fn parse_react_blocks(text: &str) -> Vec<Block> {
    parse_blocks(text)
}

// render_react_block:start
//   purpose: Render a completion block derived from an owner reaction, using the
//            standard hubd block format so the head's queue reader consumes it
//            transparently. Body carries the task id, old status and done marker.
//   input:  block
//   output: the text to append to the spool file
//   sideEffects: none
// render_react_block:end
pub(crate) fn render_react_block(b: &Block) -> String {
    render_block(b)
}

/// Owner-reaction spool cursor tracking — persisted across restarts.
fn read_react_offset(state_dir: &Path, file: &str) -> u64 {
    std::fs::read_to_string(state_dir.join(format!("{file}.react.offset")))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

fn write_react_offset(state_dir: &Path, file: &str, off: u64) {
    if let Err(e) = std::fs::create_dir_all(state_dir) {
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: create {}: {e}", state_dir.display());
        return;
    }
    if let Err(e) = std::fs::write(state_dir.join(format!("{file}.react.offset")), off.to_string()) {
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: write react offset for {file}: {e}");
    }
}

const REACTION_EMOJI_CHECKMARK: &str = "✅";

// process_owner_reactions:start
//   purpose: Detect owner reactions to task-root events across all known project
//            rooms, derive completion intent (only ✅ on ROOT, only from owner),
//            and write one queue block per new reaction into the head's role spool.
//            Idempotent via sent-react cursors: each processed reaction event_id
//            is recorded, so restarts don't re-trigger the same reaction.
//
//            A reaction triggers a completion ONLY when ALL conditions hold:
//              1. The PDU is m.reaction
//              2. Its m.relates_to.rel_type is "m.reference" (or rel_key matches emoji)
//              3. It relates to a task-root event (meta kind == "task-root")
//              4. The reaction body (emoji) is exactly "✅"
//              5. The sender matches the configured owner_mxid
//           All other reactions are silently ignored.
//
//   input:  state, cfg, heads — map of room_id → head role name, owner_mxid,
//           owner_localpart, react spool dir, react sent cursors cache
//   output: number of new spool blocks appended
//   sideEffects: appends to spool files; writes react offsets; updates sent set
// process_owner_reactions:end
#[allow(clippy::too_many_arguments)]
pub async fn process_owner_reactions(
    state: &Arc<AppState>,
    cfg: &BridgeConfig,
    heads: &HashMap<String, String>,       // room_slug → head_role (empty in non-per-project)
    owner_mxid: Option<&str>,
    owner_localpart: &str,                // localpart for the from-field in rendered blocks
    spool_base: &Path,                    // where to write spool files
    react_sent: &mut HashMap<String, HashSet<String>>, // room → seen reaction event_ids
) -> usize {
    let Some(owner) = owner_mxid else {
        return 0; // no owner configured — nothing to detect
    };

    let mut total_appended: usize = 0;

    // Collect all project rooms that might contain task roots.
    // Both room forms are project rooms: !hub-<slug> (test/local form) and
    // !hub-<slug>:hubd (per-project mode — the live traffic). Never exclude
    // the :hubd suffix: that is exactly the per-project room form.
    let project_rooms: Vec<String> = {
        let mut rooms: Vec<String> = Vec::new();
        let rs = state.room_state.lock().ok();
        if let Some(rs) = rs.as_ref() {
            for room_id in rs.keys() {
                if room_id.starts_with("!hub-") {
                    rooms.push(room_id.clone());
                }
            }
        }
        drop(rs);
        rooms
    };

    // Also scan the single hub room for task roots.
    let maybe_hub_room = runtime::hub::hub_room_id();
    let room_list: Vec<String> = {
        let mut v = project_rooms.clone();
        v.push(maybe_hub_room);
        v
    };

    for room_id in room_list {
        let roles_for_room: Vec<&str> = {
            // In per-project mode, we have a head mapping; otherwise empty.
            // We look up the slug from the room_id to find the head role.
            heads.iter()
                .filter_map(|(slug, role)| {
                    // Strip any domain suffix (!hub-<slug>:hubd -> !hub-<slug>)
                    // before matching the room against the project slug.
                    let room_core = room_id.split(':').next().unwrap_or(room_id.as_str());
                    if room_core.contains(slug.as_str()) || room_core.ends_with(slug) {
                        Some(role.as_str())
                    } else {
                        None
                    }
                })
                .collect()
        };
        if roles_for_room.is_empty() {
            continue; // No head role for this room — skip
        }

        let room_pdfs: Vec<(String, String, Value)> = {
            let mut out = Vec::new();
            let rooms = state.lock_rooms();
            let Some(log) = rooms.get(&room_id) else {
                continue;
            };
            for pdu in log.ordered() {
                if pdu.kind != "m.reaction" {
                    continue;
                }
                let Ok(content) = serde_json::from_slice::<Value>(&pdu.content) else {
                    continue;
                };
                out.push((pdu.event_id.clone(), pdu.sender.clone(), content));
            }
            out
        };

        if room_pdfs.is_empty() {
            continue;
        }

        // Get the baseline of already-processed reaction event_ids for this room.
        let done = react_sent.entry(room_id.clone()).or_insert_with(HashSet::new);

        // Build a lookup: target_event_id → whether it's a task root + its task id.
        let mut task_root_lookup: HashMap<String, (String, String)> = HashMap::new();
        {
            let rooms = state.lock_rooms();
            let Some(log) = rooms.get(&room_id) else {
                continue;
            };
            for pdu in log.ordered() {
                if pdu.kind != "m.room.message" {
                    continue;
                }
                let Ok(content) = serde_json::from_slice::<Value>(&pdu.content) else {
                    continue;
                };
                let meta = content.get(runtime::hub::PROJECT_CONTENT_KEY);
                if let Some(meta) = meta {
                    if meta.get("kind").and_then(|k| k.as_str()) == Some("task-root") {
                        if let (Some(task), Some(body)) = (
                            meta.get("task").and_then(|t| t.as_str()),
                            content.get("body").and_then(|b| b.as_str()),
                        ) {
                            task_root_lookup.insert(pdu.event_id.clone(), (task.to_string(), body.to_string()));
                        }
                    }
                }
            }
        }

        let now_ts = crate::hubd_bridge::format_ts_ms(std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() as u64);

        for (react_id, react_sender, react_content) in room_pdfs {
            // Skip if already processed.
            if done.contains(&react_id) {
                continue;
            }

            // Condition 4: reaction emoji must be ✅.
            let relation = react_content.get("m.relates_to");
            let Some(rel) = relation.and_then(|r| r.as_object()) else {
                continue;
            };
            let emoji_key = rel.get("key")
                .and_then(|k| k.as_str())
                .unwrap_or("");
            if emoji_key != REACTION_EMOJI_CHECKMARK {
                continue; // wrong emoji — ignore
            }

            // Condition 2: relates to a m.reference (the event being reacted to).
            let target_event = rel.get("event_id")
                .and_then(|e| e.as_str())
                .map(str::to_string);
            let Some(target) = target_event else {
                continue;
            };

            // Condition 3: target must be a task root.
            let (task_id, root_body) = match task_root_lookup.get(&target) {
                Some(entry) => entry.clone(),
                None => continue, // not a task root — ignore
            };

            // Condition 5: sender must be the owner.
            if react_sender != owner {
                continue; // not the owner — ignore
            }

            // All conditions met: this is a completion reaction. Render it as a
            // standard hubd queue block in the head's spool.
            let block = Block {
                ts: now_ts.clone(),
                from: owner_localpart.to_string(),
                body: json!({
                    "task": task_id,
                    "reason": "reaction owner approved",
                    "root": target,
                })
                .to_string(),
            };
            let block_text = render_block(&block);

            // Determine the head role for this room and write to their spool.
            for head_role in &roles_for_room {
                let role_slug = role_slug(head_role);
                let spool_file_name = format!("{role_slug}.owner.react.queue.md");
                let spool_path = spool_base.join(&spool_file_name);

                // Read current size and check how many blocks exist.
                let size = std::fs::metadata(&spool_path).map(|m| m.len()).unwrap_or(0);
                let off = read_react_offset(cfg.state_dir.as_path(), &spool_file_name);
                if off > size {
                    write_react_offset(cfg.state_dir.as_path(), &spool_file_name, 0);
                    continue;
                }
                if off >= size && size > 0 {
                    // File exists but is smaller than expected — recalculate.
                    if let Ok(existing_text) = std::fs::read_to_string(&spool_path) {
                        let existing_blocks = parse_react_blocks(&existing_text);
                        let new_size = existing_blocks.iter()
                            .map(|b| render_react_block(b).len() as u64)
                            .sum::<u64>();
                        if new_size <= off {
                            continue; // still caught up
                        }
                    }
                }

                // Append the block.
                if let Err(e) = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&spool_path)
                    .and_then(|mut f| f.write_all(block_text.as_bytes()))
                {
                    mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: cannot append react spool {}: {e}", spool_path.display());
                    continue;
                }
                write_react_offset(cfg.state_dir.as_path(), &spool_file_name, size + block_text.len() as u64);

                // Record as done.
                done.insert(react_id.clone());
                total_appended += 1;
            }
        }
    }

    total_appended
}

// ═══════════════════════════════════════════════════════════════════════════════
// Impure — room seeding, ingest, materialise
// ═══════════════════════════════════════════════════════════════════════════════

// PRIVATE_TS / private_event_id / harden_room / invite_operators:start
//   purpose: Make a machine-managed room (queue room or hub room) private on a
//            node that already holds it with the old public/shared rules.
//            The seed burst (ts 0) only runs for a room with no m.room.create, so
//            an existing room would keep join_rule=public forever. harden_room
//            sends join_rules=invite and history_visibility=joined from BRIDGE_USER
//            (power 100, so it passes may_set_state) with ts 1 — above the seed's 0,
//            so it wins the LWW compare — and a fixed sha256 id, so every node
//            emits the same event and a mixed fleet still converges. Idempotent:
//            nothing is sent while the room already holds the wanted content.
//            Members who joined while the room was public are NOT removed here
//            (see the warning it logs); that is an operator decision.
//            invite_operators: MATRIX_HS_HUBD_OPERATORS (comma separated MXIDs) are
//            invited by BRIDGE_USER once, if they have no membership event yet, so
//            a local operator can reach a room over the CS-API; per-project rooms
//            pass membership="join" instead, so a fresh operator holds the room
//            without a manual /join (and an operator login accepts accumulated
//            invites via accept_operator_invites). Nobody else can invite: the
//            bridge user has no token and strangers cannot join.
//   input:  state, room_id (and the operator list)
//   output: true iff the room state changed
//   sideEffects: apply_remote_state_event on the room; a log line when it changes
// PRIVATE_TS / private_event_id / harden_room / invite_operators:end
const PRIVATE_TS: u64 = 1;
/// Membership write for an operator join: above the ts-1 invite, so a join
/// deterministically outranks an older invite on every node's LWW compare
/// (same trick as harden_room's ts-1 above the ts-0 seed).
const OPERATOR_JOIN_TS: u64 = 2;

// CONTRACT: Deterministic sha256-based event id for a private-room state event; same on every node. Full
//    contract: the PRIVATE_TS block above.
fn private_event_id(event_type: &str, room_id: &str, state_key: &str) -> String {
    let mut h = Sha256::new();
    h.update(b"hubd-private-v1\0");
    h.update(event_type.as_bytes());
    h.update([0u8]);
    h.update(room_id.as_bytes());
    h.update([0u8]);
    h.update(state_key.as_bytes());
    format!("${}", URL_SAFE_NO_PAD.encode(h.finalize()))
}

// CONTRACT: Switch a managed room to join_rule=invite / history_visibility=joined; true when state changed.
//    Full contract: the PRIVATE_TS block above.
pub fn harden_room(state: &Arc<AppState>, room_id: &str) -> bool {
    let want = [
        ("m.room.join_rules", json!({ "join_rule": "invite" })),
        ("m.room.history_visibility", json!({ "history_visibility": "joined" })),
    ];
    let mut changed = false;
    for (ty, content) in want {
        let cur = state.room_state.lock().ok().and_then(|rs| {
            rs.get(room_id).and_then(|v| {
                v.iter()
                    .find(|e| e.event_type == ty && e.state_key.is_empty())
                    .map(|e| e.content.clone())
            })
        });
        if cur.as_ref() == Some(&content) {
            continue;
        }
        let ev = StateEvent {
            event_type: ty.to_string(),
            state_key: String::new(),
            sender: BRIDGE_USER.to_string(),
            content,
            event_id: private_event_id(ty, room_id, ""),
            room_id: room_id.to_string(),
            origin_server_ts: PRIVATE_TS,
        };
        match state.apply_remote_state_event(ev) {
            Ok(true) => changed = true,
            Ok(false) => {}
            Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: harden {room_id} {ty}: {e}"),
        }
    }
    if changed {
        let others: Vec<String> = state
            .joined_members(room_id)
            .into_iter()
            .filter(|u| u != BRIDGE_USER)
            .collect();
        mrgd_core::wall_eprintln!(
            "[matrix-hs] hubd-bridge: {room_id} switched to join_rule=invite, \
             history_visibility=joined; already joined (NOT removed): {others:?}"
        );
    }
    changed
}

// operators_from_env:start
//   purpose: Parse MATRIX_HS_HUBD_OPERATORS (comma separated); keep only entries shaped like an
//            mxid.
//   input:  env MATRIX_HS_HUBD_OPERATORS
//   output: Vec of mxids, empty when unset
//   sideEffects: reads the process env
// operators_from_env:end
pub fn operators_from_env() -> Vec<String> {
    operators_from_lookup(&|k| std::env::var(k).ok())
}

// operators_from_lookup:start
//   purpose: operators_from_env over an arbitrary key lookup, so the replicator
//            resolves the operator list once into its config (tests pass their
//            own list) instead of every tick re-reading process-global env.
//   input:  get
//   output: Vec of mxids, empty when unset
//   sideEffects: none
// operators_from_lookup:end
pub fn operators_from_lookup(get: &dyn Fn(&str) -> Option<String>) -> Vec<String> {
    get("MATRIX_HS_HUBD_OPERATORS")
        .map(|v| {
            v.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| s.starts_with('@') && s.contains(':'))
                .collect()
        })
        .unwrap_or_default()
}

// CONTRACT: Write each configured operator one m.room.member event with the given membership
//    ("invite" or "join") from BRIDGE_USER, once — skipped when the user already holds any
//    membership event in the room. A join carries ts OPERATOR_JOIN_TS so it outranks an older
//    ts-1 invite on every node's LWW, and its deterministic id is decorated with the
//    membership, so an invite and a join for the same user never collapse into one
//    content-addressed event. Full contract: the PRIVATE_TS block above.
pub fn invite_operators(
    state: &Arc<AppState>,
    room_id: &str,
    operators: &[String],
    membership: &str,
) {
    for user in operators {
        let known = state
            .room_state
            .lock()
            .map(|rs| {
                rs.get(room_id)
                    .map(|v| v.iter().any(|e| e.event_type == "m.room.member" && &e.state_key == user))
                    .unwrap_or(false)
            })
            .unwrap_or(true);
        if known {
            continue;
        }
        let join = membership == "join";
        let mut content = json!({ "membership": membership });
        if join {
            content["displayname"] = Value::String(crate::state::localpart(user).to_string());
        }
        let ev = StateEvent {
            event_type: "m.room.member".to_string(),
            state_key: user.clone(),
            sender: BRIDGE_USER.to_string(),
            content,
            event_id: private_event_id(
                "m.room.member",
                room_id,
                &format!("{user}\0{membership}"),
            ),
            room_id: room_id.to_string(),
            origin_server_ts: if join { OPERATOR_JOIN_TS } else { PRIVATE_TS },
        };
        if let Err(e) = state.apply_remote_state_event(ev) {
            mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: invite operator {user} to {room_id}: {e}");
        }
    }
}

// CONTRACT: Accept every accumulated invite of an operator at login: rooms whose member event
//    for user_id is still "invite" get a self-join (sender = the user; self-membership is the
//    power-level carve-out that lets a below-state_default user join). Non-operators are
//    untouched — invite stays invite (the epic-1223 contract). Deterministic decorated id, so
//    two nodes accepting the same invite concurrently emit the same event and dedup.
//    input: state, user_id, operators — full MXIDs
//    output: none
//    sideEffects: apply_remote_state_event on each invited room; a log line on failure
pub fn accept_operator_invites(state: &Arc<AppState>, user_id: &str, operators: &[String]) {
    if !operators.iter().any(|op| op == user_id) {
        return;
    }
    let invite_rooms: Vec<String> = state
        .room_state
        .lock()
        .map(|rs| {
            rs.iter()
                .filter(|(_, evs)| {
                    evs.iter().any(|e| {
                        e.event_type == "m.room.member"
                            && e.state_key == user_id
                            && e.content.get("membership").and_then(|v| v.as_str()) == Some("invite")
                    })
                })
                .map(|(room_id, _)| room_id.clone())
                .collect()
        })
        .unwrap_or_default();
    for room_id in invite_rooms {
        let ev = StateEvent {
            event_type: "m.room.member".to_string(),
            state_key: user_id.to_string(),
            sender: user_id.to_string(),
            content: json!({ "membership": "join", "displayname": crate::state::localpart(user_id) }),
            event_id: private_event_id("m.room.member", &room_id, &format!("{user_id}\0join")),
            room_id: room_id.clone(),
            origin_server_ts: OPERATOR_JOIN_TS,
        };
        if let Err(e) = state.apply_remote_state_event(ev) {
            mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: operator auto-join {user_id} to {room_id}: {e}");
        }
    }
}

// ensure_queue_room:start
//   purpose: Seed a role's well-known room if it is not already seeded, and register
//            a local alias so a human can /join #hubd-queue-<slug>:<server>.
//            Idempotent: re-applying the burst is an LWW tie on every key, so the
//            second call changes nothing. Not published to peers — every node
//            computes the identical burst locally, which is cheaper than replicating
//            it and cannot diverge.
//            Also creates and persists a per-room secret (selective replication sidecar)
//            so the room is subscribed on restart before the first catch-up pass.
//   input:  state, role
//   output: the room_id
//   sideEffects: inserts room/room_state/room_timeline entries; inserts an alias;
//                writes <data_dir>/rooms/<sanitized>.secret (0600); sets cluster secret
// ensure_queue_room:end
pub async fn ensure_queue_room(state: &Arc<AppState>, role: &str) -> String {
    let room_id = queue_room_id(role);
    state.ensure_room_state(&room_id);

    let already = state
        .room_state
        .lock()
        .map(|rs| {
            rs.get(&room_id)
                .map(|v| {
                    v.iter()
                        .any(|e| e.event_type == "m.room.create" && e.state_key.is_empty())
                })
                .unwrap_or(false)
        })
        .unwrap_or(false);

    if !already {
        for ev in queue_state_events(role) {
            if let Err(e) = state.apply_remote_state_event(ev) {
                mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: seed state for {role}: {e}");
            }
        }
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: seeded queue room {room_id} for role '{role}'");

        // selective_secret_persist for bridge rooms: generate and store room secret
        let room_secret: Vec<u8> = (0..32).map(|_| rand::random::<u8>()).collect();
        {
            let mut rs = state.room_secrets.lock().map_err(|e| e.to_string()).ok();
            if let Some(ref mut m) = rs {
                m.entry(room_id.clone()).or_insert_with(|| room_secret.clone());
            }
        }
        // Persist sidecar next to room journal (E3b selective replication, doc section 5).
        if let Some(dir) = state.persist.data_dir.as_ref() {
            let path = dir.join("rooms").join(format!("{}.secret", sanitize_filename(&room_id)));
            if let Err(e) = std::fs::write(&path, &room_secret) {
                mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: selective: secret sidecar for {room_id}: {e}");
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
            }
        }
        // Cluster: set secret and open per-room sink so invite member event is stored on new layout.
        #[cfg(feature = "cluster")]
        if let Some(cluster) = state.cluster.as_ref() {
            cluster.set_room_secret(&room_id, room_secret.clone());
            let _ = cluster.ensure_subscribed(&room_id).await;
        }
    }
    // A room seeded by an older build is public/shared; make it private (idempotent).
    harden_room(state, &room_id);
    invite_operators(state, &room_id, &operators_from_env(), "invite");

    let alias = format!(
        "#{ROOM_PREFIX}{}:{}",
        role_slug(role),
        state.server_name.as_str()
    );
    state.register_managed_alias(&alias, &room_id);

    room_id
}

// read_offset / write_offset:start
//   purpose: Persist the ingest byte offset for one own-file. Losing it would
//            re-ingest the file from 0 and duplicate the room's whole history: a
//            replayed block gets a new depth and ts, so its event_id differs and the
//            content address cannot dedup it.
//   input:  state_dir, file name (+ value for write)
//   output: offset (0 when unknown)
//   sideEffects: write_offset creates state_dir and writes a file
// read_offset / write_offset:end
fn read_offset(state_dir: &Path, file: &str) -> u64 {
    std::fs::read_to_string(state_dir.join(format!("{file}.offset")))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

fn write_offset(state_dir: &Path, file: &str, off: u64) {
    if let Err(e) = std::fs::create_dir_all(state_dir) {
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: create {}: {e}", state_dir.display());
        return;
    }
    if let Err(e) = std::fs::write(state_dir.join(format!("{file}.offset")), off.to_string()) {
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: write offset for {file}: {e}");
    }
}

// discover_roles:start
//   purpose: Every role this node should bridge — those with a queue file on disk,
//            plus those it only knows as a room (learned from a peer via catch-up,
//            with no local file yet). The second half is what lets a node materialise
//            a queue it has never seen locally.
//   input:  state, cfg
//   output: sorted, de-duplicated role names
//   sideEffects: reads the queues directory
// discover_roles:end
fn discover_roles(state: &Arc<AppState>, cfg: &BridgeConfig) -> Vec<String> {
    let mut roles: Vec<String> = Vec::new();
    if let Ok(rd) = std::fs::read_dir(&cfg.queues_dir) {
        for entry in rd.flatten() {
            if let Some(name) = entry.file_name().to_str() {
                if let Some(role) = role_from_file_name(name) {
                    roles.push(role);
                }
            }
        }
    }

    // Rooms this node holds that are queue rooms. Prefer the role recorded in event
    // content — the id only carries the slug, which equals the role for every role
    // that needed no sanitising but not for one that did.
    {
        let rooms = state.lock_rooms();
        for (room_id, log) in rooms.iter() {
            let Some(slug) = role_from_room_id(room_id) else {
                continue;
            };
            let from_content = log.ordered().iter().find_map(|p| {
                serde_json::from_slice::<Value>(&p.content)
                    .ok()
                    .and_then(|c| {
                        c.get(CONTENT_KEY)
                            .and_then(|q| q.get("role"))
                            .and_then(|v| v.as_str())
                            .map(str::to_string)
                    })
            });
            roles.push(from_content.unwrap_or_else(|| slug.to_string()));
        }
    }

    roles.sort();
    roles.dedup();
    roles
}

// block_content_id:start
//   purpose: The identity of a hubd block by its CONTENT, so re-publishing the same
//            block is recognisable as the same block.  Needed because the ingest
//            cursor is a byte offset written AFTER the chunk is published: a node
//            killed in that window comes back, re-reads the same blocks, and
//            insert_pdu — which mints event_id from wall-clock ts + depth +
//            prev_events — gives every one of them a NEW id.  The grow-set cannot
//            dedup that, the room grows a second copy, and every consumer appends
//            the block twice.  Keyed by role, origin, hubd ts, from and body:
//            exactly the fields block_from_event reads back, so the id computed on
//            ingest and the id computed from a room event are the same string.
//            NUL-separated with a domain prefix, so no combination of fields can
//            imitate another.
//   input:  role, origin, ts, from, body
//   output: "$" + base64url-nopad(sha256)
//   sideEffects: none
// block_content_id:end
pub fn block_content_id(role: &str, origin: &str, ts: &str, from: &str, body: &str) -> String {
    let mut h = Sha256::new();
    h.update(b"hubd-queue-block\0");
    for field in [role, origin, ts, from, body] {
        h.update(field.as_bytes());
        h.update([0u8]);
    }
    format!("${}", URL_SAFE_NO_PAD.encode(h.finalize()))
}

// room_block_ids:start
//   purpose: Every queue-block id already present in a role's room, computed the
//            same way ingest computes it.  Built once per room per process and then
//            extended in memory, so the dedup costs one room scan at start-up and
//            O(1) per block afterwards.
//   input:  state, room_id
//   output: HashSet of block content ids
//   sideEffects: none (reads under the rooms lock, releases it before returning)
// room_block_ids:end
fn room_block_ids(state: &Arc<AppState>, room_id: &str) -> HashSet<String> {
    let mut ids = HashSet::new();
    let rooms = state.lock_rooms();
    let Some(log) = rooms.get(room_id) else {
        return ids;
    };
    for pdu in log.ordered() {
        if pdu.kind != "m.room.message" {
            continue;
        }
        let Ok(content) = serde_json::from_slice::<Value>(&pdu.content) else {
            continue;
        };
        let q = content.get(CONTENT_KEY);
        let Some(role) = q.and_then(|q| q.get("role")).and_then(|v| v.as_str()) else {
            continue;
        };
        let origin = origin_of(&content, &pdu.signer_node);
        let ts = q
            .and_then(|q| q.get("ts"))
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        let from = q
            .and_then(|q| q.get("from"))
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        let body = content
            .get("body")
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        ids.insert(block_content_id(role, &origin, ts, from, body));
    }
    ids
}

// ingest_role:start
//   purpose: Read whatever hubd appended to THIS node's queue file since the last
//            pass and turn each new block into a room message. Only this node's own
//            file is ever read here — that asymmetry is the loop prevention.
//            A block whose content id is already in the room is skipped rather than
//            re-published: the byte-offset cursor is written after the chunk, so an
//            ungraceful stop between the two makes this pass see the same blocks
//            again, and without the check every one of them would land twice.
//   input:  state, cfg, role, seen — per-room content ids, carried across passes
//   output: number of blocks ingested
//   sideEffects: inserts PDUs (which persist, notify and, in cluster mode, publish);
//                advances the persisted byte offset
// ingest_role:end
pub async fn ingest_role(
    state: &Arc<AppState>,
    cfg: &BridgeConfig,
    role: &str,
    seen: &mut HashMap<String, HashSet<String>>,
) -> usize {
    let file = queue_file_name(role, &cfg.node);
    let path = cfg.queues_dir.join(&file);
    let Ok(meta) = std::fs::metadata(&path) else {
        return 0; // hubd has not created this node's file for the role yet
    };
    let size = meta.len();
    let mut off = read_offset(&cfg.state_dir, &file);
    if size < off {
        // Truncated or recreated — same recovery hubd's own reader performs.
        off = 0;
    }
    if size == off {
        return 0;
    }

    let Ok(text) = std::fs::read_to_string(&path) else {
        return 0;
    };
    // Byte offset into a &str: only slice on a char boundary, else a multi-byte
    // character straddling the offset would panic. hubd counts bytes, so the offset
    // is a byte index by definition.
    let start = off as usize;
    if start > text.len() || !text.is_char_boundary(start) {
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: offset {start} is not a char boundary in {file}; rescanning from 0");
        write_offset(&cfg.state_dir, &file, 0);
        return 0;
    }
    let chunk = &text[start..];
    // A block hubd is still writing has no trailing newline yet. Leaving it for the
    // next pass costs one poll and avoids ingesting a half-written body.
    if !chunk.ends_with('\n') {
        return 0;
    }

    let blocks = parse_blocks(chunk);
    if blocks.is_empty() {
        write_offset(&cfg.state_dir, &file, size);
        return 0;
    }

    let room_id = ensure_queue_room(state, role).await;
    let sender = format!("@hubd:{}", state.server_name);
    let ids = seen
        .entry(room_id.clone())
        .or_insert_with(|| room_block_ids(state, &room_id));
    let mut n = 0usize;
    for b in &blocks {
        // Secrets never reach the room: tokens, bearer strings and intranet
        // addresses (192.168/16, 10/8) are cut before the body is published.
        // The content id stays on the raw body so a block already in the room
        // is still recognised and not re-ingested after the fix lands.
        let body = redact_secrets(&b.body);
        let content_id = block_content_id(role, &cfg.node, &b.ts, &b.from, &b.body);
        if ids.contains(&content_id) {
            continue; // already in the room — re-read after an ungraceful stop
        }
        let content = json!({
            "msgtype": "m.text",
            "body": body,
            CONTENT_KEY: {
                "role":   role,
                "from":   b.from,
                "ts":     b.ts,
                "origin": cfg.node,
            },
        });
        let bytes = match serde_json::to_vec(&content) {
            Ok(b) => b,
            Err(e) => {
                mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: encode {role} block: {e}");
                continue;
            }
        };
        // Replayed queue blocks keep their source stamp so the timeline's
        // clock is the queue's clock, not the replay clock.
        let origin_server_ts = crate::hubd_bridge::parse_ts_ms(&b.ts);
        match insert_pdu(
            state,
            &room_id,
            sender.clone(),
            "m.room.message".to_string(),
            bytes,
            json!({}),
            origin_server_ts,
        )
        .await
        {
            Ok(_) => {
                ids.insert(content_id);
                n += 1;
            }
            Err(e) => {
                // Stop at the first failure and leave the offset where it is, so the
                // whole remaining chunk is retried rather than silently dropped.
                mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: insert block for {role}: {e}");
                return n;
            }
        }
    }

    write_offset(&cfg.state_dir, &file, size);
    if n > 0 {
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: ingested {n} block(s) from {file}");
    }
    n
}

// materialize_role:start
//   purpose: Write the room's events back out as per-origin queue files, so hubd's
//            MCP tools see remote traffic as ordinary local queue content.
//
//            The cursor is the number of blocks already in the target file — no
//            sidecar. Per-origin files make that sound: one origin's events form a
//            causal chain (each takes the previous head as prev_event), so ordered()
//            can never emit them out of order or leave a gap in the middle, and "the
//            first k are already written" is therefore always true.
//   input:  state, cfg, role, counts — cache of (file length, block count) per path
//   output: number of blocks appended
//   sideEffects: appends to queue files; creates the queues directory
// materialize_role:end
pub fn materialize_role(
    state: &Arc<AppState>,
    cfg: &BridgeConfig,
    role: &str,
    counts: &mut HashMap<PathBuf, (u64, usize)>,
) -> usize {
    // Readonly: no write of any kind into the hub. Fail closed here as well as in the
    // driver, so no caller can reach the appends below.
    if cfg.readonly {
        return 0;
    }
    let room_id = queue_room_id(role);

    // Collect per-origin blocks under the rooms lock, then release it before any I/O.
    let mut by_origin: HashMap<String, Vec<Block>> = HashMap::new();
    {
        let rooms = state.lock_rooms();
        let Some(log) = rooms.get(&room_id) else {
            return 0;
        };
        for pdu in log.ordered() {
            if pdu.kind != "m.room.message" {
                continue;
            }
            let Ok(content) = serde_json::from_slice::<Value>(&pdu.content) else {
                continue;
            };
            let origin = origin_of(&content, &pdu.signer_node);
            // Our own file is hubd's to write; we only ever read it.
            if origin == cfg.node {
                continue;
            }
            by_origin
                .entry(origin)
                .or_default()
                .push(block_from_event(&content, &pdu.sender, pdu.ts));
        }
    }

    if by_origin.is_empty() {
        return 0;
    }
    if let Err(e) = std::fs::create_dir_all(&cfg.queues_dir) {
        mrgd_core::wall_eprintln!(
            "[matrix-hs] hubd-bridge: create {}: {e}",
            cfg.queues_dir.display()
        );
        return 0;
    }

    let mut appended = 0usize;
    for (origin, blocks) in by_origin {
        let path = cfg.queues_dir.join(queue_file_name(role, &origin));
        let len = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        let have = match counts.get(&path) {
            Some((cached_len, cached)) if *cached_len == len => *cached,
            _ => std::fs::read_to_string(&path)
                .map(|t| parse_blocks(&t).len())
                .unwrap_or(0),
        };
        if blocks.len() <= have {
            counts.insert(path, (len, have));
            continue;
        }
        let text: String = blocks[have..].iter().map(render_block).collect();
        match append(&path, &text) {
            Ok(new_len) => {
                appended += blocks.len() - have;
                counts.insert(path, (new_len, blocks.len()));
            }
            Err(e) => {
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] hubd-bridge: append to {}: {e}",
                    path.display()
                );
            }
        }
    }
    if appended > 0 {
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: materialised {appended} block(s) for role '{role}'");
    }
    appended
}

// append:start
//   purpose: Append text to a queue file, returning the new length. Append-only is
//            not a style choice here: hubd's readers track byte offsets, and any
//            rewrite would either replay the file or skip past live content.
//   input:  path, text
//   output: new file length
//   sideEffects: creates/extends the file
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

// send_role:start
//   purpose: Readonly mode's return path. A room message typed by a Matrix client
//            on THIS node (origin "mx-<this node>", signed by this node) is handed
//            to the external command (`hub queue send <role> <text> --from <who>`),
//            never written to a queue file.
//            Not sent, by construction:
//              - anything carrying net.hubd.queue (it came out of a hub file via
//                ingest, or is a peer hub's block) — this is the eco-loop guard: a
//                mirrored hub block can never go back into the hub;
//              - anything from @hubd:* or signed by another node.
//            Exactly-once: ids of sent events live in <state_dir>/sent-<role>.ids.
//            The id is recorded BEFORE the command runs, so a crash or a failing
//            command never produces a second delivery (a failed one is logged and
//            NOT retried). The first pass over a role only records what is already
//            in the room (baseline) — history is never replayed into a live hub.
//            No command configured: nothing is sent, one warning is logged.
//   input:  state, cfg, role, sent — per-role id cache (empty on a fresh process)
//   output: number of messages handed to the command
//   sideEffects: writes only <state_dir>; spawns the command (no shell, no stdin)
// send_role:end
static SEND_CMD_WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
const SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

// CONTRACT: Readonly return path: hand client messages of a role to the external send command exactly once.
//    Full contract: the send_role block above.
pub fn send_role(
    state: &Arc<AppState>,
    cfg: &BridgeConfig,
    role: &str,
    sent: &mut HashMap<String, HashSet<String>>,
) -> usize {
    let Some(cmd) = cfg.send_cmd.as_ref() else {
        if !SEND_CMD_WARNED.swap(true, std::sync::atomic::Ordering::SeqCst) {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] hubd-bridge: WARNING {ENV_READONLY}=1 and {ENV_SEND_CMD} is not set — messages from rooms are NOT delivered to the hub"
            );
        }
        return 0;
    };
    let room_id = queue_room_id(role);
    let mut eligible: Vec<(String, String, String)> = Vec::new(); // (event_id, from, body)
    {
        let rooms = state.lock_rooms();
        let Some(log) = rooms.get(&room_id) else {
            return 0;
        };
        for pdu in log.ordered() {
            if pdu.kind != "m.room.message" || pdu.sender.starts_with("@hubd:") {
                continue;
            }
            if pdu.signer_node != state.server_name.as_str() {
                continue;
            }
            let Ok(content) = serde_json::from_slice::<Value>(&pdu.content) else {
                continue;
            };
            if content.get(CONTENT_KEY).is_some() {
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
            let from = crate::state::localpart(&pdu.sender);
            let from = if from.is_empty() { "matrix" } else { from };
            eligible.push((pdu.event_id.clone(), from.to_string(), body.to_string()));
        }
    }

    let cursor = cfg.state_dir.join(format!("sent-{}.ids", role_slug(role)));
    if !sent.contains_key(role) {
        match std::fs::read_to_string(&cursor) {
            Ok(t) => {
                sent.insert(role.to_string(), t.lines().map(str::to_string).collect());
            }
            Err(_) => {
                // First pass for this role: baseline = what is already there.
                let ids: HashSet<String> = eligible.iter().map(|e| e.0.clone()).collect();
                let text: String = eligible.iter().map(|e| format!("{}\n", e.0)).collect();
                if std::fs::create_dir_all(&cfg.state_dir)
                    .and_then(|_| std::fs::write(&cursor, text))
                    .is_err()
                {
                    mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: cannot write send cursor {}; sending nothing", cursor.display());
                    return 0;
                }
                sent.insert(role.to_string(), ids);
                return 0;
            }
        }
    }
    let done = sent.get_mut(role).expect("inserted above");

    let mut n = 0usize;
    for (id, from, body) in eligible {
        if done.contains(&id) {
            continue;
        }
        // Record first: at-most-once beats at-least-once for a live hub.
        if append(&cursor, &format!("{id}\n")).is_err() {
            mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: cannot record send cursor {}; stopping", cursor.display());
            return n;
        }
        done.insert(id.clone());
        match run_send_cmd(cmd, role, &body, &from) {
            Ok(()) => n += 1,
            Err(e) => mrgd_core::wall_eprintln!(
                "[matrix-hs] hubd-bridge: send to hub failed for {id} ({e}); not retried"
            ),
        }
    }
    if n > 0 {
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: sent {n} message(s) for role '{role}' to the hub");
    }
    n
}

// run_send_cmd:start
//   purpose: Run the external send command `<cmd> <role> <body> --from <who>` with no shell and no
//            stdio, killing it after SEND_TIMEOUT. Shared with hub_replic's per-project reply path
//            (same delivery contract, different room-to-role mapping).
//   input:  cmd argv, role, body, from
//   output: Ok(()) on exit 0, Err(reason) on spawn failure, non-zero exit or timeout
//   sideEffects: spawns a process; may kill it on timeout
// run_send_cmd:end
// CONTRACT: Readonly return path: run the external send command `<cmd> <role> <body> --from <who>` with
//    no shell and no stdio, killing it after SEND_TIMEOUT. Shared with hub_replic's per-project
//    reply path (same delivery contract, different room-to-role mapping).
pub(crate) fn run_send_cmd(cmd: &[String], role: &str, body: &str, from: &str) -> Result<(), String> {
    let mut c = std::process::Command::new(&cmd[0]);
    c.args(&cmd[1..])
        .arg(role)
        .arg(body)
        .arg("--from")
        .arg(from)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    let mut child = c.spawn().map_err(|e| format!("spawn {}: {e}", cmd[0]))?;
    let t0 = std::time::Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(st)) if st.success() => return Ok(()),
            Ok(Some(st)) => return Err(format!("exit {st}")),
            Ok(None) if t0.elapsed() > SEND_TIMEOUT => {
                let _ = child.kill();
                let _ = child.wait();
                return Err("timeout".into());
            }
            Ok(None) => std::thread::sleep(std::time::Duration::from_millis(20)),
            Err(e) => return Err(e.to_string()),
        }
    }
}

// spawn:start
//   purpose: Start the bridge loop if MATRIX_HS_HUBD_QUEUES_DIR is set; otherwise do
//            nothing at all, exactly like an absent MATRIX_HS_SCRIPTS_DIR.
//   input:  state
//   output: true iff the bridge was started
//   sideEffects: spawns a tokio task that reads and writes the queues directory
// spawn:end
pub fn spawn(state: Arc<AppState>) -> bool {
    let Some(cfg) = BridgeConfig::from_env() else {
        return false;
    };
    spawn_with(state, cfg)
}

// spawn_with:start
//   purpose: spawn() over an explicit config — test / programmatic entry point.
// spawn_with:end
pub fn spawn_with(state: Arc<AppState>, cfg: BridgeConfig) -> bool {
    mrgd_core::wall_eprintln!(
        "[matrix-hs] hubd-bridge: watching {} as node '{}' (poll {} ms){}",
        cfg.queues_dir.display(),
        cfg.node,
        cfg.poll_ms,
        if cfg.readonly { " READONLY (hub is never written; cursors in the data dir)" } else { "" }
    );
    // Owner-reaction spool: node-local, outside the hub. Resolve once at startup;
    // if it falls inside a forbidden path (or cannot be created), reaction
    // detection is silently off for this run.
    let mut forbidden: Vec<PathBuf> = Vec::new();
    if let Some(p) = cfg.queues_dir.parent() {
        forbidden.push(p.to_path_buf());
    }
    if let Some(h) = cfg.hub_dir.as_ref() {
        if let Some(p) = h.parent() {
            forbidden.push(p.to_path_buf());
        }
        forbidden.push(h.clone());
    }
    let forbidden_refs: Vec<&Path> = forbidden.iter().map(|p| p.as_path()).collect();
    let spool_base = react_spool_dir(
        &|k| std::env::var(k).ok(),
        &forbidden_refs,
    )
    .map_err(|e| {
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: react spool disabled: {e}");
    })
    .ok();
    // Per-project head roles, for routing reaction blocks to the right spool.
    let heads = cfg
        .hub_dir
        .as_ref()
        .map(|d| runtime::hub::head_role_map(d))
        .unwrap_or_default();
    // Operator accounts are resolved once at startup, like the head map. Their
    // membership in dead-entity rooms is curated every tick below.
    let operators = operators_from_env();
    let owner_localpart = cfg
        .owner_mxid
        .as_deref()
        .and_then(|m| m.strip_prefix('@').and_then(|m| m.split(':').next()))
        .unwrap_or("")
        .to_string();
    let mut react_sent: HashMap<String, HashSet<String>> = HashMap::new();
    tokio::spawn(async move {
        let mut counts: HashMap<PathBuf, (u64, usize)> = HashMap::new();
        let mut seen: HashMap<String, HashSet<String>> = HashMap::new();
        let mut sent: HashMap<String, HashSet<String>> = HashMap::new();
        let mut prune_seen: HashMap<String, PruneSeen> = HashMap::new();
        loop {
            drain_cluster(&state).await;
            // Room curation: only live entities get a room created/invited this tick.
            let live = live_queue_roles(&cfg.queues_dir, &cfg.keep);
            for role in discover_roles(&state, &cfg) {
                if !live.contains(&role) {
                    continue;
                }
                ensure_queue_room(&state, &role).await;
                ingest_role(&state, &cfg, &role, &mut seen).await;
                if cfg.readonly {
                    send_role(&state, &cfg, &role, &mut sent);
                } else {
                    materialize_role(&state, &cfg, &role, &mut counts);
                }
            }
            // Room curation: operator accounts leave rooms of dead entities.
            // Idempotent — a room where the operator already reads "leave" is
            // skipped, so a later tick emits no second event.
            if !operators.is_empty() {
                if let Some(data_dir) = state.persist.data_dir.as_ref() {
                    if let Err(e) = prune_dead_rooms_for_operators_seen(
                        data_dir,
                        Some(&cfg.queues_dir),
                        cfg.hub_dir.as_deref(),
                        &operators,
                        &cfg.keep,
                        &mut prune_seen,
                    ) {
                        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: operator curation prune: {e}");
                    }
                }
            }
            // Owner reactions on task-root events → one queue block per new
            // reaction into the head's role spool (read-only bridge, off-hub).
            if let Some(spool) = spool_base.as_ref() {
                let _n = process_owner_reactions(
                    &state,
                    &cfg,
                    &heads,
                    cfg.owner_mxid.as_deref(),
                    &owner_localpart,
                    spool,
                    &mut react_sent,
                ).await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(cfg.poll_ms)).await;
        }
    });
    true
}

// drain_cluster:start
//   purpose: Apply whatever the substrate has delivered, before reading the rooms.
//
//            This is not an optimisation, it is the difference between working and
//            not. Zenoh delivers a peer's delta into a per-room inbox; the inbox is
//            emptied by drain_all_cluster, and the ONLY thing that calls it is a
//            sync-style CS-API request. A homeserver whose users are Matrix clients
//            always has one in flight, so the inbox is always being emptied and the
//            dependency is invisible. A node whose users are hubd agents may have no
//            client at all — replicated events then sit in the inbox forever and the
//            bridge materialises an empty room. Found exactly that way: two live
//            nodes, a block ingested on one, nothing on the other, and no error
//            anywhere.
//
//            Scoped to the bridge on purpose. Every cluster node arguably wants a
//            drain that does not depend on a client showing up, but making it
//            unconditional changes behaviour for deployments that are working today,
//            and that is a call for the operator, not for this module.
//   input:  state
//   output: none (drain failures are logged; the next pass retries)
//   sideEffects: applies pending remote deltas into rooms/room_state/timeline
// drain_cluster:end
// node_name:start
//   purpose: Resolve THIS host's hubd node name exactly the way
//            BridgeConfig does (MATRIX_HS_HUBD_NODE -> HUBD_QUEUE_NODE_ID ->
//            /etc/hostname -> "node"). Shared with hub_replic, whose
//            per-file ownership (journal.<node>.jsonl,
//            tasks.<node>.events.jsonl) must key on the same name hubd
//            itself writes under (core.mjs JOURNAL_NODE).
//   input:  process env + /etc/hostname
//   output: node name string
//   sideEffects: none
// node_name:end
pub fn node_name() -> String {
    std::env::var("MATRIX_HS_HUBD_NODE")
        .or_else(|_| std::env::var("HUBD_QUEUE_NODE_ID"))
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .map(|s| s.trim().to_string())
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "node".to_string())
        })
}

#[cfg(feature = "cluster")]
pub(crate) async fn drain_cluster(state: &Arc<AppState>) {
    if state.cluster.is_none() {
        return;
    }
    // Wait for a peer's signing key before draining anything. Incoming PDUs are
    // verified against key_store, and a delta drained before its sender's key has
    // landed is not deferred — every PDU in it is rejected outright and only the next
    // catch-up pass brings them back, up to MATRIX_HS_CATCHUP_INTERVAL_SECS later.
    // Observed live on a restart: "REJECT PDU ... bad/unknown sig from node a.test",
    // then the same block arriving intact one backstop interval afterwards.
    //
    // This narrows the window rather than closing it: with three or more nodes the
    // first key can land before the second, and that peer's events still get rejected.
    // Catch-up remains the backstop for the rest — this only stops the case that
    // happens on every single startup.
    let snap = state.key_store.snapshot();
    let peer_keys: Vec<_> = snap.keys().filter(|k| k.as_str() != state.server_name.as_str()).cloned().collect();
    let have_peer_key = !peer_keys.is_empty();
    if std::env::var("MATRIX_HS_DBG").is_ok() {
        mrgd_core::wall_eprintln!("[matrix-hs] DBG drain_cluster node={} have_peer_key={} peers={:?}", state.server_name, have_peer_key, peer_keys);
    }
    if !have_peer_key {
        return;
    }
    if let Err(e) = crate::routes::sync::drain_all_cluster(state).await {
        mrgd_core::wall_eprintln!("[matrix-hs] hubd-bridge: cluster drain: {e}");
    }
}

#[cfg(not(feature = "cluster"))]
pub(crate) async fn drain_cluster(_state: &Arc<AppState>) {}
