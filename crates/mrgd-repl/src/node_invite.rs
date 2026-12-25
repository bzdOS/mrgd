// START_AI_HEADER
// MODULE: src/node_invite.rs
// PURPOSE: Per-node invite delivery of the selective-replication design (sections 5-7):
//          a signed invite carrying room_id, relays and room_secret is published on the
//          invitee node's "<prefix>/n/<node_id_hash>/invite"; this node subscribes to its
//          own such key at startup, so an invite reaches a node that holds no subscription
//          for the room. The receiver records a pending invite (persisted, replayed after a
//          restart), subscribes to the room and runs one per-room catch-up, which is what
//          brings the invite member event into /sync. Also the join and leave hooks of
//          section 5: subscribe + catch-up before the member event is published, and drop
//          the subscription when no local member and no pending invite remains.
// DEPENDENCIES: serde, serde_json, base64, tokio, std::time, substrate::keyexpr (node_id_hash),
//               substrate::node_auth (NodeSigner::sign, NodeKeyStore::verify), AppState,
//               state::{ClusterState, PendingInvite}, catchup::catchup_room,
//               state (selective_note_invite, selective_in_set, is_local_user)
// PUBLIC_API: deliver_invite, handle_invite_sample, restore_pending_invites,
//             build_startup_set, join_prepare, leave_cleanup, InviteBody, InviteEnvelope
// END_AI_HEADER

use crate::state;
use crate::state::PendingInvite;
use crate::AppState;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

// JOIN_CATCHUP_BUDGET_MS:start
//   purpose: Silence budget of the one-room catch-up run on join and on invite receipt.
//            Design section 5 orders subscribe -> catch-up -> member event; the periodic
//            pass recovers a reply that misses this window, so the budget stays short and
//            a join never blocks a client for the full pass timeout.
//   input:  none (ms)
//   output: 800
//   sideEffects: none
// JOIN_CATCHUP_BUDGET_MS:end
pub const JOIN_CATCHUP_BUDGET_MS: u64 = 800;

// INVITE_TTL_MS:start
//   purpose: Upper bound on a received invite's age (Q8: pending-invite lifetime bound).
//   input:  none (ms)
//   output: 7 days
//   sideEffects: none
// INVITE_TTL_MS:end
const INVITE_TTL_MS: u64 = 7 * 24 * 60 * 60 * 1000;

// Per-invite unique key counter (per-invite unique publication key): each delivered
// invite gets its own Zenoh key, so rapid createRoom calls no longer share/overwrite
// one per-node key. Process-local monotonic counter plus the inviter ts is enough
// for uniqueness within a node's lifetime.
static INVITE_SEQ: AtomicU64 = AtomicU64::new(0);

// InviteBody:start
//   purpose: The signed part of a delivered invite. Field order fixes the bytes that are
//            signed: both sides serialise this struct to sign and to verify.
//   input:  constructed by the inviter, parsed by the invitee
//   output: InviteBody value
//   sideEffects: none
// InviteBody:end
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct InviteBody {
    pub v: u32,
    pub room_id: String,
    #[serde(default)]
    pub relays: Vec<String>,
    /// The inviter's carrier table, carried verbatim. The invitee maps it with its own
    /// node_id (carriers::map_carriers), so it derives its ends from the same rules the
    /// inviter used. Absent/empty keeps the pre-carrier invite behaviour unchanged.
    #[serde(default)]
    pub carriers: Vec<crate::carriers::CarrierEntry>,
    /// base64 URL_SAFE_NO_PAD of the 32-byte room secret (D-key).
    pub room_secret: String,
    pub invited_user: String,
    /// The inviter's node id (server name): the key the signature is verified against.
    pub inviter: String,
    /// Milliseconds since the Unix epoch, as the inviter clock read it.
    pub ts: u64,
}

// InviteEnvelope:start
//   purpose: The wire shape of one invite sample on "<prefix>/n/<node_id_hash>/invite".
//   input:  serialised JSON payload
//   output: InviteEnvelope value
//   sideEffects: none
// InviteEnvelope:end
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct InviteEnvelope {
    pub body: InviteBody,
    /// base64 URL_SAFE_NO_PAD ed25519 signature over serde_json(body).
    pub sig: String,
}

// signable:start
//   purpose: The exact bytes an invite signature covers — the canonical JSON of the body.
//   input:  body
//   output: bytes to sign / to verify against
//   sideEffects: none
// signable:end
fn signable(body: &InviteBody) -> Vec<u8> {
    serde_json::to_vec(body).unwrap_or_default()
}

fn b64e(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

fn b64d(text: &str) -> Option<Vec<u8>> {
    URL_SAFE_NO_PAD.decode(text).ok()
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn invite_log(line: &str) {
    mrgd_core::wall_eprintln!("[matrix-hs] invite: {line}");
}

// deliver_invite:start
//   purpose: Publish a signed invite on the invitee node's per-node key (design section 6).
//            Local invitees need no delivery — post_invite_room already wrote the member
//            event into this node's state — so a same-server invite is a no-op here.
//   input:  state; ev — the invite member event just published (its content carries
//           room_secret from its first write); invited_user — the invitee MXID
//   output: none; every refusal is one log line and never fails the HTTP request
//   sideEffects: spawns one bounded publisher task (repeated puts over ~2 min, so a
//                cold carrier start is covered); the receiver is idempotent, a repeat
//                is a no-op merge, and the retries stop once the invitee joined
// deliver_invite:end
pub fn deliver_invite(
    state: &Arc<AppState>,
    ev: &crate::state::StateEvent,
    invited_user: &str,
) {
    let Some(cluster) = state.cluster.clone() else {
        return;
    };
    let Some(domain) = invited_user.rsplit_once(':').map(|(local, dom)| {
        let _ = local;
        dom.to_string()
    }) else {
        invite_log(&format!("no domain in {invited_user} — not delivered"));
        return;
    };
    if domain == state.server_name {
        return;
    }
    let secret = ev
        .content
        .get("room_secret")
        .and_then(|s| s.as_str())
        .and_then(|s| b64d(s))
        .filter(|s| s.len() == 32)
        .or_else(|| cluster.room_secret(&ev.room_id));
    let Some(secret) = secret else {
        invite_log(&format!("no room secret for {} — not delivered", ev.room_id));
        return;
    };
    let body = InviteBody {
        v: 1,
        room_id: ev.room_id.clone(),
        relays: cluster.relays().to_vec(),
        carriers: cluster.carriers().to_vec(),
        room_secret: b64e(&secret),
        invited_user: invited_user.to_string(),
        inviter: state.server_name.clone(),
        ts: now_ms(),
    };
    let invite_id = format!("{}-{}", body.ts, INVITE_SEQ.fetch_add(1, Ordering::Relaxed));
    let Some(key) = cluster.node_invite_publish_key(&domain, &invite_id) else {
        invite_log("no cluster key material — per-node invite delivery is off");
        return;
    };
    let sig = b64e(&state.signer.sign(&signable(&body)));
    let payload = match serde_json::to_vec(&InviteEnvelope { body: body.clone(), sig }) {
        Ok(bytes) => bytes,
        Err(e) => {
            invite_log(&format!("envelope serialise failed: {e}"));
            return;
        }
    };
    let session = cluster.session();
    let invited = invited_user.to_string();
    // Weak, not a clone: a strong reference held across the schedule's sleeps would
    // keep the cluster state (and this task with it) alive past shutdown.
    let state = Arc::downgrade(state);
    tokio::spawn(async move {
        // A local put Ok only means the session accepted the sample. With no carrier
        // link yet (cold start) Zenoh has nowhere to route it and drops it silently,
        // and the invitee never subscribes again: the invite is lost and join answers
        // M_NOT_FOUND forever. So the schedule spans a cold carrier start and every
        // attempt is repeated, not stopped at the first Ok; the receiver is idempotent
        // (pending invite keyed by room) and the retry stops once the invitee joined.
        for (attempt, delay_ms) in INVITE_DELIVERY_RETRY_MS.iter().enumerate() {
            if *delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(*delay_ms)).await;
            }
            let Some(state) = state.upgrade() else { return };
            if attempt > 0 && invitee_joined(&state, &body.room_id, &invited) {
                invite_log(&format!(
                    "{} for {invited}: invitee joined, delivery retries stop",
                    body.room_id
                ));
                return;
            }
            match session.put(&key, payload.clone()).await {
                Ok(_) => invite_log(&format!(
                    "delivered {} for {invited} to {domain} (attempt {})",
                    body.room_id,
                    attempt + 1
                )),
                Err(e) => {
                    invite_log(&format!("put {key} attempt {}: {e}", attempt + 1));
                    return;
                }
            }
        }
    });
}

// INVITE_DELIVERY_RETRY_MS:start
//   purpose: Delays between per-node invite re-publications, in milliseconds. A cold
//            carrier start holds the link for a minute or more; the schedule reaches
//            ~2 minutes so at least the last attempts land on a live link.
//   input:  none
//   output: &[u64]
//   sideEffects: none
// INVITE_DELIVERY_RETRY_MS:end
const INVITE_DELIVERY_RETRY_MS: &[u64] = &[0, 750, 2250, 5000, 10_000, 20_000, 30_000, 50_000];

// invitee_joined:start
//   purpose: Whether the invited user's membership in the room already moved past
//            invite (join or leave) in local state, so delivery retries can stop.
//   input:  state, room_id, user_id
//   output: bool
//   sideEffects: none (brief room_state read lock)
// invitee_joined:end
fn invitee_joined(state: &AppState, room_id: &str, user_id: &str) -> bool {
    let Ok(rs) = state.room_state.lock() else {
        return false;
    };
    rs.get(room_id).is_some_and(|events| {
        events.iter().any(|ev| {
            ev.event_type == "m.room.member"
                && ev.state_key == user_id
                && matches!(
                    ev.content.get("membership").and_then(|m| m.as_str()),
                    Some("join") | Some("leave")
                )
        })
    })
}

// handle_invite_sample:start
//   purpose: One received sample on this node's own invite key: verify the signature,
//            require the invitee to be a local user (design section 6: an invite for a
//            user not local to this node is ignored), record the pending invite, then
//            subscribe and run the per-room catch-up the invite names (section 5, 7).
//   input:  state; prefix — cluster key prefix; key — the key the sample arrived on (logged
//           as-is: it is what an e2e check reads to see the derivation, and it carries no
//           open node id); bytes — sample payload
//   output: true when the invite was recorded (the pending-invite note succeeded), false
//           on every refusal — each refusal is one log line
//   sideEffects: writes the room secret sidecar, pending_invites.json, opens a Zenoh
//                subscriber for the room, issues one concrete catch-up GET, merges the
//                reply that carries the invite member event
// handle_invite_sample:end
pub async fn handle_invite_sample(
    state: &Arc<AppState>,
    prefix: &str,
    key: &str,
    bytes: Vec<u8>,
) -> bool {
    invite_log(&format!("received on {key}"));
    let env: InviteEnvelope = match serde_json::from_slice(&bytes) {
        Ok(env) => env,
        Err(e) => {
            invite_log(&format!("malformed envelope dropped ({e})"));
            return false;
        }
    };
    let InviteEnvelope { body, sig } = env;
    if body.v != 1 {
        invite_log(&format!("unsupported envelope version {} dropped", body.v));
        return false;
    }
    let now = now_ms();
    if body.ts > now.saturating_add(6 * 60 * 60 * 1000)
        || now.saturating_sub(body.ts) > INVITE_TTL_MS
    {
        invite_log(&format!("stale invite for {} dropped", body.room_id));
        return false;
    }
    if !state::is_local_user(state, &body.invited_user) {
        invite_log(&format!(
            "invite for non-local {} dropped",
            body.invited_user
        ));
        return false;
    }
    let Some(sig_bytes) = b64d(&sig).filter(|s| s.len() == 64) else {
        invite_log("malformed signature dropped");
        return false;
    };
    let payload = signable(&body);
    // The inviter's announcement rides the same mesh and may still be in flight when the
    // invite lands; an unknown node is worth waiting for, a known node with a bad
    // signature is not (NodeKeyStore::verify answers false for both, so tell them apart).
    let mut verified = false;
    for _ in 0..10 {
        if state.key_store.verify(&body.inviter, &payload, &sig_bytes) {
            verified = true;
            break;
        }
        let known = state
            .key_store
            .snapshot()
            .keys()
            .any(|k| k.as_str() == body.inviter);
        if known {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    if !verified {
        invite_log(&format!(
            "unverifiable signature from {} dropped",
            body.inviter
        ));
        return false;
    }
    let Some(secret) = b64d(&body.room_secret).filter(|s| s.len() == 32) else {
        invite_log(&format!("bad room secret for {} dropped", body.room_id));
        return false;
    };
    // The inviter's carrier table is mapped with THIS node's id, so the invitee takes
    // its own ends (listen for its stub, connect for the rest) out of the same table the
    // inviter used. A bad table refuses the invite the way a bad table refuses startup.
    //
    // The exception is a tor entry naming THIS node: it is the inviter's route to us,
    // not something we dial or serve, and the tor server half (publishing an onion
    // service) is not implemented on the client. Refusing the whole invite over it
    // loses the one recovery path a node has when the live invite sample was published
    // during a cold carrier start and never routed. Every other entry is still mapped
    // strictly, so a genuinely bad table keeps refusing the invite.
    let mapped = if body.carriers.is_empty() {
        None
    } else {
        let node_id = state
            .cluster
            .as_ref()
            .map(|c| c.node_id().to_string())
            .unwrap_or_else(|| state.server_name.clone());
        let psk = std::env::var("BSDOS_SCOUT_PSK").ok();
        let usable: Vec<crate::carriers::CarrierEntry> = body
            .carriers
            .iter()
            .filter(|e| !(e.kind == "tor" && e.node_id == node_id))
            .cloned()
            .collect();
        if usable.len() != body.carriers.len() {
            invite_log(&format!(
                "own tor carrier entry ignored for {node_id} (server half not implemented)"
            ));
        }
        if usable.is_empty() {
            None
        } else {
            match crate::carriers::map_carriers(&usable, &node_id, psk.as_deref()) {
                Ok(map) => {
                    invite_log(&format!(
                        "carrier table mapped for {node_id}: {} connect, {} listen",
                        map.connect.len(),
                        map.listen.len()
                    ));
                    Some(map)
                }
                Err(e) => {
                    invite_log(&format!(
                        "bad carrier table for {} dropped: {e}",
                        body.room_id
                    ));
                    return false;
                }
            }
        }
    };
    if !state::selective_note_invite(state, &body.room_id, &secret, &body.invited_user) {
        invite_log(&format!(
            "could not record invite for {} to {}",
            body.invited_user, body.room_id
        ));
        return false;
    }
    record_pending_invite(state, &body, &secret);
    let Some(cluster) = state.cluster.clone() else {
        return true;
    };
    if let Err(e) = cluster.ensure_subscribed(&body.room_id).await {
        invite_log(&format!("subscribe {}: {e}", body.room_id));
    }
    // Invite-carried carriers: open the one session the mapped ends name and pull the
    // room over it. Without carriers the master session is used exactly as before.
    let carrier_session = match mapped.as_ref() {
        None => None,
        Some(map) => match crate::zenoh_session::open_carrier_session(map).await {
            Ok(session) => Some(session),
            Err(e) => {
                invite_log(&format!("carrier session open: {e} (using the master session)"));
                None
            }
        },
    };
    let session = carrier_session.unwrap_or_else(|| cluster.session());
    let data_dir = state.persist.data_dir.clone();
    let max_bytes = cluster.catchup_config().max_response_bytes;
    let converged = crate::catchup::catchup_room(
        state,
        &session,
        prefix,
        data_dir.as_deref(),
        &body.room_id,
        Duration::from_millis(JOIN_CATCHUP_BUDGET_MS),
        "invite catch-up",
        max_bytes,
    )
    .await;
    invite_log(&format!(
        "accepted for {} room {} relays={:?} caught-up={}",
        body.invited_user,
        body.room_id,
        body.relays,
        converged.contains(&body.room_id)
    ));
    true
}

// record_pending_invite:start
//   purpose: Keep the invite in memory and on disk so a restart replays it and
//            resubscribes (design section 5, "pending invites persist").
//   input:  state, the received body, the decoded 32-byte secret
//   output: none (a failed write is logged; the in-memory entry stands)
//   sideEffects: mutates pending_invites, rewrites pending_invites.json 0600
// record_pending_invite:end
fn record_pending_invite(state: &Arc<AppState>, body: &InviteBody, secret: &[u8]) {
    // A re-delivered invite (the inviter repeats puts across a cold carrier start)
    // must not resurrect the pending invite after the invited user already joined:
    // join_prepare dropped it on purpose, and re-adding it puts the room back on the
    // pending-invite drain loop for good.
    if invitee_joined(state, &body.room_id, &body.invited_user) {
        return;
    }
    let invite = PendingInvite {
        room_id: body.room_id.clone(),
        room_secret: secret.to_vec(),
        relays: body.relays.clone(),
        invited_user: body.invited_user.clone(),
        ts: body.ts,
    };
    if let Ok(mut map) = state.pending_invites.lock() {
        map.insert(invite.room_id.clone(), invite);
    }
    if let Err(e) = persist_pending_invites(state) {
        invite_log(&format!("persist pending invites: {e}"));
    }
}

// persist_pending_invites:start
//   purpose: Write the pending-invite map to <data_dir>/pending_invites.json (0600), and
//            REMOVE the file when the map is empty. The file is node-local by design (each
//            node keeps the invites it received, like accounts.jsonl), so a node whose every
//            invite has been accepted must end up with no file at all rather than with "{}"
//            — otherwise two nodes that hold identical room data read as different.
//   input:  state (no data dir = in-memory node, nothing to write)
//   output: Ok when written or removed
//   sideEffects: rewrites or removes the file
// persist_pending_invites:end
fn persist_pending_invites(state: &Arc<AppState>) -> Result<(), String> {
    let Some(dir) = state.persist.data_dir.as_ref() else {
        return Ok(());
    };
    // Held over the write: an older snapshot must not replace a newer file.
    let map = state.pending_invites.lock().map_err(|e| e.to_string())?;
    let path = dir.join("pending_invites.json");
    if map.is_empty() {
        let _ = std::fs::remove_file(&path);
        return Ok(());
    }
    let snapshot = serde_json::to_vec(&*map).map_err(|e| e.to_string())?;
    mrgd_core::durable::replace_file(&path, &snapshot, true).map_err(|e| e.to_string())
}

// restore_pending_invites:start
//   purpose: Replay <data_dir>/pending_invites.json after the journals, so an invite that
//            arrived before a restart still puts the room in this node's set (design
//            section 5, restart step 2).
//   input:  state, data dir
//   output: Err naming the file when it cannot be read; a missing one is normal. One
//           that does not parse is renamed to pending_invites.json.damaged: 0.1.0 wrote
//           it in place, so half a file is what its crash leaves, and an invite can
//           be sent again
//   sideEffects: registers the room secret (sidecar + maps) and fills pending_invites
// restore_pending_invites:end
pub fn restore_pending_invites(state: &Arc<AppState>, dir: &std::path::Path) -> Result<(), String> {
    let path = dir.join("pending_invites.json");
    let bytes = crate::persist::read_journal_file(&path)?;
    if bytes.is_empty() {
        return Ok(());
    }
    let map: std::collections::HashMap<String, PendingInvite> = match serde_json::from_slice(&bytes) {
        Ok(map) => map,
        Err(e) => {
            let aside = dir.join("pending_invites.json.damaged");
            std::fs::rename(&path, &aside).map_err(|e| format!("cannot set aside {}: {e}", path.display()))?;
            // Not the parser's message: it may repeat what was in the file.
            invite_log(&format!(
                "{} does not parse (line {}), kept as {}; starting without pending invites",
                path.display(),
                e.line(),
                aside.display()
            ));
            return Ok(());
        }
    };
    let mut restored = 0usize;
    for (room_id, invite) in map {
        if invite.room_secret.len() != 32 || !state::is_local_user(state, &invite.invited_user)
        {
            continue;
        }
        if !state::selective_note_invite(
            state,
            &room_id,
            &invite.room_secret,
            &invite.invited_user,
        ) {
            continue;
        }
        if let Ok(mut m) = state.pending_invites.lock() {
            m.insert(room_id.clone(), invite);
        }
        restored += 1;
    }
    if restored > 0 {
        invite_log(&format!("restored {restored} pending invite(s) after replay"));
    }
    Ok(())
}

// has_local_member:start
//   purpose: Whether any account registered on this node is joined to the room.
//   input:  state, room_id
//   output: bool
//   sideEffects: none (read-only locks)
// has_local_member:end
fn has_local_member(state: &Arc<AppState>, room_id: &str) -> bool {
    let rs = match state.room_state.lock() {
        Ok(g) => g,
        Err(_) => return false,
    };
    rs.get(room_id).is_some_and(|events| {
        events.iter().any(|ev| {
            ev.event_type == "m.room.member"
                && ev.content.get("membership").and_then(|m| m.as_str()) == Some("join")
                && state::is_local_user(state, &ev.state_key)
        })
    })
}

// has_local_pending_invite:start
//   purpose: Whether a local user still has an invite here — a persisted pending invite or
//            an invite member event not yet accepted (both keep the room in the set,
//            design section 4).
//   input:  state, room_id
//   output: bool
//   sideEffects: none (read-only locks)
// has_local_pending_invite:end
pub(crate) fn has_local_pending_invite(state: &Arc<AppState>, room_id: &str) -> bool {
    if state
        .pending_invites
        .lock()
        .is_ok_and(|m| m.contains_key(room_id))
    {
        return true;
    }
    let rs = match state.room_state.lock() {
        Ok(g) => g,
        Err(_) => return false,
    };
    rs.get(room_id).is_some_and(|events| {
        events.iter().any(|ev| {
            ev.event_type == "m.room.member"
                && ev.content.get("membership").and_then(|m| m.as_str()) == Some("invite")
                && state::is_local_user(state, &ev.state_key)
        })
    })
}

// forget_pending_invite:start
//   purpose: Drop the pending-invite entry for a room once a local user joined it (the
//            membership now carries the room) or left it (the invite was refused).
//   input:  state, room_id
//   output: true when an entry was removed (and persisted)
//   sideEffects: rewrites pending_invites.json
// forget_pending_invite:end
fn forget_pending_invite(state: &Arc<AppState>, room_id: &str) -> bool {
    let removed = match state.pending_invites.lock() {
        Ok(mut m) => m.remove(room_id).is_some(),
        Err(_) => false,
    };
    if removed {
        if let Err(e) = persist_pending_invites(state) {
            invite_log(&format!("persist pending invites: {e}"));
        }
    }
    removed
}

// load_secret_sidecar:start
//   purpose: Read the room's stored 32-byte secret sidecar. A rejoin after leave needs it:
//            leave drops the in-memory secret (so the node stops receiving) while the
//            sidecar stays, because the hash can only be recomputed from the secret.
//   input:  state, room_id
//   output: Some(32 bytes) or None
//   sideEffects: none
// load_secret_sidecar:end
fn load_secret_sidecar(state: &Arc<AppState>, room_id: &str) -> Option<Vec<u8>> {
    let dir = state.persist.data_dir.as_ref()?;
    let path = dir
        .join("rooms")
        .join(format!("{}.secret", crate::persist::sanitize_filename(room_id)));
    let bytes = std::fs::read(path).ok()?;
    (bytes.len() == 32).then_some(bytes)
}

// register_secret:start
//   purpose: Put a known room secret back into both secret maps so the room has a hash
//            again (rejoin path). Unlike selective_note_invite this is not an invite: the
//            sidecar on disk already holds it.
//   input:  state, room_id, 32-byte secret
//   output: none (a wrong length is ignored)
//   sideEffects: mutates room_secrets and the cluster hash table
// register_secret:end
fn register_secret(state: &Arc<AppState>, room_id: &str, secret: &[u8]) {
    if secret.len() != 32 {
        return;
    }
    if let Ok(mut m) = state.room_secrets.lock() {
        m.insert(room_id.to_string(), secret.to_vec());
    }
    if let Some(c) = state.cluster.as_ref() {
        c.set_room_secret(room_id, secret.to_vec());
    }
}

// build_startup_set:start
//   purpose: After replay (design section 5, restart): a room the node still holds a
//            member or pending invite for is subscribed before the first catch-up pass; a
//            replayed room with neither is not subscribed and loses its in-memory secret
//            (the sidecar on disk stays, so a later rejoin can come back).
//   input:  state — the replayed node
//   output: none
//   sideEffects: opens Zenoh subscribers for the set, drops hash/secret for the rest;
//                logs one summary line
// build_startup_set:end
pub async fn build_startup_set(state: &Arc<AppState>) {
    let Some(cluster) = state.cluster.clone() else {
        return;
    };
    let rooms = cluster.selective_room_ids();
    let mut subscribed = 0usize;
    for room in &rooms {
        let kept = has_local_member(state, room) || has_local_pending_invite(state, room);
        if !kept {
            if cluster.drop_if_unreferenced(room, false, false) {
                invite_log(&format!(
                    "{room} replayed with no local member or invite — not subscribed"
                ));
            }
            continue;
        }
        match cluster.ensure_subscribed(room).await {
            Ok(_) => subscribed += 1,
            Err(e) => invite_log(&format!("subscribe {room} on restart: {e}")),
        }
    }
    invite_log(&format!(
        "startup set: {subscribed}/{} room(s) subscribed",
        rooms.len()
    ));
}

// join_prepare:start
//   purpose: Design section 5, join: restore the secret when this is a rejoin, subscribe
//            to the room, then run one per-room catch-up — subscribe first and query
//            second, so no event falls in the gap — all of it BEFORE the member event is
//            published. Also clears the pending-invite entry: the membership now carries
//            the room.
//   input:  state, room_id — a room this node already knows (the 404 check ran first)
//   output: none; a refusal is one log line and never fails the join (the periodic pass
//           still covers the room)
//   sideEffects: may register the sidecar secret, opens a subscriber, issues one concrete
//                catch-up GET, rewrites pending_invites.json
// join_prepare:end
pub async fn join_prepare(state: &Arc<AppState>, room_id: &str) {
    let Some(cluster) = state.cluster.clone() else {
        return;
    };
    if cluster.room_secret(room_id).is_none() {
        if let Some(secret) = load_secret_sidecar(state, room_id) {
            register_secret(state, room_id, &secret);
        }
    }
    forget_pending_invite(state, room_id);
    if cluster.room_hash_for(room_id).is_none() {
        // No secret: the room stays old-prefix-only, its catch-up asks the legacy leaves
        // (release N migration, section 8) and there is no new-layout key to subscribe.
        return;
    }
    if let Err(e) = cluster.ensure_subscribed(room_id).await {
        invite_log(&format!("join subscribe {room_id}: {e}"));
        return;
    }
    let session = cluster.session();
    let prefix = cluster.key_prefix().to_string();
    let data_dir = state.persist.data_dir.clone();
    let budget = cluster
        .catchup_config()
        .timeout
        .min(Duration::from_millis(JOIN_CATCHUP_BUDGET_MS));
    let converged = crate::catchup::catchup_room(
        state,
        &session,
        &prefix,
        data_dir.as_deref(),
        room_id,
        budget,
        "join catch-up",
        cluster.catchup_config().max_response_bytes,
    )
    .await;
    invite_log(&format!(
        "join {room_id}: subscribed, caught up={}",
        converged.contains(room_id)
    ));
}

// leave_cleanup:start
//   purpose: Design section 5, leave: when no local member remains and no pending invite
//            remains, drop the subscriber and the in-memory secret/hash so this node stops
//            receiving for and answering about the room; stored history is kept (Q5).
//   input:  state, room_id — called after the leave event was published
//   output: none
//   sideEffects: may drop the sink and hash/secret mappings, rewrite pending_invites.json
// leave_cleanup:end
pub fn leave_cleanup(state: &Arc<AppState>, room_id: &str) {
    let Some(cluster) = state.cluster.clone() else {
        return;
    };
    if has_local_member(state, room_id) {
        return;
    }
    forget_pending_invite(state, room_id);
    let pending = has_local_pending_invite(state, room_id);
    if cluster.drop_if_unreferenced(room_id, false, pending) {
        invite_log(&format!(
            "leave {room_id}: no local member and no pending invite — unsubscribed, history kept"
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn envelope_signature_round_trip() {
        let signer = crate::substrate::node_auth::NodeSigner::generate("node-a.test".to_string());
        let body = InviteBody {
            v: 1,
            room_id: "!room:node-a.test".to_string(),
            relays: vec!["obfs/127.0.0.1:7447".to_string()],
            carriers: Vec::new(),
            room_secret: b64e(&[7u8; 32]),
            invited_user: "@carol:node-c.test".to_string(),
            inviter: "node-a.test".to_string(),
            ts: now_ms(),
        };
        let sig = b64e(&signer.sign(&signable(&body)));
        let bytes = serde_json::to_vec(&InviteEnvelope {
            body: body.clone(),
            sig: sig.clone(),
        })
        .unwrap();
        let parsed: InviteEnvelope = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(signable(&parsed.body), signable(&body));
        // The signature is 64 bytes and verifies against the inviter's own key.
        assert_eq!(b64d(&parsed.sig).unwrap().len(), 64);
        let store = crate::substrate::node_auth::NodeKeyStore::new();
        assert!(!store.verify("node-a.test", &signable(&parsed.body), &b64d(&parsed.sig).unwrap()));
        store.apply_announcement(&signer.signed_announcement("node-a.test"));
        assert!(store.verify("node-a.test", &signable(&parsed.body), &b64d(&parsed.sig).unwrap()));
        // Tampering with the body invalidates it.
        let mut bad = parsed.body.clone();
        bad.room_id = "!other:node-a.test".to_string();
        assert!(!store.verify("node-a.test", &signable(&bad), &b64d(&parsed.sig).unwrap()));
    }

    // invite_without_carriers_keeps_the_old_shape:start
    //   purpose: An invite written by an older sender (no carriers field) deserialises with
    //            an empty table and signs/round-trips exactly as before.
    // invite_without_carriers_keeps_the_old_shape:end
    #[test]
    fn invite_without_carriers_keeps_the_old_shape() {
        let wire = format!(
            r#"{{"body":{{"v":1,"room_id":"!r:node-a.test","relays":[],"room_secret":"{}","invited_user":"@bob:node-b.test","inviter":"node-a.test","ts":1}},"sig":"AA"}}"#,
            b64e(&[1u8; 32])
        );
        let env: InviteEnvelope = serde_json::from_str(&wire).unwrap();
        assert!(env.body.carriers.is_empty());
        assert_eq!(env.body.room_id, "!r:node-a.test");
    }

    // invite_carriers_map_the_invitee_own_ends:start
    //   purpose: A table carried in an invite maps with the invitee's own node_id: its own
    //            stub is listened on, a foreign stub is dialled, the scout group is joined.
    // invite_carriers_map_the_invitee_own_ends:end
    #[test]
    fn invite_carriers_map_the_invitee_own_ends() {
        let table = crate::carriers::parse_carriers(
            r#"[
              {"kind":"wifi-scout","addr":"239.255.42.98:7447","node_id":"node-a","pub":"AAA"},
              {"kind":"stub","addr":"127.0.0.1:7449","node_id":"node-a","pub":"AAA"},
              {"kind":"stub","addr":"127.0.0.1:7450","node_id":"node-b","pub":"BBB"}
            ]"#,
        )
        .unwrap();
        let body = InviteBody {
            v: 1,
            room_id: "!r:node-a".to_string(),
            relays: Vec::new(),
            carriers: table,
            room_secret: b64e(&[2u8; 32]),
            invited_user: "@bob:node-b".to_string(),
            inviter: "node-a".to_string(),
            ts: now_ms(),
        };
        let wire = serde_json::to_vec(&InviteEnvelope {
            body: body.clone(),
            sig: "AA".to_string(),
        })
        .unwrap();
        let parsed: InviteEnvelope = serde_json::from_slice(&wire).unwrap();
        assert_eq!(parsed.body.carriers, body.carriers);

        let map = crate::carriers::map_carriers(&parsed.body.carriers, "node-b", Some("PSK")).unwrap();
        assert!(map.listen.contains(&"tcp/127.0.0.1:7450".to_string()), "{:?}", map.listen);
        assert!(map.connect.contains(&"tcp/127.0.0.1:7449".to_string()), "{:?}", map.connect);
        assert!(
            map.listen
                .iter()
                .any(|e| e.starts_with("scout/239.255.42.98:7447#scout_psk_base64=PSK")),
            "{:?}",
            map.listen
        );
        // An unknown kind in the carried table is refused, like at startup.
        let mut bad = body.carriers.clone();
        bad.push(crate::carriers::CarrierEntry {
            kind: "balloon".to_string(),
            addr: "127.0.0.1:1".to_string(),
            node_id: "node-a".to_string(),
            pubkey: "X".to_string(),
        });
        assert!(crate::carriers::map_carriers(&bad, "node-b", None).is_err());
    }
}
