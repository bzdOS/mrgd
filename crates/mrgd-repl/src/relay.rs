// START_AI_HEADER
// MODULE: src/relay.rs
// PURPOSE: Relay mailbox (docs/relay-mailbox.md): sealed replica envelope,
//          relay-mode deposit acceptance, per-room sealed storage, and catchup
//          queryable serving. A relay holds encrypted envelopes it cannot read;
//          CEK is HKDF-SHA256(room_secret, info="mrgd-relay-cek") and only members
//          possess the room secret. The relay stores only envelope metadata
//          (room_hash, seq, length, ts, ttl_deadline, nonce, ciphertext) — never
//          room_id and never plaintext.
// DEPENDENCIES: chacha20poly1305, hmac/sha2, base64, serde_json, std::fs,
//               substrate::keyexpr, crate::persist
// PUBLIC_API: seal, unseal, is_sealed_envelope, deposit_reason,
//             RelayStore, RelayConfig, serve_relay_queryables,
//             start_relay_deposit_subscriber, run_relay
// END_AI_HEADER

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use chacha20poly1305::{
    aead::{Aead, KeyInit},
    ChaCha20Poly1305, Key, Nonce,
};
use hmac::{Hmac, Mac};
use rand::RngCore;
use sha2::Sha256;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use crate::substrate::node_auth::{NodeKeyStore, NodeSigner};
#[cfg(feature = "http-client")]
use crate::wake::wake_push;

// SEALED_MAGIC:start
//   purpose: 4-byte marker at the start of every sealed envelope on the wire and on disk.
//            A deposit whose payload does not start with this marker is a plaintext deposit
//            and is refused with reason code "plaintext-deposit".
//   input:  none (constant)
//   output: [u8; 4]
//   sideEffects: none
// SEALED_MAGIC:end
pub const SEALED_MAGIC: &[u8; 4] = b"MRSE";

pub const REASON_PLAINTEXT_DEPOSIT: &str = "plaintext-deposit";
pub const REASON_BAD_ENVELOPE: &str = "bad-envelope";
pub const REASON_OVERSIZED: &str = "oversized";
pub const REASON_ROOM_CAP: &str = "room-cap-exceeded";
pub const REASON_GLOBAL_CAP: &str = "global-cap-exceeded";
pub const REASON_ACL_DENIED: &str = "acl-denied";
pub const REASON_ACL_BAD_SIG: &str = "acl-bad-signature";

type HmacSha256 = Hmac<Sha256>;

// derive_cek:start
//   purpose: Derive the content encryption key for a room from its secret.
//            CEK = HKDF-SHA256(IKM=room_secret, salt="", info="mrgd-relay-cek"), 32 bytes.
//   input:  room_secret — per-room 32-byte secret
//   output: [u8; 32] CEK
//   sideEffects: none
// derive_cek:end
pub fn derive_cek(room_secret: &[u8]) -> [u8; 32] {
    // HKDF-Extract(salt="", IKM=room_secret)
    let mut extract = <HmacSha256 as Mac>::new_from_slice(&[0u8; 32]).expect("HMAC accepts any key length");
    extract.update(room_secret);
    let prk = extract.finalize().into_bytes();
    // HKDF-Expand(PRK, info="mrgd-relay-cek", L=32) — single block
    let info = b"mrgd-relay-cek";
    let mut expand = <HmacSha256 as Mac>::new_from_slice(&prk).expect("HMAC accepts any key length");
    expand.update(info);
    expand.update(&[1u8]);
    let okm = expand.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&okm[..32]);
    out
}

// SealedEnvelope:start
//   purpose: Wire/disk form of a sealed relay deposit. Only relay-visible metadata plus
//            ciphertext; room_id and plaintext never appear in serialized form.
//   input:  fields set by seal() or parsed by decode()
//   output: struct value
//   sideEffects: none
// SealedEnvelope:end
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct SealedEnvelope {
    pub v: u32,
    pub room_hash: String,
    pub seq: u64,
    pub len: u32,
    pub ts: u64,
    pub ttl_deadline: u64,
    /// base64url-no-pad 12-byte nonce
    pub nonce: String,
    /// base64url-no-pad ciphertext (ChaCha20-Poly1305, includes tag)
    pub ct: String,
}

impl SealedEnvelope {
    pub fn encode(&self) -> Result<Vec<u8>, String> {
        let json = serde_json::to_vec(self).map_err(|e| e.to_string())?;
        let mut out = Vec::with_capacity(SEALED_MAGIC.len() + json.len());
        out.extend_from_slice(SEALED_MAGIC);
        out.extend_from_slice(&json);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        if bytes.len() < SEALED_MAGIC.len() || &bytes[..4] != SEALED_MAGIC {
            return Err(REASON_PLAINTEXT_DEPOSIT.to_string());
        }
        serde_json::from_slice(&bytes[4..]).map_err(|_| REASON_BAD_ENVELOPE.to_string())
    }

    pub fn ciphertext_bytes(&self) -> Result<Vec<u8>, String> {
        URL_SAFE_NO_PAD
            .decode(&self.ct)
            .map_err(|_| REASON_BAD_ENVELOPE.to_string())
    }

    pub fn nonce_bytes(&self) -> Result<[u8; 12], String> {
        let raw = URL_SAFE_NO_PAD
            .decode(&self.nonce)
            .map_err(|_| REASON_BAD_ENVELOPE.to_string())?;
        if raw.len() != 12 {
            return Err(REASON_BAD_ENVELOPE.to_string());
        }
        let mut n = [0u8; 12];
        n.copy_from_slice(&raw);
        Ok(n)
    }
}

// is_sealed_envelope:start
//   purpose: Quick marker check for deposit classification.
//   input:  bytes — wire payload
//   output: true when the payload begins with SEALED_MAGIC
//   sideEffects: none
// is_sealed_envelope:end
pub fn is_sealed_envelope(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && &bytes[..4] == SEALED_MAGIC
}

// deposit_reason:start
//   purpose: Classify a deposit payload for logging/refusal.
//   input:  bytes
//   output: Ok(()) if sealed-looking, Err(reason-code) otherwise
//   sideEffects: none
// deposit_reason:end
pub fn deposit_reason(bytes: &[u8]) -> Result<(), &'static str> {
    if !is_sealed_envelope(bytes) {
        return Err(REASON_PLAINTEXT_DEPOSIT);
    }
    Ok(())
}

// seal:start
//   purpose: Seal a plaintext payload for relay deposit. The plaintext event bytes are
//            encrypted under CEK derived from room_secret; the ed25519 signature over the
//            plaintext event travels inside the ciphertext (caller includes it in plaintext
//            as part of the event bytes it wants protected) — the relay never sees it.
//   input:  room_secret, room_id, seq, ts, ttl_deadline, plaintext
//   output: encoded sealed envelope bytes
//   sideEffects: draws 12 random bytes from OsRng for the nonce
// seal:end
pub fn seal(
    room_secret: &[u8],
    room_id: &str,
    seq: u64,
    ts: u64,
    ttl_deadline: u64,
    plaintext: &[u8],
) -> Result<Vec<u8>, String> {
    let cek = derive_cek(room_secret);
    let cipher = ChaCha20Poly1305::new(Key::from_slice(&cek));
    let mut nonce_raw = [0u8; 12];
    rand::rngs::OsRng.fill_bytes(&mut nonce_raw);
    let nonce = Nonce::from_slice(&nonce_raw);
    let ct = cipher
        .encrypt(nonce, plaintext)
        .map_err(|e| format!("seal encrypt: {e}"))?;
    let room_hash = crate::substrate::keyexpr::room_hash(room_secret, room_id);
    let env = SealedEnvelope {
        v: 1,
        room_hash,
        seq,
        len: ct.len() as u32,
        ts,
        ttl_deadline,
        nonce: URL_SAFE_NO_PAD.encode(nonce_raw),
        ct: URL_SAFE_NO_PAD.encode(&ct),
    };
    env.encode()
}

// unseal:start
//   purpose: Decrypt a sealed envelope using the room secret. Returns plaintext bytes.
//   input:  room_secret, envelope bytes
//   output: plaintext bytes
//   sideEffects: none
// unseal:end
pub fn unseal(room_secret: &[u8], envelope_bytes: &[u8]) -> Result<Vec<u8>, String> {
    let env = SealedEnvelope::decode(envelope_bytes)?;
    let cek = derive_cek(room_secret);
    let cipher = ChaCha20Poly1305::new(Key::from_slice(&cek));
    let nonce_raw = env.nonce_bytes()?;
    let nonce = Nonce::from_slice(&nonce_raw);
    let ct = env.ciphertext_bytes()?;
    cipher
        .decrypt(nonce, ct.as_ref())
        .map_err(|e| format!("unseal decrypt: {e}"))
}

// AclRecord:start
//   purpose: Wire form of a per-room ACL deposit on <P>/r/<hash>/acl. Body is the
//            ordered zid list; sig is the owner's ed25519 signature over
//            acl_sign_bytes(room_hash, zids) — the signed-announce primitive
//            (NodeSigner::sign, verified against the relay's TOFU NodeKeyStore).
//   input:  fields set by sign_acl()
//   output: struct value
//   sideEffects: none
// AclRecord:end
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct AclRecord {
    pub v: u32,
    pub room_hash: String,
    /// ordered zid list, one zid per string
    pub zids: Vec<String>,
    /// base64url-no-pad 64-byte owner signature
    pub sig: String,
    /// owner node_id whose key the relay verifies against its TOFU set
    pub owner: String,
}

// acl_sign_bytes:start
//   purpose: Deterministic bytes the owner signs for an ACL record:
//            u64-LE len(room_hash) | room_hash | u64-LE count | per zid: u64-LE len | zid.
//   input:  room_hash, ordered zid list
//   output: bytes to sign / verify
//   sideEffects: none
// acl_sign_bytes:end
pub fn acl_sign_bytes(room_hash: &str, zids: &[String]) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&(room_hash.len() as u64).to_le_bytes());
    b.extend_from_slice(room_hash.as_bytes());
    b.extend_from_slice(&(zids.len() as u64).to_le_bytes());
    for z in zids {
        b.extend_from_slice(&(z.len() as u64).to_le_bytes());
        b.extend_from_slice(z.as_bytes());
    }
    b
}

// sign_acl:start
//   purpose: Owner builds a signed ACL record for a room: canonical bytes signed with
//            the owner's NodeSigner (same ed25519 primitive as signed-announce).
//   input:  signer, owner node_id, room_hash, ordered zid list
//   output: AclRecord with base64url sig
//   sideEffects: none
// sign_acl:end
pub fn sign_acl(signer: &NodeSigner, owner: &str, room_hash: &str, zids: Vec<String>) -> AclRecord {
    let msg = acl_sign_bytes(room_hash, &zids);
    let sig = signer.sign(&msg);
    AclRecord {
        v: 1,
        room_hash: room_hash.to_string(),
        zids,
        sig: URL_SAFE_NO_PAD.encode(sig),
        owner: owner.to_string(),
    }
}

impl AclRecord {
    pub fn sig_bytes(&self) -> Result<Vec<u8>, String> {
        URL_SAFE_NO_PAD
            .decode(&self.sig)
            .map_err(|_| REASON_ACL_BAD_SIG.to_string())
    }
}

// verify_acl:start
//   purpose: Check an ACL record's owner signature against the relay's TOFU set.
//            The owner key must already be known (learned from the mesh announce
//            channel); unknown owner or bad signature → REASON_ACL_BAD_SIG.
//            Fail closed: no key to check against means refuse, never assume.
//   input:  keys store, record
//   output: Ok(()) or Err(REASON_ACL_BAD_SIG)
//   sideEffects: none
// verify_acl:end
pub fn verify_acl(keys: &NodeKeyStore, acl: &AclRecord) -> Result<(), String> {
    if !is_valid_room_hash(&acl.room_hash) {
        return Err(REASON_ACL_BAD_SIG.to_string());
    }
    let sig = acl.sig_bytes()?;
    if sig.len() != 64 {
        return Err(REASON_ACL_BAD_SIG.to_string());
    }
    if !keys.contains(&acl.owner) {
        return Err(REASON_ACL_BAD_SIG.to_string());
    }
    let msg = acl_sign_bytes(&acl.room_hash, &acl.zids);
    if keys.verify(&acl.owner, &msg, &sig) {
        Ok(())
    } else {
        Err(REASON_ACL_BAD_SIG.to_string())
    }
}

// AclTable:start
//   purpose: In-memory per-room ordered zid allowlist, mirrored to plaintext metadata
//            files <relay-dir>/acl/<hash>.json (zids are already public via announce,
//            no content leaks). First owner-signed deposit bootstraps a room; later
//            deposits for the same room require the owner signature (updates are
//            owner re-deposits). Rooms with no record allow anyone (bootstrap phase).
//   input:  relay subdir for metadata files
//   output: AclTable
//   sideEffects: reads/writes acl/<hash>.json files
// AclTable:end
pub struct AclTable {
    dir: PathBuf,
    map: Mutex<std::collections::HashMap<String, Vec<String>>>,
}

impl AclTable {
    pub fn open(relay_dir: &Path) -> Result<Self, String> {
        let dir = relay_dir.join("acl");
        std::fs::create_dir_all(&dir).map_err(|e| format!("acl dir: {e}"))?;
        let mut map = std::collections::HashMap::new();
        if let Ok(rd) = std::fs::read_dir(&dir) {
            for entry in rd.flatten() {
                let path = entry.path();
                if path.extension().and_then(|s| s.to_str()) != Some("json") {
                    continue;
                }
                let hash = match path.file_stem().and_then(|s| s.to_str()) {
                    Some(h) => h.to_string(),
                    None => continue,
                };
                if !is_valid_room_hash(&hash) {
                    continue;
                }
                if let Ok(s) = std::fs::read_to_string(&path) {
                    if let Ok(zids) = serde_json::from_str::<Vec<String>>(&s) {
                        map.insert(hash, zids);
                    }
                }
            }
        }
        Ok(Self { dir, map: Mutex::new(map) })
    }

    fn acl_path(&self, room_hash: &str) -> PathBuf {
        self.dir.join(format!("{room_hash}.json"))
    }

    /// Apply an owner-signed ACL record: verify against `keys`, then store.
    /// Returns Err(REASON_ACL_BAD_SIG) when the signature does not verify.
    pub fn apply(&self, keys: &NodeKeyStore, acl: &AclRecord) -> Result<(), String> {
        verify_acl(keys, acl)?;
        let body = serde_json::to_string(&acl.zids).map_err(|_| REASON_ACL_BAD_SIG.to_string())?;
        std::fs::write(self.acl_path(&acl.room_hash), format!("{body}\n"))
            .map_err(|e| format!("acl write: {e}"))?;
        self.map
            .lock()
            .map(|mut m| m.insert(acl.room_hash.clone(), acl.zids.clone()))
            .map_err(|_| "acl lock".to_string())?;
        Ok(())
    }

    /// True when `zid` may deposit/fetch for `room_hash`. Rooms with no ACL record
    /// yet are open (bootstrap phase before the first owner deposit).
    pub fn allows(&self, room_hash: &str, zid: &str) -> bool {
        self.map
            .lock()
            .ok()
            .map(|m| m.get(room_hash).map(|z| z.iter().any(|z| z == zid)).unwrap_or(true))
            .unwrap_or(true)
    }

    pub fn has(&self, room_hash: &str) -> bool {
        self.map
            .lock()
            .map(|m| m.contains_key(room_hash))
            .unwrap_or(false)
    }

    pub fn zids(&self, room_hash: &str) -> Option<Vec<String>> {
        self.map
            .lock()
            .ok()
            .and_then(|m| m.get(room_hash).cloned())
    }
}

// RelayConfig:start
//   purpose: Relay runtime configuration from environment.
//   input:  environment variables MATRIX_HS_RELAY_TTL_SECS, MATRIX_HS_RELAY_CAP_BYTES,
//           MATRIX_HS_RELAY_ROOM_CAP_BYTES
//   output: RelayConfig
//   sideEffects: reads env
// RelayConfig:end
#[derive(Debug, Clone)]
pub struct RelayConfig {
    pub ttl_secs: u64,
    pub global_cap_bytes: u64,
    pub room_cap_bytes: u64,
}

impl RelayConfig {
    pub fn from_env() -> Self {
        let ttl_secs = std::env::var("MATRIX_HS_RELAY_TTL_SECS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(259200);
        let global_cap_bytes = std::env::var("MATRIX_HS_RELAY_CAP_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1_073_741_824u64);
        let room_cap_bytes = std::env::var("MATRIX_HS_RELAY_ROOM_CAP_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(67_108_864u64);
        Self {
            ttl_secs,
            global_cap_bytes,
            room_cap_bytes,
        }
    }
}

// room_hash_guard:start
//   purpose: Hard form check on the relay-visible room_hash before it becomes a storage
//            key. The hash must be exactly 26 chars of the base32-lowercase alphabet
//            [a-z2-7] — the format keyexpr::room_hash produces — so a forged key segment
//            carrying path separators or traversal cannot escape the relay storage dir.
//   input:  room_hash — string from a sealed envelope
//   output: true iff the hash is well formed (26 chars of [a-z2-7])
//   sideEffects: none
// room_hash_guard:end
pub fn is_valid_room_hash(room_hash: &str) -> bool {
    room_hash.len() == 26
        && room_hash.bytes().all(|b| b.is_ascii_lowercase() || (b'2'..=b'7').contains(&b))
}

// RelayStore:start
//   purpose: On-disk sealed envelope storage for relay mode. Per-room JSONL files named by
//            room_hash under <data_dir>/relay/<hash>.jsonl. Stores only envelope metadata
//            and ciphertext; never room_id, never plaintext.
//   input:  data_dir, config
//   output: RelayStore
//   sideEffects: creates directories on disk
// RelayStore:end
pub struct RelayStore {
    dir: PathBuf,
    cfg: RelayConfig,
    // in-memory index: room_hash -> per-room counters + the fingerprints of the
    // envelopes already stored, so a re-deposit of the same sealed envelope is a
    // no-op instead of another jsonl line (the relay used to pile duplicates until
    // a cap evicted live data). Fingerprints are 8-byte sha256 prefixes of the
    // envelope's (nonce, ciphertext): the nonce is drawn per seal, so identical
    // envelope identity means an identical deposit. The set is bounded by the
    // same room/global byte caps as the files themselves.
    index: Mutex<std::collections::HashMap<String, RoomIndex>>,
}

#[derive(Default)]
struct RoomIndex {
    count: u64,
    bytes: u64,
    seen: std::collections::HashSet<u64>,
}

// envelope_fingerprint:start
//   purpose: Stable 64-bit identity of a sealed envelope's payload: first 8 bytes
//            of sha256(nonce || ciphertext). The relay stamps its own ttl_deadline
//            on deposit, so the raw record differs between two deposits of the same
//            envelope while this fingerprint does not.
//   input:  env — decoded SealedEnvelope
//   output: u64 fingerprint
//   sideEffects: none
// envelope_fingerprint:end
fn envelope_fingerprint(env: &SealedEnvelope) -> u64 {
    use sha2::Digest;
    let mut h = Sha256::new();
    h.update(env.nonce.as_bytes());
    h.update(env.ct.as_bytes());
    let d = h.finalize();
    let mut b = [0u8; 8];
    b.copy_from_slice(&d[..8]);
    u64::from_be_bytes(b)
}

impl RelayStore {
    pub fn open(dir: PathBuf, cfg: RelayConfig) -> Result<Self, String> {
        let relay_dir = dir.join("relay");
        std::fs::create_dir_all(&relay_dir).map_err(|e| format!("relay dir: {e}"))?;
        let store = Self {
            dir: relay_dir,
            cfg,
            index: Mutex::new(std::collections::HashMap::new()),
        };
        store.rebuild_index()?;
        Ok(store)
    }

    fn room_path(&self, room_hash: &str) -> PathBuf {
        // room_hash is base32 [a-z2-7], safe filename
        self.dir.join(format!("{room_hash}.jsonl"))
    }

    fn rebuild_index(&self) -> Result<(), String> {
        let mut idx = self.index.lock().map_err(|_| "index lock".to_string())?;
        idx.clear();
        let rd = match std::fs::read_dir(&self.dir) {
            Ok(r) => r,
            Err(_) => return Ok(()),
        };
        for entry in rd.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("jsonl") {
                continue;
            }
            let hash = match path.file_stem().and_then(|s| s.to_str()) {
                Some(h) => h.to_string(),
                None => continue,
            };
            let meta = std::fs::metadata(&path).ok();
            let bytes = meta.map(|m| m.len()).unwrap_or(0);
            let mut room = RoomIndex {
                bytes,
                ..RoomIndex::default()
            };
            if let Ok(text) = std::fs::read_to_string(&path) {
                for line in text.lines() {
                    let l = line.trim();
                    if l.is_empty() {
                        continue;
                    }
                    room.count += 1;
                    if let Ok(env) = serde_json::from_str::<SealedEnvelope>(l) {
                        room.seen.insert(envelope_fingerprint(&env));
                    }
                }
            }
            idx.insert(hash, room);
        }
        Ok(())
    }

    pub fn global_bytes(&self) -> u64 {
        self.index
            .lock()
            .map(|m| m.values().map(|r| r.bytes).sum())
            .unwrap_or(0)
    }

    pub fn room_bytes(&self, room_hash: &str) -> u64 {
        self.index
            .lock()
            .ok()
            .and_then(|m| m.get(room_hash).map(|r| r.bytes))
            .unwrap_or(0)
    }

    // deposit:start
    //   purpose: Validate and store a sealed envelope. Plaintext deposits are refused.
    //            The relay stamps the TTL itself: the sender-supplied ttl_deadline is
    //            replaced by now_secs + cfg.ttl_secs before the journal write, so a
    //            far-future sender deadline cannot extend storage past the relay TTL.
    //   input:  raw deposit bytes
    //   output: Ok(room_hash) or Err(reason-code)
    //   sideEffects: appends to per-room journal file, updates index
    // deposit:end
    pub fn deposit(&self, bytes: &[u8]) -> Result<String, String> {
        if !is_sealed_envelope(bytes) {
            return Err(REASON_PLAINTEXT_DEPOSIT.to_string());
        }
        let mut env = SealedEnvelope::decode(bytes).map_err(|_| REASON_BAD_ENVELOPE.to_string())?;
        if !is_valid_room_hash(&env.room_hash) {
            return Err(REASON_BAD_ENVELOPE.to_string());
        }
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        env.ttl_deadline = now_secs.saturating_add(self.cfg.ttl_secs);
        let record = serde_json::to_string(&env).map_err(|_| REASON_BAD_ENVELOPE.to_string())?;
        let add_bytes = record.len() as u64 + 1;
        let fp = envelope_fingerprint(&env);
        {
            let idx = self.index.lock().map_err(|_| "index lock".to_string())?;
            // Already stored: the same sealed envelope re-deposited. Keep the one
            // copy (and its ttl) instead of appending a duplicate line.
            if idx.get(&env.room_hash).map(|r| r.seen.contains(&fp)).unwrap_or(false) {
                return Ok(env.room_hash);
            }
            let global = idx.values().map(|r| r.bytes).sum::<u64>();
            if global.saturating_add(add_bytes) > self.cfg.global_cap_bytes {
                return Err(REASON_GLOBAL_CAP.to_string());
            }
            let room_b = idx.get(&env.room_hash).map(|r| r.bytes).unwrap_or(0);
            if room_b.saturating_add(add_bytes) > self.cfg.room_cap_bytes {
                return Err(REASON_ROOM_CAP.to_string());
            }
        }
        let path = self.room_path(&env.room_hash);
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|e| format!("relay write: {e}"))?;
        writeln!(f, "{record}").map_err(|e| format!("relay write: {e}"))?;
        f.sync_data().ok();
        let mut idx = self.index.lock().map_err(|_| "index lock".to_string())?;
        let e = idx.entry(env.room_hash.clone()).or_default();
        e.count += 1;
        e.bytes = e.bytes.saturating_add(add_bytes);
        e.seen.insert(fp);
        Ok(env.room_hash)
    }

    // deposit_gated:start
    //   purpose: ACL-gated deposit: decode envelope for room_hash, refuse with
    //            acl-denied when the sender zid is outside the room ACL, then run
    //            the same cap-checked store path as deposit() (which stamps the
    //            relay TTL, overwriting the sender deadline).
    //   input:  bytes — sealed envelope wire bytes; zid — sender zenoh id string;
    //           acl — applied per-room allowlist table
    //   output: Ok(room_hash) or Err(reason-code: acl-denied | plaintext-deposit |
    //           bad-envelope | room-cap-exceeded | global-cap-exceeded)
    //   sideEffects: appends to per-room journal file on accept, updates index
    // deposit_gated:end
    pub fn deposit_gated(&self, bytes: &[u8], zid: &str, acl: &AclTable) -> Result<String, String> {
        if !is_sealed_envelope(bytes) {
            return Err(REASON_PLAINTEXT_DEPOSIT.to_string());
        }
        let env = SealedEnvelope::decode(bytes).map_err(|_| REASON_BAD_ENVELOPE.to_string())?;
        if !is_valid_room_hash(&env.room_hash) {
            return Err(REASON_BAD_ENVELOPE.to_string());
        }
        if !acl.allows(&env.room_hash, zid) {
            return Err(REASON_ACL_DENIED.to_string());
        }
        self.deposit(bytes)
    }

    // load_room_gated:start
    //   purpose: ACL-gated fetch: refuse with acl-denied when the requester zid is
    //            outside the room ACL, otherwise return stored sealed envelopes.
    //   input:  room_hash, zid — requester zenoh id string, acl table
    //   output: Ok(envelopes) or Err(REASON_ACL_DENIED)
    //   sideEffects: reads file on accept
    // load_room_gated:end
    pub fn load_room_gated(
        &self,
        room_hash: &str,
        zid: &str,
        acl: &AclTable,
    ) -> Result<Vec<SealedEnvelope>, String> {
        if !acl.allows(room_hash, zid) {
            return Err(REASON_ACL_DENIED.to_string());
        }
        Ok(self.load_room(room_hash))
    }

    // load_room:start
    //   purpose: Read all stored sealed envelopes for a room hash, in file order.
    //   input:  room_hash
    //   output: Vec<SealedEnvelope>
    //   sideEffects: reads file
    // load_room:end
    pub fn load_room(&self, room_hash: &str) -> Vec<SealedEnvelope> {
        let path = self.room_path(room_hash);
        let s = match std::fs::read_to_string(&path) {
            Ok(s) => s,
            Err(_) => return Vec::new(),
        };
        s.lines()
            .filter_map(|l| {
                let l = l.trim();
                if l.is_empty() {
                    return None;
                }
                serde_json::from_str::<SealedEnvelope>(l).ok()
            })
            .collect()
    }

    // purge_expired:start
    //   purpose: Drop envelopes whose ttl_deadline has passed (now_secs >= ttl_deadline).
    //            Rewrites each room journal keeping live lines only (same tmp-file,
    //            fsync, rename discipline as the prune path), removes journals that go
    //            empty, and refreshes the byte/count index.
    //   input:  now_secs — unix time seconds
    //   output: (rooms_touched, envelopes_dropped)
    //   sideEffects: rewrites/deletes <relay-dir>/<hash>.jsonl files
    // purge_expired:end
    pub fn purge_expired(&self, now_secs: u64) -> (usize, u64) {
        let hashes: Vec<String> = self
            .index
            .lock()
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default();
        let mut touched = 0usize;
        let mut dropped = 0u64;
        for hash in hashes.iter() {
            if !is_valid_room_hash(hash) {
                continue;
            }
            let path = self.room_path(&hash);
            let text = match std::fs::read_to_string(&path) {
                Ok(s) => s,
                Err(_) => continue,
            };
            let mut kept: Vec<String> = Vec::new();
            let mut room_dropped = 0u64;
            for line in text.lines() {
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                let keep = serde_json::from_str::<SealedEnvelope>(line)
                    .map(|env| now_secs < env.ttl_deadline)
                    .unwrap_or(false);
                if keep {
                    kept.push(line.to_string());
                } else {
                    room_dropped += 1;
                }
            }
            if room_dropped == 0 {
                continue;
            }
            touched += 1;
            dropped += room_dropped;
            if kept.is_empty() {
                let _ = std::fs::remove_file(&path);
            } else {
                let tmp = path.with_extension("jsonl.purge.tmp");
                let write = (|| -> Result<(), Box<dyn std::error::Error>> {
                    use std::io::Write;
                    let mut f = std::fs::File::create(&tmp)?;
                    for line in &kept {
                        writeln!(f, "{line}")?;
                    }
                    f.flush()?;
                    f.sync_data()?;
                    drop(f);
                    std::fs::rename(&tmp, &path)?;
                    Ok(())
                })();
                if write.is_err() {
                    let _ = std::fs::remove_file(&tmp);
                }
            }
        }
        if dropped > 0 {
            let _ = self.rebuild_index();
            let live: Vec<String> = self
                .index
                .lock()
                .map(|m| m.keys().cloned().collect())
                .unwrap_or_default();
            for hash in hashes.iter() {
                if !live.contains(hash) {
                    if let Ok(mut idx) = self.index.lock() {
                        idx.remove(hash);
                    }
                }
            }
        }
        (touched, dropped)
    }

    pub fn room_hashes(&self) -> Vec<String> {
        self.index
            .lock()
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default()
    }

    pub fn data_dir(&self) -> &Path {
        &self.dir
    }
}

// RelayRuntime:start
//   purpose: Runtime state for relay mode: store + per-room ACL table + seq counter.
//            The ACL table is the docs/relay-mailbox.md §6 allowlist: rooms with no
//            record stay open (bootstrap phase), the first owner-signed record
//            applies the list the live deposit/fetch gates enforce.
//   input:  data_dir
//   output: Arc<RelayRuntime>
//   sideEffects: opens store and the ACL table on disk
// RelayRuntime:end
// INVITE_TAG:start
//   purpose: Tag distinguishing an invite sample from a room deposit in relay logs
//            and tests. The invite sample is the inviter-signed InviteEnvelope bytes, not
//            a SEALED_MAGIC room envelope, so the mailbox must not gate on SEALED_MAGIC.
//   input:  none (constant)
//   output: string tag
//   sideEffects: none
// INVITE_TAG:end
const INVITE_TAG: &str = "invite";

// InviteRecord:start
//   purpose: One line in a per-node invite journal: the relay's receive stamp and the
//            invite sample bytes base64url-no-pad encoded. The stamp lets the ttl purge
//            drop aged entries; the sample is stored verbatim (already inviter-signed),
//            never re-encoded or re-signed by the relay.
//   input:  constructed on deposit, parsed on load
//   output: a JSON-serialisable record
//   sideEffects: none
// InviteRecord:end
#[derive(serde::Serialize, serde::Deserialize)]
struct InviteRecord {
    ts: u64,
    b64: String,
}

// is_valid_node_hash:start
//   purpose: A node invite hash comes from keyexpr::node_id_hash as 26 chars of
//            base32-lower [a-z2-7] — the same alphabet as a room hash — so the identical
//            form check keeps a forged key segment carrying separators or traversal from
//            escaping the mailbox storage directory.
//   input:  node_hash pulled off an invite key
//   output: true iff 26 chars of [a-z2-7]
//   sideEffects: none
// is_valid_node_hash:end
fn is_valid_node_hash(node_hash: &str) -> bool {
    is_valid_room_hash(node_hash)
}

// InviteMailbox:start
//   purpose: On-disk store of per-node invite samples seen on "<prefix>/n/<hash>/invite",
//            mirroring RelayStore. Zenoh pub/sub has no replay: a node that starts after
//            the inviter's transient puts never receives its invite, so the startup sweep
//            returns replies=0 and join fails M_NOT_FOUND (the probe findings). The relay holds
//            each sample by target node hash so a fresh node can recover invites that
//            arrived while it was offline. Stores the signed sample verbatim.
//   input:  data_dir, RelayConfig (ttl, caps)
//   output: InviteMailbox
//   sideEffects: creates <data_dir>/relay/invites on open
// InviteMailbox:end
pub struct InviteMailbox {
    dir: PathBuf,
    cfg: RelayConfig,
    // in-memory index: node_hash -> (count, bytes)
    index: Mutex<std::collections::HashMap<String, (u64, u64)>>,
}

impl InviteMailbox {
    pub fn open(data_dir: &Path, cfg: RelayConfig) -> Result<Self, String> {
        let dir = data_dir.join("relay").join("invites");
        std::fs::create_dir_all(&dir).map_err(|e| format!("invite mailbox dir: {e}"))?;
        let mb = Self {
            dir,
            cfg,
            index: Mutex::new(std::collections::HashMap::new()),
        };
        mb.rebuild_index()?;
        Ok(mb)
    }

    fn node_path(&self, node_hash: &str) -> PathBuf {
        // node_hash is base32 [a-z2-7] (is_valid_node_hash), safe filename
        self.dir.join(format!("{node_hash}.jsonl"))
    }

    fn rebuild_index(&self) -> Result<(), String> {
        let mut idx = self.index.lock().map_err(|_| "invite index lock".to_string())?;
        idx.clear();
        let rd = match std::fs::read_dir(&self.dir) {
            Ok(r) => r,
            Err(_) => return Ok(()),
        };
        for entry in rd.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("jsonl") {
                continue;
            }
            let hash = match path.file_stem().and_then(|s| s.to_str()) {
                Some(h) if is_valid_node_hash(h) => h.to_string(),
                _ => continue,
            };
            let bytes = path.metadata().map(|m| m.len()).unwrap_or(0);
            let count = std::fs::read_to_string(&path)
                .map(|s| s.lines().filter(|l| !l.trim().is_empty()).count() as u64)
                .unwrap_or(0);
            idx.insert(hash, (count, bytes));
        }
        Ok(())
    }

    pub fn global_bytes(&self) -> u64 {
        self.index
            .lock()
            .map(|m| m.values().map(|(_, b)| *b).sum())
            .unwrap_or(0)
    }

    // invite_deposit:start
    //   purpose: Gate on node-hash form, then caps, then append one base64 invite record.
    //            Refuses a malformed hash (path traversal) and an over-cap deposit; the
    //            relay stamps ts itself, so a sender cannot extend the invite past ttl.
    //   input:  node_hash — target hash from the invite key; bytes — the signed sample
    //   output: Ok(()) or Err(reason-code: bad-node-hash | empty-sample |
    //           global-cap-exceeded | node-cap-exceeded | write)
    //   sideEffects: appends to <relay-dir>/invites/<hash>.jsonl, updates index
    // invite_deposit:end
    pub fn deposit(&self, node_hash: &str, bytes: &[u8]) -> Result<(), String> {
        if !is_valid_node_hash(node_hash) {
            return Err("bad-node-hash".to_string());
        }
        if bytes.is_empty() {
            return Err("empty-sample".to_string());
        }
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let record = serde_json::to_string(&InviteRecord {
            ts: now_secs,
            b64: URL_SAFE_NO_PAD.encode(bytes),
        })
        .map_err(|_| REASON_BAD_ENVELOPE.to_string())?;
        let add_bytes = record.len() as u64 + 1;
        {
            let idx = self.index.lock().map_err(|_| "invite index lock".to_string())?;
            let global = idx.values().map(|(_, b)| *b).sum::<u64>();
            if global.saturating_add(add_bytes) > self.cfg.global_cap_bytes {
                return Err(REASON_GLOBAL_CAP.to_string());
            }
            let node_b = idx.get(node_hash).map(|(_, b)| *b).unwrap_or(0);
            if node_b.saturating_add(add_bytes) > self.cfg.room_cap_bytes {
                return Err("node-cap-exceeded".to_string());
            }
        }
        use std::io::Write;
        let path = self.node_path(node_hash);
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|e| format!("invite mailbox write: {e}"))?;
        writeln!(f, "{record}").map_err(|e| format!("invite mailbox write: {e}"))?;
        f.sync_data().ok();
        let mut idx = self.index.lock().map_err(|_| "invite index lock".to_string())?;
        let e = idx.entry(node_hash.to_string()).or_insert((0, 0));
        e.0 += 1;
        e.1 = e.1.saturating_add(add_bytes);
        Ok(())
    }

    // invite_load:start
    //   purpose: Read stored invite samples for a node hash, file order (oldest first).
    //            A malformed hash reads as empty, never touches disk outside the dir.
    //   input:  node_hash
    //   output: Vec<Vec<u8>> — the original signed sample bytes
    //   sideEffects: reads the journal file
    // invite_load:end
    pub fn load(&self, node_hash: &str) -> Vec<Vec<u8>> {
        if !is_valid_node_hash(node_hash) {
            return Vec::new();
        }
        let path = self.node_path(node_hash);
        let s = match std::fs::read_to_string(&path) {
            Ok(s) => s,
            Err(_) => return Vec::new(),
        };
        s.lines()
            .filter_map(|l| {
                let l = l.trim();
                if l.is_empty() {
                    return None;
                }
                let rec: InviteRecord = serde_json::from_str(l).ok()?;
                URL_SAFE_NO_PAD.decode(&rec.b64).ok()
            })
            .collect()
    }

    // invite_purge_expired:start
    //   purpose: Drop invite records older than the relay ttl. Rewrites each journal
    //            keeping live lines, removes emptied journals, refreshes the index.
    //   input:  now_secs — unix time seconds
    //   output: (nodes_touched, samples_dropped)
    //   sideEffects: rewrites/deletes <relay-dir>/invites/<hash>.jsonl
    // invite_purge_expired:end
    pub fn purge_expired(&self, now_secs: u64) -> (usize, usize) {
        let mut touched = 0usize;
        let mut dropped = 0usize;
        let entries = match std::fs::read_dir(&self.dir) {
            Ok(r) => r,
            Err(_) => return (0, 0),
        };
        let cutoff = now_secs.saturating_sub(self.cfg.ttl_secs);
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("jsonl") {
                continue;
            }
            let hash = match path.file_stem().and_then(|s| s.to_str()) {
                Some(h) if is_valid_node_hash(h) => h.to_string(),
                _ => continue,
            };
            let s = match std::fs::read_to_string(&path) {
                Ok(s) => s,
                Err(_) => continue,
            };
            let mut kept = Vec::new();
            let mut this_dropped = 0usize;
            for l in s.lines() {
                let lt = l.trim();
                if lt.is_empty() {
                    continue;
                }
                match serde_json::from_str::<InviteRecord>(lt) {
                    Ok(rec) if rec.ts > cutoff => kept.push(l.to_string()),
                    Ok(_) => this_dropped += 1,
                    Err(_) => this_dropped += 1,
                }
            }
            if this_dropped == 0 {
                continue;
            }
            touched += 1;
            dropped += this_dropped;
            if kept.is_empty() {
                let _ = std::fs::remove_file(&path);
            } else {
                let tmp = path.with_extension("jsonl.tmp");
                if let Ok(mut f) = std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&tmp)
                {
                    use std::io::Write;
                    for k in &kept {
                        let _ = writeln!(f, "{k}");
                    }
                    let _ = f.sync_data();
                    let _ = std::fs::rename(&tmp, &path);
                }
            }
        }
        if touched > 0 {
            let _ = self.rebuild_index();
        }
        (touched, dropped)
    }
}

// start_relay_invite_subscriber:start
//   purpose: Subscribe to <prefix>/n/*/invite and store each signed invite sample by its
//            target node hash, so a fresh node that missed the inviter's transient puts
//            can recover its invite from the relay (the probe findings, step 1). Deposit only: the
//            fetch queryable and its ownership gate are a separate step, so an eavesdrop
//            here cannot leak — nothing is served back yet.
//   input:  runtime, session, prefix
//   output: JoinHandle
//   sideEffects: declares subscriber, spawns task, writes accepted samples to disk
// start_relay_invite_subscriber:end
pub async fn start_relay_invite_subscriber(
    runtime: Arc<RelayRuntime>,
    session: zenoh::Session,
    prefix: String,
) -> Result<tokio::task::JoinHandle<()>, String> {
    let sub_key = format!("{prefix}/n/*/invite/*");
    let sub = session
        .declare_subscriber(&sub_key)
        .await
        .map_err(|e| format!("declare_subscriber({sub_key}): {e}"))?;
    let task = tokio::spawn(async move {
        while let Ok(sample) = sub.recv_async().await {
            let key = sample.key_expr().as_str().to_string();
            let Some(node_hash) =
                crate::substrate::keyexpr::node_invite_from_key(&key, &prefix)
            else {
                continue;
            };
            let node_hash = node_hash.to_string();
            let bytes = sample.payload().to_bytes().to_vec();
            match runtime.mailbox.deposit(&node_hash, &bytes) {
                Ok(()) => {
                    eprintln!("[relay] {INVITE_TAG} stored node_hash={node_hash} bytes={}", bytes.len())
                }
                Err(reason) => {
                    eprintln!("[relay] refuse {INVITE_TAG} node_hash={node_hash} reason={reason}")
                }
            }
        }
    });
    Ok(task)
}

// serve_relay_invite_fetch:start
//   purpose: Answer GET <prefix>/n/<hash>/invite with the stored invite samples, one reply
//            per sample, closing the "Zenoh pub/sub has no replay" gap for a fresh node
//            (the probe findings): the inviter's transient puts are served back by the
//            relay after the invitee node starts. Access control is the key itself: the
//            node hash is HKDF(cluster key, node id), so only a cluster member can form a
//            concrete GET, and every cluster member could already subscribe to the mesh
//            key in a full-mesh deployment. The reply payload is the stored sample
//            verbatim; the receiver still verifies the inviter signature and the local-user
//            gate in handle_invite_sample. A malformed hash answers nothing.
//   input:  runtime, session, prefix
//   output: (queryable keeper, serving task)
//   sideEffects: declares a remote-origin queryable; reads invite journals on each GET
// serve_relay_invite_fetch:end
pub async fn serve_relay_invite_fetch(
    runtime: Arc<RelayRuntime>,
    session: zenoh::Session,
    prefix: String,
) -> Result<(Box<dyn std::any::Any + Send>, tokio::task::JoinHandle<()>), String> {
    let wild = format!("{prefix}/n/*/invite");
    let qable = session
        .declare_queryable(&wild)
        .allowed_origin(zenoh::sample::Locality::Remote)
        .await
        .map_err(|e| format!("declare_queryable({wild}): {e}"))?;
    let handler = qable.handler().clone();
    let task = tokio::spawn(async move {
        while let Ok(query) = handler.recv_async().await {
            let key = query.key_expr().as_str().to_string();
            let Some(node_hash) =
                crate::substrate::keyexpr::node_invite_from_key(&key, &prefix)
            else {
                continue;
            };
            if !is_valid_node_hash(node_hash) {
                continue;
            }
            let samples = runtime.mailbox.load(node_hash);
            if samples.is_empty() {
                continue;
            }
            let n = samples.len();
            let reply_key = format!("{prefix}/n/{node_hash}/invite");
            for bytes in samples {
                let _ = query.reply(&reply_key, bytes).await;
            }
            eprintln!("[relay] {INVITE_TAG} fetch node_hash={node_hash} replies={n}");
        }
    });
    Ok((Box::new(qable), task))
}

pub struct RelayRuntime {
    pub store: RelayStore,
    pub mailbox: InviteMailbox,
    pub acl: AclTable,
    pub seq: std::sync::atomic::AtomicU64,
}

impl RelayRuntime {
    pub fn open(data_dir: PathBuf, cfg: RelayConfig) -> Result<Arc<Self>, String> {
        let store = RelayStore::open(data_dir.clone(), cfg.clone())?;
        let mailbox = InviteMailbox::open(&data_dir, cfg.clone())?;
        let acl = AclTable::open(&data_dir)?;
        Ok(Arc::new(Self {
            store,
            mailbox,
            acl,
            seq: std::sync::atomic::AtomicU64::new(0),
        }))
    }
}

// serve_relay_catchup:start
//   purpose: Answer catchup queries for hosted rooms. Key shape: <prefix>/r/<hash>/catchup.
//            Replies with length-prefixed sealed envelopes; no room_id, no plaintext.
//            The requester's native zid is gated against the room ACL (§6) with the
//            same table as the deposit path; refusal travels as reply_err(acl-denied)
//            and is logged with its reason code.
//   input:  runtime, session, prefix
//   output: Queryable handle boxed for lifetime
//   sideEffects: declares zenoh queryable, spawns task
// serve_relay_catchup:end
pub async fn serve_relay_catchup(
    runtime: Arc<RelayRuntime>,
    session: zenoh::Session,
    prefix: String,
) -> Result<(Box<dyn std::any::Any + Send>, tokio::task::JoinHandle<()>), String> {
    let wild = format!("{prefix}/r/*/catchup");
    let qable = session
        .declare_queryable(&wild)
        .allowed_origin(zenoh::sample::Locality::Remote)
        .await
        .map_err(|e| format!("declare_queryable({wild}): {e}"))?;
    if std::env::var("MATRIX_HS_DBG").is_ok() {
        eprintln!("[qable_catchup] REGISTER relay key={wild} ok");
    }
    let handler = qable.handler().clone();
    // relay_mesh_catchup_gate:start
    //   purpose: In a co-located node-mesh zenoh-router leg the relay pdu-store
    //            r/*/catchup queryable is a legacy duplicate of the matrix nodes'
    //            selective catchup (serve_queryables). It answers from an incomplete
    //            store (timeline envelopes, no member state) and its reply consolidates
    //            away the node delta+state answer, leaving membership at invite.
    //            MATRIX_HS_RELAY_CATCHUP=off makes this responder drop catchup queries in
    //            that mesh-router role; zenoh routing, announce forward and the standalone
    //            invite mailbox stay up. Default (unset/on) keeps the standalone relay /
    //            barechat store-and-forward wire contract (r/<hash>/pdu + r/<hash>/catchup)
    //            unchanged for the dedicated relay and its fetch clients.
    //   input:  MATRIX_HS_RELAY_CATCHUP (default on; 0/off/false/no disables responses)
    //   output: no relay-store r/<hash>/catchup reply when off
    // sideEffects: catchup handler drops queries before ACL/store/reply; no key, wire,
    //              deposit-subscriber or standalone-relay change
    // relay_mesh_catchup_gate:end
    let catchup_on = !matches!(
        std::env::var("MATRIX_HS_RELAY_CATCHUP").ok().as_deref(),
        Some("0") | Some("off") | Some("false") | Some("no")
    );
    if !catchup_on {
        eprintln!("[relay] r/*/catchup store-and-forward responder DISABLED (node-mesh router-only, MATRIX_HS_RELAY_CATCHUP=off); zenoh routing + invite mailbox stay up");
    }
    let task = tokio::spawn(async move {
        while let Ok(query) = handler.recv_async().await {
            let key = query.key_expr().as_str();
            let Some((hash, _tail)) = crate::substrate::keyexpr::room_hash_from_any_r_key(key, &prefix) else {
                continue;
            };
            if !catchup_on {
                continue;
            }
            if std::env::var("MATRIX_HS_DBG").is_ok() {
                eprintln!("[qable_catchup] RELAY query key={key} hash={hash}");
            }
            // Same gate as the deposit path: the requester's transport-native zid
            // against the room allowlist, refused with the acl-denied reason code.
            let zid = query
                .source_info()
                .map(|s| s.source_id().zid().to_string())
                .unwrap_or_default();
            let envs = match runtime.store.load_room_gated(hash, &zid, &runtime.acl) {
                Ok(envs) => envs,
                Err(reason) => {
                    // Silence, not an error reply: a non-member/unknown-zid asker gets no
                    // answer (same as an unknown room hash). reply_err surfaces as a
                    // "query returned an error" on the querier and breaks catch-up.
                    eprintln!("[relay] refuse fetch key={key} reason={reason}");
                    continue;
                }
            };
            if envs.is_empty() {
                // Honest empty answer instead of silence: a room with no stored
                // envelopes gets the 4-byte zero sentinel the node queryable and the
                // history queryable already use (WIRE 7.1), so the requester stops
                // polling a key that will never answer. An ACL refusal above still
                // stays silent by design (a non-member learns nothing).
                let reply_key = format!("{prefix}/r/{hash}/catchup");
                if std::env::var("MATRIX_HS_DBG").is_ok() {
                    eprintln!("[qable_catchup] RELAY branch=relay-store-empty key={key} hash={hash} envelopes=0");
                }
                let _ = query.reply(&reply_key, vec![0u8; 4]).await;
                continue;
            }
            let payload = encode_relay_catchup(&envs);
            let reply_key = format!("{prefix}/r/{hash}/catchup");
            if std::env::var("MATRIX_HS_DBG").is_ok() {
                eprintln!("[qable_catchup] RELAY branch=relay-store-reply key={key} hash={hash} envelopes={} reply_bytes={}", envs.len(), payload.len());
            }
            let _ = query.reply(&reply_key, payload).await;
        }
    });
    Ok((Box::new(qable), task))
}

// start_relay_deposit_subscriber:start
//   purpose: Subscribe to <prefix>/r/*/pdu, take the sender's native zenoh zid off the
//            sample and store through the ACL gate: plaintext is refused with a reason
//            code, an out-of-ACL zid with acl-denied (docs/relay-mailbox.md §6); the
//            relay never stores plaintext and never stores outside the allowlist.
//   input:  runtime, session, prefix
//   output: JoinHandle
//   sideEffects: declares subscriber, spawns task, writes accepted envelopes to disk
// start_relay_deposit_subscriber:end
pub async fn start_relay_deposit_subscriber(
    runtime: Arc<RelayRuntime>,
    session: zenoh::Session,
    prefix: String,
) -> Result<tokio::task::JoinHandle<()>, String> {
    let sub_key = format!("{prefix}/r/*/pdu");
    let sub = session
        .declare_subscriber(&sub_key)
        .await
        .map_err(|e| format!("declare_subscriber({sub_key}): {e}"))?;
    // Wake URL for offline-recipient notifications (docs/relay-mailbox.md §5).
    // When a sealed envelope is deposited, the relay sends an empty POST to wake
    // the sleeping client so it can catch up via the catch-up queryable.
    #[cfg(feature = "http-client")]
    let wake_url = std::env::var("MATRIX_HS_WAKE_URL").ok();
    #[cfg(not(feature = "http-client"))]
    let wake_url: Option<String> = None;
    let announce_session = session.clone();
    let task = tokio::spawn(async move {
        while let Ok(sample) = sub.recv_async().await {
            let key = sample.key_expr().as_str().to_string();
            let bytes = sample.payload().to_bytes().to_vec();
            // Sender identity comes from the transport's native source info, never
            // from the payload: a depositor cannot claim another node's zid. A
            // sample with no source info gets the empty zid, which no allowlist
            // contains — a bootstrapped room fails closed on it.
            let zid = sample
                .source_info()
                .map(|s| s.source_id().zid().to_string())
                .unwrap_or_default();
            if !is_sealed_envelope(&bytes) {
                eprintln!("[relay] refuse deposit key={key} reason={REASON_PLAINTEXT_DEPOSIT}");
                continue;
            }
            match runtime.store.deposit_gated(&bytes, &zid, &runtime.acl) {
                Ok(hash) => {
                    eprintln!("[relay] accepted deposit room_hash={hash} bytes={}", bytes.len());
                    // relay_deposit_announce:start
                    //   purpose: Tell subscribed members that this room got a new deposit.
                    //            An empty sample on <prefix>/r/<hash>/announce; a member
                    //            maps the opaque hash to its room, marks the room dirty and
                    //            its existing re-query pass drains the new state at once
                    //            instead of waiting for the periodic safety net. The
                    //            payload stays empty: the hash is already visible on the
                    //            deposit key <prefix>/r/<hash>/pdu, so nothing new leaks.
                    //   input:  prefix, hash of an accepted deposit
                    //   output: none; a failed announce is logged, never refuses the deposit
                    //   sideEffects: one zenoh put per accepted deposit
                    // relay_deposit_announce:end
                    let announce_key = format!("{prefix}/r/{hash}/announce");
                    if let Err(e) = announce_session.put(&announce_key, Vec::<u8>::new()).await {
                        eprintln!("[relay] announce {announce_key} failed: {e}");
                    }
                    #[cfg(feature = "http-client")]
                    if let Some(url) = &wake_url {
                        if let Err(e) = wake_push(url).await {
                            eprintln!("[relay] wake push to {url} failed: {e}");
                        }
                    }
                }
                Err(reason) => {
                    eprintln!("[relay] refuse deposit key={key} reason={reason}");
                }
            }
        }
    });
    Ok(task)
}

// start_ttl_purge_loop:start
//   purpose: Background 60 s TTL sweep for the relay mailbox: each pass calls
//            store.purge_expired(now) and logs rooms touched / envelopes dropped.
//            Best-effort like prune_room_journal: an I/O error in one pass never
//            panics and never stops the loop.
//   input:  runtime (Arc, store owner)
//   output: JoinHandle of the loop task
//   sideEffects: spawns task; rewrites/deletes relay journal files on expiry
// start_ttl_purge_loop:end
pub fn start_ttl_purge_loop(runtime: Arc<RelayRuntime>) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(60));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);
            let (touched, dropped) = runtime.store.purge_expired(now);
            let (itouched, idropped) = runtime.mailbox.purge_expired(now);
            if dropped > 0 || touched > 0 || idropped > 0 || itouched > 0 {
                eprintln!(
                    "[relay] ttl purge rooms={touched} dropped={dropped} invite-nodes={itouched} invite-dropped={idropped}"
                );
            }
        }
    })
}

// run_relay:start
//   purpose: Run relay mode process loop. No CS-API, no wildcard discovery, no proactive
//            catch-up. Accepts sealed deposits and serves catchup queryable for hosted rooms.
//   input:  shutdown future
//   output: Result
//   sideEffects: opens zenoh session, declares queryable/subscriber, writes relay storage
// run_relay:end
pub async fn run_relay(
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let data_dir: PathBuf = std::env::var("MATRIX_HS_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/tmp/mrgd-relay"));
    let prefix = std::env::var("MATRIX_HS_ZENOH_PREFIX")
        .unwrap_or_else(|_| "mrgd/matrix/room".to_string());
    let cfg = RelayConfig::from_env();
    let runtime = RelayRuntime::open(data_dir.clone(), cfg)?;

    let mut zcfg = zenoh::Config::default();
    if let Ok(connect) = std::env::var("MATRIX_HS_ZENOH_CONNECT") {
        let endpoints: Vec<String> = connect
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !endpoints.is_empty() {
            let json = serde_json::to_string(&endpoints)?;
            zcfg.insert_json5("connect/endpoints", &json).map_err(|e| format!("{e}"))?;
        }
    }
    if let Ok(listen) = std::env::var("MATRIX_HS_ZENOH_LISTEN") {
        let endpoints: Vec<String> = listen
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !endpoints.is_empty() {
            let json = serde_json::to_string(&endpoints)?;
            zcfg.insert_json5("listen/endpoints", &json).map_err(|e| format!("{e}"))?;
        }
    }
    let scouting = std::env::var("MATRIX_HS_ZENOH_SCOUTING").unwrap_or_else(|_| "off".to_string());
    if scouting.trim().eq_ignore_ascii_case("off") {
        zcfg.insert_json5("scouting/multicast/enabled", "false").map_err(|e| format!("{e}"))?;
        zcfg.insert_json5("scouting/gossip/enabled", "false").map_err(|e| format!("{e}"))?;
    }
    let session = zenoh::open(zcfg).await.map_err(|e| format!("{e}"))?;

    // relay_announce_forward:start
    //   purpose: Retransmit signed key announcements AS-IS through the relay so they
    //            reach peers on the far side. The receiver verifies the original
    //            signature; the relay never signs or modifies announcements.
    //   input:  session — open zenoh session; keys_prefix from MATRIX_HS_KEYS_PREFIX
    //   output: JoinHandle aborted on shutdown
    // sideEffects: subscribes to <keys_prefix>/** and republishes each sample
    // relay_announce_forward:end
    let keys_prefix = std::env::var("MATRIX_HS_KEYS_PREFIX")
        .unwrap_or_else(|_| "mrgd/matrix/keys".to_string());
    let keys_prefix = crate::zenoh_prefix::scope_base(&keys_prefix);
    let announce_sub_key = format!("{keys_prefix}/**");
    let session_ann = session.clone();
    let announce_task = tokio::spawn(async move {
        // Dedup by payload bytes: the relay must forward each unique announcement
        // only once. Without this, a republished sample re-triggers this subscriber
        // (zenoh delivers a put back to the local subscriber) and the relay
        // re-forwards it forever — an announce echo loop that pins RSS on every
        // peer. Exact-byte dedup breaks the loop while still forwarding genuinely
        // new announcements (rotation, revocation, a new node's key).
        let mut seen: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        match session_ann.declare_subscriber(&announce_sub_key).await {
            Ok(mut sub) => {
                while let Ok(sample) = sub.recv_async().await {
                    let key = sample.key_expr().as_str().to_string();
                    let bytes = sample.payload().to_bytes().to_vec();
                    if !seen.insert(bytes.clone()) {
                        // Already forwarded this exact announcement — drop the echo.
                        continue;
                    }
                    let _ = session_ann
                        .put(&key, bytes)
                        .congestion_control(zenoh::qos::CongestionControl::Block)
                        .await;
                }
            }
            Err(e) => eprintln!("[relay] announce subscriber: {e}"),
        }
    });

    let (_q, qtask) = serve_relay_catchup(runtime.clone(), session.clone(), prefix.clone()).await?;
    let (_iq, ftask) = serve_relay_invite_fetch(runtime.clone(), session.clone(), prefix.clone()).await?;
    let stask = start_relay_deposit_subscriber(runtime.clone(), session.clone(), prefix.clone()).await?;
    let itask = start_relay_invite_subscriber(runtime.clone(), session.clone(), prefix.clone()).await?;
    let ptask = start_ttl_purge_loop(runtime.clone());
    eprintln!("[relay] ready data_dir={} prefix={}", data_dir.display(), prefix);
    shutdown.await;
    qtask.abort();
    ftask.abort();
    stask.abort();
    itask.abort();
    ptask.abort();
    announce_task.abort();
    drop(_q);
    drop(_iq);
    crate::substrate::close_log::close_and_log(session, "signal", "relay_shutdown").await.map_err(|e| format!("{e}"))?;
    Ok(())
}

// encode_relay_catchup:start
//   purpose: Encode stored envelopes for a catchup reply. Each envelope is sent as its
//            encoded wire bytes (magic + json). Multiple envelopes are concatenated with
//            a length prefix per envelope: [u32_le len][envelope bytes]...
//   input:  envelopes
//   output: bytes payload
//   sideEffects: none
// encode_relay_catchup:end
pub fn encode_relay_catchup(envelopes: &[SealedEnvelope]) -> Vec<u8> {
    let mut out = Vec::new();
    for env in envelopes {
        if let Ok(b) = env.encode() {
            let len = b.len() as u32;
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(&b);
        }
    }
    out
}

// decode_relay_catchup:start
//   purpose: Decode relay catchup payload into envelopes.
//   input:  bytes
//   output: Vec<SealedEnvelope>
//   sideEffects: none
// decode_relay_catchup:end
pub fn decode_relay_catchup(bytes: &[u8]) -> Vec<SealedEnvelope> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i + 4 <= bytes.len() {
        let len = u32::from_le_bytes(bytes[i..i + 4].try_into().unwrap()) as usize;
        i += 4;
        if i + len > bytes.len() {
            break;
        }
        if let Ok(env) = SealedEnvelope::decode(&bytes[i..i + len]) {
            out.push(env);
        }
        i += len;
    }
    out
}

pub fn looks_like_relay_catchup(bytes: &[u8]) -> bool {
    if bytes.len() < 8 { return false; }
    let len = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
    if 4 + len > bytes.len() { return false; }
    is_sealed_envelope(&bytes[4..4 + len])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seal_unseal_roundtrip() {
        let secret = [7u8; 32];
        let room = "!r:localhost";
        let plain = b"hello-relay";
        let sealed = seal(&secret, room, 1, 1000, 2000, plain).unwrap();
        assert!(is_sealed_envelope(&sealed));
        let out = unseal(&secret, &sealed).unwrap();
        assert_eq!(out, plain);
    }

    #[test]
    fn plaintext_deposit_rejected() {
        let err = deposit_reason(b"not-sealed").unwrap_err();
        assert_eq!(err, REASON_PLAINTEXT_DEPOSIT);
    }

    #[test]
    fn wrong_secret_fails_unseal() {
        let secret = [7u8; 32];
        let sealed = seal(&secret, "!r:localhost", 1, 1000, 2000, b"hello").unwrap();
        let bad = [9u8; 32];
        assert!(unseal(&bad, &sealed).is_err());
    }

    // deposit_rejects_unsafe_room_hash:start
    //   purpose: A room_hash that is not the 26-char base32 form — traversal payloads like
    //            "../"+padding included — is refused with bad-envelope and must not
    //            create a storage file.
    //   input:  sealed envelope whose room_hash contains '/' and ".."
    //   output: Err(REASON_BAD_ENVELOPE), no file written
    //   sideEffects: none
    // deposit_rejects_unsafe_room_hash:end
    #[test]
    fn deposit_rejects_unsafe_room_hash() {
        let tmp = std::env::temp_dir().join(format!("relay-hash-guard-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let store = RelayStore::open(
            tmp.clone(),
            RelayConfig { ttl_secs: 60, global_cap_bytes: 1024, room_cap_bytes: 1024 },
        )
        .unwrap();
        let bad = format!("../{}", "a".repeat(23));
        assert_eq!(bad.len(), 26);
        let env = SealedEnvelope {
            v: 1,
            room_hash: bad,
            seq: 1,
            len: 4,
            ts: 1,
            ttl_deadline: 2,
            nonce: "AAAAAAAAAAAAAAAA".to_string(),
            ct: "AAAA".to_string(),
        };
        let bytes = env.encode().unwrap();
        let err = store.deposit(&bytes).unwrap_err();
        assert_eq!(err, REASON_BAD_ENVELOPE);
        let rd = std::fs::read_dir(tmp.join("relay")).unwrap();
        assert!(rd.flatten().all(|e| e.path().extension().and_then(|s| s.to_str()) != Some("jsonl")));
    }

    // acl_owner_roundtrip:start
    //   purpose: An owner-signed ACL record verifies against the TOFU store holding
    //            the owner's key, and an AclTable applies it and gates allows().
    //   input:  generated owner signer, two zids
    //   output: apply Ok; allows() true for members, false for outsiders
    //   sideEffects: tempdir acl/<hash>.json file
    // acl_owner_roundtrip:end
    #[test]
    fn acl_owner_roundtrip() {
        use crate::substrate::node_auth::NodeSigner;
        let owner = NodeSigner::generate("owner.test".to_string());
        let keys = NodeKeyStore::new();
        assert!(keys.insert("owner.test", owner.verifying_key_bytes()));
        let hash = "a".repeat(24) + "22";
        assert!(is_valid_room_hash(&hash));
        // rooms with no record are open (bootstrap phase)
        let tmp = std::env::temp_dir().join(format!("relay-acl-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let table = AclTable::open(&tmp).unwrap();
        assert!(table.allows(&hash, "zid-any"));
        let zids = vec!["zid-1".to_string(), "zid-2".to_string()];
        let acl = sign_acl(&owner, "owner.test", &hash, zids.clone());
        assert!(verify_acl(&keys, &acl).is_ok());
        table.apply(&keys, &acl).unwrap();
        assert!(table.has(&hash));
        assert_eq!(table.zids(&hash), Some(zids));
        assert!(table.allows(&hash, "zid-1"));
        assert!(table.allows(&hash, "zid-2"));
        assert!(!table.allows(&hash, "zid-outsider"));
    }

    // acl_bad_sig_refused:start
    //   purpose: A record with a forged/corrupt signature is refused with
    //            acl-bad-signature; unknown owner likewise.
    //   input:  owner-signed record with tampered zid list; record from unknown owner
    //   output: Err(REASON_ACL_BAD_SIG) both ways, nothing stored
    //   sideEffects: none
    // acl_bad_sig_refused:end
    #[test]
    fn acl_bad_sig_refused() {
        use crate::substrate::node_auth::NodeSigner;
        let owner = NodeSigner::generate("owner.test".to_string());
        let keys = NodeKeyStore::new();
        assert!(keys.insert("owner.test", owner.verifying_key_bytes()));
        let hash = "b".repeat(24) + "22";
        let mut acl = sign_acl(&owner, "owner.test", &hash, vec!["zid-1".to_string()]);
        acl.zids.push("zid-forged".to_string());
        assert_eq!(verify_acl(&keys, &acl).unwrap_err(), REASON_ACL_BAD_SIG);
        let stranger = sign_acl(&owner, "stranger.test", &hash, vec!["zid-1".to_string()]);
        assert_eq!(verify_acl(&keys, &stranger).unwrap_err(), REASON_ACL_BAD_SIG);
        let other = NodeSigner::generate("other.test".to_string());
        let cross = sign_acl(&other, "owner.test", &hash, vec!["zid-9".to_string()]);
        assert_eq!(verify_acl(&keys, &cross).unwrap_err(), REASON_ACL_BAD_SIG);
    }

    // acl_denied_caps:start
    //   purpose: E4c wire check: deposits/fetches from a zid outside the room ACL
    //            are refused with acl-denied; unsigned ACL records are refused with
    //            acl-bad-signature; room and global cap overflow refuses with the
    //            cap reason codes while the process stays alive (no panic).
    //   input:  owner-signed ACL table; room and global cap configs
    //   output: asserts only
    //   sideEffects: tempdir journal + acl files
    // acl_denied_caps:end
    #[test]
    fn acl_denied_caps() {
        use crate::substrate::node_auth::NodeSigner;
        let owner = NodeSigner::generate("owner.test".to_string());
        let keys = NodeKeyStore::new();
        assert!(keys.insert("owner.test", owner.verifying_key_bytes()));
        let secret = [3u8; 32];
        let room_id = "!acl:localhost";
        let room_hash = crate::substrate::keyexpr::room_hash(&secret, room_id);
        let zids = vec!["zid-keeper".to_string()];
        let acl = sign_acl(&owner, "owner.test", &room_hash, zids);
        let tmp = std::env::temp_dir().join(format!("relay-acl-cap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let relay_dir = tmp.join("data");
        let acl_dir = relay_dir.clone();
        let table = AclTable::open(&acl_dir).unwrap();
        assert!(verify_acl(&keys, &acl).is_ok());
        table.apply(&keys, &acl).unwrap();

        let cfg = RelayConfig { ttl_secs: 60, global_cap_bytes: 1 << 30, room_cap_bytes: 512 };
        let store = RelayStore::open(relay_dir.clone(), cfg).unwrap();
        let sealed = seal(&secret, room_id, 1, 1000, 2000, b"hello-acl").unwrap();
        let denied = store.deposit_gated(&sealed, "zid-outsider", &table).unwrap_err();
        assert_eq!(denied, REASON_ACL_DENIED);
        assert!(store.load_room_gated(&room_hash, "zid-outsider", &table).is_err());
        let ok = store.deposit_gated(&sealed, "zid-keeper", &table);
        assert!(ok.is_ok());
        assert!(store.load_room_gated(&room_hash, "zid-keeper", &table).is_ok());

        let bad = AclRecord {
            v: 1,
            room_hash: room_hash.clone(),
            zids: vec!["zid-evil".to_string()],
            sig: URL_SAFE_NO_PAD.encode([0u8; 64]),
            owner: "owner.test".to_string(),
        };
        assert_eq!(verify_acl(&keys, &bad).unwrap_err(), REASON_ACL_BAD_SIG);
        println!("ACL PASS");

        let big = vec![9u8; 1024];
        let mut last: String = String::new();
        for seq in 2..200u64 {
            let b = seal(&secret, room_id, seq, 1000, 2000, &big).unwrap();
            match store.deposit_gated(&b, "zid-keeper", &table) {
                Ok(_) => continue,
                Err(e) => {
                    last = e;
                    break;
                }
            }
        }
        assert_eq!(last, REASON_ROOM_CAP);
        let total = store.room_bytes(&room_hash);
        assert!(total <= 512 + 2048, "room bytes {total} over cap+slack");

        let gtmp = std::env::temp_dir().join(format!("relay-acl-gcap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&gtmp);
        let gtable = AclTable::open(&gtmp.join("data")).unwrap();
        gtable.apply(&keys, &acl).unwrap();
        let gstore = RelayStore::open(
            gtmp.join("data2"),
            RelayConfig { ttl_secs: 60, global_cap_bytes: 4096, room_cap_bytes: 1 << 20 },
        )
        .unwrap();
        let mut glast = String::new();
        for seq in 1..200u64 {
            let b = seal(&secret, room_id, seq, 1000, 2000, &big).unwrap();
            match gstore.deposit_gated(&b, "zid-keeper", &gtable) {
                Ok(_) => continue,
                Err(e) => {
                    glast = e;
                    break;
                }
            }
        }
        assert_eq!(glast, REASON_GLOBAL_CAP);
        assert!(!gstore.load_room(&room_hash).is_empty());
        println!("CAP PASS");
    }

    // acl_update_replaces:start
    //   purpose: ACL updates are owner re-deposits: a second owner-signed record for
    //            the same room replaces the list.
    //   input:  two successive owner-signed records
    //   output: second list wins
    //   sideEffects: tempdir acl/<hash>.json rewritten
    // acl_update_replaces:end
    #[test]
    fn acl_update_replaces() {
        use crate::substrate::node_auth::NodeSigner;
        let owner = NodeSigner::generate("owner.test".to_string());
        let keys = NodeKeyStore::new();
        assert!(keys.insert("owner.test", owner.verifying_key_bytes()));
        let hash = "c".repeat(24) + "22";
        let tmp = std::env::temp_dir().join(format!("relay-acl-upd-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let table = AclTable::open(&tmp).unwrap();
        let first = sign_acl(&owner, "owner.test", &hash, vec!["zid-1".to_string()]);
        table.apply(&keys, &first).unwrap();
        assert!(table.allows(&hash, "zid-1"));
        let second = sign_acl(&owner, "owner.test", &hash, vec!["zid-2".to_string()]);
        table.apply(&keys, &second).unwrap();
        assert!(!table.allows(&hash, "zid-1"));
        assert!(table.allows(&hash, "zid-2"));
    }

    // deposit_rewrites_sender_deadline:start
    //   purpose: A sender-stamped far-future ttl_deadline is replaced at deposit by
    //            now_secs + cfg.ttl_secs, in both the plain and the ACL-gated path:
    //            the relay TTL is a bound the sender cannot extend.
    //   input:  envelope sealed with a now+10y deadline; store with ttl_secs=60
    //   output: stored ttl_deadline within [deposit, deposit+60+slack], far below sender value
    //   sideEffects: tempdir journal files
    // deposit_rewrites_sender_deadline:end
    #[test]
    fn deposit_rewrites_sender_deadline() {
        let tmp = std::env::temp_dir().join(format!("relay-ttl-rw-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let ttl_secs = 60u64;
        let store = RelayStore::open(
            tmp.clone(),
            RelayConfig { ttl_secs, global_cap_bytes: 1 << 20, room_cap_bytes: 1 << 20 },
        )
        .unwrap();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let secret = [11u8; 32];
        let room = "!ttlrw:localhost";
        let far = now.saturating_add(10 * 365 * 24 * 3600);
        let sneaky = seal(&secret, room, 1, now, far, b"sneaky-mail").unwrap();
        let hash = store.deposit(&sneaky).unwrap();
        let stored = store.load_room(&hash);
        assert_eq!(stored.len(), 1);
        assert!(
            stored[0].ttl_deadline >= now && stored[0].ttl_deadline <= now.saturating_add(ttl_secs + 5),
            "stored deadline {} not within relay TTL",
            stored[0].ttl_deadline
        );
        // gated path stamps the same relay TTL (no ACL record yet: bootstrap open)
        let table = AclTable::open(&tmp).unwrap();
        let sneaky2 = seal(&secret, room, 2, now, far, b"sneaky-mail-2").unwrap();
        let hash2 = store.deposit_gated(&sneaky2, "zid-x", &table).unwrap();
        assert_eq!(hash2, hash);
        let stored2 = store.load_room(&hash);
        assert_eq!(stored2.len(), 2);
        assert!(
            stored2[1].ttl_deadline >= now && stored2[1].ttl_deadline <= now.saturating_add(ttl_secs + 5),
            "gated stored deadline {} not within relay TTL",
            stored2[1].ttl_deadline
        );
        println!("TTL-REWRITE PASS");
    }

    // ttl_purge_drops_expired:start
    //   purpose: Envelopes expire on the relay-stamped deadline (now + cfg.ttl_secs,
    //            sender values rewritten at deposit): the purge pass drops them and
    //            their journal lines are gone; before the deadline all are kept.
    //   input:  two envelopes sealed with far-future sender deadlines, ttl_secs=3600
    //   output: purge before deadline keeps both; purge after drops both, room gone
    //   sideEffects: tempdir journal files
    // ttl_purge_drops_expired:end
    #[test]
    fn ttl_purge_drops_expired() {
        let tmp = std::env::temp_dir().join(format!("relay-ttl-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let store = RelayStore::open(
            tmp.clone(),
            RelayConfig { ttl_secs: 3600, global_cap_bytes: 1 << 20, room_cap_bytes: 1 << 20 },
        )
        .unwrap();
        let secret = [11u8; 32];
        let room = "!ttl:localhost";
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let far = now.saturating_add(10 * 365 * 24 * 3600);
        let first = seal(&secret, room, 1, now, far, b"expired-mail").unwrap();
        let second = seal(&secret, room, 2, now, far, b"live-mail").unwrap();
        let hash = store.deposit(&first).unwrap();
        store.deposit(&second).unwrap();
        let stored = store.load_room(&hash);
        assert_eq!(stored.len(), 2);
        let earliest = stored.iter().map(|e| e.ttl_deadline).min().unwrap();
        let latest = stored.iter().map(|e| e.ttl_deadline).max().unwrap();
        assert!(earliest >= now && latest <= now.saturating_add(3600 + 5));
        let (t0, d0) = store.purge_expired(earliest.saturating_sub(1));
        assert_eq!((t0, d0), (0, 0));
        assert_eq!(store.load_room(&hash).len(), 2);
        let (touched, dropped) = store.purge_expired(latest.saturating_add(1));
        assert_eq!((touched, dropped), (1, 2));
        assert!(store.load_room(&hash).is_empty());
        assert!(store.room_hashes().is_empty());
    }

    // invite_key_hash_is_storage_safe:start
    //   purpose: A node hash pulled off a real invite key (keyexpr::node_invite_key) is
    //            exactly 26 chars of [a-z2-7], so is_valid_node_hash accepts it as a
    //            journal file name and it equals keyexpr::node_id_hash of the node.
    //   input:  fixed 32-byte cluster key, node id "node-b"
    //   output: node_invite_from_key == node_id_hash and passes is_valid_node_hash
    //   sideEffects: none
    // invite_key_hash_is_storage_safe:end
    #[test]
    fn invite_key_hash_is_storage_safe() {
        use crate::substrate::keyexpr::{node_id_hash, node_invite_from_key, node_invite_key};
        let ck = b"0123456789abcdef0123456789abcdef";
        let prefix = "acme/matrix/room";
        let key = node_invite_key(prefix, ck, "node-b");
        let h = node_invite_from_key(&key, prefix).expect("invite key parses");
        assert!(is_valid_node_hash(h), "node hash must be a safe storage key: {h}");
        assert_eq!(h, node_id_hash(ck, "node-b"));
    }

    // invite_mailbox_deposit_load_roundtrip:start
    //   purpose: Samples deposited for a node hash come back verbatim, in order — the
    //            recovery a fresh node needs when the inviter's transient puts were
    //            missed (the probe finding: no zenoh replay).
    //   input:  node hash, two sample byte strings
    //   output: load returns [first, second]
    //   sideEffects: tempdir relay/invites journals
    // invite_mailbox_deposit_load_roundtrip:end
    #[test]
    fn invite_mailbox_deposit_load_roundtrip() {
        let ck = b"0123456789abcdef0123456789abcdef";
        let h = crate::substrate::keyexpr::node_id_hash(ck, "node-b");
        let tmp = std::env::temp_dir().join(format!("relay-invbox-rt-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let mb = InviteMailbox::open(
            &tmp,
            RelayConfig { ttl_secs: 60, global_cap_bytes: 1_000_000, room_cap_bytes: 1_000_000 },
        )
        .unwrap();
        mb.deposit(&h, b"invite-sample-1").unwrap();
        mb.deposit(&h, b"invite-sample-2").unwrap();
        let got = mb.load(&h);
        assert_eq!(got, vec![b"invite-sample-1".to_vec(), b"invite-sample-2".to_vec()]);
        // reopen sees the same data (persisted across restart)
        let mb2 = InviteMailbox::open(
            &tmp,
            RelayConfig { ttl_secs: 60, global_cap_bytes: 1_000_000, room_cap_bytes: 1_000_000 },
        )
        .unwrap();
        assert_eq!(mb2.load(&h).len(), 2);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    // invite_mailbox_gates_hash_and_caps:start
    //   purpose: A malformed node hash (path traversal) is refused with bad-node-hash and
    //            writes no file; an over-node-cap deposit is refused and leaves the stored
    //            samples intact.
    //   input:  "../" hash, two 480-byte samples under a 500-byte node cap
    //   output: traversal → Err; second large sample → node-cap-exceeded; load keeps 1
    //   sideEffects: tempdir relay/invites journals
    // invite_mailbox_gates_hash_and_caps:end
    #[test]
    fn invite_mailbox_gates_hash_and_caps() {
        let ck = b"0123456789abcdef0123456789abcdef";
        let h = crate::substrate::keyexpr::node_id_hash(ck, "node-c");
        let tmp = std::env::temp_dir().join(format!("relay-invbox-gate-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        let mb = InviteMailbox::open(
            &tmp,
            RelayConfig { ttl_secs: 60, global_cap_bytes: 100_000, room_cap_bytes: 500 },
        )
        .unwrap();
        let traversal = format!("../{}", "a".repeat(23));
        assert_eq!(traversal.len(), 26);
        assert_eq!(mb.deposit(&traversal, b"x").unwrap_err(), "bad-node-hash");
        assert_eq!(mb.deposit(&h, b"").unwrap_err(), "empty-sample");
        // caps are on the encoded record (base64 + json), so a small sample fits and a
        // much larger one is refused node-cap-exceeded, leaving the first stored.
        mb.deposit(&h, b"tiny-sample").unwrap();
        let big = vec![b'a'; 800];
        assert_eq!(mb.deposit(&h, &big).unwrap_err(), "node-cap-exceeded");
        assert_eq!(mb.load(&h).len(), 1);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    // deposit_dedups_identical_envelope:start
    //   purpose: Re-depositing the same sealed envelope must not append a second
    //            jsonl line: the relay used to pile duplicates until a byte cap
    //            evicted live data. A different envelope for the same room is
    //            still stored, and a rebuilt index keeps the dedup picture.
    //   input:  one sealed envelope deposited twice, then another one
    //   output: file holds 2 lines, load_room 2 envelopes, index count 2
    //   sideEffects: tempdir relay journal
    // deposit_dedups_identical_envelope:end
    #[test]
    fn deposit_dedups_identical_envelope() {
        let tmp = std::env::temp_dir().join(format!(
            "relay-dedup-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.subsec_nanos())
                .unwrap_or(0)
        ));
        let _ = std::fs::remove_dir_all(&tmp);
        let store = RelayStore::open(
            tmp.clone(),
            RelayConfig { ttl_secs: 60, global_cap_bytes: 1 << 20, room_cap_bytes: 1 << 20 },
        )
        .unwrap();
        let secret = [7u8; 32];
        let sealed = seal(&secret, "!r:localhost", 1, 1000, 2000, b"hello").unwrap();
        let h = store.deposit(&sealed).unwrap();
        assert_eq!(store.deposit(&sealed).unwrap(), h);
        let lines = || {
            std::fs::read_to_string(store.room_path(&h))
                .unwrap_or_default()
                .lines()
                .filter(|l| !l.trim().is_empty())
                .count()
        };
        assert_eq!(lines(), 1, "a re-deposit of the same sealed envelope must not append a duplicate line");
        assert_eq!(store.load_room(&h).len(), 1);
        // A different seal (fresh nonce) for the same room is a different envelope.
        let other = seal(&secret, "!r:localhost", 2, 1001, 2001, b"world").unwrap();
        store.deposit(&other).unwrap();
        assert_eq!(lines(), 2);
        // The dedup index is rebuilt from disk, not only grown in memory.
        store.rebuild_index().unwrap();
        assert_eq!(store.deposit(&sealed).unwrap(), h);
        assert_eq!(lines(), 2, "dedup must survive a rebuild_index");
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
