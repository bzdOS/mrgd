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
    // in-memory index: room_hash -> (count, bytes)
    index: Mutex<std::collections::HashMap<String, (u64, u64)>>,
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

    pub fn room_bytes(&self, room_hash: &str) -> u64 {
        self.index
            .lock()
            .ok()
            .and_then(|m| m.get(room_hash).map(|(_, b)| *b))
            .unwrap_or(0)
    }

    // deposit:start
    //   purpose: Validate and store a sealed envelope. Plaintext deposits are refused.
    //   input:  raw deposit bytes
    //   output: Ok(room_hash) or Err(reason-code)
    //   sideEffects: appends to per-room journal file, updates index
    // deposit:end
    pub fn deposit(&self, bytes: &[u8]) -> Result<String, String> {
        if !is_sealed_envelope(bytes) {
            return Err(REASON_PLAINTEXT_DEPOSIT.to_string());
        }
        let env = SealedEnvelope::decode(bytes).map_err(|_| REASON_BAD_ENVELOPE.to_string())?;
        if !is_valid_room_hash(&env.room_hash) {
            return Err(REASON_BAD_ENVELOPE.to_string());
        }
        let record = serde_json::to_string(&env).map_err(|_| REASON_BAD_ENVELOPE.to_string())?;
        let add_bytes = record.len() as u64 + 1;
        {
            let idx = self.index.lock().map_err(|_| "index lock".to_string())?;
            let global = idx.values().map(|(_, b)| *b).sum::<u64>();
            if global.saturating_add(add_bytes) > self.cfg.global_cap_bytes {
                return Err(REASON_GLOBAL_CAP.to_string());
            }
            let room_b = idx.get(&env.room_hash).map(|(_, b)| *b).unwrap_or(0);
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
        let e = idx.entry(env.room_hash.clone()).or_insert((0, 0));
        e.0 += 1;
        e.1 = e.1.saturating_add(add_bytes);
        Ok(env.room_hash)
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
//   purpose: Runtime state for relay mode: store + config + seq counter.
//   input:  data_dir
//   output: Arc<RelayRuntime>
//   sideEffects: opens store on disk
// RelayRuntime:end
pub struct RelayRuntime {
    pub store: RelayStore,
    pub seq: std::sync::atomic::AtomicU64,
}

impl RelayRuntime {
    pub fn open(data_dir: PathBuf, cfg: RelayConfig) -> Result<Arc<Self>, String> {
        let store = RelayStore::open(data_dir, cfg)?;
        Ok(Arc::new(Self {
            store,
            seq: std::sync::atomic::AtomicU64::new(0),
        }))
    }

    pub fn deposit(&self, bytes: &[u8]) -> Result<String, String> {
        self.store.deposit(bytes)
    }
}

// serve_relay_catchup:start
//   purpose: Answer catchup queries for hosted rooms. Key shape: <prefix>/r/<hash>/catchup.
//            Replies with length-prefixed sealed envelopes; no room_id, no plaintext.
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
    let handler = qable.handler().clone();
    let task = tokio::spawn(async move {
        while let Ok(query) = handler.recv_async().await {
            let key = query.key_expr().as_str();
            let Some((hash, _tail)) = crate::substrate::keyexpr::room_hash_from_any_r_key(key, &prefix) else {
                continue;
            };
            let envs = runtime.store.load_room(hash);
            if envs.is_empty() {
                continue;
            }
            let payload = encode_relay_catchup(&envs);
            let reply_key = format!("{prefix}/r/{hash}/catchup");
            let _ = query.reply(&reply_key, payload).await;
        }
    });
    Ok((Box::new(qable), task))
}

// start_relay_deposit_subscriber:start
//   purpose: Subscribe to <prefix>/r/*/pdu and accept sealed deposits. Plaintext deposits are
//            refused with reason code and logged; relay never stores plaintext.
//   input:  runtime, session, prefix
//   output: JoinHandle
//   sideEffects: declares subscriber, spawns task, writes sealed envelopes to disk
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
    let task = tokio::spawn(async move {
        while let Ok(sample) = sub.recv_async().await {
            let key = sample.key_expr().as_str().to_string();
            let bytes = sample.payload().to_bytes().to_vec();
            if !is_sealed_envelope(&bytes) {
                eprintln!("[relay] refuse deposit key={key} reason={REASON_PLAINTEXT_DEPOSIT}");
                continue;
            }
            match runtime.deposit(&bytes) {
                Ok(hash) => {
                    eprintln!("[relay] accepted deposit room_hash={hash} bytes={}", bytes.len());
                }
                Err(reason) => {
                    eprintln!("[relay] refuse deposit key={key} reason={reason}");
                }
            }
        }
    });
    Ok(task)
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

    let (_q, qtask) = serve_relay_catchup(runtime.clone(), session.clone(), prefix.clone()).await?;
    let stask = start_relay_deposit_subscriber(runtime.clone(), session.clone(), prefix.clone()).await?;
    eprintln!("[relay] ready data_dir={} prefix={}", data_dir.display(), prefix);
    shutdown.await;
    qtask.abort();
    stask.abort();
    drop(_q);
    session.close().await.map_err(|e| format!("{e}"))?;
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
    //            "../"+padding included — must be refused with bad-envelope and must not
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
}
