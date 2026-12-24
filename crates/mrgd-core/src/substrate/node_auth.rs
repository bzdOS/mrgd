// START_AI_HEADER
// MODULE: mrgd/src/node_auth.rs
// PURPOSE: Per-node ed25519 keypair management and PDU signing/verification.
//          Each node holds one ed25519 signing key, persisted to <DATA_DIR>/node_ed25519.key.
//          On startup: load from file; generate+persist (mode 0600) if absent.
//
//          Design:
//            - NodeSigner: owns the signing key; produces 64-byte sig over canonical_bytes.
//            - NodeKeyStore: grow-set of node_id → ed25519 pubkey ([u8;32]).
//              Populated TOFU: first-seen pubkey for a node_id is recorded and trusted.
//              Network distribution (Zenoh) is gated behind `cluster` feature.
//              Verification is always available (needed even in single-node cluster tests).
//            - canonical_bytes: deterministic byte encoding of the PDU payload fields,
//              identical to the layout used by Pdu::compute_id but without the FNV step —
//              the raw bytes are what we sign and hash.
//
//          Rejection policy (applied by RoomLog::apply_delta_verified):
//            - Pdu with empty signer_node AND empty sig → rejected (unsigned).
//            - Pdu with signer_node set but sig empty / wrong length → rejected (malformed).
//            - signer_node not in key store → rejected (unknown node).
//            - sig fails ed25519 verification → rejected (bad signature).
//            - Locally-created PDUs (self-signed) are verified against own pubkey which is
//              always present in the key store (inserted at NodeSigner creation time).
//
// DEPENDENCIES: ed25519-dalek, sha2, rand, std::fs
// PUBLIC_API: canonical_bytes, NodeSigner, NodeKeyStore,
//             encode_key_announcement, decode_key_announcement,
//             announcement_core_bytes, decode_announcement_frame, encode_announcement_frame,
//             AnnFrame, rotation_announcement, AnnOutcome
// END_AI_HEADER

use std::{
    collections::HashMap,
    fs, io,
    path::Path,
    sync::{Arc, Mutex},
};

use ed25519_dalek::{ed25519::signature::Signer as _, Signature, SigningKey, VerifyingKey};
use rand::rngs::OsRng;

// ── Canonical byte encoding ───────────────────────────────────────────────────

// canonical_bytes:start
//   purpose: Produce the deterministic canonical byte sequence over a PDU's content
//            fields.  This is the input to both:
//              - sha256 → event_id hash (collision-resistant content address)
//              - ed25519 sign/verify (authentication)
//            Format (LENGTH-PREFIXED, injective — internal-task):
//              len(room_id) room_id  len(sender) sender  len(kind) kind
//              len(content) content  count(prev) [len(p) p]...(sorted)  depth_le8 ts_le8
//            Every length is u64-LE; depth/ts are fixed 8-byte LE. Length-prefixing (rather
//            than NUL/SOH delimiters) guarantees injectivity: no field value — including
//            arbitrary `content` bytes or a &str containing U+0000 — can be confused with a
//            field boundary. Injectivity is REQUIRED here because these bytes are the input
//            to both the sha256 event_id and the ed25519 signature.
//   input:  room_id, sender, kind, content, prev_events, depth, ts — same as Pdu fields
//   output: Vec<u8> — canonical byte sequence (deterministic, no side-effects)
//   sideEffects: none
// canonical_bytes:end
pub fn canonical_bytes(
    room_id: &str,
    sender: &str,
    kind: &str,
    content: &[u8],
    prev_events: &[String],
    depth: u64,
    ts: u64,
) -> Vec<u8> {
    // LENGTH-PREFIXED, INJECTIVE encoding (internal-task fix). Each variable field is written as
    // (u64-LE length || bytes). This is security-critical: canonical_bytes is the input to
    // BOTH the sha256 event_id AND the ed25519 signature, so it MUST be injective. The prior
    // NUL/SOH-delimited layout was NOT — field values can contain those bytes (content is
    // arbitrary; a &str may hold U+0000), so two distinct field-tuples could produce identical
    // canonical bytes → a shared event_id and a signature valid for both interpretations.
    // Length prefixes remove all delimiter ambiguity.
    fn put_field(buf: &mut Vec<u8>, b: &[u8]) {
        buf.extend_from_slice(&(b.len() as u64).to_le_bytes());
        buf.extend_from_slice(b);
    }
    let mut buf: Vec<u8> =
        Vec::with_capacity(room_id.len() + sender.len() + kind.len() + content.len() + 64);
    put_field(&mut buf, room_id.as_bytes());
    put_field(&mut buf, sender.as_bytes());
    put_field(&mut buf, kind.as_bytes());
    put_field(&mut buf, content);
    // prev_events: sorted for order-independence, then count-prefixed, each length-prefixed.
    let mut sorted_prevs: Vec<&str> = prev_events.iter().map(|s| s.as_str()).collect();
    sorted_prevs.sort_unstable();
    buf.extend_from_slice(&(sorted_prevs.len() as u64).to_le_bytes());
    for p in &sorted_prevs {
        put_field(&mut buf, p.as_bytes());
    }
    // depth + ts are fixed-width 8-byte little-endian — unambiguous, no length needed.
    buf.extend_from_slice(&depth.to_le_bytes());
    buf.extend_from_slice(&ts.to_le_bytes());
    buf
}

// ── NodeSigner ────────────────────────────────────────────────────────────────

// NodeSigner:start
//   purpose: Holds this node's ed25519 signing key.
//            load_or_generate() loads from <data_dir>/node_ed25519.key (raw 32-byte seed);
//            generates and persists (mode 0600) if absent.
//            sign(bytes) → 64-byte signature over canonical_bytes.
//            verifying_key_bytes() → [u8;32] for inclusion in the NodeKeyStore.
//   input:  data_dir — path to DATA_DIR; node_id — this node's stable string id
//   output: NodeSigner value
//   sideEffects: may create <data_dir>/node_ed25519.key on first call
// NodeSigner:end
pub struct NodeSigner {
    signing_key: SigningKey,
    /// This node's id, stored so callers can insert the pubkey into NodeKeyStore.
    pub node_id: String,
}

impl NodeSigner {
    // NodeSigner::load_or_generate:start
    //   purpose: Load the ed25519 seed from <data_dir>/node_ed25519.key, or generate a
    //            fresh one and write it atomically (write to .tmp, rename).
    //            The file stores exactly 32 raw seed bytes; mode 0600 enforced on creation.
    //            Returns Err(String) on unrecoverable I/O errors.
    //   input:  data_dir — existing directory; node_id — stable identifier string
    //   output: Result<NodeSigner, String>
    //   sideEffects: may create/read <data_dir>/node_ed25519.key
    // NodeSigner::load_or_generate:end
    pub fn load_or_generate(data_dir: &Path, node_id: String) -> Result<Self, String> {
        let key_path = data_dir.join("node_ed25519.key");
        let seed: [u8; 32] = if key_path.exists() {
            let bytes = fs::read(&key_path)
                .map_err(|e| format!("node_auth: read key {}: {e}", key_path.display()))?;
            if bytes.len() != 32 {
                return Err(format!(
                    "node_auth: key file {} has wrong length {} (expected 32)",
                    key_path.display(),
                    bytes.len()
                ));
            }
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&bytes);
            arr
        } else {
            // Generate fresh seed.
            let signing_key = SigningKey::generate(&mut OsRng);
            let seed = *signing_key.as_bytes();
            // Write to .tmp then rename for atomicity.
            let tmp_path = data_dir.join("node_ed25519.key.tmp");
            write_secret_file(&tmp_path, &seed)
                .map_err(|e| format!("node_auth: write tmp key: {e}"))?;
            fs::rename(&tmp_path, &key_path).map_err(|e| format!("node_auth: rename key: {e}"))?;
            seed
        };

        let signing_key = SigningKey::from_bytes(&seed);
        Ok(NodeSigner {
            signing_key,
            node_id,
        })
    }

    // NodeSigner::from_seed:start
    //   purpose: Construct a NodeSigner from a raw 32-byte seed (for testing).
    //            Does NOT write any file.
    //   input:  seed — 32-byte ed25519 private seed; node_id — stable identifier
    //   output: NodeSigner
    //   sideEffects: none
    // NodeSigner::from_seed:end
    pub fn from_seed(seed: [u8; 32], node_id: String) -> Self {
        NodeSigner {
            signing_key: SigningKey::from_bytes(&seed),
            node_id,
        }
    }

    // NodeSigner::generate:start
    //   purpose: Construct a NodeSigner with a fresh RANDOM ed25519 key (via OsRng),
    //            NOT persisted. For in-memory / no-data_dir instances that still need a
    //            genuine unforgeable key. MUST be used instead of any key derived from
    //            public data: node_id (== server_name) is public, so a key derived from it
    //            (e.g. sha256(node_id)) would let anyone recompute the private key and forge
    //            this node's signatures. A random key is unforgeable; the only trade-off is
    //            it is not stable across restarts (fine — these variants persist no state).
    //   input:  node_id — stable identifier (== server_name)
    //   output: NodeSigner with a random signing key
    //   sideEffects: consumes OS entropy via OsRng
    // NodeSigner::generate:end
    pub fn generate(node_id: String) -> Self {
        NodeSigner {
            signing_key: SigningKey::generate(&mut OsRng),
            node_id,
        }
    }

    // NodeSigner::rotate_on_disk:start
    //   purpose: Persist a key rotation: read the current seed from
    //            <data_dir>/node_ed25519.key, generate a fresh one, write it
    //            atomically in place (tmp + rename, mode 0600), and return the
    //            (old, new) signers so the caller can publish a rotation frame —
    //            the old key signs the new one. The new seed survives restarts
    //            because it lives in the file load_or_generate() reads.
    //   input:  data_dir — existing directory holding the key file; node_id
    //   output: Result<(NodeSigner old, NodeSigner new), String>
    //   sideEffects: overwrites <data_dir>/node_ed25519.key atomically
    // NodeSigner::rotate_on_disk:end
    pub fn rotate_on_disk(data_dir: &Path, node_id: String) -> Result<(Self, Self), String> {
        let key_path = data_dir.join("node_ed25519.key");
        let bytes = fs::read(&key_path)
            .map_err(|e| format!("node_auth: rotate read key {}: {e}", key_path.display()))?;
        if bytes.len() != 32 {
            return Err(format!(
                "node_auth: rotate: key file {} has wrong length {} (expected 32)",
                key_path.display(),
                bytes.len()
            ));
        }
        let mut old_seed = [0u8; 32];
        old_seed.copy_from_slice(&bytes);
        let new_signing_key = SigningKey::generate(&mut OsRng);
        let tmp_path = data_dir.join("node_ed25519.key.tmp");
        write_secret_file(&tmp_path, new_signing_key.as_bytes())
            .map_err(|e| format!("node_auth: rotate write tmp: {e}"))?;
        fs::rename(&tmp_path, &key_path)
            .map_err(|e| format!("node_auth: rotate rename key: {e}"))?;
        Ok((
            NodeSigner {
                signing_key: SigningKey::from_bytes(&old_seed),
                node_id: node_id.clone(),
            },
            NodeSigner {
                signing_key: new_signing_key,
                node_id,
            },
        ))
    }

    // NodeSigner::sign:start
    //   purpose: Produce an ed25519 signature over `bytes`.
    //            Returns the 64-byte signature as a Vec<u8>.
    //   input:  bytes — canonical PDU byte sequence (from canonical_bytes())
    //   output: Vec<u8> — 64-byte ed25519 signature
    //   sideEffects: none
    // NodeSigner::sign:end
    pub fn sign(&self, bytes: &[u8]) -> Vec<u8> {
        let sig: Signature = self.signing_key.sign(bytes);
        sig.to_bytes().to_vec()
    }

    // NodeSigner::verifying_key_bytes:start
    //   purpose: Return the 32-byte compressed point of the verifying (public) key.
    //            Insert into NodeKeyStore to allow peers to verify signatures from this node.
    //   input:  none
    //   output: [u8;32]
    //   sideEffects: none
    // NodeSigner::verifying_key_bytes:end
    pub fn verifying_key_bytes(&self) -> [u8; 32] {
        self.signing_key.verifying_key().to_bytes()
    }

    // NodeSigner::signed_announcement:start
    //   purpose: Build this signer's own signed key-announcement frame (v2, §5.5):
    //            announces (node_id, our pubkey) with a self-signature over the
    //            announcement core. Carries no rotation block — a DIFFERENT key for
    //            an already-trusted node_id must go through rotation_announcement().
    //   input:  node_id — the id to announce this key under (== server_name)
    //   output: Vec<u8> — wire bytes for the keys-sink "announce" publication
    //   sideEffects: none
    // NodeSigner::signed_announcement:end
    pub fn signed_announcement(&self, node_id: &str) -> Vec<u8> {
        let pubkey = self.verifying_key_bytes();
        let core = announcement_core_bytes(node_id, &pubkey, ANN_KIND_ANNOUNCE);
        let mut sig = [0u8; 64];
        sig.copy_from_slice(&self.sign(&core));
        encode_announcement_frame(&AnnFrame {
            kind: ANN_KIND_ANNOUNCE,
            node_id: node_id.to_string(),
            pubkey,
            sig,
            rotation: None,
        })
    }

    // NodeSigner::signed_revocation:start
    //   purpose: Build a signed revocation frame (v2, §5.5) for THIS signer's own
    //            verifying key. The key signs its own revocation — that signature is
    //            the authority; no out-of-band channel is needed to retire a key the
    //            owner still holds (typically the .prev seed kept across a rotation).
    //   input:  node_id — the id whose key is being revoked
    //   output: Vec<u8> — wire bytes for the keys-sink "announce" publication
    //   sideEffects: none
    // NodeSigner::signed_revocation:end
    pub fn signed_revocation(&self, node_id: &str) -> Vec<u8> {
        let pubkey = self.verifying_key_bytes();
        let core = announcement_core_bytes(node_id, &pubkey, ANN_KIND_REVOKE);
        let mut sig = [0u8; 64];
        sig.copy_from_slice(&self.sign(&core));
        encode_announcement_frame(&AnnFrame {
            kind: ANN_KIND_REVOKE,
            node_id: node_id.to_string(),
            pubkey,
            sig,
            rotation: None,
        })
    }
}

// write_secret_file:start
//   purpose: Write `bytes` to `path` with mode 0600 (owner read/write only).
//            On non-Unix platforms the mode step is skipped (best-effort security).
//   input:  path — destination path; bytes — data to write
//   output: Result<(), io::Error>
//   sideEffects: creates/overwrites file at path; may set permissions
// write_secret_file:end
fn write_secret_file(path: &Path, bytes: &[u8]) -> Result<(), io::Error> {
    fs::write(path, bytes)?;
    // Attempt to set 0600 permissions. Not fatal on failure (non-Unix, etc.).
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let perms = fs::Permissions::from_mode(0o600);
        let _ = fs::set_permissions(path, perms);
    }
    Ok(())
}

// parse_node_keys:start
//   purpose: Parse an out-of-band trust anchor: "node-a=<64 hex>,node-b=<64 hex>".
//            Strict on purpose — this is a security control, and a control that
//            silently ignores the half of its input it could not read is worse than
//            none. Any malformed entry fails the whole list.
//   input:  spec — comma-separated node_id=hex32 pairs; whitespace around either side
//           of a pair is ignored
//   output: Ok(map) or Err(reason) naming the offending entry
//   sideEffects: none
// parse_node_keys:end
pub fn parse_node_keys(spec: &str) -> Result<HashMap<String, [u8; 32]>, String> {
    let mut out = HashMap::new();
    for (i, entry) in spec.split(',').enumerate() {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let (node_id, hex) = entry
            .split_once('=')
            .ok_or_else(|| format!("entry {}: expected node_id=<64 hex chars>, got {entry:?}", i + 1))?;
        let node_id = node_id.trim();
        let hex = hex.trim();
        if node_id.is_empty() {
            return Err(format!("entry {}: empty node_id", i + 1));
        }
        if hex.len() != 64 {
            return Err(format!(
                "entry {} ({node_id}): key must be 64 hex chars (32 bytes), got {}",
                i + 1,
                hex.len()
            ));
        }
        let mut key = [0u8; 32];
        for (b, pair) in key.iter_mut().zip(hex.as_bytes().chunks(2)) {
            let s = std::str::from_utf8(pair).map_err(|e| format!("entry {}: {e}", i + 1))?;
            *b = u8::from_str_radix(s, 16)
                .map_err(|e| format!("entry {} ({node_id}): bad hex: {e}", i + 1))?;
        }
        if out.insert(node_id.to_string(), key).is_some() {
            return Err(format!("entry {}: duplicate node_id {node_id:?}", i + 1));
        }
    }
    Ok(out)
}

// ── NodeKeyStore ──────────────────────────────────────────────────────────────

// NodeKeyStore:start
//   purpose: Grow-set of node_id → ed25519 verifying key ([u8;32]).
//            TOFU: first-seen pubkey for a node_id is trusted and recorded; subsequent
//            entries for the SAME node_id are accepted only if the key matches (no
//            key rotation without out-of-band trust anchor).  Mismatches are logged.
//            Network distribution of entries (Zenoh) is handled by the cluster layer;
//            this struct is pure in-memory storage + verification logic.
//            Thread-safe: inner HashMap wrapped in Arc<Mutex<>>.
//   input:  insert(node_id, key_bytes) — TOFU insert; verify(node_id, bytes, sig) → bool
//   output: bool (verify), ()  (insert)
//   sideEffects: mutates inner map on insert (only for new node_ids)
// NodeKeyStore:end
#[derive(Clone)]
pub struct NodeKeyStore {
    inner: Arc<Mutex<HashMap<String, [u8; 32]>>>,
    /// Revoked (node_id, pubkey) pairs. A revoked key is never trusted again —
    /// not by an announcement with a valid self-signature, not by verify().
    /// Revocations arrive on the wire (signed by the key itself) or are learned
    /// before the key was ever seen; both must stick.
    revoked: Arc<Mutex<HashMap<String, Vec<[u8; 32]>>>>,
    /// Closed set: reject node_ids that were not pinned at construction.
    /// Set once when the store is built from a configured anchor, never after.
    closed: bool,
    /// Optional persistence path for the TOFU key store (trusted peer pubkeys and
    /// revocations). When set, mutations are flushed to disk so a restarted node
    /// can verify signatures from peers it has already learned.
    persist_path: Option<std::path::PathBuf>,
}

impl NodeKeyStore {
    // NodeKeyStore::new:start
    //   purpose: Create an empty NodeKeyStore.
    //   input:  none
    //   output: NodeKeyStore
    //   sideEffects: allocates one Arc<Mutex<HashMap>>
    // NodeKeyStore::new:end
    pub fn new() -> Self {
        NodeKeyStore {
            inner: Arc::new(Mutex::new(HashMap::new())),
            revoked: Arc::new(Mutex::new(HashMap::new())),
            closed: false,
            persist_path: None,
        }
    }

    // NodeKeyStore::anchored:start
    //   purpose: Build a CLOSED store from an out-of-band list of trusted node keys.
    //            TOFU's weakness is that the key-announcement channel is
    //            unauthenticated: whoever announces a node_id first owns it, and a
    //            race-claimed key is indistinguishable from the real one. An anchor
    //            removes the race — the set of nodes is fixed up front, and an
    //            announcement for anyone else is refused rather than learned.
    //   input:  pinned — node_id → verifying key, from configuration
    //   output: a NodeKeyStore that will not learn new nodes
    //   sideEffects: none
    // NodeKeyStore::anchored:end
    pub fn anchored(pinned: HashMap<String, [u8; 32]>) -> Self {
        NodeKeyStore {
            inner: Arc::new(Mutex::new(pinned)),
            revoked: Arc::new(Mutex::new(HashMap::new())),
            closed: true,
            persist_path: None,
        }
    }

    // NodeKeyStore::is_anchored:start
    //   purpose: Whether this store is a closed set (configured anchor) rather than
    //            TOFU. Used for startup logging so the posture is visible in the log.
    //   input:  none
    //   output: bool
    //   sideEffects: none
    // NodeKeyStore::is_anchored:end
    pub fn is_anchored(&self) -> bool {
        self.closed
    }

    // NodeKeyStore::insert:start
    //   purpose: TOFU insert: record `key_bytes` for `node_id` if not yet present.
    //            If `node_id` is already recorded with a DIFFERENT key, logs a warning
    //            to stderr and returns false (key mismatch — possible attack / misconfiguration).
    //            Returns true if the key was accepted (new entry or matching re-insert).
    //   input:  node_id — stable node identifier; key_bytes — 32-byte verifying key
    //   output: bool — true = accepted; false = rejected (key mismatch)
    //   sideEffects: may insert into inner map; may write to stderr
    // NodeKeyStore::insert:end
    pub fn insert(&self, node_id: &str, key_bytes: [u8; 32]) -> bool {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(_) => return false,
        };
        if let Some(existing) = guard.get(node_id) {
            if existing == &key_bytes {
                return true; // Idempotent re-insert — same key.
            }
            // Key mismatch: TOFU violation.
            eprintln!(
                "[node_auth] TOFU: node_id {:?} presented a DIFFERENT pubkey — rejected. \
                 This may indicate a key rotation or an attack. \
                 Override via config if rotation is intentional.",
                node_id
            );
            return false;
        }
        if self.closed {
            eprintln!(
                "[node_auth] anchored: node_id {:?} is not in the configured key list \
                 — announcement refused. Add it to MATRIX_HS_NODE_KEYS if it is ours.",
                node_id
            );
            return false;
        }
        // First time seeing this node — record under TOFU.
        eprintln!(
            "[node_auth] TOFU: first-seen pubkey for node {:?} — trusted.",
            node_id
        );
        guard.insert(node_id.to_string(), key_bytes);
        drop(guard);
        self.persist_to_disk();
        true
    }

    // NodeKeyStore::contains:start
    //   purpose: Return true if this node_id has a recorded pubkey.
    //   input:  node_id — node identifier string
    //   output: bool
    //   sideEffects: none
    // NodeKeyStore::contains:end
    pub fn contains(&self, node_id: &str) -> bool {
        self.inner
            .lock()
            .map(|g| g.contains_key(node_id))
            .unwrap_or(false)
    }

    // NodeKeyStore::verify:start
    //   purpose: Verify an ed25519 signature `sig` over `bytes` from `signer_node`.
    //            Returns false if:
    //              - signer_node is not in the key store (unknown node)
    //              - sig is not exactly 64 bytes (malformed)
    //              - the signature does not verify (bad signature)
    //            Returns true only when all checks pass.
    //   input:  signer_node — the node_id that claims to have signed; bytes — signed bytes;
    //           sig — 64-byte ed25519 signature
    //   output: bool — true = valid
    //   sideEffects: none
    // NodeKeyStore::verify:end
    pub fn verify(&self, signer_node: &str, bytes: &[u8], sig: &[u8]) -> bool {
        let guard = match self.inner.lock() {
            Ok(g) => g,
            Err(_) => return false,
        };
        let key_bytes = match guard.get(signer_node) {
            Some(k) => *k,
            None => return false, // unknown node
        };
        drop(guard);
        if self.key_is_revoked(signer_node, &key_bytes) {
            return false; // revoked key: dead for verification even if still in the map
        }

        let vk = match VerifyingKey::from_bytes(&key_bytes) {
            Ok(vk) => vk,
            Err(_) => return false, // malformed stored key (should never happen)
        };

        let sig_arr: [u8; 64] = match sig.try_into() {
            Ok(a) => a,
            Err(_) => return false, // wrong sig length
        };
        let signature = Signature::from_bytes(&sig_arr);
        // verify_strict rejects non-canonical / malleable signatures and small-order
        // public keys (internal-task: defence-in-depth over the permissive verify()).
        vk.verify_strict(bytes, &signature).is_ok()
    }

    // NodeKeyStore::snapshot:start
    //   purpose: Return a cloned snapshot of the current node_id → pubkey map.
    //            Used for grow-set distribution over Zenoh.
    //   input:  none
    //   output: HashMap<String, [u8;32]>
    //   sideEffects: none
    // NodeKeyStore::snapshot:end
    pub fn snapshot(&self) -> HashMap<String, [u8; 32]> {
        self.inner.lock().map(|g| g.clone()).unwrap_or_default()
    }

    // NodeKeyStore::with_persistence:start
    //   purpose: Attach a persistence file and load any previously learned keys and
    //            revocations into this store. The file is a small JSON object keyed by
    //            node_id with hex-encoded 32-byte pubkeys, plus a revocations map.
    //            Existing entries in memory win on conflict (so a configured anchor or
    //            a key loaded from seed remains authoritative for this process).
    //   input:  path — data-dir file to read and write
    //   output: self (builder)
    //   sideEffects: reads file if present; sets persist_path
    // NodeKeyStore::with_persistence:end
    pub fn with_persistence(mut self, path: std::path::PathBuf) -> Self {
        self.load_from_disk(&path);
        self.persist_path = Some(path);
        self
    }

    fn load_from_disk(&self, path: &std::path::Path) {
        if self.closed {
            return;
        }
        let bytes = match std::fs::read(path) {
            Ok(b) => b,
            Err(_) => return,
        };
        let v: serde_json::Value = match serde_json::from_slice(&bytes) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("[node_auth] key store: failed to parse {}: {e}", path.display());
                return;
            }
        };
        if let Some(keys) = v.get("keys").and_then(|x| x.as_object()) {
            let mut guard = match self.inner.lock() {
                Ok(g) => g,
                Err(_) => return,
            };
            for (node_id, hexv) in keys {
                if guard.contains_key(node_id) {
                    continue;
                }
                if let Some(hexs) = hexv.as_str() {
                    if let Some(k) = hex32(hexs) {
                        guard.insert(node_id.clone(), k);
                    }
                }
            }
        }
        if let Some(rev) = v.get("revoked").and_then(|x| x.as_object()) {
            let mut rg = match self.revoked.lock() {
                Ok(g) => g,
                Err(_) => return,
            };
            for (node_id, arr) in rev {
                let list = rg.entry(node_id.clone()).or_default();
                if let Some(items) = arr.as_array() {
                    for hexv in items {
                        if let Some(hexs) = hexv.as_str() {
                            if let Some(k) = hex32(hexs) {
                                if !list.contains(&k) {
                                    list.push(k);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    fn persist_to_disk(&self) {
        let Some(path) = self.persist_path.as_ref() else {
            return;
        };
        let keys = match self.inner.lock() {
            Ok(g) => g.clone(),
            Err(_) => return,
        };
        let revoked = match self.revoked.lock() {
            Ok(g) => g.clone(),
            Err(_) => return,
        };
        let mut keys_obj = serde_json::Map::new();
        for (node_id, k) in keys {
            keys_obj.insert(node_id, serde_json::Value::String(hex32_encode(&k)));
        }
        let mut rev_obj = serde_json::Map::new();
        for (node_id, list) in revoked {
            let arr: Vec<serde_json::Value> = list
                .into_iter()
                .map(|k| serde_json::Value::String(hex32_encode(&k)))
                .collect();
            rev_obj.insert(node_id, serde_json::Value::Array(arr));
        }
        let root = serde_json::Value::Object({
            let mut m = serde_json::Map::new();
            m.insert("v".to_string(), serde_json::Value::Number(1.into()));
            m.insert("keys".to_string(), serde_json::Value::Object(keys_obj));
            m.insert("revoked".to_string(), serde_json::Value::Object(rev_obj));
            m
        });
        let tmp = path.with_extension("json.tmp");
        let data = match serde_json::to_vec(&root) {
            Ok(d) => d,
            Err(_) => return,
        };
        if std::fs::write(&tmp, &data).is_ok() {
            let _ = std::fs::rename(&tmp, path);
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
            }
        }
    }
}

// ── Key announcement wire format (TOFU distribution over the mesh — P1.1 internal-task item 4) ──

// encode_key_announcement:start
//   purpose: Serialise a (node_id, pubkey) pair for publication on the Zenoh mesh so
//            peers can TOFU-insert it into their NodeKeyStore.
//            Format: [node_id_len: u16 LE][node_id bytes][pubkey: 32 raw bytes].
//            ⚠ TOFU-only distribution: the announcement itself carries no signature —
//            an unauthenticated mesh participant could publish a false announcement
//            and race-claim a node_id before the legitimate node's first announce.
//            NOT sound until the mesh itself is authenticated (mTLS / PSK / out-of-band
//            trust anchor) — see internal-task (mesh auth is owner/infra, off-limits here).
//            The sender-binding check in Pdu::verify_sig limits the blast radius
//            meanwhile: a race-claimed key can only sign PDUs whose sender domain
//            equals the claimed node_id — it cannot forge senders on OTHER domains.
//   input:  node_id — this node's stable id; pubkey — 32-byte ed25519 verifying key
//   output: Vec<u8> — wire bytes suitable for CrdtSink::publish
//   sideEffects: none
// encode_key_announcement:end
pub fn encode_key_announcement(node_id: &str, pubkey: &[u8; 32]) -> Vec<u8> {
    let id_bytes = node_id.as_bytes();
    let mut buf = Vec::with_capacity(2 + id_bytes.len() + 32);
    buf.extend_from_slice(&(id_bytes.len() as u16).to_le_bytes());
    buf.extend_from_slice(id_bytes);
    buf.extend_from_slice(pubkey);
    buf
}

// decode_key_announcement:start
//   purpose: Parse a key announcement blob produced by encode_key_announcement.
//            Returns None on any malformed input (too short, truncated node_id, wrong
//            total length, non-UTF8 node_id) — callers MUST skip-and-log on None,
//            never panic, since the input originates from an untrusted mesh peer.
//   input:  bytes — wire bytes received from CrdtSink::drain
//   output: Option<(String, [u8;32])> — (node_id, pubkey) on success; None if malformed
//   sideEffects: none
// decode_key_announcement:end
pub fn decode_key_announcement(bytes: &[u8]) -> Option<(String, [u8; 32])> {
    if bytes.len() < 2 {
        return None;
    }
    let id_len = u16::from_le_bytes([bytes[0], bytes[1]]) as usize;
    let id_start = 2usize;
    let id_end = id_start.checked_add(id_len)?;
    let pubkey_end = id_end.checked_add(32)?;
    if bytes.len() != pubkey_end {
        return None; // trailing garbage or truncated — reject rather than guess.
    }
    let node_id = std::str::from_utf8(&bytes[id_start..id_end])
        .ok()?
        .to_string();
    let mut pubkey = [0u8; 32];
    pubkey.copy_from_slice(&bytes[id_end..pubkey_end]);
    Some((node_id, pubkey))
}

// ── Signed key announcements (v2): self-signed announce, rotation, revocation ──
//
// The v1 blob above carries no signature: whoever announces a node_id first owns
// it, and a key change for an already-known node is unexplainable on the wire.
// The v2 frame puts a signature on every announcement and defines two extra
// moves the signed channel makes possible:
//   rotation   — a new key for a known node_id, signed by BOTH keys: the new one
//                (self-sig, proves the announcer holds the new secret) and the
//                old one (proves the change was authorized by the key being
//                replaced). Without the old key's signature the store refuses.
//   revocation — a key signs its own retirement; from then on that exact
//                (node_id, pubkey) is refused even when presented with a valid
//                self-signature, and verify() fails for it as well.

pub const ANN_MAGIC: [u8; 4] = *b"MRK2";
pub const ANN_KIND_ANNOUNCE: u8 = 1;
pub const ANN_KIND_REVOKE: u8 = 2;

// announcement_core_bytes:start
//   purpose: The deterministic bytes both signature kinds cover:
//              u64-LE len(node_id) | node_id | pubkey(32) | kind(1)
//            Length-prefixed and injective, like canonical_bytes. The kind byte
//            domain-separates announce from revoke: a revocation can never be
//            replayed as an announcement (or vice versa) under the same signature.
//   input:  node_id — announced id; pubkey — 32-byte verifying key; kind — frame kind
//   output: Vec<u8> — the signed core
//   sideEffects: none
// announcement_core_bytes:end
pub fn announcement_core_bytes(node_id: &str, pubkey: &[u8; 32], kind: u8) -> Vec<u8> {
    let mut buf = Vec::with_capacity(8 + node_id.len() + 33);
    buf.extend_from_slice(&(node_id.len() as u64).to_le_bytes());
    buf.extend_from_slice(node_id.as_bytes());
    buf.extend_from_slice(pubkey);
    buf.push(kind);
    buf
}

/// One decoded v2 announcement frame.
pub struct AnnFrame {
    pub kind: u8,
    pub node_id: String,
    pub pubkey: [u8; 32],
    /// ed25519 sig over the core by `pubkey` (self-sig for announce, revoker's
    /// own sig for revoke).
    pub sig: [u8; 64],
    /// For announce only: (old pubkey, sig over the same core by the old key).
    pub rotation: Option<([u8; 32], [u8; 64])>,
}

// encode_announcement_frame:start
//   purpose: Serialise an AnnFrame:
//              "MRK2" | kind u8 | u16-LE id_len | id | pubkey 32 | sig 64
//                     | [rotation: old_pubkey 32 | old_sig 64]
//            The 4-byte magic cannot collide with a v1 blob: v1 starts with the
//            little-endian u16 node_id length, and 'MR' LE = 21069 — a node_id
//            longer than 2 KB does not exist in this protocol (§5.1 id rules).
//   input:  frame — AnnFrame to serialise
//   output: Vec<u8> — wire bytes
//   sideEffects: none
// encode_announcement_frame:end
pub fn encode_announcement_frame(f: &AnnFrame) -> Vec<u8> {
    let id = f.node_id.as_bytes();
    let mut buf = Vec::with_capacity(4 + 1 + 2 + id.len() + 32 + 64 + if f.rotation.is_some() { 96 } else { 0 });
    buf.extend_from_slice(&ANN_MAGIC);
    buf.push(f.kind);
    buf.extend_from_slice(&(id.len() as u16).to_le_bytes());
    buf.extend_from_slice(id);
    buf.extend_from_slice(&f.pubkey);
    buf.extend_from_slice(&f.sig);
    if let Some((opk, osig)) = &f.rotation {
        buf.extend_from_slice(opk);
        buf.extend_from_slice(osig);
    }
    buf
}

// decode_announcement_frame:start
//   purpose: Parse a v2 announcement frame. Returns None on ANY deviation from
//            the exact length for the kind (magic mismatch, unknown kind,
//            truncated/trailing bytes, non-UTF8 id, rotation attached to a
//            revoke) — the input comes from the mesh, so skip-and-log is the
//            only safe handling; guessing lengths is not.
//   input:  bytes — wire blob from CrdtSink::drain
//   output: Option<AnnFrame>
//   sideEffects: none
// decode_announcement_frame:end
pub fn decode_announcement_frame(bytes: &[u8]) -> Option<AnnFrame> {
    if bytes.len() < 7 || bytes[0..4] != ANN_MAGIC {
        return None; // also rejects every v1 blob: no magic
    }
    let kind = bytes[4];
    if kind != ANN_KIND_ANNOUNCE && kind != ANN_KIND_REVOKE {
        return None;
    }
    let id_len = u16::from_le_bytes([bytes[5], bytes[6]]) as usize;
    let id_start = 7usize;
    let fixed = 32 + 64; // pubkey + sig
    let id_end = id_start.checked_add(id_len)?;
    let with_rot = kind == ANN_KIND_ANNOUNCE && bytes.len() == id_end + fixed + 96;
    let expect = id_end + fixed + if with_rot { 96 } else { 0 };
    if bytes.len() != expect {
        return None; // truncated or trailing garbage — reject, do not guess
    }
    let node_id = std::str::from_utf8(&bytes[id_start..id_end]).ok()?.to_string();
    let mut pubkey = [0u8; 32];
    pubkey.copy_from_slice(&bytes[id_end..id_end + 32]);
    let mut sig = [0u8; 64];
    sig.copy_from_slice(&bytes[id_end + 32..id_end + 96]);
    let rotation = if with_rot {
        let mut old_pk = [0u8; 32];
        old_pk.copy_from_slice(&bytes[id_end + 96..id_end + 128]);
        let mut old_sig = [0u8; 64];
        old_sig.copy_from_slice(&bytes[id_end + 128..id_end + 192]);
        Some((old_pk, old_sig))
    } else {
        None
    };
    Some(AnnFrame { kind, node_id, pubkey, sig, rotation })
}

// rotation_announcement:start
//   purpose: Build a rotation frame: announce `new` signer's pubkey for `node_id`,
//            signed by BOTH the new key (self-sig) and the old key (rotation sig),
//            both over the same core (node_id, new pubkey, announce). This is the
//            in-band proof that the key being replaced authorized its replacement.
//   input:  old — signer for the key peers currently trust; new — signer for the
//           replacement key; node_id — the id whose key rotates
//   output: Vec<u8> — wire bytes
//   sideEffects: none
// rotation_announcement:end
pub fn rotation_announcement(old: &NodeSigner, new: &NodeSigner, node_id: &str) -> Vec<u8> {
    let pubkey = new.verifying_key_bytes();
    let core = announcement_core_bytes(node_id, &pubkey, ANN_KIND_ANNOUNCE);
    let mut sig = [0u8; 64];
    sig.copy_from_slice(&new.sign(&core));
    let mut old_sig = [0u8; 64];
    old_sig.copy_from_slice(&old.sign(&core));
    encode_announcement_frame(&AnnFrame {
        kind: ANN_KIND_ANNOUNCE,
        node_id: node_id.to_string(),
        pubkey,
        sig,
        rotation: Some((old.verifying_key_bytes(), old_sig)),
    })
}

/// Result of applying an announcement frame to a NodeKeyStore.
#[derive(Debug, PartialEq, Eq)]
pub enum AnnOutcome {
    /// Unknown node_id, self-sig valid — TOFU-trusted (or re-confirmed after
    /// restart; the store is in-memory, every process start re-learns).
    Learned,
    /// Same key already trusted — idempotent re-announcement.
    Known,
    /// Known node_id, new key, and the stored (old) key's signature on the
    /// rotation verified — replaced.
    Rotated,
    /// A revocation frame applied (revoked pair recorded / already present).
    Revoked,
    /// Refused; carries the machine-readable reason (also logged to stderr).
    Refused(&'static str),
}

impl NodeKeyStore {
    // NodeKeyStore::key_is_revoked:start
    //   purpose: Whether (node_id, pubkey) was revoked. A revoked key must never
    //            be trusted again, no matter which valid signature accompanies it.
    //   input:  node_id — announced id; key — 32-byte verifying key
    //   output: bool
    //   sideEffects: none
    // NodeKeyStore::key_is_revoked:end
    pub fn key_is_revoked(&self, node_id: &str, key: &[u8; 32]) -> bool {
        self.revoked
            .lock()
            .map(|g| g.get(node_id).is_some_and(|l| l.contains(key)))
            .unwrap_or(true) // lock poisoned → fail closed
    }

    // NodeKeyStore::key_is_revoked_any:start
    //   purpose: Whether ANY key was ever revoked for this node_id. Used to refuse
    //            re-learning a fresh key for a node whose identity has an active
    //            revocation: the first-use channel is unauthenticated, and a
    //            revoked-then-re-learned id is exactly the hole revocation closes.
    //   input:  node_id
    //   output: bool
    //   sideEffects: none
    // NodeKeyStore::key_is_revoked_any:end
    pub fn key_is_revoked_any(&self, node_id: &str) -> bool {
        self.revoked
            .lock()
            .map(|g| g.contains_key(node_id))
            .unwrap_or(true)
    }

    // NodeKeyStore::apply_announcement:start
    //   purpose: The single verification entry point for v2 announcement frames
    //            (replaces the old decode → insert loop). Rules, in order:
    //            - malformed / unsigned v1 blob               → Refused("malformed")
    //            - revoked pair (announce)                    → Refused("revoked-key"),
    //              checked BEFORE the signature so a revoked key is refused even
    //              with a valid self-sig (a stolen seed replaying old announcements
    //              must not resurrect it);
    //            - primary sig invalid for the announced key  → Refused("bad-selfsig");
    //            - kind revoke: valid self-sig retires (node_id, pubkey) — recorded
    //              even for a node never seen, so a revoked key can never TOFU-learn
    //              later. Revoking a pinned/known key does NOT remove the entry
    //              blindly: the map keeps it (verify() consults the revocation list);
    //            - kind announce, key already stored for id   → Known;
    //            - kind announce, other key stored            → Rotated only if the
    //              frame carries a rotation sig by the STORED key over the same core
    //              and that key is not itself revoked; otherwise Refused(
    //              "rotation-refused") — this is what makes a forged announcement
    //              (someone else's key under a known id) fail even though its
    //              self-sig is perfectly valid;
    //            - kind announce, id unknown: anchored store  → Refused("anchored-unknown");
    //              id has revocations recorded                → Refused("node-revoked")
    //              (recovery is out-of-band re-anchoring, not the unauthenticated
    //              first-use channel); else Learned.
    //            Rotation before revocation is the operator's ordering: a revoke
    //            processed first invalidates the rotation that signed by that key
    //            (see WIRE.md §5.5).
    //   input:  blob — wire bytes from the keys-sink drain
    //   output: AnnOutcome
    //   sideEffects: mutates key/revocation maps on accept; logs refusals to stderr
    // NodeKeyStore::apply_announcement:end
    pub fn apply_announcement(&self, blob: &[u8]) -> AnnOutcome {
        let f = match decode_announcement_frame(blob) {
            Some(f) => f,
            None => {
                eprintln!(
                    "[node_auth] announce: malformed or unsigned-v1 blob ({} bytes) — refused",
                    blob.len()
                );
                return AnnOutcome::Refused("malformed");
            }
        };
        if f.kind == ANN_KIND_ANNOUNCE && self.key_is_revoked(&f.node_id, &f.pubkey) {
            eprintln!(
                "[node_auth] announce: pubkey for node {:?} is REVOKED — refused even with a \
                 valid signature",
                f.node_id
            );
            return AnnOutcome::Refused("revoked-key");
        }
        let core = announcement_core_bytes(&f.node_id, &f.pubkey, f.kind);
        if !verify_sig(&f.pubkey, &core, &f.sig) {
            eprintln!(
                "[node_auth] announce: self-signature does not verify for node {:?} — refused",
                f.node_id
            );
            return AnnOutcome::Refused("bad-selfsig");
        }
        if f.kind == ANN_KIND_REVOKE {
            let mut rg = match self.revoked.lock() {
                Ok(g) => g,
                Err(_) => return AnnOutcome::Refused("lock-poisoned"),
            };
            let list = rg.entry(f.node_id.clone()).or_default();
            let mut changed = false;
            if !list.contains(&f.pubkey) {
                list.push(f.pubkey);
                changed = true;
            }
            drop(rg);
            if changed {
                self.persist_to_disk();
            }
            eprintln!(
                "[node_auth] revoke: pubkey for node {:?} revoked — the key is dead for \
                 announcements and verification",
                f.node_id
            );
            return AnnOutcome::Revoked;
        }
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(_) => return AnnOutcome::Refused("lock-poisoned"),
        };
        match guard.get(&f.node_id) {
            Some(stored) if *stored == f.pubkey => AnnOutcome::Known,
            Some(stored) => {
                let stored = *stored;
                let rot_ok = match &f.rotation {
                    Some((opk, osig)) => *opk == stored && !self.key_is_revoked(&f.node_id, &stored) && verify_sig(&stored, &core, osig),
                    None => false,
                };
                if rot_ok {
                    guard.insert(f.node_id.clone(), f.pubkey);
                    drop(guard);
                    self.persist_to_disk();
                    eprintln!(
                        "[node_auth] rotate: new pubkey for node {:?} signed by the old key — trusted",
                        f.node_id
                    );
                    AnnOutcome::Rotated
                } else {
                    drop(guard);
                    eprintln!(
                        "[node_auth] rotate: node {:?} presented a different pubkey WITHOUT a \
                         valid signature by the key we hold — refused (forged announcement or \
                         unauthorized rotation)",
                        f.node_id
                    );
                    AnnOutcome::Refused("rotation-refused")
                }
            }
            None => {
                if self.closed {
                    eprintln!(
                        "[node_auth] anchored: node_id {:?} is not in the configured key list \
                         — announcement refused",
                        f.node_id
                    );
                    return AnnOutcome::Refused("anchored-unknown");
                }
                if self.key_is_revoked_any(&f.node_id) {
                    eprintln!(
                        "[node_auth] announce: node {:?} has revoked key(s); a fresh key is \
                         not re-learned over the unauthenticated channel — re-anchor \
                         out-of-band (MATRIX_HS_NODE_KEYS)",
                        f.node_id
                    );
                    return AnnOutcome::Refused("node-revoked");
                }
                guard.insert(f.node_id.clone(), f.pubkey);
                drop(guard);
                self.persist_to_disk();
                eprintln!(
                    "[node_auth] signed announce: first-seen pubkey for node {:?} — trusted",
                    f.node_id
                );
                AnnOutcome::Learned
            }
        }
    }
}

// verify_sig:start
//   purpose: Plain ed25519 verification of a key the caller already holds (not a
//            store lookup) — used by the announcement rules to check self-sigs and
//            rotation sigs against exact key bytes. verify_strict: non-canonical
//            signatures are refusals, same bar as NodeKeyStore::verify.
//   input:  key — 32-byte verifying key; bytes — signed message; sig — 64-byte sig
//   output: bool
//   sideEffects: none
// verify_sig:end
fn verify_sig(key: &[u8; 32], bytes: &[u8], sig: &[u8; 64]) -> bool {
    let vk = match VerifyingKey::from_bytes(key) {
        Ok(vk) => vk,
        Err(_) => return false,
    };
    vk.verify_strict(bytes, &Signature::from_bytes(sig)).is_ok()
}

impl Default for NodeKeyStore {
    fn default() -> Self {
        Self::new()
    }
}

fn hex32_encode(bytes: &[u8; 32]) -> String {
    let mut s = String::with_capacity(64);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn hex32(s: &str) -> Option<[u8; 32]> {
    if s.len() != 64 { return None; }
    let mut out = [0u8; 32];
    let b = s.as_bytes();
    for i in 0..32 {
        let hi = (b[i * 2] as char).to_digit(16)? as u8;
        let lo = (b[i * 2 + 1] as char).to_digit(16)? as u8;
        out[i] = (hi << 4) | lo;
    }
    Some(out)
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    // canonical_bytes_deterministic:start
    //   purpose: Same inputs → same canonical_bytes output (deterministic).
    //   input:  two identical calls
    //   output: equal byte slices
    //   sideEffects: none
    // canonical_bytes_deterministic:end
    #[test]
    fn canonical_bytes_deterministic() {
        let b1 = canonical_bytes("!r:s", "@a:s", "m.message", b"hello", &[], 0, 42);
        let b2 = canonical_bytes("!r:s", "@a:s", "m.message", b"hello", &[], 0, 42);
        assert_eq!(b1, b2, "same inputs must yield same canonical bytes");
    }

    // canonical_bytes_prev_order_independent:start
    //   purpose: prev_events are sorted before encoding; order of the input slice
    //            must not affect the canonical bytes.
    //   input:  two calls with prev_events in different order
    //   output: equal byte slices
    //   sideEffects: none
    // canonical_bytes_prev_order_independent:end
    #[test]
    fn canonical_bytes_prev_order_independent() {
        let prevs_ab = vec!["$b".to_string(), "$a".to_string()];
        let prevs_ba = vec!["$a".to_string(), "$b".to_string()];
        let b1 = canonical_bytes("!r", "@u", "t", b"c", &prevs_ab, 1, 10);
        let b2 = canonical_bytes("!r", "@u", "t", b"c", &prevs_ba, 1, 10);
        assert_eq!(b1, b2, "prev_events order must not matter");
    }

    // node_signer_sign_verify:start
    //   purpose: A signature produced by NodeSigner.sign() verifies correctly against
    //            the node's own verifying key stored in NodeKeyStore.
    //   input:  fresh NodeSigner (from_seed), sign bytes, insert pubkey, verify
    //   output: verify returns true
    //   sideEffects: none
    // node_signer_sign_verify:end
    #[test]
    fn node_signer_sign_verify() {
        let signer = NodeSigner::from_seed([1u8; 32], "node-test".to_string());
        let bytes = canonical_bytes("!r:s", "@u:s", "m.t", b"payload", &[], 0, 100);
        let sig = signer.sign(&bytes);
        assert_eq!(sig.len(), 64, "ed25519 sig must be 64 bytes");

        let store = NodeKeyStore::new();
        store.insert(&signer.node_id, signer.verifying_key_bytes());
        assert!(
            store.verify("node-test", &bytes, &sig),
            "valid signature must verify"
        );
    }

    // node_signer_bad_sig_rejected:start
    //   purpose: A corrupted/wrong signature fails verification.
    //   input:  valid sig, flip one byte, verify
    //   output: verify returns false
    //   sideEffects: none
    // node_signer_bad_sig_rejected:end
    #[test]
    fn node_signer_bad_sig_rejected() {
        let signer = NodeSigner::from_seed([2u8; 32], "node-test2".to_string());
        let bytes = canonical_bytes("!r", "@u", "t", b"data", &[], 0, 0);
        let mut sig = signer.sign(&bytes);
        sig[0] ^= 0xff; // corrupt first byte

        let store = NodeKeyStore::new();
        store.insert("node-test2", signer.verifying_key_bytes());
        assert!(
            !store.verify("node-test2", &bytes, &sig),
            "bad sig must not verify"
        );
    }

    // node_keystore_unknown_node:start
    //   purpose: Verifying a sig for a node_id not in the store returns false.
    //   input:  empty store; verify call with arbitrary bytes
    //   output: false
    //   sideEffects: none
    // node_keystore_unknown_node:end
    #[test]
    fn node_keystore_unknown_node() {
        let store = NodeKeyStore::new();
        assert!(
            !store.verify("no-such-node", b"bytes", &[0u8; 64]),
            "unknown node must not verify"
        );
    }

    // node_keystore_tofu_idempotent:start
    //   purpose: Inserting the same (node_id, key) twice returns true both times.
    //   input:  insert x2 same key
    //   output: both return true
    //   sideEffects: only one entry in store
    // node_keystore_tofu_idempotent:end
    #[test]
    fn node_keystore_tofu_idempotent() {
        let store = NodeKeyStore::new();
        let k = [3u8; 32];
        assert!(store.insert("node-x", k));
        assert!(store.insert("node-x", k)); // idempotent
        let snap = store.snapshot();
        assert_eq!(snap.len(), 1);
    }

    // node_keystore_tofu_key_mismatch:start
    //   purpose: Inserting a DIFFERENT key for an already-registered node_id returns false.
    //   input:  insert k1 for node-y; then insert k2 (different) for same node-y
    //   output: second insert returns false; store still has k1
    //   sideEffects: none (store unchanged on mismatch)
    // node_keystore_tofu_key_mismatch:end
    #[test]
    fn node_keystore_tofu_key_mismatch() {
        let store = NodeKeyStore::new();
        let k1 = [4u8; 32];
        let k2 = [5u8; 32];
        assert!(store.insert("node-y", k1));
        assert!(
            !store.insert("node-y", k2),
            "different key must be rejected"
        );
        // Store still has k1.
        let snap = store.snapshot();
        assert_eq!(snap["node-y"], k1);
    }

    // key_announcement_roundtrip:start
    //   purpose: encode_key_announcement / decode_key_announcement round-trip
    //            preserves node_id and pubkey exactly.
    //   input:  encode then decode a (node_id, pubkey) pair
    //   output: decoded pair equals the original
    //   sideEffects: none
    // key_announcement_roundtrip:end
    #[test]
    fn key_announcement_roundtrip() {
        let pubkey = [42u8; 32];
        let bytes = encode_key_announcement("node-cluster-7", &pubkey);
        let (node_id, decoded_key) =
            decode_key_announcement(&bytes).expect("valid announcement must decode");
        assert_eq!(node_id, "node-cluster-7");
        assert_eq!(decoded_key, pubkey);
    }

    // key_announcement_rejects_malformed:start
    //   purpose: decode_key_announcement returns None (never panics) on truncated or
    //            too-short input — the input originates from an untrusted mesh peer.
    //   input:  empty bytes; bytes shorter than the declared node_id_len + pubkey
    //   output: None in both cases
    //   sideEffects: none
    // key_announcement_rejects_malformed:end
    #[test]
    fn key_announcement_rejects_malformed() {
        assert!(
            decode_key_announcement(&[]).is_none(),
            "empty input must be rejected"
        );
        assert!(
            decode_key_announcement(&[1, 0]).is_none(),
            "declared len with no body must be rejected"
        );
        // Valid header, but truncated pubkey.
        let mut truncated = encode_key_announcement("n", &[9u8; 32]);
        truncated.truncate(truncated.len() - 1);
        assert!(
            decode_key_announcement(&truncated).is_none(),
            "truncated pubkey must be rejected"
        );
    }

    // node_auth:anchor_parsing:start
    //   purpose: parse_node_keys is a security control's only input, so it must be
    //            strict: a malformed entry has to fail the whole list rather than be
    //            skipped, or an allow-list quietly becomes a shorter allow-list.
    //   input:  none (pure function)
    //   output: assertions on accepted and rejected specs
    //   sideEffects: none
    // node_auth:anchor_parsing:end
    #[test]
    fn anchor_parsing() {
        let a = "a".repeat(64);
        let b = "b".repeat(64);

        let ok = parse_node_keys(&format!("node-a={a}, node-b={b}")).expect("valid spec");
        assert_eq!(ok.len(), 2);
        assert_eq!(ok["node-a"], [0xaa; 32]);
        assert_eq!(ok["node-b"], [0xbb; 32]);

        // Empty entries and stray whitespace are tolerated; nothing else is.
        assert_eq!(
            parse_node_keys(&format!("  node-a = {a} , ")).expect("tolerant").len(),
            1
        );
        assert!(parse_node_keys("").expect("empty spec is empty, not an error").is_empty());

        for bad in [
            format!("node-a{a}"),                 // no '='
            format!("node-a={}", "a".repeat(63)), // too short
            format!("node-a={}", "a".repeat(65)), // too long
            format!("node-a={}", "z".repeat(64)), // not hex
            format!("=@{a}"),                     // empty node_id
            format!("node-a={a},node-a={b}"),     // duplicate node_id
        ] {
            assert!(
                parse_node_keys(&bad).is_err(),
                "must reject the whole list, got Ok for {bad:?}"
            );
        }
    }

    // node_auth:anchored_store_is_closed:start
    //   purpose: An anchored store must refuse node_ids it was not given. That refusal
    //            is the entire point: the announcement channel is unauthenticated, so
    //            under TOFU whoever claims a node_id first owns it, and a claim is
    //            indistinguishable from the real thing.
    //   input:  none
    //   output: pinned nodes verify, unknown nodes are refused, pinned keys cannot be
    //           replaced
    //   sideEffects: none
    // node_auth:anchored_store_is_closed:end
    #[test]
    fn anchored_store_is_closed() {
        let signer = NodeSigner::generate("node-a".to_string());
        let intruder = NodeSigner::generate("node-x".to_string());

        let mut pinned = HashMap::new();
        pinned.insert("node-a".to_string(), signer.verifying_key_bytes());
        let store = NodeKeyStore::anchored(pinned);
        assert!(store.is_anchored());

        assert!(
            store.insert("node-a", signer.verifying_key_bytes()),
            "re-announcing a pinned node with its pinned key is fine"
        );
        assert!(
            !store.insert("node-x", intruder.verifying_key_bytes()),
            "a node that is not on the list must not be learned"
        );
        assert!(
            !store.insert("node-a", intruder.verifying_key_bytes()),
            "and a pinned key must not be replaced by an announcement"
        );

        // The refusal has teeth: an unpinned node's signature does not verify.
        let msg = b"hello";
        assert!(store.verify("node-a", msg, &signer.sign(msg)));
        assert!(!store.verify("node-x", msg, &intruder.sign(msg)));

        // Whereas a TOFU store learns it, which is exactly the difference.
        let tofu = NodeKeyStore::new();
        assert!(!tofu.is_anchored());
        assert!(tofu.insert("node-x", intruder.verifying_key_bytes()));
        assert!(tofu.verify("node-x", msg, &intruder.sign(msg)));
    }

    // make_temp_dir:start
    //   purpose: Unique per-test temp dir under std::env::temp_dir() (pid + a
    //            per-test counter), same pattern as persist_test — no `tempfile`
    //            dependency. Caller removes it at the end of the test.
    //   input:  name — test-specific suffix
    //   output: PathBuf (created, mode implied by umask)
    //   sideEffects: creates the directory
    // make_temp_dir:end
    fn make_temp_dir(name: &str) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU32, Ordering};
        static SEQ: AtomicU32 = AtomicU32::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "matrix_hs_node_auth_{}_{name}_{n}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    // signed_announce_first_seen_trusted:start
    //   purpose: A valid self-signed announcement for an unknown node_id is
    //            learned; the identical re-announcement is an idempotent Known;
    //            signatures from that key then verify.
    //   input:  none
    //   output: assertions on AnnOutcome and verify()
    //   sideEffects: none
    // signed_announce_first_seen_trusted:end
    #[test]
    fn signed_announce_first_seen_trusted() {
        let signer = NodeSigner::from_seed([11u8; 32], "node-sa".to_string());
        let store = NodeKeyStore::new();
        let blob = signer.signed_announcement("node-sa");
        assert_eq!(store.apply_announcement(&blob), AnnOutcome::Learned);
        assert_eq!(store.apply_announcement(&blob), AnnOutcome::Known);
        let msg = b"payload";
        assert!(store.verify("node-sa", msg, &signer.sign(msg)));
    }

    // announce_forged_key_rejected:start
    //   purpose: FORGED announce — someone else's key claimed under an id we
    //            already trust, with a perfectly valid self-signature (the
    //            attacker holds that key's secret). The store holds k1, so k2
    //            arrives without a rotation sig by k1: refused, store unchanged,
    //            the attacker's PDUs do not verify.
    //   input:  none
    //   output: AnnOutcome::Refused("rotation-refused"); old key keeps working
    //   sideEffects: none
    // announce_forged_key_rejected:end
    #[test]
    fn announce_forged_key_rejected() {
        let real = NodeSigner::from_seed([12u8; 32], "node-fg".to_string());
        let attacker = NodeSigner::from_seed([13u8; 32], "irrelevant".to_string());
        let store = NodeKeyStore::new();
        assert_eq!(store.apply_announcement(&real.signed_announcement("node-fg")), AnnOutcome::Learned);

        let forged = attacker.signed_announcement("node-fg");
        assert_eq!(
            store.apply_announcement(&forged),
            AnnOutcome::Refused("rotation-refused"),
            "a valid self-sig is not authority to REPLACE a trusted key"
        );
        let msg = b"x";
        assert!(store.verify("node-fg", msg, &real.sign(msg)));
        assert!(!store.verify("node-fg", msg, &attacker.sign(msg)));
    }

    // rotate_signed_by_old_key_accepted:start
    //   purpose: Rotation is accepted exactly when the key the peers currently
    //            trust signs the new one over the same core; after Rotated the
    //            new key works and a replay of the old key's plain announcement
    //            is now a refused downgrade attempt.
    //   input:  none
    //   output: AnnOutcome::Rotated; new-key verify true
    //   sideEffects: none
    // rotate_signed_by_old_key_accepted:end
    #[test]
    fn rotate_signed_by_old_key_accepted() {
        let old = NodeSigner::from_seed([14u8; 32], "node-rt".to_string());
        let new = NodeSigner::from_seed([15u8; 32], "node-rt".to_string());
        let store = NodeKeyStore::new();
        assert_eq!(store.apply_announcement(&old.signed_announcement("node-rt")), AnnOutcome::Learned);
        assert_eq!(
            store.apply_announcement(&rotation_announcement(&old, &new, "node-rt")),
            AnnOutcome::Rotated
        );
        let msg = b"after-rotation";
        assert!(store.verify("node-rt", msg, &new.sign(msg)));
        assert_eq!(
            store.apply_announcement(&old.signed_announcement("node-rt")),
            AnnOutcome::Refused("rotation-refused"),
            "after rotation the old key's plain announce is a downgrade attempt"
        );
    }

    // rotate_without_old_key_sig_rejected:start
    //   purpose: A rotation frame whose old-side signature was made by a key
    //            OTHER than the stored one (or is missing) is refused: only the
    //            key the peers actually trust can authorize its replacement.
    //   input:  none
    //   output: AnnOutcome::Refused("rotation-refused") both attempts; store keeps k1
    //   sideEffects: none
    // rotate_without_old_key_sig_rejected:end
    #[test]
    fn rotate_without_old_key_sig_rejected() {
        let real = NodeSigner::from_seed([16u8; 32], "node-rn".to_string());
        let unrelated = NodeSigner::from_seed([17u8; 32], "node-rn-old".to_string());
        let new = NodeSigner::from_seed([18u8; 32], "node-rn".to_string());
        let store = NodeKeyStore::new();
        assert_eq!(store.apply_announcement(&real.signed_announcement("node-rn")), AnnOutcome::Learned);
        assert_eq!(
            store.apply_announcement(&rotation_announcement(&unrelated, &new, "node-rn")),
            AnnOutcome::Refused("rotation-refused"),
            "rotation must be signed by the STORED key, not just any old-looking one"
        );
        assert_eq!(
            store.apply_announcement(&new.signed_announcement("node-rn")),
            AnnOutcome::Refused("rotation-refused"),
            "a missing rotation block is not a rotation"
        );
        assert_eq!(store.snapshot()["node-rn"], real.verifying_key_bytes());
    }

    // rotate_survives_node_restart:start
    //   purpose: The 1226 store is persistent — a rotation must survive a node
    //            RESTART, not only a live process: after rotate_on_disk replaces
    //            the key file, a fresh load_or_generate (restart) comes up with
    //            the NEW key read from disk, and the rotation frame built before
    //            the restart is still accepted by a peer (it is just bytes; the
    //            old key's signature, not the process, is the authority).
    //   input:  none (temp dir under std::env::temp_dir)
    //   output: reloaded pubkey != old pubkey; rotation blob accepted post-restart
    //   sideEffects: creates and removes a temp dir
    // rotate_survives_node_restart:end
    #[test]
    fn rotate_survives_node_restart() {
        let dir = make_temp_dir("rotate-restart");
        let node_id = "node-rr";
        let s1 = NodeSigner::load_or_generate(&dir, node_id.to_string()).expect("first boot");
        let store = NodeKeyStore::new(); // "the peer"
        assert_eq!(store.apply_announcement(&s1.signed_announcement(node_id)), AnnOutcome::Learned);

        // Operator rotates the key on disk and rebuilds the frame...
        let (old, new) = NodeSigner::rotate_on_disk(&dir, node_id.to_string()).expect("rotate");
        assert_eq!(old.verifying_key_bytes(), s1.verifying_key_bytes());
        let rotation_blob = rotation_announcement(&old, &new, node_id);
        drop(s1);
        drop(new);

        // ...then the node RESTARTS: the new key must come from disk.
        let reloaded = NodeSigner::load_or_generate(&dir, node_id.to_string())
            .expect("restart must load the rotated key, not regenerate");
        assert_ne!(
            reloaded.verifying_key_bytes(),
            old.verifying_key_bytes(),
            "restart without reading the rotated key file would defeat the whole store"
        );
        assert_eq!(
            store.apply_announcement(&rotation_blob),
            AnnOutcome::Rotated,
            "the pre-restart rotation frame is still valid afterwards"
        );
        let msg = b"post-restart";
        assert!(store.verify(node_id, msg, &reloaded.sign(msg)));

        let _ = fs::remove_dir_all(&dir);
    }

    // revoked_key_rejected_even_with_valid_sig:start
    //   purpose: Revocation has teeth: after the key signs its own retirement,
    //            re-announcing it verifies (the self-sig is still mathematically
    //            valid — the secret is unchanged) yet the store refuses, and
    //            signatures made by it stop verifying.
    //   input:  none
    //   output: AnnOutcome::Revoked then Refused("revoked-key"); verify false
    //   sideEffects: none
    // revoked_key_rejected_even_with_valid_sig:end
    #[test]
    fn revoked_key_rejected_even_with_valid_sig() {
        let signer = NodeSigner::from_seed([19u8; 32], "node-rv".to_string());
        let store = NodeKeyStore::new();
        assert_eq!(store.apply_announcement(&signer.signed_announcement("node-rv")), AnnOutcome::Learned);
        assert!(store.key_is_revoked("node-rv", &signer.verifying_key_bytes()) == false);
        assert_eq!(
            store.apply_announcement(&signer.signed_revocation("node-rv")),
            AnnOutcome::Revoked
        );
        assert!(store.key_is_revoked("node-rv", &signer.verifying_key_bytes()));
        assert_eq!(
            store.apply_announcement(&signer.signed_announcement("node-rv")),
            AnnOutcome::Refused("revoked-key"),
            "a revoked key must be refused even with a correct signature"
        );
        let msg = b"stolen-seed-replay";
        assert!(
            !store.verify("node-rv", msg, &signer.sign(msg)),
            "revoked keys must not verify either"
        );
    }

    // revocation_before_first_learn_blocks_relearn:start
    //   purpose: A revocation for a key never seen is recorded anyway (the
    //            signature is the authority), and it then gates the whole node_id:
    //            the revoked key is refused, and a fresh key for the same id is
    //            not silently re-learned over the unauthenticated first-use
    //            channel — recovery is out-of-band re-anchoring.
    //   input:  none
    //   output: Refused("revoked-key") / Refused("node-revoked")
    //   sideEffects: none
    // revocation_before_first_learn_blocks_relearn:end
    #[test]
    fn revocation_before_first_learn_blocks_relearn() {
        let dead = NodeSigner::from_seed([20u8; 32], "node-dx".to_string());
        let fresh = NodeSigner::from_seed([21u8; 32], "node-dx".to_string());
        let store = NodeKeyStore::new();
        assert_eq!(
            store.apply_announcement(&dead.signed_revocation("node-dx")),
            AnnOutcome::Revoked
        );
        assert_eq!(
            store.apply_announcement(&dead.signed_announcement("node-dx")),
            AnnOutcome::Refused("revoked-key")
        );
        assert_eq!(
            store.apply_announcement(&fresh.signed_announcement("node-dx")),
            AnnOutcome::Refused("node-revoked")
        );
        // The anchored escape hatch still works: pinning is out-of-band authority.
        let mut pinned = HashMap::new();
        pinned.insert("node-dx".to_string(), fresh.verifying_key_bytes());
        let anchored = NodeKeyStore::anchored(pinned);
        let msg = b"re-anchored";
        assert!(anchored.verify("node-dx", msg, &fresh.sign(msg)));
    }

    // revoke_bad_selfsig_rejected:start
    //   purpose: Only the key itself can revoke it: a revocation frame signed by
    //            someone else's key over the same core is refused, and nothing is
    //            marked revoked.
    //   input:  none
    //   output: Refused("bad-selfsig"); key remains trusted
    //   sideEffects: none
    // revoke_bad_selfsig_rejected:end
    #[test]
    fn revoke_bad_selfsig_rejected() {
        let real = NodeSigner::from_seed([22u8; 32], "node-bs".to_string());
        let attacker = NodeSigner::from_seed([23u8; 32], "node-bs".to_string());
        let store = NodeKeyStore::new();
        assert_eq!(store.apply_announcement(&real.signed_announcement("node-bs")), AnnOutcome::Learned);
        let pubkey = real.verifying_key_bytes();
        let core = announcement_core_bytes("node-bs", &pubkey, ANN_KIND_REVOKE);
        let forged = encode_announcement_frame(&AnnFrame {
            kind: ANN_KIND_REVOKE,
            node_id: "node-bs".to_string(),
            pubkey,
            sig: {
                let mut s = [0u8; 64];
                s.copy_from_slice(&attacker.sign(&core));
                s
            },
            rotation: None,
        });
        assert_eq!(
            store.apply_announcement(&forged),
            AnnOutcome::Refused("bad-selfsig"),
            "revocation authority is the key's own signature only"
        );
        assert!(!store.key_is_revoked("node-bs", &pubkey));
        let msg = b"still-alive";
        assert!(store.verify("node-bs", msg, &real.sign(msg)));
    }

    // v1_unsigned_announcement_refused:start
    //   purpose: The unauthenticated v1 blob must not be accepted anymore: an
    //            unsigned announcement is refused as malformed (no magic), so a
    //            downgrade attack on the announce channel is a no-op.
    //   input:  none
    //   output: Refused("malformed")
    //   sideEffects: none
    // v1_unsigned_announcement_refused:end
    #[test]
    fn v1_unsigned_announcement_refused() {
        let store = NodeKeyStore::new();
        let v1 = encode_key_announcement("node-v1", &[24u8; 32]);
        assert_eq!(store.apply_announcement(&v1), AnnOutcome::Refused("malformed"));
    }

    // announcement_frame_roundtrip:start
    //   purpose: encode_announcement_frame / decode_announcement_frame preserve
    //            every field, including the rotation block, and reject any
    //            length deviation or unknown kind.
    //   input:  none
    //   output: decoded fields equal; None on truncated / wrong magic
    //   sideEffects: none
    // announcement_frame_roundtrip:end
    #[test]
    fn announcement_frame_roundtrip() {
        let old = NodeSigner::from_seed([25u8; 32], "node-fr".to_string());
        let new = NodeSigner::from_seed([26u8; 32], "node-fr".to_string());
        let rot = rotation_announcement(&old, &new, "node-fr");
        let f = decode_announcement_frame(&rot).expect("valid rotation frame decodes");
        assert_eq!(f.kind, ANN_KIND_ANNOUNCE);
        assert_eq!(f.node_id, "node-fr");
        assert_eq!(f.pubkey, new.verifying_key_bytes());
        let (opk, _) = f.rotation.expect("rotation block present");
        assert_eq!(opk, old.verifying_key_bytes());
        assert_eq!(encode_announcement_frame(&f), rot, "encode is the exact inverse");

        let mut truncated = rot.clone();
        truncated.truncate(truncated.len() - 1);
        assert!(decode_announcement_frame(&truncated).is_none());
        assert!(decode_announcement_frame(&encode_key_announcement("n", &[1u8; 32])).is_none());
    }
}
