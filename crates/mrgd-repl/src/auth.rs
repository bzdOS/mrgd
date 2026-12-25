// START_AI_HEADER
// MODULE: matrix-hs/src/auth.rs
// PURPOSE: Coordination-free token signing and password hashing for matrix-hs.
//
//          Password hashing: Argon2id via the `argon2` crate (PHC string format).
//            hash_password(password) → "$argon2id$..." string stored in UserRecord.
//            verify_password(hash, password) → bool.
//
//          Signed access tokens (HMAC-SHA256):
//            Format: mxt_<base64url(payload)>.<base64url(hmac_sha256(payload))>
//            Payload: "<user_id>|<device_id>|<nonce>" (plain UTF-8, no length prefix).
//            Secret: MATRIX_HS_TOKEN_SECRET env var; if unset, generate a random
//                    32-byte ephemeral secret at first use and emit a LOUD stderr warning.
//                    Any node sharing the same secret can verify any other node's tokens —
//                    coordination-free: no shared store, only shared secret.
//
//            sign_token(secret, user_id, device_id)   → "mxt_<b64u>.<b64u>" string
//            verify_token(secret, token)               → Option<String> (user_id on success)
//
//          Secret lifecycle:
//            TokenSecret::global() returns the process-local secret.
//            Caller passes it explicitly (no hidden global state in hot-path functions).
//
// DEPENDENCIES: argon2, hmac, sha2, rand, base64
// PUBLIC_API: hash_password, verify_password, hash_password_off, verify_password_off,
//             unusable_password_hash_off, sign_token, verify_token, TokenSecret
// END_AI_HEADER

use argon2::{
    password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString},
    Argon2,
};
use axum::http::HeaderMap;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use hmac::{Hmac, Mac};
use rand::{rngs::OsRng, RngCore};
use sha2::Sha256;
use std::sync::OnceLock;

use crate::{error::HsError, state::AppState};

// ── Argon2 password hashing ────────────────────────────────────────────────────

// hash_password:start
//   purpose: Hash a plaintext password with Argon2id and return the PHC string.
//            Uses default Argon2id params (suitable for interactive logins).
//            The output is self-contained: it embeds the salt, so only the hash
//            string is stored; no separate salt field is needed.
//   input:  password — plaintext string from the registration request
//   output: Ok(String) — "$argon2id$..." PHC hash string;
//           Err(String) — error message (salt or hash failure, both very rare)
//   sideEffects: reads from OsRng for the random salt
// hash_password:end
pub fn hash_password(password: &str) -> Result<String, String> {
    let salt = SaltString::generate(&mut OsRng);
    let argon2 = Argon2::default();
    argon2
        .hash_password(password.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| format!("argon2 hash: {e}"))
}

// verify_password:start
//   purpose: Verify a plaintext password against an Argon2 PHC hash string.
//            Constant-time comparison is guaranteed by the argon2 crate.
//   input:  hash — PHC string (stored in UserRecord.password_hash);
//           password — plaintext string from the login request
//   output: bool — true if password matches hash
//   sideEffects: none (pure computation)
// verify_password:end
pub fn verify_password(hash: &str, password: &str) -> bool {
    let parsed = match PasswordHash::new(hash) {
        Ok(h) => h,
        Err(_) => return false,
    };
    Argon2::default()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

// ── HMAC-SHA256 access tokens ─────────────────────────────────────────────────

type HmacSha256 = Hmac<Sha256>;

// CONTRACT: A device id a client may name: 1 to 255 bytes, no '|' (the field
// separator of a token payload) and no control characters.
pub fn is_valid_device_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 255 && !id.chars().any(|c| c == '|' || c.is_control())
}

// sign_token:start
//   purpose: Mint a signed access token for (user_id, device_id, epoch).
//            Format: "mxt_<base64url(payload)>.<base64url(hmac_sha256(secret, payload))>"
//            Payload: "<user_id>|<device_id>|<epoch>|<nonce>" where nonce is 8 random bytes (hex).
//            The epoch field enables token revocation (Phase 2 internal-task): increment on logout_devices,
//            password change, or admin session-kill. Tokens include the epoch at mint time;
//            verify_token rejects any token whose epoch < current record.epoch.
//            The nonce prevents precomputed-MAC attacks and makes tokens unpredictable
//            even for a known (user_id, device_id) pair.
//            Any node holding the same secret can verify tokens minted by any other node
//            — coordination-free, no shared store.
//   input:  secret — shared HMAC key (bytes);
//           user_id — full Matrix user_id ("@alice:localhost");
//           device_id — device identifier ("DEVICE1");
//           epoch — current user's revocation epoch
//   output: String — "mxt_<b64url_payload>.<b64url_mac>"
//   sideEffects: reads 8 bytes from OsRng for the nonce
// sign_token:end
pub fn sign_token(secret: &[u8], user_id: &str, device_id: &str, epoch: u32) -> String {
    let mut nonce_bytes = [0u8; 8];
    OsRng.fill_bytes(&mut nonce_bytes);
    let nonce_hex = hex_encode(&nonce_bytes);

    let payload = format!("{user_id}|{device_id}|{epoch}|{nonce_hex}");
    let payload_b64 = URL_SAFE_NO_PAD.encode(payload.as_bytes());

    let mac = compute_mac(secret, payload_b64.as_bytes());
    let mac_b64 = URL_SAFE_NO_PAD.encode(mac);

    format!("mxt_{payload_b64}.{mac_b64}")
}

// verify_token:start
//   purpose: Verify a signed access token and extract the user_id and epoch.
//            Parses "mxt_<b64url_payload>.<b64url_mac>"; recomputes the HMAC over
//            the raw payload bytes (the base64url string, not the decoded payload) and
//            compares constant-time.  Extracts user_id and epoch from the decoded payload.
//            Does NOT check the epoch against current record (that's the caller's job —
//            see extract_caller which checks epoch >= record.epoch for revocation).
//   input:  secret — shared HMAC key (bytes);
//           token — "mxt_<b64url_payload>.<b64url_mac>" string
//   output: Some((user_id, epoch)) on valid token; None on any parse/MAC/format failure
//   sideEffects: none (pure computation after OsRng in sign)
// verify_token:end
pub fn verify_token(secret: &[u8], token: &str) -> Option<(String, String, u32)> {
    // Strip "mxt_" prefix
    let rest = token.strip_prefix("mxt_")?;

    // Split at the last '.' to get payload_b64 and mac_b64.
    let dot_pos = rest.rfind('.')?;
    let payload_b64 = &rest[..dot_pos];
    let mac_b64 = &rest[dot_pos + 1..];

    // Verify MAC over payload_b64 bytes (the base64url string itself).
    let expected_mac = compute_mac(secret, payload_b64.as_bytes());
    let provided_mac = URL_SAFE_NO_PAD.decode(mac_b64).ok()?;
    if !constant_time_eq(&expected_mac, &provided_mac) {
        return None;
    }

    // Decode payload and extract user_id, device_id and epoch.
    let payload_bytes = URL_SAFE_NO_PAD.decode(payload_b64).ok()?;
    let payload = std::str::from_utf8(&payload_bytes).ok()?;
    // Format: "user_id|device_id|epoch|nonce"
    let mut parts = payload.split('|');
    let user_id = parts.next()?;
    let device_id = parts.next().unwrap_or("");
    let epoch_str = parts.next()?;
    let epoch: u32 = epoch_str.parse().ok()?;
    // Exactly the nonce is left: a payload has four fields.
    parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    Some((user_id.to_string(), device_id.to_string(), epoch))
}

// authenticate:start
//   purpose: Canonical authentication for all mandatory-auth routes. Splits the
//            three failure modes the old code collapsed into one:
//              - no Authorization header / not Bearer / empty credential → M_MISSING_TOKEN
//              - Bearer present but MAC invalid / token revoked (epoch < record.epoch) → M_UNKNOWN_TOKEN
//              - otherwise Ok((user_id, device_id))
//   input:  headers — HeaderMap; state — &AppState
//   output: Result<(String, String), HsError> — (user_id, device_id) on success
//   sideEffects: best-effort upsert of the device last-seen cache (state.device_seen); auth decision unchanged
// authenticate:end
pub fn authenticate(headers: &HeaderMap, state: &AppState) -> Result<(String, String), HsError> {
    let token = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .filter(|s| !s.is_empty())
        .ok_or_else(|| HsError::MissingToken("missing access token".to_string()))?;

    let (user_id, _token_device, token_epoch) = verify_token(&state.token_secret, token)
        .ok_or_else(|| HsError::UnknownToken("invalid or revoked token".to_string()))?;

    let localpart = user_id
        .strip_prefix('@')
        .and_then(|s| s.split(':').next())
        .unwrap_or(&user_id);

    // A deactivated account has no record left, and a missing record is not
    // checked below, so its tokens are refused here.
    if state.is_deactivated(localpart) {
        return Err(HsError::UnknownToken("invalid or revoked token".to_string()));
    }

    // Check token epoch for revocation if user is registered locally.
    // (Federation-compatible: remote/unregistered users have no epoch to check —
    // a remote operator's logout won't affect this server's locally-minted tokens anyway).
    let users = state
        .users
        .lock()
        .map_err(|e| HsError::Internal(e.to_string()))?;
    if let Some(record) = users.get(localpart) {
        // Local user: epoch must be valid (not revoked).
        if token_epoch < record.epoch
            && record.kept_token.as_deref() != Some(token_fingerprint(token).as_str())
        {
            return Err(HsError::UnknownToken("invalid or revoked token".to_string()));
        }
    }

    // The device_id comes FROM THE TOKEN, not the user record. The token is
    // HMAC-signed over "user_id|device_id|epoch|nonce", so a presented device
    // cannot be forged without the secret — and this is what makes the agent
    // socket's workers-as-devices real (m.login.application_service mints a
    // session per device; the record's own device_id is just registration
    // default). The record is consulted only for the epoch check above.
    // Fallbacks cover pre-record tokens with an empty device field.
    let device_id = if _token_device.is_empty() {
        users
            .get(localpart)
            .map(|r| r.device_id.clone())
            .unwrap_or_else(|| "DEVICE1".to_string())
    } else {
        _token_device
    };
    drop(users);

    // Revoked (deleted) devices cannot keep using their access token even though
    // the HMAC itself is still valid.
    if state.device_revoked(&user_id, &device_id) {
        return Err(HsError::UnknownToken("device has been deleted".to_string()));
    }

    state.note_device_in_use(&user_id, &device_id);
    state.touch_device_seen(&user_id, &device_id);

    Ok((user_id, device_id))
}

// token_fingerprint:start
//   purpose: Name a token without keeping it: hex SHA-256 of its text.
//   output: 64 hex characters
//   sideEffects: none
// token_fingerprint:end
pub fn token_fingerprint(token: &str) -> String {
    use sha2::Digest as _;
    Sha256::digest(token.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

// extract_caller:start
//   purpose: Derive the authenticated (user_id, device_id) pair from a request's
//            Authorization header. Thin wrapper over authenticate — preserves the
//            optional-auth call sites that treat a missing/invalid token as "no
//            known caller" rather than an error.
//   input:  headers — HeaderMap; state — &AppState
//   output: Option<(String, String)> — (user_id, device_id), or None if unauthenticated
//                                       or token epoch is revoked
//   sideEffects: none (read-only access to AppState.users)
// extract_caller:end
pub fn extract_caller(headers: &HeaderMap, state: &AppState) -> Option<(String, String)> {
    authenticate(headers, state).ok()
}

// ── Internal helpers ──────────────────────────────────────────────────────────

// compute_mac:start
//   purpose: Compute HMAC-SHA256(key, msg) and return the raw 32-byte digest.
//   input:  key — HMAC key bytes; msg — message bytes
//   output: Vec<u8> — 32-byte MAC
//   sideEffects: none
// compute_mac:end
fn compute_mac(key: &[u8], msg: &[u8]) -> Vec<u8> {
    // HMAC::new_from_slice only fails on zero-length key; our secret is always ≥32 bytes.
    let mut mac = HmacSha256::new_from_slice(key).unwrap_or_else(|_| {
        // Fallback: use a fixed dummy key so we produce a valid (but wrong) MAC.
        // This path is unreachable in practice since TokenSecret::global() always
        // returns a ≥32-byte secret.
        HmacSha256::new_from_slice(b"fallback-hmac-key-32-bytes-xxxx").expect("fixed key")
    });
    mac.update(msg);
    mac.finalize().into_bytes().to_vec()
}

// constant_time_eq:start
//   purpose: Compare two byte slices in constant time to prevent timing attacks.
//            Returns true iff a == b in every byte AND they have the same length.
//   input:  a, b — byte slices
//   output: bool
//   sideEffects: none
// constant_time_eq:end
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter()
        .zip(b.iter())
        .fold(0u8, |acc, (x, y)| acc | (x ^ y))
        == 0
}

// hex_encode:start
//   purpose: Encode a byte slice as lowercase hexadecimal string.
//   input:  bytes — byte slice
//   output: String of hex characters
//   sideEffects: none
// hex_encode:end
fn hex_encode(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

// ── Process-local token secret ────────────────────────────────────────────────

// TokenSecret:start
//   purpose: Hold the HMAC signing key used for access tokens.
//            Reads MATRIX_HS_TOKEN_SECRET env var (hex or raw bytes accepted).
//            If unset, generates 32 cryptographically random bytes at first use
//            and emits a LOUD stderr warning: tokens won't survive process restart
//            and won't validate cross-node (dev-only, non-production behaviour).
//   input:  (none — accessed via TokenSecret::global())
//   output: &'static [u8] secret bytes via TokenSecret::global().bytes()
//   sideEffects: reads env var; may generate random bytes; may write to stderr
// TokenSecret:end
pub struct TokenSecret {
    bytes: Vec<u8>,
}

impl TokenSecret {
    // TokenSecret::global:start
    //   purpose: Return the process-singleton TokenSecret, initialising it on first call.
    //   input:  none
    //   output: &'static TokenSecret
    //   sideEffects: reads env; generates random key if env absent; may emit stderr warning
    // TokenSecret::global:end
    pub fn global() -> &'static TokenSecret {
        static INSTANCE: OnceLock<TokenSecret> = OnceLock::new();
        INSTANCE.get_or_init(|| {
            let bytes = match std::env::var("MATRIX_HS_TOKEN_SECRET") {
                Ok(s) if !s.is_empty() => s.into_bytes(),
                _ => {
                    // Dev-only: random ephemeral secret.
                    let mut key = vec![0u8; 32];
                    OsRng.fill_bytes(&mut key);
                    eprintln!(
                        "WARNING: MATRIX_HS_TOKEN_SECRET not set — \
                         using ephemeral random key. \
                         Tokens will NOT survive restart and will NOT validate \
                         cross-node. Set MATRIX_HS_TOKEN_SECRET for production."
                    );
                    key
                }
            };
            TokenSecret { bytes }
        })
    }

    // TokenSecret::bytes:start
    //   purpose: Return the raw HMAC key bytes.
    //   input:  none
    //   output: &[u8]
    //   sideEffects: none
    // TokenSecret::bytes:end
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

// ── Unit tests ────────────────────────────────────────────────────────────────

// bearer_token:start
//   purpose: Extract the raw Bearer credential from an Authorization header,
//            WITHOUT interpreting it as a user token. The agent-socket flows
//            (register/login m.login.application_service) authenticate with an
//            appservice token that is not an mxt_ token, so extract_caller
//            cannot be used there. Reads the header only — AS credentials in
//            query strings are deliberately NOT supported (they end up in
//            access logs).
//   input:  headers — the request's HeaderMap
//   output: Some(credential) for "Bearer <cred>", else None
//   sideEffects: none
// bearer_token:end
pub fn bearer_token(headers: &axum::http::HeaderMap) -> Option<String> {
    let v = headers.get(axum::http::header::AUTHORIZATION)?.to_str().ok()?;
    let cred = v.strip_prefix("Bearer ")?;
    if cred.is_empty() {
        None
    } else {
        Some(cred.to_string())
    }
}

// unusable_password_hash:start
//   purpose: A password hash no client can ever present a preimage for — used
//            for appservice-registered accounts, whose only authentication is
//            the AS token. Random 32 bytes, hashed with Argon2id like any
//            password; the plaintext is discarded on return.
//   input:  none (OsRng)
//   output: PHC hash string, or "?" on the (unreachable) Argon2 failure path —
//           a literal that is itself not a valid hash, so the record stays
//           un-loginable even in that corner
//   sideEffects: reads OsRng
// unusable_password_hash:end
pub fn unusable_password_hash() -> String {
    let mut b = [0u8; 32];
    OsRng.fill_bytes(&mut b);
    let plaintext: String = b.iter().map(|x| format!("{x:02x}")).collect();
    hash_password(&plaintext).unwrap_or_else(|_| "?".to_string())
}

// off_workers:start
//   purpose: Run one Argon2 computation where it does not stop the server. It
//            takes a core and 19 MiB for tens of milliseconds, far longer on
//            a loaded or slow machine: on an async worker it holds up every
//            request that worker carries. No more run at once than there are
//            cores to spare, so a burst of logins leaves the workers a core and
//            bounds the memory.
//   input:  work — the computation
//   output: its result
//   sideEffects: waits for a turn, then runs on a blocking thread; the turn
//            goes back when the computation ends, also if the caller left
// off_workers:end
async fn off_workers<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    static TURNS: std::sync::OnceLock<std::sync::Arc<tokio::sync::Semaphore>> =
        std::sync::OnceLock::new();
    let turns = TURNS.get_or_init(|| {
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        std::sync::Arc::new(tokio::sync::Semaphore::new(cores.saturating_sub(1).max(1)))
    });
    let turn = turns.clone().acquire_owned().await.expect("the semaphore is never closed");
    let done = tokio::task::spawn_blocking(move || {
        let _turn = turn;
        work()
    });
    match done.await {
        Ok(out) => out,
        Err(e) => std::panic::resume_unwind(e.into_panic()),
    }
}

// CONTRACT: hash_password for a request handler.
pub async fn hash_password_off(password: &str) -> Result<String, String> {
    let password = password.to_string();
    off_workers(move || hash_password(&password)).await
}

// CONTRACT: verify_password for a request handler. Never call it, or wait for
// it, with a state lock held.
pub async fn verify_password_off(hash: &str, password: &str) -> bool {
    let (hash, password) = (hash.to_string(), password.to_string());
    off_workers(move || verify_password(&hash, &password)).await
}

// CONTRACT: unusable_password_hash for a request handler.
pub async fn unusable_password_hash_off() -> String {
    off_workers(unusable_password_hash).await
}

// random_device_suffix:start
//   purpose: Short random hex for generated device ids ("AS" + 6 hex), so two
//            workers that login without an explicit device_id still get
//            distinct devices (Case 2: workers ARE devices).
//   input:  none (OsRng)
//   output: 6-char lowercase hex string
//   sideEffects: reads OsRng
// random_device_suffix:end
pub fn random_device_suffix() -> String {
    let mut b = [0u8; 3];
    OsRng.fill_bytes(&mut b);
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_and_verify_roundtrip() {
        let hash = hash_password("hunter2").expect("hash");
        assert!(
            verify_password(&hash, "hunter2"),
            "correct password must verify"
        );
        assert!(
            !verify_password(&hash, "wrong"),
            "wrong password must not verify"
        );
    }

    #[test]
    fn token_sign_verify_roundtrip() {
        let secret = b"test-secret-key-at-least-32bytes";
        let token = sign_token(secret, "@alice:localhost", "DEVICE1", 0);
        assert!(token.starts_with("mxt_"), "token must have mxt_ prefix");

        let result = verify_token(secret, &token);
        assert_eq!(
            result.as_ref().map(|(uid, _, _)| uid.as_str()),
            Some("@alice:localhost"),
            "verify extracts user_id"
        );
        assert_eq!(
            result.as_ref().map(|(_, _, epoch)| epoch),
            Some(&0),
            "verify extracts epoch"
        );
    }

    #[test]
    fn token_wrong_secret_rejected() {
        let secret1 = b"secret-one-32bytes-xxxxxxxxxxx!";
        let secret2 = b"secret-two-32bytes-xxxxxxxxxxx!";
        let token = sign_token(secret1, "@alice:localhost", "DEVICE1", 5);
        assert!(
            verify_token(secret2, &token).is_none(),
            "token signed with secret1 must not verify under secret2"
        );
    }

    #[test]
    fn token_tampered_payload_rejected() {
        let secret = b"test-secret-key-at-least-32bytes";
        let token = sign_token(secret, "@alice:localhost", "DEVICE1", 3);
        // Tamper: replace the payload portion with garbage.
        let tampered = token.replacen("mxt_", "mxt_TAMPERED", 1);
        assert!(
            verify_token(secret, &tampered).is_none(),
            "tampered token must be rejected"
        );
    }

    #[test]
    fn token_with_extra_fields_rejected() {
        let secret = b"test-secret-key-at-least-32bytes";
        let token = sign_token(secret, "@alice:localhost", "D|7", 3);
        assert!(verify_token(secret, &token).is_none(), "five fields passed");
    }

    #[test]
    fn token_wrong_format_rejected() {
        let secret = b"test-secret-key-at-least-32bytes";
        assert!(
            verify_token(secret, "tok_alice").is_none(),
            "old tok_ format rejected"
        );
        assert!(verify_token(secret, "").is_none(), "empty string rejected");
        assert!(
            verify_token(secret, "mxt_noperiod").is_none(),
            "no period rejected"
        );
    }
}
