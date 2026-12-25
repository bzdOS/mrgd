// START_AI_HEADER
// MODULE: matrix-hs/src/apns_gateway.rs
// PURPOSE: APNs push gateway — the inbound counterpart of routes/push.rs. It
//          accepts the Matrix Push Gateway POST that dispatch_push sends to a
//          pusher's data.url:
//              POST /_matrix/push/v1/notify
//              { "notification": { event_id, room_id, type, sender, content,
//                                  counts, devices: [ { app_id, pushkey, … } ] } }
//          and forwards ONE APNs POST per device:
//              POST <MATRIX_HS_APNS_URL>/3/device/<pushkey>
//              authorization:  bearer <ES256 JWT>
//              apns-topic:     <MATRIX_HS_APNS_TOPIC>
//              apns-push-type: alert
//              apns-priority:  10
//
//          PRIVACY — the point of this module. The inbound notification carries
//          the message text (`content`) and the `sender`. Neither is declared in
//          the request types below, so serde drops both on arrival: they never
//          become a Rust value, never enter the APNs payload and never reach a
//          log line. APNs receives exactly:
//              { "aps": { "alert": { "title": "BareChat",
//                                    "body": "Новое сообщение" },
//                         "sound": "default", "mutable-content": 1 },
//                "room_id": <room_id>, "event_id": <event_id> }
//          — a fixed "new message" marker plus the two ids. The room NAME is
//          resolved on the device by the Notification Service Extension, not here.
//
//          LIFECYCLE — spawn() is a no-op unless MATRIX_HS_APNS_GATEWAY_LISTEN is
//          set, so the default binary is unchanged. LISTEN set but
//          MATRIX_HS_APNS_KEY_FILE / _KEY_ID / _TEAM_ID missing, or the .p8 not
//          readable / not a PKCS#8 P-256 key: one clear line on stderr and the
//          listener is NOT started (fail closed, no panic, no unwrap).
//          No real APNs call exists in this tree: the live .p8 arrives with the
//          Apple developer program, and the tests point MATRIX_HS_APNS_URL at a
//          local mock.
// DEPENDENCIES: axum, reqwest (feature http-client), p256 (ES256), serde_json, base64
// PUBLIC_API: spawn
// END_AI_HEADER

use mrgd_core::sync::Mutex;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use p256::ecdsa::signature::Signer;
use p256::ecdsa::{Signature, SigningKey};
use p256::pkcs8::DecodePrivateKey;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::state::AppState;

// Defaults for the two optional config values (MATRIX_HS_APNS_TOPIC /
// MATRIX_HS_APNS_URL); the topic must match the iOS app's push capability and
// the URL is Apple's production endpoint unless a test overrides it.
const TOPIC_DEFAULT: &str = "im.barechat.ios";
const APNS_URL_DEFAULT: &str = "https://api.push.apple.com";
// JWT lifetime and the refresh margin: the cached token is replaced this many
// seconds BEFORE it expires, so a request never carries a token in its last
// five minutes (APNs rejects expired tokens outright).
const JWT_TTL_SECS: i64 = 1800;
const JWT_REFRESH_MARGIN_SECS: i64 = 300;
// Per-request APNs timeout, matching routes/push.rs (5 s, direct dial, no proxy).
const APNS_TIMEOUT: Duration = Duration::from_secs(5);

// PushRequest / Notification / Device — the INBOUND shape only. Fields that the
// push gateway API also carries (`sender`, `content`, `type`, `counts`,
// per-device `data`) are deliberately absent: serde ignores unknown JSON fields,
// so the message text and the sender are never materialised here (module header
// PRIVACY).
#[derive(Deserialize)]
struct PushRequest {
    notification: Notification,
}

#[derive(Deserialize)]
struct Notification {
    event_id: String,
    room_id: String,
    devices: Vec<Device>,
}

#[derive(Deserialize)]
struct Device {
    app_id: String,
    pushkey: String,
}

// config:start
//   purpose: APNs gateway configuration, parsed ONCE at startup — the .p8 key
//            file is read and decoded here, never per push.
//   input:  from_env: MATRIX_HS_APNS_KEY_FILE (path to a PKCS#8 PEM .p8),
//           MATRIX_HS_APNS_KEY_ID (JWT "kid"), MATRIX_HS_APNS_TEAM_ID (JWT
//           "iss"), MATRIX_HS_APNS_TOPIC (default im.barechat.ios),
//           MATRIX_HS_APNS_URL (default https://api.push.apple.com);
//           from_key_file: the same values without the environment
//   output: Ok(config) or Err naming the missing/unreadable/bad item
//   sideEffects: reads one file from disk
// config:end
pub struct GatewayConfig {
    key: Arc<SigningKey>,
    key_id: String,
    team_id: String,
    topic: String,
    apns_url: String,
}

impl GatewayConfig {
    // from_env:start
    //   purpose: build the config from the environment; every missing required
    //            value becomes one named error line instead of a panic.
    //   input:  env (see config:start)
    //   output: Result<GatewayConfig, String>
    //   sideEffects: reads MATRIX_HS_APNS_KEY_FILE from disk
    // from_env:end
    pub(crate) fn from_env() -> Result<Self, String> {
        let key_file = required_env("MATRIX_HS_APNS_KEY_FILE")?;
        let key_id = required_env("MATRIX_HS_APNS_KEY_ID")?;
        let team_id = required_env("MATRIX_HS_APNS_TEAM_ID")?;
        let topic = optional_env("MATRIX_HS_APNS_TOPIC", TOPIC_DEFAULT);
        let apns_url = optional_env("MATRIX_HS_APNS_URL", APNS_URL_DEFAULT);
        Self::from_key_file(&key_file, key_id, team_id, topic, apns_url)
    }

    // from_key_file:start
    //   purpose: read and parse the .p8 (PKCS#8 PEM, P-256) once; the parsed key
    //            is kept as Arc<SigningKey> for the whole gateway lifetime.
    //   input:  path to the .p8, key id (kid), team id (iss), topic, APNs base URL
    //   output: Result<GatewayConfig, String>
    //   sideEffects: reads one file; no network, no env
    // from_key_file:end
    pub fn from_key_file(
        path: &str,
        key_id: String,
        team_id: String,
        topic: String,
        apns_url: String,
    ) -> Result<Self, String> {
        let pem = std::fs::read_to_string(path)
            .map_err(|e| format!("MATRIX_HS_APNS_KEY_FILE {path}: cannot read: {e}"))?;
        let secret = p256::SecretKey::from_pkcs8_pem(&pem).map_err(|e| {
            format!("MATRIX_HS_APNS_KEY_FILE {path}: not a PKCS#8 PEM P-256 private key: {e}")
        })?;
        Ok(Self {
            key: Arc::new(SigningKey::from(secret)),
            key_id,
            team_id,
            topic,
            apns_url,
        })
    }
}

// required_env:start
//   purpose: read a non-empty required env var as one named error, never a panic.
//   input:  variable name
//   output: Ok(trimmed value) or Err("<name> is not set …")
//   sideEffects: reads the environment
// required_env:end
fn required_env(name: &str) -> Result<String, String> {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .ok_or_else(|| {
            format!("{name} is not set (required while MATRIX_HS_APNS_GATEWAY_LISTEN is set)")
        })
}

// optional_env:start
//   purpose: read an optional env var, falling back to a documented default.
//   input:  variable name, default value
//   output: trimmed non-empty value, else the default
//   sideEffects: reads the environment
// optional_env:end
fn optional_env(name: &str, default: &str) -> String {
    std::env::var(name)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

// Gateway — everything one running gateway holds: the parsed key config, the
// shared reqwest client (5 s timeout, no proxy — same as routes/push.rs) and the
// JWT cache (a token is reused until JWT_TTL_SECS - JWT_REFRESH_MARGIN_SECS).
pub struct Gateway {
    cfg: GatewayConfig,
    client: reqwest::Client,
    jwt: Mutex<JwtCache>,
}

struct JwtCache {
    token: String,
    usable_until: i64,
}

impl Gateway {
    // gateway_new:start
    //   purpose: build the runtime half of the gateway (HTTP client + empty JWT
    //            cache) around an already-parsed config.
    //   input:  GatewayConfig
    //   output: Result<Gateway, String> — a client build failure is an error, not
    //           a panic
    //   sideEffects: none (no I/O)
    // gateway_new:end
    pub fn new(cfg: GatewayConfig) -> Result<Self, String> {
        let client = reqwest::Client::builder()
            .timeout(APNS_TIMEOUT)
            .no_proxy()
            .build()
            .map_err(|e| format!("reqwest client build failed: {e}"))?;
        Ok(Self {
            cfg,
            client,
            jwt: Mutex::new(JwtCache {
                token: String::new(),
                usable_until: 0,
            }),
        })
    }

    // jwt:start
    //   purpose: the bearer token for one APNs call — cached until
    //            exp - 5 min, minted only when absent or close to expiry.
    //   input:  none (reads self.cfg / self.jwt)
    //   output: Ok(token) or Err(500) if signing itself failed (logged)
    //   sideEffects: may mint and cache one JWT; takes the cache lock
    // jwt:end
    fn jwt(&self) -> Result<String, StatusCode> {
        let now = unix_now();
        let mut cache = self.jwt.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if !cache.token.is_empty() && now < cache.usable_until {
            return Ok(cache.token.clone());
        }
        let token = mint_jwt(&self.cfg, now)?;
        cache.token = token.clone();
        cache.usable_until = now + JWT_TTL_SECS - JWT_REFRESH_MARGIN_SECS;
        Ok(token)
    }

    // send:start
    //   purpose: one APNs POST for one device token; APNs' answer decides the
    //            result (2xx → Ok, anything else → its status, unreachable → 502).
    //   input:  pushkey — the device token from the push gateway POST;
    //           payload — the privacy-filtered APNs JSON built by notify()
    //   output: Ok(()) when APNs accepted, Err(status) to mirror outward
    //   sideEffects: one HTTPS POST (5 s, no proxy); APNs errors and transport
    //                failures go to stderr — never a panic
    // send:end
    async fn send(&self, pushkey: &str, payload: &Value) -> Result<(), StatusCode> {
        let jwt = self.jwt()?;
        let url = format!(
            "{}/3/device/{}",
            self.cfg.apns_url.trim_end_matches('/'),
            pushkey
        );
        let mut headers = HeaderMap::new();
        headers.insert("authorization", header_value(&format!("bearer {jwt}"))?);
        headers.insert("apns-topic", header_value(&self.cfg.topic)?);
        headers.insert("apns-push-type", HeaderValue::from_static("alert"));
        headers.insert("apns-priority", HeaderValue::from_static("10"));
        match self
            .client
            .post(&url)
            .headers(headers)
            .json(payload)
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => Ok(()),
            Ok(resp) => {
                let status = resp.status();
                let reason = resp.text().await.unwrap_or_default();
                mrgd_core::wall_eprintln!("[matrix-hs] apns-gateway: APNs {url} answered {status}: {reason}");
                Err(StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY))
            }
            Err(e) => {
                mrgd_core::wall_eprintln!("[matrix-hs] apns-gateway: POST {url} failed: {e}");
                Err(StatusCode::BAD_GATEWAY)
            }
        }
    }
}

// mint_jwt:start
//   purpose: ES256 JWT for APNs — header {"alg":"ES256","kid":…}, claims
//            {"iss":…,"iat":now,"exp":now+1800}, signed with the P-256 key from
//            the .p8; DER ECDSA is converted to raw r||s (64 bytes) and all three
//            segments are base64url without padding.
//   input:  parsed config, current unix time
//   output: Ok("header.claims.signature") or Err(500) if signing failed (logged)
//   sideEffects: none
// mint_jwt:end
fn mint_jwt(cfg: &GatewayConfig, now: i64) -> Result<String, StatusCode> {
    let header = json!({ "alg": "ES256", "kid": cfg.key_id }).to_string();
    let claims = json!({ "iss": cfg.team_id, "iat": now, "exp": now + JWT_TTL_SECS }).to_string();
    let signing_input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.as_bytes()),
        URL_SAFE_NO_PAD.encode(claims.as_bytes()),
    );
    let signature: Signature = cfg.key.try_sign(signing_input.as_bytes()).map_err(|e| {
        mrgd_core::wall_eprintln!("[matrix-hs] apns-gateway: ES256 signing failed: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok(format!(
        "{}.{}",
        signing_input,
        URL_SAFE_NO_PAD.encode(signature.to_bytes())
    ))
}

// notify:start
//   purpose: POST /_matrix/push/v1/notify — the push gateway entry point. Fans
//            the notification out to APNs, one POST per device, and mirrors the
//            first failure outward.
//   input:  JSON body (see PushRequest): sender/content/type/counts are NOT part
//           of the type and are dropped by serde before anything is built
//   output: (200, {}) when APNs accepted every device (or there were none);
//           otherwise the APNs status mirrored (502 when APNs was unreachable)
//   sideEffects: one outbound HTTPS POST per device; APNs failures on stderr;
//                no panic, no unwrap, no message text anywhere
// notify:end
async fn notify(
    State(gateway): State<Arc<Gateway>>,
    Json(request): Json<PushRequest>,
) -> (StatusCode, Json<Value>) {
    let Notification {
        event_id,
        room_id,
        devices,
    } = request.notification;
    mrgd_core::wall_eprintln!(
        "[matrix-hs] apns-gateway: notify app_id={} devices={}",
        devices.first().map(|d| d.app_id.as_str()).unwrap_or("-"),
        devices.len()
    );
    // Fixed marker payload: no event text, no sender, no room name — the ids ride
    // along so the Notification Service Extension on the device can resolve the
    // rest (module header PRIVACY).
    let payload = json!({
        "aps": {
            "alert": { "title": "BareChat", "body": "Новое сообщение" },
            "sound": "default",
            "mutable-content": 1,
        },
        "room_id": room_id,
        "event_id": event_id,
    });
    for device in &devices {
        if let Err(status) = gateway.send(&device.pushkey, &payload).await {
            return (status, Json(json!({})));
        }
    }
    (StatusCode::OK, Json(json!({})))
}

// router:start
//   purpose: the gateway's axum router — spawn() serves it and the tests drive
//            it directly through the same code path.
//   input:  the built gateway (shared as router state)
//   output: Router serving POST /_matrix/push/v1/notify
//   sideEffects: none
// router:end
pub fn router(gateway: Arc<Gateway>) -> Router {
    Router::new()
        .route("/_matrix/push/v1/notify", post(notify))
        .with_state(gateway)
}

// spawn:start
//   purpose: startup hook called from main.rs next to hubd_bridge::spawn —
//            no-op while MATRIX_HS_APNS_GATEWAY_LISTEN is unset; with it set,
//            validates the config and serves the gateway on that address.
//   input:  state — AppState, kept for symmetry with hubd_bridge::spawn (the
//           gateway itself is self-contained: it needs no room or user data);
//           env MATRIX_HS_APNS_GATEWAY_LISTEN + the MATRIX_HS_APNS_* config
//   output: () — always returns immediately; serving happens in a spawned task
//   sideEffects: on a valid config, binds one TCP listener (the only bind this
//                module ever makes) and serves it until the process exits; on a
//                missing/bad config, one stderr line and NO listener (fail
//                closed) — never a panic, never an unwrap
// spawn:end
pub fn spawn(state: Arc<AppState>) {
    let _ = state;
    let listen = std::env::var("MATRIX_HS_APNS_GATEWAY_LISTEN").unwrap_or_default();
    let listen = listen.trim().to_string();
    if listen.is_empty() {
        return; // feature off: default behaviour of the binary is unchanged
    }
    let cfg = match GatewayConfig::from_env() {
        Ok(cfg) => cfg,
        Err(e) => {
            mrgd_core::wall_eprintln!(
                "[matrix-hs] apns-gateway: not started, configuration error: {e}; listener NOT bound"
            );
            return;
        }
    };
    let addr: std::net::SocketAddr = match listen.parse() {
        Ok(addr) => addr,
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] apns-gateway: not started, MATRIX_HS_APNS_GATEWAY_LISTEN={listen:?} is not a socket address: {e}; listener NOT bound");
            return;
        }
    };
    let gateway = match Gateway::new(cfg) {
        Ok(gateway) => Arc::new(gateway),
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] apns-gateway: not started, {e}; listener NOT bound");
            return;
        }
    };
    tokio::spawn(async move {
        match tokio::net::TcpListener::bind(addr).await {
            Ok(listener) => {
                let local = listener.local_addr().unwrap_or(addr);
                mrgd_core::wall_eprintln!(
                    "[matrix-hs] apns-gateway: listening on http://{local} (POST /_matrix/push/v1/notify)"
                );
                if let Err(e) = axum::serve(listener, router(gateway)).await {
                    mrgd_core::wall_eprintln!("[matrix-hs] apns-gateway: serve stopped: {e}");
                }
            }
            Err(e) => {
                mrgd_core::wall_eprintln!("[matrix-hs] apns-gateway: bind {addr} failed: {e}");
            }
        }
    });
}

// unix_now:start
//   purpose: current unix time in seconds for iat/exp; a clock before the epoch
//            degrades to 0 instead of panicking.
//   input:  none
//   output: i64 seconds since the unix epoch
//   sideEffects: reads the system clock
// unix_now:end
fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

// header_value:start
//   purpose: turn a string into an HTTP header value without panicking on an
//            illegal character.
//   input:  header value text
//   output: Ok(HeaderValue) or Err(500) with the cause on stderr
//   sideEffects: none
// header_value:end
fn header_value(value: &str) -> Result<HeaderValue, StatusCode> {
    HeaderValue::from_str(value).map_err(|e| {
        mrgd_core::wall_eprintln!("[matrix-hs] apns-gateway: invalid header value: {e}");
        StatusCode::INTERNAL_SERVER_ERROR
    })
}
