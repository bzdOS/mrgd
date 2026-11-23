// START_AI_HEADER
// MODULE: src/bin/catchup_probe.rs
// PURPOSE: Short-lived egress-only Zenoh catch-up probe: one GET against a key
//          expression on a remote node's catch-up queryable, counting replies.
//          Used by scripts/e2e-selective-keys.sh (iso_probe) to prove a node
//          that is not a room member answers nothing for that room (isolation
//          axis: disk + catch-up GET).
// DEPENDENCIES: zenoh (cluster feature only), tokio
// PUBLIC_API: binary `catchup-probe`
// END_AI_HEADER

//! ```sh
//! PROBE_CONNECT="obfs/127.0.0.1:7447#obfs_psk_base64=..." \
//!   PROBE_TIMEOUT_MS=5000 \
//!   catchup-probe 'mrgd/matrix/room/%21room%3Alocalhost/r/<hash>/catchup'
//! ```
//!
//! Exit codes: 0 = GET completed and `replies=<N>` printed (N may be 0), 1 =
//! usage error, 2 = could not open the Zenoh session. rc != 0 only on probe
//! failure, never on an empty answer — silence from the target is `replies=0`,
//! rc 0.
//!
//! The session never listens (`listen/endpoints` = `[]`) and scouting is off,
//! so the only socket it can hold is the outbound one in PROBE_CONNECT. No
//! subscriber is declared: a single GET, then the session is dropped.

use std::time::Duration;

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let connect = match std::env::var("PROBE_CONNECT") {
        Ok(v) if !v.trim().is_empty() => v,
        _ => {
            eprintln!(
                "catchup-probe: PROBE_CONNECT is unset (obfs locator+PSK of the target)"
            );
            std::process::exit(1);
        }
    };
    let timeout_ms: u64 = std::env::var("PROBE_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(5000);
    let key = match std::env::args().nth(1) {
        Some(k) if !k.is_empty() => k,
        _ => {
            eprintln!("catchup-probe: usage: catchup-probe <key-expr>");
            std::process::exit(1);
        }
    };

    // ── Egress-only session ────────────────────────────────────────────
    // Never listens: the only socket this process may hold is the outbound one
    // in PROBE_CONNECT. Scouting off so it cannot discover or be discovered.
    let mut cfg = zenoh::Config::default();
    if let Err(e) = cfg.insert_json5("listen/endpoints", "[]") {
        eprintln!("catchup-probe: cannot clear listen/endpoints: {e}");
        std::process::exit(2);
    }
    let json5 = format!(
        "[{}]",
        connect
            .split(',')
            .map(|e| format!("\"{}\"", e.trim()))
            .filter(|e| !e.is_empty())
            .collect::<Vec<_>>()
            .join(",")
    );
    if json5 == "[]" {
        eprintln!("catchup-probe: PROBE_CONNECT yielded no endpoints");
        std::process::exit(1);
    }
    if let Err(e) = cfg.insert_json5("connect/endpoints", &json5) {
        eprintln!("catchup-probe: bad PROBE_CONNECT {connect:?}: {e}");
        std::process::exit(2);
    }
    for (k, v) in [
        ("scouting/multicast/enabled", "false"),
        ("scouting/gossip/enabled", "false"),
    ] {
        if let Err(e) = cfg.insert_json5(k, v) {
            eprintln!("catchup-probe: cannot set {k}: {e}");
            std::process::exit(2);
        }
    }

    let session = match zenoh::open(cfg).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("catchup-probe: cannot open zenoh session: {e}");
            std::process::exit(2);
        }
    };

    // One key expression, validated before the GET so a malformed expr fails
    // loudly (rc 1) instead of being sent as a router error.
    if zenoh::key_expr::OwnedKeyExpr::try_from(key.as_str()).is_err() {
        eprintln!("catchup-probe: bad key expression {key:?}");
        std::process::exit(1);
    }

    let timeout = Duration::from_millis(timeout_ms);
    let mut replies: u64 = 0;
    match session.get(key.as_str()).timeout(timeout).await {
        Ok(stream) => {
            while let Ok(Ok(reply)) =
                tokio::time::timeout(timeout, stream.recv_async()).await
            {
                match reply.result() {
                    Ok(_sample) => replies += 1,
                    Err(e) => eprintln!("catchup-probe: reply error: {e}"),
                }
            }
        }
        Err(e) => {
            eprintln!("catchup-probe: GET {key}: {e}");
            std::process::exit(2);
        }
    }

    println!("replies={replies}");
    std::process::exit(0);
}
