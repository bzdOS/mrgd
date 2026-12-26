// START_AI_HEADER
// MODULE: matrix-hs/src/routes/push.rs
// PURPOSE: Push Gateway API CLIENT — the outbound side of push notifications.
//          Called from routes/send.rs immediately after a PDU is appended to a
//          room's RoomLog. For every joined member of the room (other than the
//          sender) who has at least one registered pusher (routes/pushers.rs,
//          AppState.push.pushers), POSTs a notification to that pusher's data.url per
//          the Matrix Push Gateway API:
//            POST <data.url>
//            { "notification": { "event_id", "room_id", "type", "sender", "content",
//                                 "counts": {"unread": N},
//                                 "devices": [{"app_id","pushkey","pushkey_ts","data"}] } }
//
//          PUSH-RULE SCOPE (deliberately minimal — see task spec):
//            EVALUATED:     event_type == "m.room.message", and the joined member is
//                            not the sender of the event (nobody is notified of their
//                            own message).
//            OUT OF SCOPE:  keyword/content rules, .m.rule.* overrides, per-room
//                            mutes/highlights, tweaks (sound/highlight), event_match
//                            conditions — anything from the full push-rules engine
//                            (see routes/account.rs::get_pushrules, which still
//                            returns the empty default rule set). A real client-
//                            facing push-rules engine is a separate, larger feature;
//                            this dispatch only implements the "notify on message"
//                            baseline needed to drive a Push Gateway end to end.
//
//          NON-BLOCKING: dispatch_push() does a small amount of synchronous,
//          in-memory work (room_state / pushers Mutex scans — no I/O) and then
//          tokio::spawn's one task PER (member, pusher) that performs the actual
//          HTTP POST. It returns immediately without awaiting any network I/O, so
//          a slow or dead gateway cannot stall the /send request path. Each spawned
//          task independently times out (5s) and swallows its own error — a
//          gateway failure is logged to stderr and never propagates (no panics,
//          no unwraps).
//
//          The external gateway itself (e.g. sygnal, translating this call into an
//          APNs/FCM push) is explicitly NOT this module's concern — data.url is
//          whatever the client registered, and this module is only responsible for
//          making the documented Push Gateway API call to it. The URL is the
//          client's word: only http(s), no redirects, and no address inside the
//          server's own networks unless MATRIX_HS_PUSH_ALLOW_HOSTS names it.
// DEPENDENCIES: axum (via caller), reqwest, serde_json, AppState, tokio::spawn
// PUBLIC_API: dispatch_push
// END_AI_HEADER

use serde_json::{json, Value};
#[cfg(feature = "http-client")]
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
#[cfg(feature = "http-client")]
use std::time::Duration;

use crate::state::AppState;

// dispatch_push:start
//   purpose: Fan out a "message sent" notification to every joined room member's
//            registered pushers, except the sender. Called by
//            routes/send.rs::insert_pdu right after the PDU is committed to the
//            room's RoomLog and room_timeline.
//            Minimal push-rule evaluation: only event_type == "m.room.message"
//            triggers a notification (see module header SCOPE note); the sender is
//            always excluded.
//   input:  state — Arc<AppState>; room_id — canonical room_id;
//           event_id, event_type, sender — PDU fields;
//           content — the raw event content (echoed into the notification body)
//   output: () — always returns immediately; all network I/O happens in spawned
//           tasks whose results are never awaited by the caller
//   sideEffects: tokio::spawn's zero or more background HTTP POST tasks; no
//                mutation of AppState (read-only scan of room_state + pushers)
// dispatch_push:end
pub fn dispatch_push(
    state: &Arc<AppState>,
    room_id: &str,
    event_id: &str,
    event_type: &str,
    sender: &str,
    content: &Value,
) {
    // Minimal push-rule scope: only m.room.message triggers a notification.
    if event_type != "m.room.message" {
        return;
    }

    let members = state.joined_members(room_id);
    for member in members {
        // Never notify the sender of their own message.
        if member == sender {
            continue;
        }

        let pushers = state.pushers_for_user(&member);
        if pushers.is_empty() {
            continue;
        }

        for pusher in pushers {
            let url = match pusher.data.get("url").and_then(|v| v.as_str()) {
                Some(u) => u.to_string(),
                None => continue, // malformed pusher data — nothing to POST to
            };

            let notification = json!({
                "notification": {
                    "event_id": event_id,
                    "room_id":  room_id,
                    "type":     event_type,
                    "sender":   sender,
                    "content":  content,
                    // Unread-count tracking per recipient is out of scope for this
                    // minimal dispatch (would require per-user read-state accounting
                    // beyond the existing fully_read/receipts EDUs); a fixed 1
                    // signals "there is at least one unread notification" without
                    // over-claiming precision.
                    "counts":   { "unread": 1 },
                    "devices": [{
                        "app_id":     pusher.app_id,
                        "pushkey":    pusher.pushkey,
                        "pushkey_ts": pusher.pushkey_ts,
                        "data":       pusher.data,
                    }],
                }
            });

            // Spawn — the HTTP POST (including DNS/connect/TLS) never blocks the
            // /send request path. Errors are logged and swallowed; a dead gateway
            // must never panic or back-pressure message sending.
            #[cfg(feature = "http-client")]
            let allowed = state.push_allow_hosts();
            #[cfg(feature = "http-client")]
            tokio::spawn(async move {
                let client = match gateway_client(&url, &allowed).await {
                    Ok(c) => c,
                    Err(e) => {
                        mrgd_core::wall_eprintln!("[matrix-hs] push dispatch: gateway {url:?} not dialled: {e}");
                        return;
                    }
                };

                match client.post(&url).json(&notification).send().await {
                    Ok(resp) if !resp.status().is_success() => {
                        mrgd_core::wall_eprintln!(
                            "[matrix-hs] push dispatch: gateway {url:?} returned {}",
                            resp.status()
                        );
                    }
                    Err(e) => {
                        mrgd_core::wall_eprintln!("[matrix-hs] push dispatch: POST to {url:?} failed: {e}");
                    }
                    Ok(_) => {}
                }
            });
            #[cfg(not(feature = "http-client"))]
            {
                let _ = (&url, &notification);
            }
        }
    }
}

// CONTRACT: Whether `address` is one a stranger on the internet could mean: not
// this machine, not a private, shared or link-local network.
#[cfg(feature = "http-client")]
fn is_public(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(v4) => {
            let [a, b, c, _] = v4.octets();
            !(v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_multicast()
                || v4.is_documentation()
                || a == 0
                || a >= 240
                || (a == 100 && (64..128).contains(&b))
                || (a == 192 && b == 0 && c == 0)
                || (a == 198 && (b == 18 || b == 19)))
        }
        IpAddr::V6(v6) => {
            let s = v6.segments();
            let v4_in = |high: u16, low: u16| {
                is_public(IpAddr::V4(std::net::Ipv4Addr::from(u32::from(high) << 16 | u32::from(low))))
            };
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_public(IpAddr::V4(v4));
            }
            // NAT64 and 6to4 carry the IPv4 address that is reached.
            if s[..6] == [0x64, 0xff9b, 0, 0, 0, 0] {
                return v4_in(s[6], s[7]);
            }
            if s[0] == 0x2002 {
                return v4_in(s[1], s[2]);
            }
            // What is left of the internet is 2000::/3.
            s[0] & 0xe000 == 0x2000
        }
    }
}

// CONTRACT: A client that reaches the gateway of `url` and nothing else: no
// proxy, no redirect, and the addresses that were checked are the ones dialled.
#[cfg(feature = "http-client")]
async fn gateway_client(url: &str, allowed: &[String]) -> Result<reqwest::Client, String> {
    let url = reqwest::Url::parse(url).map_err(|e| e.to_string())?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err("the scheme is neither http nor https".to_string());
    }
    let host = url.host_str().ok_or("no host")?;
    let port = url.port_or_known_default().ok_or("no port")?;
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none());
    let with_port = format!("{host}:{port}");
    if !allowed.iter().any(|a| a.eq_ignore_ascii_case(host) || a.eq_ignore_ascii_case(&with_port)) {
        let name = host.trim_start_matches('[').trim_end_matches(']');
        let found: Vec<SocketAddr> = tokio::time::timeout(Duration::from_secs(5), tokio::net::lookup_host((name, port)))
            .await
            .map_err(|_| "the name did not resolve in time".to_string())?
            .map_err(|e| e.to_string())?
            .collect();
        if found.is_empty() || !found.iter().all(|a| is_public(a.ip())) {
            return Err("a private address; MATRIX_HS_PUSH_ALLOW_HOSTS names the ones allowed".to_string());
        }
        builder = builder.resolve_to_addrs(host, &found);
    }
    builder.build().map_err(|e| e.to_string())
}

#[cfg(all(test, feature = "http-client"))]
mod tests {
    use super::*;

    #[test]
    fn inner_addresses_are_not_public() {
        for inner in [
            "127.0.0.1", "10.1.2.3", "172.16.0.1", "169.254.169.254", "100.100.1.1",
            "0.0.0.0", "255.255.255.255", "::1", "::", "fe80::1", "fd00::1", "::ffff:127.0.0.1",
            "64:ff9b::7f00:1", "2002:0a00:0001::1",
        ] {
            assert!(!is_public(inner.parse().expect("address")), "{inner}");
        }
        for outer in ["1.1.1.1", "93.184.216.34", "2606:4700::1111", "::ffff:8.8.8.8"] {
            assert!(is_public(outer.parse().expect("address")), "{outer}");
        }
    }

    #[tokio::test]
    async fn only_http_reaches_out() {
        for url in ["file:///etc/passwd", "gopher://example.com/", "nothing", "http://[::1]:1/x", "http://localhost:1/x"] {
            assert!(gateway_client(url, &[]).await.is_err(), "{url}");
        }
        assert!(gateway_client("http://localhost:1/x", &["localhost:1".to_string()]).await.is_ok());
        assert!(gateway_client("http://localhost:2/x", &["localhost:1".to_string()]).await.is_err());
    }
}
