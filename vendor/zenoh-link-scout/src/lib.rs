// START_AI_HEADER
// MODULE: bsdOS/zenoh-link-scout/src/lib.rs
// PURPOSE: LAN-multicast Zenoh transport: AEAD-encrypted UDP datagrams on a multicast group,
//          PSK-gated, no unicast listen socket, loopback-only in tests.
// INTENT: Replaceable carrier per the decentralized-mesh contracts: a node joins a multicast
//         group and announces itself there; peers discover it by the same join. No port is
//         opened on a unicast address and no public IP is involved.
// DEPENDENCIES: async_trait, base64, chacha20poly1305, hkdf, sha2, socket2, tokio,
//               zenoh_config, zenoh_core, zenoh_link_commons, zenoh_link_obfs (PSK reuse),
//               zenoh_protocol, zenoh_result
// PUBLIC_API: PreSharedKey (re-export), KEY_LEN (re-export), SCOUT_LOCATOR_PREFIX,
//             SCOUT_PSK_BASE64, SCOUT_PSK_ENV, SCOUT_IFACE, SCOUT_BIND, LinkManagerMulticastScout,
//             LinkMulticastScout, ScoutLocatorInspector, ScoutConfigurator
// END_AI_HEADER

//
// bsdOS — zenoh-link-scout
//
// A LAN-multicast Zenoh transport: AEAD-framed datagrams over a UDP multicast
// group with a shared PSK. Public surface mirrors the multicast side of
// `zenoh-link-udp`'s shape (LinkManagerMulticast, LocatorInspector) so it wires
// into `LinkManagerBuilderMulticast` exactly like the UDP multicast link does.
//
// Locator: `scout/<multicast-group>:<port>#scout_psk_base64=...;iface=<ip>;bind=<addr:port>`
//   - the address MUST be a multicast group (224.0.0.0/4 or ff00::/8); a
//     unicast `scout/` locator is rejected here and at the link manager, which
//     is the "no public IP, no open port" boundary of this carrier;
//   - `scout_psk_base64` supplies the 32-byte PSK inline (tests); production
//     may instead use `BSDOS_SCOUT_PSK` (env);
//   - `iface` names the interface by its IPv4 ADDRESS (e.g. `127.0.0.1` for the
//     loopback-only tests, the LAN address in production) — the group is joined
//     on that interface and multicast loopback is enabled so same-host peers
//     hear each other;
//   - `bind` is the local UDP bind address (default: unspecified host, group
//     port). Loopback tests bind `127.0.0.1:<port>` with SO_REUSEPORT so three
//     same-host nodes share one group port.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
use std::str::FromStr;

use async_trait::async_trait;
use zenoh_config::Config as ZenohConfig;
use zenoh_core::zconfigurable;
use zenoh_link_commons::{ConfigurationInspector, LocatorInspector};
use zenoh_protocol::core::{endpoint::Config, Locator, Metadata, Reliability};
use zenoh_result::{zerror, ZResult};

mod multicast;

pub use multicast::{LinkManagerMulticastScout, LinkMulticastScout};

// The PSK is REUSED from zenoh-link-obfs: one key material, two carriers.
pub use zenoh_link_obfs::{PreSharedKey, KEY_LEN};

/// Locator/endpoint prefix for this transport: `scout/<group>:<port>`.
pub const SCOUT_LOCATOR_PREFIX: &str = "scout";

/// Endpoint config key supplying the PSK inline as base64 (tests).
pub const SCOUT_PSK_BASE64: &str = "scout_psk_base64";

/// Environment variable carrying the base64-encoded 32-byte PSK.
pub const SCOUT_PSK_ENV: &str = "BSDOS_SCOUT_PSK";

/// Endpoint config key naming the interface to join the group on, BY ITS IPv4
/// ADDRESS (e.g. `iface=127.0.0.1` keeps everything on loopback).
pub const SCOUT_IFACE: &str = "iface";

/// Endpoint config key for the local UDP bind address `addr:port`.
pub const SCOUT_BIND: &str = "bind";

/// scout is a datagram transport: unreliable by construction.
const IS_RELIABLE: bool = false;

/// Wire budget per datagram: plaintext payload + 8-byte counter header +
/// 16-byte Poly1305 tag must fit; keep the whole datagram ≤ 1500 (LAN MTU).
pub(crate) const SCOUT_WIRE_MTU: usize = 1400;

/// Framing overhead of one scout datagram (sender id + counter header + AEAD tag).
pub(crate) const SCOUT_FRAME_OVERHEAD: usize = 8 + 8 + 16;

/// Nonce for one AEAD record: 4 zero bytes + 64-bit counter (big-endian).
/// Counters are per sender; the per-sender cipher comes from
/// HKDF(PSK, "mrgd-scout-datagram-v1" || sender id), so two senders can
/// never share a nonce space under the same key — even when they bind the
/// same group port (loopback meshes do exactly that).
pub(crate) const SCOUT_AEAD_INFO_PREFIX: &[u8] = b"mrgd-scout-datagram-v1";

zconfigurable! {
    // Throttle (microseconds) for the link open retry upon error. 100 ms.
    static ref SCOUT_ACCEPT_THROTTLE_TIME: u64 = 100_000;
}

/// Inspects locators of the form `scout/...`.
#[derive(Default, Clone, Copy)]
pub struct ScoutLocatorInspector;

#[async_trait]
impl LocatorInspector for ScoutLocatorInspector {
    // protocol:start
    //   purpose: Return the locator prefix for the scout transport.
    //   input:  &self
    //   output: &str — SCOUT_LOCATOR_PREFIX ("scout")
    //   sideEffects: none
    fn protocol(&self) -> &str {
        SCOUT_LOCATOR_PREFIX
    }
    // protocol:end

    // is_multicast:start
    //   purpose: Report whether the scout transport is a multicast transport.
    //   input:  _locator: &Locator — the locator to inspect
    //   output: ZResult<bool> — always Ok(true): scout is multicast by definition
    //   sideEffects: none
    async fn is_multicast(&self, _locator: &Locator) -> ZResult<bool> {
        Ok(true)
    }
    // is_multicast:end

    // is_reliable:start
    //   purpose: Determine whether the given scout locator describes a reliable transport.
    //   input:  locator: &Locator — the locator inspected for its RELIABILITY metadata
    //   output: ZResult<bool> — true only if the locator explicitly marks Reliable
    //   sideEffects: none
    fn is_reliable(&self, locator: &Locator) -> ZResult<bool> {
        if let Some(reliability) = locator
            .metadata()
            .get(Metadata::RELIABILITY)
            .map(Reliability::from_str)
            .transpose()?
        {
            Ok(reliability == Reliability::Reliable)
        } else {
            Ok(IS_RELIABLE)
        }
    }
    // is_reliable:end
}

/// Translates the Zenoh `Config` into endpoint parameters for the scout link.
///
/// Like obfs, scout has no typed section in `zenoh_config`: PSK, interface and
/// bind address travel in the endpoint config string, so there is nothing to
/// project from the global config — an empty parameter string.
#[derive(Default, Clone, Copy, Debug)]
pub struct ScoutConfigurator;

#[async_trait]
impl ConfigurationInspector<ZenohConfig> for ScoutConfigurator {
    // inspect_config:start
    //   purpose: Project the global Zenoh config onto scout endpoints.
    //   input:  _config: global Zenoh Config reference
    //   output: Ok of an empty String — scout projects no global fields
    //   sideEffects: none
    fn inspect_config(&self, _config: &ZenohConfig) -> zenoh_result::ZResult<String> {
        Ok(String::new())
    }
    // inspect_config:end
}

// psk_from_endpoint:start
//   purpose: Load the 32-byte PSK from the endpoint config (`scout_psk_base64=`)
//            or the `BSDOS_SCOUT_PSK` environment variable.
//   input:  config: endpoint Config possibly carrying scout_psk_base64
//   output: ZResult<PreSharedKey> — exactly KEY_LEN bytes
//   sideEffects: reads the environment when the config key is absent
// psk_from_endpoint:end
pub(crate) fn psk_from_endpoint(config: &Config<'_>) -> ZResult<PreSharedKey> {
    use base64::Engine as _;
    let b64 = match config.get(SCOUT_PSK_BASE64) {
        Some(v) if !v.is_empty() => v.to_string(),
        _ => std::env::var(SCOUT_PSK_ENV).map_err(|_| {
            zerror!(
                "scout PSK missing: neither {SCOUT_PSK_BASE64}= in the endpoint nor {SCOUT_PSK_ENV}"
            )
        })?,
    };
    let raw = base64::engine::general_purpose::STANDARD
        .decode(b64.as_bytes())
        .map_err(|e| zerror!("scout PSK is not valid base64: {e}"))?;
    PreSharedKey::from_bytes(&raw)
        .map_err(|e| zerror!("scout PSK rejected: {e}").into())
}

// group_addr_from_endpoint:start
//   purpose: Parse the multicast group address from the endpoint address string and
//            reject any non-multicast `scout/` locator (the no-public-IP boundary).
//   input:  endpoint: EndPoint whose address is `group:port`
//   output: ZResult<std::net::SocketAddr> — a multicast-group address
//   sideEffects: none
// group_addr_from_endpoint:end
pub(crate) fn group_addr_from_endpoint(
    endpoint: &zenoh_protocol::core::EndPoint,
) -> ZResult<std::net::SocketAddr> {
    let addr: std::net::SocketAddr = endpoint
        .address()
        .as_str()
        .parse()
        .map_err(|e| zerror!("scout endpoint address {:?} is not addr:port: {e}", endpoint.address().as_str()))?;
    let multicast = match addr.ip() {
        std::net::IpAddr::V4(v4) => v4.is_multicast(),
        std::net::IpAddr::V6(v6) => v6.is_multicast(),
    };
    if !multicast {
        return Err(zerror!(
            "scout locator must name a MULTICAST group, got {} — use obfs/ or tcp/ for unicast",
            addr
        )
        .into());
    }
    Ok(addr)
}

#[cfg(test)]
mod tests {
    use super::*;

    // CONTRACT: base64 of exactly 32 bytes 0..32 — the canonical test PSK.
    const PSK64: &str = "YWJjZGVmZ2hpamtsbW5vcHFyc3R1dnd4eXoxMjM0NTY=";

    // zenoh 1.9: EndPoint::new takes the config as its semicolon string form.
    fn ep_with(config: &str) -> zenoh_protocol::core::EndPoint {
        zenoh_protocol::core::EndPoint::new(SCOUT_LOCATOR_PREFIX, "239.255.42.98:7447", "", config)
            .unwrap()
    }

    // psk_inline_is_loaded:start
    //   purpose: A valid inline scout_psk_base64 loads into a 32-byte PreSharedKey.
    //   input:  endpoint carrying scout_psk_base64=PSK64
    //   output: Ok(PreSharedKey)
    //   sideEffects: none
    // psk_inline_is_loaded:end
    #[test]
    fn psk_inline_is_loaded() {
        let ep = ep_with(&format!("scout_psk_base64={PSK64}"));
        assert!(psk_from_endpoint(&ep.config()).is_ok());
    }

    // psk_missing_is_rejected:start
    //   purpose: An endpoint without a PSK and without the env var fails with a clear error.
    //   input:  endpoint with empty config (BSDOS_SCOUT_PSK unset by the test runner env)
    //   output: Err with the "scout PSK missing" text
    //   sideEffects: none
    // psk_missing_is_rejected:end
    #[test]
    fn psk_missing_is_rejected() {
        std::env::remove_var(SCOUT_PSK_ENV);
        let ep = ep_with("");
        let err = format!("{}", psk_from_endpoint(&ep.config()).unwrap_err());
        assert!(err.contains("scout PSK missing"), "{err}");
    }

    // non_multicast_group_is_rejected:start
    //   purpose: A `scout/` locator on a unicast (public or loopback) address is rejected —
    //            the carrier only ever names a multicast group.
    //   input:  endpoints `scout/198.51.100.7:7447` and `scout/127.0.0.1:7447`
    //   output: Err for both
    //   sideEffects: none
    // non_multicast_group_is_rejected:end
    #[test]
    fn non_multicast_group_is_rejected() {
        for addr in ["198.51.100.7:7447", "127.0.0.1:7447"] {
            let ep =
                zenoh_protocol::core::EndPoint::new(SCOUT_LOCATOR_PREFIX, addr, "", "").unwrap();
            assert!(group_addr_from_endpoint(&ep).is_err(), "{addr} must fail");
        }
    }
}
