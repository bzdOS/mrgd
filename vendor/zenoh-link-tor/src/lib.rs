// START_AI_HEADER
// MODULE: zenoh-link-tor/src/lib.rs
// PURPOSE: Outbound-only Zenoh unicast link over SOCKS5 to a remote .onion service; locator prefix `tor`.
// INTENT: Client half of the onion-carrier contract — a node dials an always-on mailbox/relay .onion through a local SOCKS5 proxy (arti or tor daemon); publishing an onion service is refused.
// DEPENDENCIES: async_trait, zenoh_config, zenoh_core, zenoh_link_commons, zenoh_protocol, zenoh_result
// PUBLIC_API: LinkManagerUnicastTor, LinkUnicastTor, TOR_LOCATOR_PREFIX, TOR_SOCKS5_ADDR, TOR_CONNECT_TIMEOUT_SECS, TOR_DEFAULT_SOCKS5_ADDR, TorLocatorInspector, TorConfigurator
// END_AI_HEADER

//
// bsdOS — zenoh-link-tor
//
// Outbound-only Zenoh unicast transport: a plain byte stream to a remote
// .onion service, tunnelled through a local SOCKS5 proxy (arti or a classic
// tor daemon). The proxy does the onion routing; this link only speaks the
// SOCKS5 client handshake and then relays Zenoh's own framing.
//
// Public surface mirrors `zenoh-link-obfs` / `zenoh-link-tls` (LinkManager,
// Configurator, LocatorInspector, *_LOCATOR_PREFIX) so the dispatcher wires
// it like any other link.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
use async_trait::async_trait;
use zenoh_config::Config as ZenohConfig;
use zenoh_link_commons::{ConfigurationInspector, LocatorInspector};
use zenoh_protocol::core::{endpoint::Address, Locator};
use zenoh_result::{bail, zerror, ZResult};

mod socks5;
mod unicast;

pub use socks5::SOCKS5_DEFAULT_PORT;
pub use unicast::{LinkManagerUnicastTor, LinkUnicastTor};

/// Locator/endpoint prefix for this transport: `tor/<host>:port` where host
/// must be a `.onion` name.
pub const TOR_LOCATOR_PREFIX: &str = "tor";

/// tor is a reliable, stream-oriented transport (it runs over TCP through
/// the SOCKS5 proxy).
const IS_RELIABLE: bool = true;

/// Default local SOCKS5 proxy: the classic tor daemon's SOCKS listener.
/// arti typically serves the same protocol on a different port — point the
/// endpoint's `socks5_addr` parameter at it.
pub const TOR_DEFAULT_SOCKS5_ADDR: &str = "127.0.0.1:9050";

/// Endpoint config key overriding the local SOCKS5 proxy address.
pub const TOR_SOCKS5_ADDR: &str = "socks5_addr";

/// Endpoint config key overriding the connect timeout, in seconds.
///
/// Sized for the onion-carrier contract: a mailbox/relay may need up to 8
/// minutes from process start before its onion service is reachable, and the
/// SOCKS5 CONNECT is where that wait shows up (circuit build + introduction
/// to a cold hidden service). The default is that full 8-minute budget; the
/// transport-level retry cadence stays with Zenoh's manager.
pub const TOR_CONNECT_TIMEOUT_SECS: &str = "connect_timeout_secs";

/// Default connect timeout: the full mailbox cold-start budget (8 min).
pub const TOR_DEFAULT_CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(480);

/// Inspects locators of the form `tor/...`. The `.onion` shape of the
/// address is enforced where the link is dialed (see `split_onion_addr`).
#[derive(Default, Clone, Copy)]
pub struct TorLocatorInspector;

#[async_trait]
impl LocatorInspector for TorLocatorInspector {
    // protocol:start
    //   purpose: Name the transport protocol this inspector serves.
    //   output: the "tor" locator prefix
    //   sideEffects: none
    fn protocol(&self) -> &str {
        TOR_LOCATOR_PREFIX
    }
    // protocol:end

    // is_multicast:start
    //   purpose: tor runs over a proxied TCP stream: never multicast.
    //   output: Ok(false) always
    //   sideEffects: none
    async fn is_multicast(&self, _locator: &Locator) -> ZResult<bool> {
        Ok(false)
    }
    // is_multicast:end

    // is_reliable:start
    //   purpose: tor is a stream transport over TCP: always reliable.
    //   output: Ok(true) always
    //   sideEffects: none
    fn is_reliable(&self, _locator: &Locator) -> ZResult<bool> {
        Ok(IS_RELIABLE)
    }
    // is_reliable:end
}

/// Translates the Zenoh `Config` into endpoint parameters for the tor link.
///
/// Like obfs, the tor transport has no typed section in `zenoh_config`: the
/// SOCKS5 proxy address and the connect timeout travel on each endpoint's
/// config parameters, so there is nothing in the global config to project —
/// we return an empty parameter string.
#[derive(Default, Clone, Copy, Debug)]
pub struct TorConfigurator;

impl ConfigurationInspector<ZenohConfig> for TorConfigurator {
    // inspect_config:start
    //   purpose: Project nothing from the global config; endpoint params carry everything.
    //   input: config: &ZenohConfig
    //   output: Ok("") always
    //   sideEffects: none
    fn inspect_config(&self, _config: &ZenohConfig) -> ZResult<String> {
        Ok(String::new())
    }
    // inspect_config:end
}

/// Resolve the SOCKS5 proxy `host:port` for an endpoint.
///
/// Resolution order: endpoint config parameter [`TOR_SOCKS5_ADDR`] (a
/// `host:port` or `ip:port` string, or a bare port bound to the loopback
/// default host), then [`TOR_DEFAULT_SOCKS5_ADDR`].
// socks5_addr_from:start
//   purpose: Resolve the SOCKS5 proxy address from endpoint params or the default.
//   input: config: &Config<'_> — endpoint configuration to search for TOR_SOCKS5_ADDR
//   output: ZResult<String> — "host:port" of the proxy
//   sideEffects: none
pub(crate) fn socks5_addr_from(config: &zenoh_protocol::core::endpoint::Config<'_>) -> ZResult<String> {
    if let Some(addr) = config.get(TOR_SOCKS5_ADDR) {
        if addr.parse::<std::net::SocketAddr>().is_ok() {
            return Ok(addr.to_string());
        }
        if let Some((h, p)) = addr.rsplit_once(':') {
            if !h.is_empty() && p.parse::<u16>().is_ok() {
                return Ok(addr.to_string());
            }
        }
        if let Ok(port) = addr.parse::<u16>() {
            return Ok(format!("127.0.0.1:{port}"));
        }
        bail!("Invalid tor SOCKS5 proxy address: {addr}");
    }
    Ok(TOR_DEFAULT_SOCKS5_ADDR.to_string())
}
// socks5_addr_from:end

/// Resolve the connect timeout for an endpoint.
// connect_timeout_from:start
//   purpose: Resolve the connect timeout from endpoint params or the 8-minute default.
//   input: config: &Config<'_> — endpoint configuration to search for TOR_CONNECT_TIMEOUT_SECS
//   output: ZResult<std::time::Duration>
//   sideEffects: none
pub(crate) fn connect_timeout_from(config: &zenoh_protocol::core::endpoint::Config<'_>) -> ZResult<std::time::Duration> {
    if let Some(secs) = config.get(TOR_CONNECT_TIMEOUT_SECS) {
        let n: u64 = secs
            .parse()
            .map_err(|_| zerror!("Unknown tor connect timeout argument: {secs}"))?;
        return Ok(std::time::Duration::from_secs(n));
    }
    Ok(TOR_DEFAULT_CONNECT_TIMEOUT)
}
// connect_timeout_from:end

/// Split a `tor/<host>:port` endpoint address into (host, port), requiring a
/// `.onion` host.
// split_onion_addr:start
//   purpose: Split the endpoint address into .onion host and port.
//   input: address: &Address<'_>
//   output: ZResult<(String, u16)>
//   sideEffects: none
pub(crate) fn split_onion_addr(address: &Address<'_>) -> ZResult<(String, u16)> {
    let (host, port) = address
        .as_str()
        .rsplit_once(':')
        .ok_or_else(|| zerror!("Invalid tor address (expected host:port): {}", address.as_str()))?;
    if !host.ends_with(".onion") {
        bail!("tor address host must be a .onion name: {}", address.as_str());
    }
    let port: u16 = port
        .parse()
        .map_err(|_| zerror!("Invalid tor address port: {}", address.as_str()))?;
    Ok((host.to_string(), port))
}
// split_onion_addr:end
