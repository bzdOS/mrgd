// START_AI_HEADER
// MODULE: mac-companion/zenoh-link-patched/src/lib.rs
// PURPOSE: Zenoh link routing dispatcher — maps locator prefixes (tcp/tls/obfs/ws/etc.) to their LinkManager.
// INTENT: bsdOS patched fork of zenoh-link that unconditionally wires the obfs DPI-resistant transport
//         (no feature gate required) alongside all upstream link transports (tcp, tls, quic, udp, ws, etc.).
// DEPENDENCIES: zenoh-config, zenoh-link-commons, zenoh-link-obfs (bsdOS), zenoh-link-tcp/tls/quic/udp/ws/...
// PUBLIC_API: LinkKind, LocatorInspector, LinkConfigurator, LinkManagerBuilderUnicast,
//             LinkManagerBuilderMulticast.
// END_AI_HEADER

//
// Copyright (c) 2023 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

//! ⚠️ WARNING ⚠️
//!
//! This crate is intended for Zenoh's internal use.
//!
//! [Click here for Zenoh's documentation](https://docs.rs/zenoh/latest/zenoh)
use std::collections::HashMap;

use zenoh_config::Config;
pub use zenoh_link_commons::*;
#[cfg(feature = "transport_quic")]
pub use zenoh_link_quic as quic;
#[cfg(feature = "transport_quic")]
use zenoh_link_quic::{
    LinkManagerUnicastQuic, QuicConfigurator, QuicLocatorInspector, QUIC_LOCATOR_PREFIX,
};
#[cfg(feature = "transport_quic_datagram")]
pub use zenoh_link_quic_datagram as quic_datagram;
#[cfg(all(feature = "transport_quic_datagram", not(feature = "transport_quic")))]
use zenoh_link_quic_datagram::QUIC_DATAGRAM_LOCATOR_PREFIX;
#[cfg(feature = "transport_quic_datagram")]
use zenoh_link_quic_datagram::{
    LinkManagerUnicastQuicDatagram, QuicDatagramConfigurator, QuicDatagramLocatorInspector,
};
#[cfg(feature = "transport_serial")]
pub use zenoh_link_serial as serial;
#[cfg(feature = "transport_serial")]
use zenoh_link_serial::{LinkManagerUnicastSerial, SerialLocatorInspector, SERIAL_LOCATOR_PREFIX};
#[cfg(feature = "transport_tcp")]
pub use zenoh_link_tcp as tcp;
#[cfg(feature = "transport_tcp")]
use zenoh_link_tcp::{
    LinkManagerUnicastTcp, TcpConfigurator, TcpLocatorInspector, TCP_LOCATOR_PREFIX,
};
#[cfg(feature = "transport_tls")]
pub use zenoh_link_tls as tls;
#[cfg(feature = "transport_tls")]
use zenoh_link_tls::{
    LinkManagerUnicastTls, TlsConfigurator, TlsLocatorInspector, TLS_LOCATOR_PREFIX,
};
// bsdOS: DPI-resistant AEAD link. Wired in UNCONDITIONALLY (no `transport_obfs`
// feature gate) so the `obfs/` locator prefix is always routed by the dispatcher.
// `ObfsConfigurator` is intentionally NOT imported: the obfs link projects no
// fields from the global zenoh `Config` (its PSK is supplied out-of-band), so it
// has nothing to contribute to `LinkConfigurator::configurations`.
pub use zenoh_link_obfs as obfs;
use zenoh_link_obfs::{LinkManagerUnicastObfs, ObfsLocatorInspector, OBFS_LOCATOR_PREFIX};
// bsdOS: outbound SOCKS5/.onion link. Wired in UNCONDITIONALLY (no `transport_tor`
// feature gate) so the `tor/` locator prefix is always routed by the dispatcher.
// `TorConfigurator` is intentionally NOT imported: the tor link projects no
// fields from the global config, same as obfs/scout.
pub use zenoh_link_tor as tor;
use zenoh_link_tor::{LinkManagerUnicastTor, TorLocatorInspector, TOR_LOCATOR_PREFIX};
// bsdOS: LAN-multicast AEAD link. Wired in UNCONDITIONALLY (no `transport_scout`
// feature gate) so the `scout/` locator prefix is always routed by the dispatcher.
// `ScoutConfigurator` is intentionally NOT imported: scout projects no fields from
// the global zenoh `Config` (PSK/iface/bind travel in the endpoint config string).
pub use zenoh_link_scout as scout;
use zenoh_link_scout::{
    LinkManagerMulticastScout, ScoutLocatorInspector, SCOUT_LOCATOR_PREFIX,
};
#[cfg(feature = "transport_udp")]
pub use zenoh_link_udp as udp;
#[cfg(feature = "transport_udp")]
use zenoh_link_udp::{
    LinkManagerMulticastUdp, LinkManagerUnicastUdp, UdpLocatorInspector, UDP_LOCATOR_PREFIX,
};
#[cfg(feature = "transport_unixpipe")]
pub use zenoh_link_unixpipe as unixpipe;
#[cfg(feature = "transport_unixpipe")]
use zenoh_link_unixpipe::{
    LinkManagerUnicastPipe, UnixPipeConfigurator, UnixPipeLocatorInspector, UNIXPIPE_LOCATOR_PREFIX,
};
#[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
pub use zenoh_link_unixsock_stream as unixsock_stream;
#[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
use zenoh_link_unixsock_stream::{
    LinkManagerUnicastUnixSocketStream, UnixSockStreamLocatorInspector,
    UNIXSOCKSTREAM_LOCATOR_PREFIX,
};
#[cfg(all(feature = "transport_vsock", target_os = "linux"))]
pub use zenoh_link_vsock as vsock;
#[cfg(all(feature = "transport_vsock", target_os = "linux"))]
use zenoh_link_vsock::{LinkManagerUnicastVsock, VsockLocatorInspector, VSOCK_LOCATOR_PREFIX};
#[cfg(feature = "transport_ws")]
pub use zenoh_link_ws as ws;
#[cfg(feature = "transport_ws")]
use zenoh_link_ws::{LinkManagerUnicastWs, WsLocatorInspector, WS_LOCATOR_PREFIX};
pub use zenoh_protocol::core::{EndPoint, Locator};
use zenoh_result::{bail, ZResult};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LinkKind {
    Quic,
    QuicDatagram,
    Serial,
    Tcp,
    Tls,
    Udp,
    Unixpipe,
    UnixsockStream,
    Vscock,
    Ws,
    // bsdOS: DPI-resistant AEAD link (always available, no feature gate).
    Obfs,
    // bsdOS: LAN-multicast AEAD link (always available, no feature gate).
    Scout,
    // bsdOS: outbound SOCKS5/.onion link (always available, no feature gate).
    Tor,
}

impl LinkKind {
    pub fn new_supported_links<'p>(protocols: impl Iterator<Item = &'p str>) -> Vec<LinkKind> {
        #[allow(unused_mut)]
        let mut supported_links = Vec::new();
        for p in protocols {
            match p {
                #[cfg(feature = "transport_tcp")]
                TCP_LOCATOR_PREFIX => supported_links.push(LinkKind::Tcp),
                #[cfg(feature = "transport_udp")]
                UDP_LOCATOR_PREFIX => supported_links.push(LinkKind::Udp),
                #[cfg(feature = "transport_tls")]
                TLS_LOCATOR_PREFIX => supported_links.push(LinkKind::Tls),
                #[cfg(all(feature = "transport_quic_datagram", not(feature = "transport_quic")))]
                QUIC_DATAGRAM_LOCATOR_PREFIX => supported_links.push(LinkKind::QuicDatagram),
                #[cfg(all(feature = "transport_quic", not(feature = "transport_quic_datagram")))]
                QUIC_LOCATOR_PREFIX => supported_links.push(LinkKind::Quic),
                #[cfg(all(feature = "transport_quic", feature = "transport_quic_datagram"))]
                QUIC_LOCATOR_PREFIX => {
                    supported_links.push(LinkKind::Quic);
                    supported_links.push(LinkKind::QuicDatagram);
                }
                #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
                UNIXSOCKSTREAM_LOCATOR_PREFIX => supported_links.push(LinkKind::UnixsockStream),
                #[cfg(feature = "transport_ws")]
                WS_LOCATOR_PREFIX => supported_links.push(LinkKind::Ws),
                #[cfg(feature = "transport_serial")]
                SERIAL_LOCATOR_PREFIX => supported_links.push(LinkKind::Serial),
                #[cfg(feature = "transport_unixpipe")]
                UNIXPIPE_LOCATOR_PREFIX => supported_links.push(LinkKind::Unixpipe),
                #[cfg(all(feature = "transport_vsock", target_os = "linux"))]
                VSOCK_LOCATOR_PREFIX => supported_links.push(LinkKind::Vscock),
                // bsdOS: route the `obfs/` prefix unconditionally.
                OBFS_LOCATOR_PREFIX => supported_links.push(LinkKind::Obfs),
                // bsdOS: route the `scout/` prefix unconditionally.
                SCOUT_LOCATOR_PREFIX => supported_links.push(LinkKind::Scout),
                // bsdOS: route the `tor/` prefix unconditionally.
                TOR_LOCATOR_PREFIX => supported_links.push(LinkKind::Tor),
                _ => {}
            }
        }
        supported_links
    }
}

impl TryFrom<&Locator> for LinkKind {
    type Error = zenoh_result::Error;

    // try_from:start
//   purpose: Resolve a Locator's protocol string to a LinkKind enum variant (or error if unsupported).
//   input:  locator: Zenoh locator with protocol prefix (e.g. "tcp/127.0.0.1:7447").
//   output: Ok(LinkKind) for supported protocols, Err for unknown/misconfigured protocols.
//   sideEffects: none (pure dispatch).
    fn try_from(locator: &Locator) -> Result<Self, Self::Error> {
        #[allow(unused_imports)]
        use zenoh_link_commons::LocatorInspector;
        match locator.protocol().as_str() {
            #[cfg(feature = "transport_tcp")]
            TCP_LOCATOR_PREFIX => Ok(LinkKind::Tcp),
            #[cfg(feature = "transport_udp")]
            UDP_LOCATOR_PREFIX => Ok(LinkKind::Udp),
            #[cfg(feature = "transport_tls")]
            TLS_LOCATOR_PREFIX => Ok(LinkKind::Tls),
            #[cfg(all(feature = "transport_quic_datagram", not(feature = "transport_quic")))]
            QUIC_DATAGRAM_LOCATOR_PREFIX => {
                if !QuicDatagramLocatorInspector.is_reliable(locator)? {
                    Ok(LinkKind::QuicDatagram)
                } else {
                    Err(zenoh_result::zerror!("Attempted to use a reliable QUIC link without enabling the transport_quic feature").into())
                }
            }
            #[cfg(all(feature = "transport_quic", not(feature = "transport_quic_datagram")))]
            QUIC_LOCATOR_PREFIX => {
                if QuicLocatorInspector.is_reliable(locator)? {
                    Ok(LinkKind::Quic)
                } else {
                    Err(zenoh_result::zerror!("Cannot use unreliable QUIC without enabling the transport_quic_datagram feature").into())
                }
            }
            #[cfg(all(feature = "transport_quic", feature = "transport_quic_datagram"))]
            QUIC_LOCATOR_PREFIX => {
                if QuicLocatorInspector.is_reliable(locator)? {
                    Ok(LinkKind::Quic)
                } else {
                    Ok(LinkKind::QuicDatagram)
                }
            }
            #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
            UNIXSOCKSTREAM_LOCATOR_PREFIX => Ok(LinkKind::UnixsockStream),
            #[cfg(feature = "transport_ws")]
            WS_LOCATOR_PREFIX => Ok(LinkKind::Ws),
            #[cfg(feature = "transport_serial")]
            SERIAL_LOCATOR_PREFIX => Ok(LinkKind::Serial),
            #[cfg(feature = "transport_unixpipe")]
            UNIXPIPE_LOCATOR_PREFIX => Ok(LinkKind::Unixpipe),
            #[cfg(all(feature = "transport_vsock", target_os = "linux"))]
            VSOCK_LOCATOR_PREFIX => Ok(LinkKind::Vscock),
            // bsdOS: `obfs/` locators are always dispatchable.
            OBFS_LOCATOR_PREFIX => Ok(LinkKind::Obfs),
            // bsdOS: `scout/` locators are always dispatchable (multicast side).
            SCOUT_LOCATOR_PREFIX => Ok(LinkKind::Scout),
            // bsdOS: `tor/` locators are always dispatchable (outbound side).
            TOR_LOCATOR_PREFIX => Ok(LinkKind::Tor),
            _ => bail!(
                "Unicast not supported for {} protocol",
                locator.protocol().as_str()
            ),
        }
    }
    // try_from:end
}

impl TryFrom<&EndPoint> for LinkKind {
    type Error = zenoh_result::Error;

    // try_from:start
//   purpose: Resolve an EndPoint to LinkKind by converting to Locator first.
//   input:  endpoint: Zenoh endpoint with protocol + address.
//   output: Ok(LinkKind) or Err if protocol unsupported.
//   sideEffects: none (pure delegation to Locator::try_from).
    fn try_from(endpoint: &EndPoint) -> Result<Self, Self::Error> {
        LinkKind::try_from(&endpoint.to_locator())
    }
    // try_from:end
}

pub const ALL_SUPPORTED_LINKS: &[LinkKind] = &[
    #[cfg(feature = "transport_quic")]
    LinkKind::Quic,
    #[cfg(feature = "transport_quic_datagram")]
    LinkKind::QuicDatagram,
    #[cfg(feature = "transport_tcp")]
    LinkKind::Tcp,
    #[cfg(feature = "transport_tls")]
    LinkKind::Tls,
    #[cfg(feature = "transport_udp")]
    LinkKind::Udp,
    #[cfg(feature = "transport_ws")]
    LinkKind::Ws,
    #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
    LinkKind::UnixsockStream,
    #[cfg(feature = "transport_serial")]
    LinkKind::Serial,
    #[cfg(feature = "transport_unixpipe")]
    LinkKind::Unixpipe,
    #[cfg(all(feature = "transport_vsock", target_os = "linux"))]
    LinkKind::Vscock,
    // bsdOS: obfs link is always supported (no feature gate).
    LinkKind::Obfs,
    // bsdOS: scout link is always supported (no feature gate).
    LinkKind::Scout,
    // bsdOS: tor link is always supported (no feature gate).
    LinkKind::Tor,
];

#[derive(Default, Clone)]
pub struct LocatorInspector {
    #[cfg(feature = "transport_quic")]
    quic_inspector: QuicLocatorInspector,
    #[cfg(feature = "transport_quic_datagram")]
    quic_datagram_inspector: QuicDatagramLocatorInspector,
    #[cfg(feature = "transport_tcp")]
    tcp_inspector: TcpLocatorInspector,
    #[cfg(feature = "transport_tls")]
    tls_inspector: TlsLocatorInspector,
    #[cfg(feature = "transport_udp")]
    udp_inspector: UdpLocatorInspector,
    #[cfg(feature = "transport_ws")]
    ws_inspector: WsLocatorInspector,
    #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
    unixsock_stream_inspector: UnixSockStreamLocatorInspector,
    #[cfg(feature = "transport_serial")]
    serial_inspector: SerialLocatorInspector,
    #[cfg(feature = "transport_unixpipe")]
    unixpipe_inspector: UnixPipeLocatorInspector,
    #[cfg(all(feature = "transport_vsock", target_os = "linux"))]
    vsock_inspector: VsockLocatorInspector,
    // bsdOS: obfs inspector is always present (no feature gate).
    obfs_inspector: ObfsLocatorInspector,
    // bsdOS: scout inspector is always present (no feature gate).
    scout_inspector: ScoutLocatorInspector,
    // bsdOS: tor inspector is always present (no feature gate).
    tor_inspector: TorLocatorInspector,
}
impl LocatorInspector {
    // is_reliable:start
//   purpose: Query whether the transport for a given locator is reliable via the appropriate inspector.
//   input:  self: LocatorInspector (holds per-transport inspectors), locator: target locator.
//   output: Ok(true) for stream-oriented transports (tcp, tls, obfs, quic), Ok(false) for datagram (udp).
//   sideEffects: none (pure dispatch to per-transport inspector).
    pub fn is_reliable(&self, locator: &Locator) -> ZResult<bool> {
        #[allow(unused_imports)]
        use zenoh_link_commons::LocatorInspector;
        match LinkKind::try_from(locator)? {
            #[cfg(feature = "transport_tcp")]
            LinkKind::Tcp => self.tcp_inspector.is_reliable(locator),
            #[cfg(feature = "transport_udp")]
            LinkKind::Udp => self.udp_inspector.is_reliable(locator),
            #[cfg(feature = "transport_tls")]
            LinkKind::Tls => self.tls_inspector.is_reliable(locator),
            #[cfg(feature = "transport_quic")]
            LinkKind::Quic => self.quic_inspector.is_reliable(locator),
            #[cfg(feature = "transport_quic_datagram")]
            LinkKind::QuicDatagram => self.quic_datagram_inspector.is_reliable(locator),
            #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
            LinkKind::UnixsockStream => self.unixsock_stream_inspector.is_reliable(locator),
            #[cfg(feature = "transport_ws")]
            LinkKind::Ws => self.ws_inspector.is_reliable(locator),
            #[cfg(feature = "transport_serial")]
            LinkKind::Serial => self.serial_inspector.is_reliable(locator),
            #[cfg(feature = "transport_unixpipe")]
            LinkKind::Unixpipe => self.unixpipe_inspector.is_reliable(locator),
            #[cfg(all(feature = "transport_vsock", target_os = "linux"))]
            LinkKind::Vscock => self.vsock_inspector.is_reliable(locator),
            // bsdOS: obfs reliability (defaults to reliable; runs over TCP).
            LinkKind::Obfs => self.obfs_inspector.is_reliable(locator),
            // bsdOS: scout is a datagram transport, never reliable.
            LinkKind::Scout => self.scout_inspector.is_reliable(locator),
            // bsdOS: tor reliability (defaults to reliable; runs over TCP via SOCKS5).
            LinkKind::Tor => self.tor_inspector.is_reliable(locator),
            #[allow(unreachable_patterns)]
            _ => unreachable!(),
        }
    }
    // is_reliable:end

    // is_multicast:start
//   purpose: Query whether the transport for a given locator supports multicast via the appropriate inspector.
//   input:  self: LocatorInspector, locator: target locator.
//   output: Ok(true) for multicast transports (udp), Ok(false) for unicast-only (tcp, tls, obfs, etc.).
//   sideEffects: none (pure async dispatch to per-transport inspector).
    pub async fn is_multicast(&self, locator: &Locator) -> ZResult<bool> {
        #[allow(unused_imports)]
        use zenoh_link_commons::LocatorInspector;
        match LinkKind::try_from(locator)? {
            #[cfg(feature = "transport_tcp")]
            LinkKind::Tcp => self.tcp_inspector.is_multicast(locator).await,
            #[cfg(feature = "transport_udp")]
            LinkKind::Udp => self.udp_inspector.is_multicast(locator).await,
            #[cfg(feature = "transport_tls")]
            LinkKind::Tls => self.tls_inspector.is_multicast(locator).await,
            #[cfg(feature = "transport_quic")]
            LinkKind::Quic => self.quic_inspector.is_multicast(locator).await,
            #[cfg(feature = "transport_quic_datagram")]
            LinkKind::QuicDatagram => self.quic_datagram_inspector.is_multicast(locator).await,
            #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
            LinkKind::UnixsockStream => self.unixsock_stream_inspector.is_multicast(locator).await,
            #[cfg(feature = "transport_ws")]
            LinkKind::Ws => self.ws_inspector.is_multicast(locator).await,
            #[cfg(feature = "transport_serial")]
            LinkKind::Serial => self.serial_inspector.is_multicast(locator).await,
            #[cfg(feature = "transport_unixpipe")]
            LinkKind::Unixpipe => self.unixpipe_inspector.is_multicast(locator).await,
            #[cfg(all(feature = "transport_vsock", target_os = "linux"))]
            LinkKind::Vscock => self.vsock_inspector.is_multicast(locator).await,
            // bsdOS: obfs is unicast-only (always returns false).
            LinkKind::Obfs => self.obfs_inspector.is_multicast(locator).await,
            // bsdOS: scout is multicast by construction.
            LinkKind::Scout => self.scout_inspector.is_multicast(locator).await,
            // bsdOS: tor is unicast-only (always returns false).
            LinkKind::Tor => self.tor_inspector.is_multicast(locator).await,
            #[allow(unreachable_patterns)]
            _ => unreachable!(),
        }
    }
    // is_multicast:end
}
#[derive(Default)]
pub struct LinkConfigurator {
    #[cfg(feature = "transport_tcp")]
    tcp_inspector: TcpConfigurator,
    #[cfg(feature = "transport_quic_datagram")]
    quic_datagram_inspector: QuicDatagramConfigurator,
    #[cfg(feature = "transport_quic")]
    quic_inspector: QuicConfigurator,
    #[cfg(feature = "transport_tls")]
    tls_inspector: TlsConfigurator,
    #[cfg(feature = "transport_unixpipe")]
    unixpipe_inspector: UnixPipeConfigurator,
}

impl LinkConfigurator {
    #[allow(unused_variables, unused_mut)]
    // configurations:start
//   purpose: Project the global Zenoh config into per-transport config parameter strings (for tcp, tls, quic).
//   input:  self: LinkConfigurator, config: global Zenoh Config reference.
//   output: (supported: HashMap<LinkKind, String>, errors: HashMap<LinkKind, Error>) — per-transport config strings.
//   sideEffects: none (pure projection, no I/O).
    pub fn configurations(
        &self,
        config: &Config,
    ) -> (
        HashMap<LinkKind, String>,
        HashMap<LinkKind, zenoh_result::Error>,
    ) {
        let mut configs = HashMap::<LinkKind, String>::new();
        let mut errors = HashMap::<LinkKind, zenoh_result::Error>::new();
        let mut insert_config = |kind: LinkKind, cfg: ZResult<String>| match cfg {
            Ok(v) => {
                configs.insert(kind, v);
            }
            Err(e) => {
                errors.insert(kind, e);
            }
        };
        #[cfg(feature = "transport_tcp")]
        {
            insert_config(LinkKind::Tcp, self.tcp_inspector.inspect_config(config));
        }
        #[cfg(feature = "transport_quic_datagram")]
        {
            insert_config(
                LinkKind::QuicDatagram,
                self.quic_datagram_inspector.inspect_config(config),
            );
        }
        #[cfg(feature = "transport_quic")]
        {
            insert_config(LinkKind::Quic, self.quic_inspector.inspect_config(config));
        }
        #[cfg(feature = "transport_tls")]
        {
            insert_config(LinkKind::Tls, self.tls_inspector.inspect_config(config));
        }
        #[cfg(feature = "transport_unixpipe")]
        {
            insert_config(
                LinkKind::Unixpipe,
                self.unixpipe_inspector.inspect_config(config),
            );
        }
        (configs, errors)
    }
    // configurations:end
}

/*************************************/
/*             UNICAST               */
/*************************************/

pub struct LinkManagerBuilderUnicast;

impl LinkManagerBuilderUnicast {
    // make:start
//   purpose: Construct a LinkManagerUnicast for the given endpoint's protocol (dispatch by LinkKind).
//   input:  _manager: channel sender for new links, endpoint: target endpoint with protocol + address.
//   output: Ok(Arc<dyn LinkManagerUnicastTrait>) for supported protocols, Err for unsupported.
//   sideEffects: none (pure construction — no network I/O at build time).
    pub fn make(
        _manager: NewLinkChannelSender,
        endpoint: &EndPoint,
    ) -> ZResult<LinkManagerUnicast> {
        #[allow(unused_imports)]
        use zenoh_link_commons::LocatorInspector;
        match LinkKind::try_from(endpoint)? {
            #[cfg(feature = "transport_tcp")]
            LinkKind::Tcp => Ok(std::sync::Arc::new(LinkManagerUnicastTcp::new(_manager))),
            #[cfg(feature = "transport_udp")]
            LinkKind::Udp => Ok(std::sync::Arc::new(LinkManagerUnicastUdp::new(_manager))),
            #[cfg(feature = "transport_tls")]
            LinkKind::Tls => Ok(std::sync::Arc::new(LinkManagerUnicastTls::new(_manager))),
            #[cfg(feature = "transport_quic_datagram")]
            LinkKind::QuicDatagram => Ok(std::sync::Arc::new(LinkManagerUnicastQuicDatagram::new(
                _manager,
            ))),
            #[cfg(feature = "transport_quic")]
            LinkKind::Quic => Ok(std::sync::Arc::new(LinkManagerUnicastQuic::new(_manager))),
            #[cfg(all(feature = "transport_unixsock-stream", target_family = "unix"))]
            LinkKind::UnixsockStream => Ok(std::sync::Arc::new(
                LinkManagerUnicastUnixSocketStream::new(_manager),
            )),
            #[cfg(feature = "transport_ws")]
            LinkKind::Ws => Ok(std::sync::Arc::new(LinkManagerUnicastWs::new(_manager))),
            #[cfg(feature = "transport_serial")]
            LinkKind::Serial => Ok(std::sync::Arc::new(LinkManagerUnicastSerial::new(_manager))),
            #[cfg(feature = "transport_unixpipe")]
            LinkKind::Unixpipe => Ok(std::sync::Arc::new(LinkManagerUnicastPipe::new(_manager))),
            #[cfg(all(feature = "transport_vsock", target_os = "linux"))]
            LinkKind::Vscock => Ok(std::sync::Arc::new(LinkManagerUnicastVsock::new(_manager))),
            // bsdOS: construct the obfs link manager (always wired, no feature gate).
            LinkKind::Obfs => Ok(std::sync::Arc::new(LinkManagerUnicastObfs::new(_manager))),
            // bsdOS: construct the tor link manager (always wired, no feature gate).
            LinkKind::Tor => Ok(std::sync::Arc::new(LinkManagerUnicastTor::new(_manager))),
            #[allow(unreachable_patterns)]
            _ => unreachable!(),
        }
    }
    // make:end
}

/*************************************/
/*            MULTICAST              */
/*************************************/

pub struct LinkManagerBuilderMulticast;

impl LinkManagerBuilderMulticast {
    // make:start
//   purpose: Construct a multicast LinkManager for the given LinkKind (currently only UDP supported).
//   input:  link_kind: target LinkKind variant.
//   output: Ok(Arc<LinkManagerMulticastUdp>) for UDP, Err("Multicast not supported") for all others.
//   sideEffects: none (pure construction).
    pub fn make(link_kind: LinkKind) -> ZResult<LinkManagerMulticast> {
        match link_kind {
            #[cfg(feature = "transport_udp")]
            LinkKind::Udp => Ok(std::sync::Arc::new(LinkManagerMulticastUdp)),
            // bsdOS: construct the scout multicast link manager (always wired).
            LinkKind::Scout => Ok(std::sync::Arc::new(LinkManagerMulticastScout)),
            _ => bail!("Multicast not supported for link {link_kind:?}"),
        }
    }
    // make:end
}
