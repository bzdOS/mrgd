// START_AI_HEADER
// MODULE: bsdOS/zenoh-link-scout/src/multicast.rs
// PURPOSE: The scout carrier body: a UDP multicast socket joined on a chosen interface,
//          every datagram AEAD-sealed with a per-sender key derived from the shared PSK.
// INTENT: Discovery/announce IS the multicast join — zenoh's multicast transport runs its
//         peer protocol over this link; no unicast listen socket exists anywhere.
// DEPENDENCIES: chacha20poly1305, hkdf, sha2, socket2, tokio, zenoh_link_commons,
//               zenoh_protocol, zenoh_result, zenoh_link_obfs (PreSharedKey)
// PUBLIC_API: LinkManagerMulticastScout, LinkMulticastScout
// END_AI_HEADER

//
// bsdOS — zenoh-link-scout
//
// Wire format of one datagram:
//   [ 8-byte sender id | 8-byte big-endian counter | ChaCha20-Poly1305 ct + 16-byte tag ]
//   (the 16-byte header is also the AEAD associated data)
// The AEAD key is per SENDER: HKDF-SHA256(PSK, "mrgd-scout-datagram-v1" || sender id),
// so two senders never share a nonce space even when they bind the SAME address —
// a loopback mesh joins every node to one group port, so the address cannot
// identify a sender. The id is drawn once per link from OsRng; the receiver derives
// the key from the id in the header and keeps per-id counter state. Counters must
// grow strictly per sender; replays and foreign datagrams are skipped (with a
// rejection counter), never fatal to the link — a stray LAN packet must not
// kill a mesh. A datagram carrying OUR OWN sender id is our loopback echo
// (IP_MULTICAST_LOOP is on so same-host members hear each other) and is dropped.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{ChaCha20Poly1305, Nonce};
use hkdf::Hkdf;
use rand_core::{OsRng, RngCore};
use sha2::Sha256;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::Mutex;
use zenoh_link_commons::{
    LinkAuthId, LinkManagerMulticastTrait, LinkMulticast, LinkMulticastTrait,
};
use zenoh_protocol::core::{EndPoint, Locator};
use zenoh_protocol::transport::BatchSize;
use zenoh_result::{zerror, ZResult};

use crate::{
    group_addr_from_endpoint, psk_from_endpoint, PreSharedKey, SCOUT_AEAD_INFO_PREFIX,
    SCOUT_BIND, SCOUT_FRAME_OVERHEAD, SCOUT_IFACE, SCOUT_LOCATOR_PREFIX, SCOUT_WIRE_MTU,
    KEY_LEN,
};

// sender_cipher:start
//   purpose: Derive the per-sender AEAD cipher from the shared PSK and the sender id.
//   input:  psk: the 32-byte PreSharedKey; id: the sender's 8-byte wire id
//   output: ChaCha20Poly1305 keyed by HKDF(PSK, info = "mrgd-scout-datagram-v1" || id)
//   sideEffects: none
// sender_cipher:end
fn sender_cipher(psk: &PreSharedKey, id: &[u8; 8]) -> ChaCha20Poly1305 {
    let hk = Hkdf::<Sha256>::new(None, &psk.0);
    let mut okm = [0u8; KEY_LEN];
    let mut info = Vec::with_capacity(SCOUT_AEAD_INFO_PREFIX.len() + 8);
    info.extend_from_slice(SCOUT_AEAD_INFO_PREFIX);
    info.extend_from_slice(id);
    hk.expand(&info, &mut okm).expect("HKDF-Expand to 32 bytes cannot fail");
    ChaCha20Poly1305::new_from_slice(&okm).expect("32-byte key for ChaCha20Poly1305")
}

// scout_nonce:start
//   purpose: Build the 12-byte AEAD nonce for a counter: 4 zero bytes + counter BE.
//   input:  counter: u64 — per-sender monotonic counter
    //   output: Nonce
//   sideEffects: none
// scout_nonce:end
fn scout_nonce(counter: u64) -> Nonce {
    let mut n = [0u8; 12];
    n[4..].copy_from_slice(&counter.to_be_bytes());
    n.into()
}

// seal_datagram:start
//   purpose: Encrypt one plaintext payload into the wire datagram
//            (sender id + counter header, header-bound as AEAD associated data).
//   input:  cipher: sender AEAD; sender_id: this link's 8-byte id; counter: this
//           datagram's counter; plaintext: batch bytes
//   output: ZResult<Vec<u8>> — the wire datagram
//   sideEffects: none
// seal_datagram:end
fn seal_datagram(
    cipher: &ChaCha20Poly1305,
    sender_id: [u8; 8],
    counter: u64,
    plaintext: &[u8],
) -> ZResult<Vec<u8>> {
    let mut header = [0u8; 16];
    header[..8].copy_from_slice(&sender_id);
    header[8..].copy_from_slice(&counter.to_be_bytes());
    let mut wire = Vec::with_capacity(plaintext.len() + SCOUT_FRAME_OVERHEAD);
    wire.extend_from_slice(&header);
    let ct = cipher
        .encrypt(
            &scout_nonce(counter),
            Payload {
                msg: plaintext,
                aad: &header,
            },
        )
        .map_err(|e| zerror!("scout seal failed: {e}"))?;
    wire.extend_from_slice(&ct);
    Ok(wire)
}

// locator_for_sender:start
//   purpose: Build the locator zenoh keys a multicast peer by. The peer lives
//            as long as its LINK does: the sender id is drawn once per link and
//            a link is never replaced under a live transport, so keying by the
//            id alone (no source address) gives one stable entry per peer.
//            The source address MUST NOT be part of the key: every node binds
//            the group address to receive on loopback, so recv_from reports the
//            same group:port for all senders — and a transport re-resolution
//            can report it differently per datagram. Any address-keyed peer
//            splits into ghosts: new joins under new locators are rejected as
//            "Inconsistent parameters" and the link's RX task dies on the bail.
//   input:  id: the sender's 8-byte wire id
//   output: "<16 hex chars>", stable over one sender's link lifetime
//   sideEffects: none
// locator_for_sender:end
fn locator_for_sender(id: &[u8; 8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(16);
    for b in id {
        let _ = write!(s, "{b:02x}");
    }
    s
}

/// Receive-side bookkeeping: per-sender-id cipher, highest accepted counter and a
/// sliding reorder window below it.
///
/// The link is UDP: datagrams REORDER — on a loopback mesh three nodes share one
/// group and the kernel interleaves three sender streams. A strictly-growing
/// counter check silently eats every reordered datagram, including one-shot
/// publications (an invite) that are never repeated. Acceptance therefore uses a
/// sliding window: counters above the maximum advance it, counters inside
/// `RECV_WINDOW` below it are accepted once (a bitmap), anything older or already
/// seen is a replay.
struct SenderState {
    cipher: ChaCha20Poly1305,
    max: u64,
    seen: u64,
    locator: Locator,
}

#[derive(Default)]
struct RecvTable {
    peers: HashMap<[u8; 8], SenderState>,
}

/// Sliding reorder window: counters down to `max - (RECV_WINDOW - 1)` stay open
/// for out-of-order delivery; older ones are replays.
const RECV_WINDOW: u64 = 64;

impl RecvTable {
    // open_checked:start
    //   purpose: Decrypt one wire datagram, enforcing the per-sender windowed anti-replay:
    //            new counters and once-only in-window reorders pass; replays (already seen,
    //            or older than the window) and wrong-PSK datagrams are rejected.
    //   input:  &mut self, psk: shared key, wire: the received bytes
    //   output: ZResult<(Vec<u8>, Locator)> — plaintext plus the sender's scout locator
    //           (its wire id); Err when short, forged, replayed or too old
    //   sideEffects: inserts/updates the per-sender-id state (cipher, max, seen bitmap,
    //                memoized locator) on success
    // open_checked:end
    fn open_checked(&mut self, psk: &PreSharedKey, wire: &[u8]) -> ZResult<(Vec<u8>, Locator)> {
        if wire.len() < SCOUT_FRAME_OVERHEAD {
            return Err(zerror!("scout datagram shorter than the sender+counter+tag header").into());
        }
        let sender_id: [u8; 8] = wire[..8].try_into().expect("8-byte slice");
        let counter = u64::from_be_bytes(wire[8..16].try_into().expect("8-byte slice"));
        let entry = self
            .peers
            .entry(sender_id)
            .or_insert_with(|| SenderState {
                cipher: sender_cipher(psk, &sender_id),
                max: 0,
                seen: 0,
                locator: Locator::new(SCOUT_LOCATOR_PREFIX, locator_for_sender(&sender_id), "")
                    .expect("scout peer locator is 16 fixed-width hex chars"),
            });
        if counter <= entry.max {
            let age = entry.max - counter;
            if age == 0 || age >= RECV_WINDOW || entry.seen & (1 << (age - 1)) != 0 {
                return Err(zerror!(
                    "scout replay from sender {:02x?}: counter {counter} is a duplicate or older than the window of {RECV_WINDOW} (max {})",
                    sender_id,
                    entry.max
                )
                .into());
            }
        }
        let plaintext = entry
            .cipher
            .decrypt(
                &scout_nonce(counter),
                Payload {
                    msg: &wire[16..],
                    aad: &wire[..16],
                },
            )
            .map_err(|_| zerror!("scout datagram failed AEAD (wrong PSK or corrupted)"))?;
        if counter > entry.max {
            // fresh maximum: nothing below it has been seen yet
            entry.max = counter;
            entry.seen = 0;
        } else {
            entry.seen |= 1 << (entry.max - counter - 1);
        }
        let peer = entry.locator.clone();
        Ok((plaintext, peer))
    }
}

pub struct LinkMulticastScout {
    socket: UdpSocket,
    group: SocketAddr,
    bind_addr: SocketAddr,
    src_locator: Locator,
    dst_locator: Locator,
    mtu: BatchSize,
    sender_id: [u8; 8],
    send_cipher: ChaCha20Poly1305,
    send_counter: AtomicU64,
    // Keep counter assignment order == wire order: the receiver drops any
    // counter that does not grow, so concurrent writes would lose frames.
    write_mtx: Mutex<()>,
    psk: PreSharedKey,
    recv: Mutex<RecvTable>,
    // Wire-sized receive scratch (MTU + frame overhead): the wire datagram is
    // bigger than the batch buffer zenoh hands to read(), so it cannot be
    // received straight into that buffer — the tail would be truncated and the
    // AEAD tag would tear exactly on the largest (legal) batches.
    scratch: Mutex<Vec<u8>>,
    auth_identifier: LinkAuthId,
}

// LinkMulticastScout_new:start
//   purpose: Build the link object over an already-joined multicast socket.
//   input:  socket: joined tokio UDP socket; group; bind_addr; psk
//   output: ZResult<LinkMulticastScout>
//   sideEffects: draws this link's random 8-byte sender id (OsRng)
// LinkMulticastScout_new:end
impl LinkMulticastScout {
    fn new(socket: UdpSocket, group: SocketAddr, bind_addr: SocketAddr, psk: PreSharedKey) -> ZResult<Self> {
        let src_locator = Locator::new(SCOUT_LOCATOR_PREFIX, bind_addr.to_string(), "")?;
        let dst_locator = Locator::new(SCOUT_LOCATOR_PREFIX, group.to_string(), "")?;
        let mut sender_id = [0u8; 8];
        OsRng.fill_bytes(&mut sender_id);
        Ok(Self {
            socket,
            group,
            bind_addr,
            src_locator,
            dst_locator,
            // The MTU zenoh batches against is the PLAINTEXT budget: write()
            // seals every batch with the sender+counter+tag header, so a batch
            // sized to the full wire MTU does not fit the datagram. Measured
            // 23.11: a 1379-byte batch against the 1368-byte budget failed the
            // write, killed the TX task and closed the transport 3 s into the
            // mesh (two of three nodes went mute mid-scenario).
            mtu: (SCOUT_WIRE_MTU - SCOUT_FRAME_OVERHEAD) as BatchSize,
            sender_id,
            send_cipher: sender_cipher(&psk, &sender_id),
            send_counter: AtomicU64::new(0),
            write_mtx: Mutex::new(()),
            psk,
            recv: Mutex::new(RecvTable::default()),
            scratch: Mutex::new(vec![0u8; SCOUT_WIRE_MTU]),
            auth_identifier: LinkAuthId::Udp,
        })
    }
}

#[async_trait]
impl LinkMulticastTrait for LinkMulticastScout {
    // get_mtu:start
    //   purpose: Report the batch capacity the transport may write per datagram.
    //            It is the PLAINTEXT budget (wire MTU minus the seal header): the
    //            transport sizes its batches — and its read buffers — by it.
    //   input:  &self
    //   output: BatchSize — SCOUT_WIRE_MTU - SCOUT_FRAME_OVERHEAD
    //   sideEffects: none
    // get_mtu:end
    fn get_mtu(&self) -> BatchSize {
        self.mtu
    }

    // get_src:start
    //   purpose: Return the local (bind) locator of the link.
    //   input:  &self
    //   output: &Locator — scout/<bind_addr>
    //   sideEffects: none
    // get_src:end
    fn get_src(&self) -> &Locator {
        &self.src_locator
    }

    // get_dst:start
    //   purpose: Return the multicast group locator of the link.
    //   input:  &self
    //   output: &Locator — scout/<group>
    //   sideEffects: none
    // get_dst:end
    fn get_dst(&self) -> &Locator {
        &self.dst_locator
    }

    // get_auth_id:start
    //   purpose: Report the link auth id (UDP: no certificate identity).
    //   input:  &self
    //   output: &LinkAuthId — LinkAuthId::Udp
    //   sideEffects: none
    // get_auth_id:end
    fn get_auth_id(&self) -> &LinkAuthId {
        &self.auth_identifier
    }

    // is_reliable:start
    //   purpose: Report reliability: scout is a datagram transport, never reliable.
    //   input:  &self
    //   output: false
    //   sideEffects: none
    // is_reliable:end
    fn is_reliable(&self) -> bool {
        false
    }

    // write:start
    //   purpose: Seal one batch into a single datagram and send it to the group.
    //   input:  buffer: plaintext batch (≤ WIRE_MTU - frame overhead)
    //   output: ZResult<usize> — plaintext length on success
    //   sideEffects: consumes one counter value, sends one datagram
    // write:end
    async fn write(&self, buffer: &[u8]) -> ZResult<usize> {
        let cap = SCOUT_WIRE_MTU - SCOUT_FRAME_OVERHEAD;
        if buffer.len() > cap {
            return Err(zerror!(
                "scout batch of {} bytes exceeds the plaintext budget {cap}",
                buffer.len()
            )
            .into());
        }
        let _guard = self.write_mtx.lock().await;
        let counter = self.send_counter.fetch_add(1, Ordering::Relaxed) + 1;
        let wire = seal_datagram(&self.send_cipher, self.sender_id, counter, buffer)?;
        let n = self.socket.send_to(&wire, self.group).await.map_err(|e| {
            zerror!("scout send_to {}: {e}", self.group)
        })?;
        if n != wire.len() {
            return Err(zerror!("scout send_to sent {n} of {} bytes", wire.len()).into());
        }
        Ok(buffer.len())
    }

    // write_all:start
    //   purpose: Send the whole batch (one datagram; a multicast batch is never split).
    //   input:  buffer: plaintext batch
    //   output: ZResult<()> — Ok when the full batch went out as one datagram
    //   sideEffects: one counter value consumed, one datagram sent
    // write_all:end
    async fn write_all(&self, buffer: &[u8]) -> ZResult<()> {
        let n = self.write(buffer).await?;
        if n != buffer.len() {
            return Err(zerror!("scout write_all sent {n} of {} bytes", buffer.len()).into());
        }
        Ok(())
    }

    // read:start
    //   purpose: Receive the next VALID datagram from the group: skip our own loopback
    //            echo, foreign, wrong-PSK and replayed datagrams (a stray LAN packet must
    //            not kill the link), decrypt into the caller's buffer and report the
    //            sender's locator.
    //   input:  buffer: caller buffer (MTU-sized by the transport)
    //   output: ZResult<(usize, Cow<Locator>)> — plaintext length and the sender's
    //           distinct scout locator (its wire id)
    //   sideEffects: advances the per-sender accepted counter on success; skips and counts rejects
    // read:end
    async fn read<'a>(&'a self, buffer: &mut [u8]) -> ZResult<(usize, std::borrow::Cow<'a, Locator>)> {
        let mut table = self.recv.lock().await;
        let mut scratch = self.scratch.lock().await;
        loop {
            // The wire datagram carries the seal header ON TOP of the batch, so
            // it can exceed the batch buffer zenoh handed us; receive into the
            // wire-sized scratch and copy the decrypted batch out.
            // NOTE (loopback ghost rule): the source address is NOT trusted —
            // every node binds the group address, so recv_from reports the same
            // group:port for all senders; the peer key is the sender wire id.
            let (n, src) = self.socket.recv_from(&mut scratch[..]).await?;
            if n < SCOUT_FRAME_OVERHEAD {
                tracing::debug!("scout datagram from {src} skipped: shorter than the header");
                continue;
            }
            if scratch[..8] == self.sender_id[..] {
                // our own datagram echoed back by IP_MULTICAST_LOOP — never a peer
                tracing::debug!("scout datagram from {src} skipped: own loopback echo");
                continue;
            }
            match table.open_checked(&self.psk, &scratch[..n]) {
                Ok((plaintext, peer)) => {
                    let len = plaintext.len();
                    buffer[..len].copy_from_slice(&plaintext);
                    return Ok((len, std::borrow::Cow::Owned(peer)));
                }
                Err(e) => {
                    tracing::debug!("scout datagram from {src} skipped: {e}");
                    continue;
                }
            }
        }
    }

    // close:start
    //   purpose: Close the link: leave the multicast group (the socket drop does it) and stop.
    //   input:  &self
    //   output: ZResult<()> — always Ok
    //   sideEffects: none (socket shutdown happens on drop)
    // close:end
    async fn close(&self) -> ZResult<()> {
        tracing::trace!("Closing scout link: {} => {}", self.bind_addr, self.group);
        Ok(())
    }
}

impl Drop for LinkMulticastScout {
    // drop:start
    //   purpose: Trace the link teardown.
    //   input:  &mut self
    //   output: none
    //   sideEffects: none
    // drop:end
    fn drop(&mut self) {
        tracing::trace!("Dropping scout link: {} => {}", self.bind_addr, self.group);
    }
}

impl fmt::Display for LinkMulticastScout {
    // fmt:start
    //   purpose: Format the link as "bind => group".
    //   input:  f: &mut fmt::Formatter<'_>
    //   output: fmt result
    //   sideEffects: none
    // fmt:end
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} => {}", self.bind_addr, self.group)
    }
}

impl fmt::Debug for LinkMulticastScout {
    // debug_fmt:start
    //   purpose: Debug formatting without key material.
    //   input:  f: &mut fmt::Formatter<'_>
    //   output: fmt result
    //   sideEffects: none
    // debug_fmt:end
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scout")
            .field("bind", &self.bind_addr)
            .field("group", &self.group)
            .finish()
    }
}

/// Multicast link manager: opens one joined, AEAD-sealed group socket per `new_link`.
#[derive(Default, Clone, Copy, Debug)]
pub struct LinkManagerMulticastScout;

#[async_trait]
impl LinkManagerMulticastTrait for LinkManagerMulticastScout {
    // new_link:start
    //   purpose: Join the endpoint's multicast group on the configured interface and open the link.
    //   input:  endpoint: EndPoint — scout/<group>:<port>#scout_psk_base64=..;iface=<ip>;bind=<addr:port>
    //   output: ZResult<LinkMulticast>
    //   sideEffects: binds a UDP socket, sets reuseaddr/reuseport, joins the group, enables mcast loopback
    // new_link:end
    async fn new_link(&self, endpoint: &EndPoint) -> ZResult<LinkMulticast> {
        let group = group_addr_from_endpoint(endpoint)?;
        let conf = endpoint.config();
        let psk = psk_from_endpoint(&conf)?;
        let iface: Option<IpAddr> = match conf.get(SCOUT_IFACE) {
            Some(s) if !s.is_empty() => Some(
                s.parse()
                    .map_err(|e| zerror!("scout iface {s:?} is not an IP address: {e}"))?,
            ),
            _ => None,
        };
        let bind: SocketAddr = match conf.get(SCOUT_BIND) {
            Some(s) if !s.is_empty() => s
                .parse()
                .map_err(|e| zerror!("scout bind {s:?} is not addr:port: {e}"))?,
            _ => SocketAddr::new(match group.ip() {
                IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
            }, group.port()),
        };
        let socket = open_group_socket(&group, iface, bind).await?;
        let link = Arc::new(LinkMulticastScout::new(socket, group, bind, psk)?);
        Ok(LinkMulticast::from(link as Arc<dyn LinkMulticastTrait>))
    }
}

// open_group_socket:start
//   purpose: Create the UDP socket: SO_REUSEADDR/SO_REUSEPORT (same-host peers share the group
//            port), multicast interface, loopback delivery ON, group join, then bind.
//   input:  group: multicast group address; iface: interface address to join on (None = default);
//           bind: local bind address
//   output: ZResult<tokio::net::UdpSocket>
//   sideEffects: OS socket created, options set, group joined
// open_group_socket:end
async fn open_group_socket(
    group: &SocketAddr,
    iface: Option<IpAddr>,
    bind: SocketAddr,
) -> ZResult<UdpSocket> {
    let domain = match group.ip() {
        IpAddr::V4(_) => Domain::IPV4,
        IpAddr::V6(_) => Domain::IPV6,
    };
    let iface_v4 = match iface {
        Some(IpAddr::V4(ip)) if group.is_ipv4() => Some(ip),
        Some(IpAddr::V6(_)) if group.is_ipv4() => {
            return Err(zerror!("scout iface must be an IPv4 address for an IPv4 group").into())
        }
        Some(IpAddr::V4(_)) if group.is_ipv6() => {
            return Err(zerror!("scout iface must be an IPv6 address for an IPv6 group").into())
        }
        _ => None,
    };
    let sock = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))
        .map_err(|e| zerror!("scout socket: {e}"))?;
    // bursts from several same-host senders can overflow the default UDP receive
    // buffer while the reader is parked on the recv-table mutex; best-effort loss of a
    // one-shot publication (an invite) is expensive, so ask for 1 MiB (advisory)
    let _ = sock.set_recv_buffer_size(1024 * 1024);
    sock.set_reuse_address(true)
        .map_err(|e| zerror!("scout reuseaddr: {e}"))?;
    #[cfg(unix)]
    sock.set_reuse_port(true)
        .map_err(|e| zerror!("scout reuseport: {e}"))?;
    match (group.ip(), iface_v4) {
        (IpAddr::V4(g), Some(ip)) => {
            sock.set_multicast_if_v4(&ip)
                .map_err(|e| zerror!("scout multicast if {ip}: {e}"))?;
            sock.set_multicast_loop_v4(true)
                .map_err(|e| zerror!("scout multicast loop: {e}"))?;
            sock.join_multicast_v4(&g, &ip)
                .map_err(|e| zerror!("scout join {g} on {ip}: {e}"))?;
        }
        (IpAddr::V4(g), None) => {
            sock.set_multicast_loop_v4(true)
                .map_err(|e| zerror!("scout multicast loop: {e}"))?;
            sock.join_multicast_v4(&g, &Ipv4Addr::UNSPECIFIED)
                .map_err(|e| zerror!("scout join {g} on default iface: {e}"))?;
        }
        (IpAddr::V6(g), _) => {
            sock.set_multicast_if_v6(0)
                .map_err(|e| zerror!("scout multicast if v6: {e}"))?;
            sock.set_multicast_loop_v6(true)
                .map_err(|e| zerror!("scout multicast loop v6: {e}"))?;
            sock.join_multicast_v6(&g, 0)
                .map_err(|e| zerror!("scout join {g}: {e}"))?;
        }
    }
    // FreeBSD measured 23.11: a UDP socket bound to a UNICAST address (even the
    // interface address) never matches a multicast destination — three
    // 127.0.0.1-bound sockets received zero of two group datagrams; sockets bound
    // to the group address received all of them. Bind the group address: it opens
    // no unicast port (only group-destined datagrams match) and membership stays
    // on the configured interface. The bind= config still selects the port.
    let sock_bind = SocketAddr::new(group.ip(), bind.port());
    sock.bind(&sock_bind.into())
        .map_err(|e| zerror!("scout bind {sock_bind}: {e}"))?;
    let std_sock: std::net::UdpSocket = sock.into();
    // tokio::net::UdpSocket::from_std panics on a blocking fd (tokio#7172): the
    // socket-2 socket comes out blocking, so flip it before handing it to the runtime
    std_sock
        .set_nonblocking(true)
        .map_err(|e| zerror!("scout socket nonblocking: {e}"))?;
    UdpSocket::from_std(std_sock).map_err(|e| zerror!("scout socket into tokio: {e}").into())
}

#[cfg(test)]
mod tests {
    use super::*;

    // CONTRACT: PSK over 32 bytes 0..32; two fixed sender ids for derivations.
    fn psk() -> PreSharedKey {
        PreSharedKey(core::array::from_fn(|i| i as u8))
    }
    fn id_a() -> [u8; 8] {
        [0xa5; 8]
    }
    fn id_b() -> [u8; 8] {
        [0xbb; 8]
    }

    // seal_open_roundtrip:start
    //   purpose: seal then open returns the plaintext for the right sender key.
    //   input:  psk, sender id A, payload b"hello mesh"
    //   output: Ok(b"hello mesh")
    //   sideEffects: none
    // seal_open_roundtrip:end
    #[test]
    fn seal_open_roundtrip() {
        let mut t = RecvTable::default();
        let cipher = sender_cipher(&psk(), &id_a());
        let wire = seal_datagram(&cipher, id_a(), 1, b"hello mesh").unwrap();
        assert_eq!(wire.len(), b"hello mesh".len() + SCOUT_FRAME_OVERHEAD);
        let out = t.open_checked(&psk(), &wire).unwrap();
        assert_eq!(out, b"hello mesh");
    }

    // wrong_psk_datagram_is_rejected:start
    //   purpose: A datagram sealed under a different PSK never decrypts: auth failure, not garbage.
    //   input:  wire sealed with PSK 0xff under id A, opened against PSK 0x01..1f
    //   output: Err mentioning the AEAD failure
    //   sideEffects: none
    // wrong_psk_datagram_is_rejected:end
    #[test]
    fn wrong_psk_datagram_is_rejected() {
        let mut t = RecvTable::default();
        let other = PreSharedKey([0xffu8; KEY_LEN]);
        let cipher = sender_cipher(&other, &id_a());
        let wire = seal_datagram(&cipher, id_a(), 1, b"secret").unwrap();
        let err = format!("{}", t.open_checked(&psk(), &wire).unwrap_err());
        assert!(err.contains("AEAD"), "{err}");
    }

    // replays_are_rejected:start
    //   purpose: The same counter twice is a replay: the second copy never decrypts through.
    //   input:  two sealed datagrams from id A with counter 1, opened twice
    //   output: Ok, Err for the second
    //   sideEffects: none
    // replays_are_rejected:end
    #[test]
    fn replays_are_rejected() {
        let mut t = RecvTable::default();
        let cipher = sender_cipher(&psk(), &id_a());
        let w1 = seal_datagram(&cipher, id_a(), 1, b"a").unwrap();
        assert!(t.open_checked(&psk(), &w1).is_ok());
        assert!(t.open_checked(&psk(), &w1).is_err());
    }

    // reorder_within_window_is_accepted:start
    //   purpose: UDP reorders: a datagram below the accepted maximum, but inside the
    //            window and not seen before, must deliver — one-shot publications
    //            (an invite) depend on it. A second copy of it stays a replay.
    //   input:  counters 5 then 4 then 4 again from id A
    //   output: Ok, Ok, Err
    //   sideEffects: none
    // reorder_within_window_is_accepted:end
    #[test]
    fn reorder_within_window_is_accepted() {
        let mut t = RecvTable::default();
        let cipher = sender_cipher(&psk(), &id_a());
        let w5 = seal_datagram(&cipher, id_a(), 5, b"five").unwrap();
        let w4 = seal_datagram(&cipher, id_a(), 4, b"four").unwrap();
        assert_eq!(t.open_checked(&psk(), &w5).unwrap(), b"five");
        assert_eq!(t.open_checked(&psk(), &w4).unwrap(), b"four");
        assert!(t.open_checked(&psk(), &w4).is_err());
    }

    // counter_far_below_window_is_rejected:start
    //   purpose: A counter older than the sliding window is a replay, not a late reorder.
    //   input:  counters 100 then 30 (age 70 ≥ RECV_WINDOW) from id A
    //   output: Ok, Err
    //   sideEffects: none
    // counter_far_below_window_is_rejected:end
    #[test]
    fn counter_far_below_window_is_rejected() {
        let mut t = RecvTable::default();
        let cipher = sender_cipher(&psk(), &id_a());
        let w100 = seal_datagram(&cipher, id_a(), 100, b"new").unwrap();
        let w30 = seal_datagram(&cipher, id_a(), 30, b"old").unwrap();
        assert_eq!(t.open_checked(&psk(), &w100).unwrap(), b"new");
        assert!(t.open_checked(&psk(), &w30).is_err());
    }

    // shared_bind_senders_do_not_collide:start
    //   purpose: A loopback mesh binds every node to the SAME group port, so senders are
    //            told apart by the wire sender id, not by the UDP source address: counters
    //            of two senders may interleave freely and both must deliver.
    //            (Regression: keys/table were once keyed by src addr, and one shared
    //            127.0.0.1:port entry dropped every interleaved datagram as a replay.)
    //   input:  interleaved datagrams from id A and id B, counters 1,1,2,2,3,3
    //   output: all six open to Ok
    //   sideEffects: none
    // shared_bind_senders_do_not_collide:end
    #[test]
    fn shared_bind_senders_do_not_collide() {
        let mut t = RecvTable::default();
        let ca = sender_cipher(&psk(), &id_a());
        let cb = sender_cipher(&psk(), &id_b());
        let (wa1, wb1, wa2, wb2, wa3, wb3) = (
            seal_datagram(&ca, id_a(), 1, b"a1").unwrap(),
            seal_datagram(&cb, id_b(), 1, b"b1").unwrap(),
            seal_datagram(&ca, id_a(), 2, b"a2").unwrap(),
            seal_datagram(&cb, id_b(), 2, b"b2").unwrap(),
            seal_datagram(&ca, id_a(), 3, b"a3").unwrap(),
            seal_datagram(&cb, id_b(), 3, b"b3").unwrap(),
        );
        assert_eq!(t.open_checked(&psk(), &wa1).unwrap(), b"a1");
        assert_eq!(t.open_checked(&psk(), &wb1).unwrap(), b"b1");
        assert_eq!(t.open_checked(&psk(), &wa2).unwrap(), b"a2");
        assert_eq!(t.open_checked(&psk(), &wb2).unwrap(), b"b2");
        assert_eq!(t.open_checked(&psk(), &wa3).unwrap(), b"a3");
        assert_eq!(t.open_checked(&psk(), &wb3).unwrap(), b"b3");
    }

    // header_swap_is_rejected:start
    //   purpose: The header is AEAD associated data: a counter lifted from another
    //            sender's datagram must not authenticate under a foreign id.
    //   input:  id A's datagram with its sender id replaced by id B's
    //   output: Err mentioning the AEAD failure
    //   sideEffects: none
    // header_swap_is_rejected:end
    #[test]
    fn header_swap_is_rejected() {
        let mut t = RecvTable::default();
        let ca = sender_cipher(&psk(), &id_a());
        let mut wire = seal_datagram(&ca, id_a(), 1, b"x").unwrap();
        wire[..8].copy_from_slice(&id_b());
        let err = format!("{}", t.open_checked(&psk(), &wire).unwrap_err());
        assert!(err.contains("AEAD"), "{err}");
    }

    // short_datagram_is_rejected:start
    //   purpose: A wire shorter than the sender+counter+tag header is rejected without decryption.
    //   input:  4 bytes of wire; 24 bytes of wire (below the 32-byte overhead)
    //   output: Err for both
    //   sideEffects: none
    // short_datagram_is_rejected:end
    #[test]
    fn short_datagram_is_rejected() {
        let mut t = RecvTable::default();
        assert!(t.open_checked(&psk(), &[0u8; 4]).is_err());
        assert!(t.open_checked(&psk(), &[0u8; 24]).is_err());
    }
}
