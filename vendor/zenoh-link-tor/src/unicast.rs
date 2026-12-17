// START_AI_HEADER
// MODULE: zenoh-link-tor/src/unicast.rs
// PURPOSE: Zenoh unicast LinkManager / Link for the outbound "tor" transport (SOCKS5 to a remote .onion).
// INTENT: Dial an always-on mailbox/relay .onion through a local SOCKS5 proxy and present the relayed stream as a Zenoh unicast link; listener creation is refused (server half not implemented).
// DEPENDENCIES: async_trait, tokio, zenoh_core, zenoh_link_commons, zenoh_protocol, zenoh_result, crate (socks5, config constants)
// PUBLIC_API: LinkUnicastTor, LinkManagerUnicastTor
// END_AI_HEADER

//
// bsdOS — zenoh-link-tor
//
// Zenoh unicast LinkManager / Link implementation for the outbound "tor"
// transport. Structurally modelled on vendor/zenoh-link-obfs/src/unicast.rs,
// with the AEAD layer replaced by a plain relayed TCP stream: after the
// SOCKS5 CONNECT succeeds the stream carries raw bytes, so the link is
// streamed (Zenoh encodes payload lengths itself).
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
use std::{
    cell::UnsafeCell,
    fmt,
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use zenoh_core::zasynclock;
use zenoh_link_commons::{
    LinkAuthId, LinkManagerUnicastTrait, LinkUnicast, LinkUnicastTrait,
    NewLinkChannelSender,
};
use zenoh_protocol::{
    core::{EndPoint, Locator, Priority},
    transport::BatchSize,
};
use zenoh_result::{bail, zerror, ZResult};

use crate::{
    connect_timeout_from, socks5::connect_via_socks5, socks5_addr_from, split_onion_addr,
    IS_RELIABLE, TOR_LOCATOR_PREFIX,
};

/// A single outbound tor unicast link.
///
/// NOTE on `UnsafeCell`: the inner `TcpStream` requires `&mut self` for
/// read and write. Concurrent reads and writes are prevented by
/// `read_mtx` / `write_mtx`, exactly as in `zenoh-link-obfs` / the upstream
/// TLS link: there is at most one reader task and one writer task per link.
pub struct LinkUnicastTor {
    inner: UnsafeCell<TcpStream>,
    src_addr: SocketAddr,
    src_locator: Locator,
    dst_addr: SocketAddr,
    dst_locator: Locator,
    write_mtx: tokio::sync::Mutex<()>,
    read_mtx: tokio::sync::Mutex<()>,
    auth_identifier: LinkAuthId,
    mtu: BatchSize,
}

// SAFETY: access to the UnsafeCell is serialized through read_mtx/write_mtx,
// and reader/writer touch disjoint state. Same justification as the obfs and
// TLS links.
unsafe impl Send for LinkUnicastTor {}
unsafe impl Sync for LinkUnicastTor {}

impl LinkUnicastTor {
    /// Build a link from an already-established relayed stream.
    ///
    /// `src_addr` is the local proxy-side socket address; `dst_addr` is the
    /// proxy's remote-facing socket address. The destination locator keeps
    /// the `.onion` name the endpoint was dialed with.
    // from_stream:start
    //   purpose: Wrap a relayed stream into a Zenoh link with tor locators.
    //   input: stream: TcpStream — post-SOCKS5 relay; src_addr: SocketAddr; dst_addr: SocketAddr; dst_host: String — the .onion host:port the endpoint named
    //   output: ZResult<LinkUnicastTor>
    //   sideEffects: Sets TCP_NODELAY on the relayed stream
    fn from_stream(
        stream: TcpStream,
        src_addr: SocketAddr,
        dst_addr: SocketAddr,
        dst_host: String,
    ) -> ZResult<LinkUnicastTor> {
        if let Err(err) = stream.set_nodelay(true) {
            tracing::warn!("Unable to set NODELAY on tor link {src_addr} => {dst_addr}: {err}");
        }

        // Streamed transport: Zenoh encodes its own frame lengths, so the
        // whole batch size is available as MTU (same shape as the TLS link).
        let mtu = BatchSize::MAX;

        // Locator::new returns ZResult; building from fixed strings cannot
        // realistically fail, but we propagate rather than unwrap (project rule).
        let src_locator = Locator::new(TOR_LOCATOR_PREFIX, src_addr.to_string(), "")?;
        let dst_locator = Locator::new(TOR_LOCATOR_PREFIX, dst_host, "")?;

        Ok(LinkUnicastTor {
            inner: UnsafeCell::new(stream),
            src_addr,
            src_locator,
            dst_addr,
            dst_locator,
            write_mtx: tokio::sync::Mutex::new(()),
            read_mtx: tokio::sync::Mutex::new(()),
            // tor has no certificate identity; reuse the Tcp auth-id variant.
            auth_identifier: LinkAuthId::Tcp,
            mtu,
        })
    }
    // from_stream:end

    // NOTE: safe because read_mtx/write_mtx serialize every access. See struct doc.
    #[allow(clippy::mut_from_ref)]
    // get_mut_stream:start
    //   purpose: Obtain a mutable reference to the inner stream through the UnsafeCell.
    //   input: &self
    //   output: &mut TcpStream
    //   sideEffects: none
    fn get_mut_stream(&self) -> &mut TcpStream {
        unsafe { &mut *self.inner.get() }
    }
    // get_mut_stream:end

    // close_inner:start
    //   purpose: Gracefully flush, then shutdown the relayed stream.
    //   input: &self
    //   output: ZResult<()>
    //   sideEffects: Shuts down the inner TCP stream I/O
    async fn close_inner(&self) -> ZResult<()> {
        tracing::trace!("Closing tor link: {self}");
        let _guard = zasynclock!(self.write_mtx);
        let stream = self.get_mut_stream();
        let _ = stream.flush().await;
        tracing::info!("CloseInner shutdown -> FIN: {self}");
        let res = stream.shutdown().await;
        res.map_err(|e| zerror!(e).into())
    }
    // close_inner:end
}

#[async_trait]
impl LinkUnicastTrait for LinkUnicastTor {
    // close:start
    //   purpose: Close the tor link gracefully.
    //   input: &self
    //   output: ZResult<()>
    //   sideEffects: Flushes and shuts down the relayed stream
    async fn close(&self) -> ZResult<()> {
        self.close_inner().await
    }
    // close:end

    // write:start
    //   purpose: Write a buffer to the relayed stream.
    //   input: buffer: &[u8]; _priority: unused, retained for trait compat
    //   output: ZResult<usize> — bytes written
    //   sideEffects: Writes to the relayed stream
    async fn write(&self, buffer: &[u8], _priority: Option<Priority>) -> ZResult<usize> {
        let _guard = zasynclock!(self.write_mtx);
        self.get_mut_stream().write(buffer).await.map_err(|e| {
            tracing::trace!("Write error on tor link {self}: {e}");
            zerror!(e).into()
        })
    }
    // write:end

    // write_all:start
    //   purpose: Write the entire buffer to the relayed stream.
    //   input: buffer: &[u8]
    //   output: ZResult<()>
    //   sideEffects: Writes to the relayed stream until the buffer is drained
    async fn write_all(&self, buffer: &[u8], _priority: Option<Priority>) -> ZResult<()> {
        let _guard = zasynclock!(self.write_mtx);
        self.get_mut_stream().write_all(buffer).await.map_err(|e| {
            tracing::trace!("Write error on tor link {self}: {e}");
            zerror!(e).into()
        })
    }
    // write:end

    // read:start
    //   purpose: Read bytes from the relayed stream.
    //   input: buffer: &mut [u8]
    //   output: ZResult<usize> — bytes read, 0 on clean EOF
    //   sideEffects: Reads from the relayed stream
    async fn read(&self, buffer: &mut [u8], _priority: Option<Priority>) -> ZResult<usize> {
        let _guard = zasynclock!(self.read_mtx);
        self.get_mut_stream().read(buffer).await.map_err(|e| {
            tracing::trace!("Read error on tor link {self}: {e}");
            zerror!(e).into()
        })
    }
    // read:end

    // read_exact:start
    //   purpose: Read exactly buffer.len() bytes from the relayed stream.
    //   input: buffer: &mut [u8]
    //   output: ZResult<()>
    //   sideEffects: Reads from the relayed stream
    async fn read_exact(&self, buffer: &mut [u8], _priority: Option<Priority>) -> ZResult<()> {
        let _guard = zasynclock!(self.read_mtx);
        self.get_mut_stream()
            .read_exact(buffer)
            .await
            .map(|_| ())
            .map_err(|e| {
                tracing::trace!("Read error on tor link {self}: {e}");
                zerror!(e).into()
            })
    }
    // read_exact:end

    #[inline(always)]
    // get_src:start
    //   purpose: Return the source locator of the tor link.
    // get_src:end
    fn get_src(&self) -> &Locator {
        &self.src_locator
    }

    #[inline(always)]
    // get_dst:start
    //   purpose: Return the destination locator (the .onion host:port) of the tor link.
    // get_dst:end
    fn get_dst(&self) -> &Locator {
        &self.dst_locator
    }

    #[inline(always)]
    // get_mtu:start
    //   purpose: Return the MTU of the tor link (Zenoh batch size).
    // get_mtu:end
    fn get_mtu(&self) -> BatchSize {
        self.mtu
    }

    #[inline(always)]
    // get_interface_names:start
    //   purpose: Return the interface names associated with the local proxy-side address.
    // get_interface_names:end
    fn get_interface_names(&self) -> Vec<String> {
        vec![self.src_addr.to_string()]
    }

    #[inline(always)]
    // is_reliable:start
    //   purpose: Report whether the tor link is a reliable transport (always true).
    // is_reliable:end
    fn is_reliable(&self) -> bool {
        IS_RELIABLE
    }

    #[inline(always)]
    // is_streamed:start
    //   purpose: Report whether the tor link is a stream-oriented transport (always true).
    // is_streamed:end
    fn is_streamed(&self) -> bool {
        true
    }

    #[inline(always)]
    // get_auth_id:start
    //   purpose: Return the authentication identifier (Tcp variant — tor has no cert identity).
    // get_auth_id:end
    fn get_auth_id(&self) -> &LinkAuthId {
        &self.auth_identifier
    }
}

impl Drop for LinkUnicastTor {
    // drop:start
    //   purpose: Shut down the relayed stream when the link is dropped.
    //   input: &mut self
    //   output: none
    //   sideEffects: Shuts down the inner TCP stream
    fn drop(&mut self) {
        let stream = self.get_mut_stream();
        let _ = zenoh_runtime::ZRuntime::Acceptor
            .block_in_place(async move { stream.shutdown().await });
    }
    // drop:end
}

impl fmt::Display for LinkUnicastTor {
    // fmt:start
    //   purpose: Format the tor link as "src_addr => dst_addr".
    // fmt:end
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} => {}", self.src_addr, self.dst_addr)
    }
}

impl fmt::Debug for LinkUnicastTor {
    // debug_fmt:start
    //   purpose: Format the tor link as a debug struct with src and dst fields.
    // debug_fmt:end
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tor")
            .field("src", &self.src_addr)
            .field("dst", &self.dst_addr)
            .finish()
    }
}

pub struct LinkManagerUnicastTor {
    _manager: NewLinkChannelSender,
}

impl LinkManagerUnicastTor {
    // new:start
    //   purpose: Create a new tor link manager (outbound only — no accept channel needed).
    //   input: manager: NewLinkChannelSender
    //   output: Self
    //   sideEffects: none
    pub fn new(manager: NewLinkChannelSender) -> Self {
        Self {
            _manager: manager,
        }
    }
    // new:end
}

#[async_trait]
impl LinkManagerUnicastTrait for LinkManagerUnicastTor {
    // new_link:start
    //   purpose: Open an outbound link: dial the SOCKS5 proxy, CONNECT the .onion target, wrap the relay.
    //   input: endpoint: EndPoint — tor/<host>:port with optional socks5_addr / connect_timeout_secs params
    //   output: ZResult<LinkUnicast>
    //   sideEffects: Opens a TCP connection to the local proxy; the proxy builds the onion circuit
    async fn new_link(&self, endpoint: EndPoint) -> ZResult<LinkUnicast> {
        let epaddr = endpoint.address();
        let epconf = endpoint.config();

        let (host, port) = split_onion_addr(&epaddr)?;
        let proxy = socks5_addr_from(&epconf)?;
        let timeout: Duration = connect_timeout_from(&epconf)?;

        tracing::info!(
            "tor link: dialing {host}:{port} via SOCKS5 proxy {proxy} (timeout {timeout:?})"
        );
        let (stream, src_addr) = connect_via_socks5(&proxy, &host, port, timeout).await.map_err(|e| {
            zerror!("Cannot create a new tor link to {host}:{port} via {proxy}: {e}")
        })?;
        let dst_addr = stream.peer_addr()?;

        let link = Arc::new(LinkUnicastTor::from_stream(
            stream,
            src_addr,
            dst_addr,
            format!("{host}:{port}"),
        )?);
        Ok(LinkUnicast::from(link as Arc<dyn LinkUnicastTrait>))
    }
    // new_link:end

    // new_listener:start
    //   purpose: Refuse listener creation — the server half (own onion service) is not implemented.
    //   input: endpoint: EndPoint
    //   output: ZResult<Locator> — always an error in the client-half slice
    //   sideEffects: none
    async fn new_listener(&self, _endpoint: EndPoint) -> ZResult<Locator> {
        bail!(
            "tor link is outbound-only: publishing an onion service (the server half) \
             is not implemented in this slice"
        );
    }
    // new_listener:end

    // del_listener:start
    //   purpose: Refuse listener removal — no listener can exist.
    // del_listener:end
    async fn del_listener(&self, _endpoint: &EndPoint) -> ZResult<()> {
        bail!("tor link is outbound-only: no listener to delete");
    }
    // del_listener:end

    // get_listeners:start
    //   purpose: Return an empty listener list.
    // get_listeners:end
    async fn get_listeners(&self) -> Vec<EndPoint> {
        Vec::new()
    }

    // get_locators:start
    //   purpose: Return an empty locator list.
    // get_locators:end
    async fn get_locators(&self) -> Vec<Locator> {
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TOR_CONNECT_TIMEOUT_SECS;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    // CONTRACT: A minimal SOCKS5 stub on 127.0.0.1: no-auth greeting, CONNECT by
    // domain forwarded to `target` (host name ignored), then raw relay both ways.
    async fn stub_proxy(target: std::net::SocketAddr) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let (mut s, _) = match listener.accept().await {
                    Ok(x) => x,
                    Err(_) => return,
                };
                let t = target;
                tokio::spawn(async move {
                    let mut b = [0u8; 3];
                    if s.read_exact(&mut b).await.is_err() {
                        return;
                    }
                    if s.write_all(&[5, 0]).await.is_err() {
                        return;
                    }
                    let mut head = [0u8; 4];
                    if s.read_exact(&mut head).await.is_err() {
                        return;
                    }
                    let mut dl = [0u8; 1];
                    if s.read_exact(&mut dl).await.is_err() {
                        return;
                    }
                    let mut dom = vec![0u8; dl[0] as usize];
                    if s.read_exact(&mut dom).await.is_err() {
                        return;
                    }
                    let mut pt = [0u8; 2];
                    if s.read_exact(&mut pt).await.is_err() {
                        return;
                    }
                    let mut remote = match TcpStream::connect(t).await {
                        Ok(r) => r,
                        Err(_) => {
                            let _ = s.write_all(&[5, 1, 0, 1, 0, 0, 0, 0, 0, 0]).await;
                            return;
                        }
                    };
                    let _ = s.write_all(&[5, 0, 0, 1, 127, 0, 0, 1, 0, 0]).await;
                    let _ = tokio::io::copy_bidirectional(&mut s, &mut remote).await;
                });
            }
        });
        addr
    }

    // CONTRACT: The new-link channel the manager sends nothing into (outbound only).
    fn manager() -> LinkManagerUnicastTor {
        let (tx, _rx) = flume::unbounded::<LinkUnicast>();
        LinkManagerUnicastTor::new(tx)
    }

    // link_through_stub_socks:start
    //   purpose: THE acceptance scenario — LinkManagerUnicastTor::new_link to a fake
    //            .onion endpoint through the loopback stub proxy establishes the link,
    //            and a frame round-trips through the relayed stream.
    // link_through_stub_socks:end
    // multi_thread: zenoh ZRuntime (link Drop) refuses the current-thread scheduler.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn link_through_stub_socks() {
        // The "mailbox": a plain listener the stub forwards to; it echoes one frame.
        let mailbox = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mailbox_addr = mailbox.local_addr().unwrap();
        let proxy = stub_proxy(mailbox_addr).await;
        tokio::spawn(async move {
            let (mut s, _) = mailbox.accept().await.unwrap();
            let mut b = [0u8; 11];
            s.read_exact(&mut b).await.unwrap();
            s.write_all(&b).await.unwrap();
        });

        let manager = manager();
        let endpoint = EndPoint::new(
            crate::TOR_LOCATOR_PREFIX,
            format!("mailboxstubname.onion:{}", mailbox_addr.port()),
            "",
            format!(
                "{}={};{}=10",
                crate::TOR_SOCKS5_ADDR,
                proxy,
                TOR_CONNECT_TIMEOUT_SECS
            ),
        )
        .unwrap();

        let link = manager.new_link(endpoint).await.expect("link via stub SOCKS5");
        let src = link.get_src().to_string();
        let dst = link.get_dst().to_string();
        assert!(dst.starts_with(crate::TOR_LOCATOR_PREFIX));
        assert!(dst.contains("mailboxstubname.onion"));
        assert!(!src.is_empty());

        // Frame round-trip through the relayed stream.
        link.write_all(b"zenoh-frame", None).await.unwrap();
        let mut buf = [0u8; 11];
        link.read_exact(&mut buf, None).await.unwrap();
        assert_eq!(&buf, b"zenoh-frame");
        link.close().await.unwrap();
    }

    // non_onion_endpoint_is_refused:start
    //   purpose: A tor endpoint whose host is not .onion is refused before any dial.
    // non_onion_endpoint_is_refused:end
    #[tokio::test]
    async fn non_onion_endpoint_is_refused() {
        let manager = manager();
        let endpoint = EndPoint::new(
            crate::TOR_LOCATOR_PREFIX,
            "127.0.0.1:7447",
            "",
            "",
        )
        .unwrap();
        let r = manager.new_link(endpoint).await;
        assert!(r.is_err());
        assert!(format!("{}", r.unwrap_err()).contains(".onion"));
    }

    // listener_is_refused:start
    //   purpose: Creating a listener is refused — the server half is not implemented.
    // listener_is_refused:end
    #[tokio::test]
    async fn listener_is_refused() {
        let manager = manager();
        let endpoint = EndPoint::new(
            crate::TOR_LOCATOR_PREFIX,
            "mailboxstubname.onion:7447",
            "",
            "",
        )
        .unwrap();
        let r = manager.new_listener(endpoint).await;
        assert!(r.is_err());
        assert!(format!("{}", r.unwrap_err()).contains("outbound-only"));
    }
}
