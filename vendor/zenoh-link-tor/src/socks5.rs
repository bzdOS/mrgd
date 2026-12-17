// START_AI_HEADER
// MODULE: zenoh-link-tor/src/socks5.rs
// PURPOSE: Minimal SOCKS5 client: no-auth greeting, CONNECT by domain name, raw stream relay.
// INTENT: Tunnel a Zenoh unicast link through a local SOCKS5 proxy (arti or tor daemon) to a remote .onion service; the proxy resolves and routes the onion address.
// DEPENDENCIES: tokio (TcpStream, AsyncReadExt, AsyncWriteExt), std::time::Duration, zenoh_result
// PUBLIC_API: SOCKS5_DEFAULT_PORT, connect_via_socks5
// END_AI_HEADER

//
// bsdOS — zenoh-link-tor
//
// Minimal SOCKS5 client, exactly as much as the outbound tor link needs:
// method negotiation with "no authentication required" only, one CONNECT
// request addressed BY DOMAIN NAME (ATYP=3 — the .onion host is resolved by
// the proxy, never locally), then the stream is a plain relay.
//
// Timeouts: the caller passes one deadline Duration; it bounds the proxy TCP
// connect AND the handshake/CONNECT exchange. Per the onion-carrier contract
// the default is the full mailbox cold-start budget (8 minutes): a cold
// hidden service spends that time in circuit build + introduction, and the
// SOCKS5 CONNECT is where the wait shows up.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
use std::time::Duration;

use tokio::net::TcpStream;
use zenoh_result::{bail, zerror, ZResult};

/// Default SOCKS5 port of the classic tor daemon.
pub const SOCKS5_DEFAULT_PORT: u16 = 9050;

const SOCKS5_VERSION: u8 = 5;
const METHOD_NO_AUTH: u8 = 0x00;
const CMD_CONNECT: u8 = 0x01;
const ATYP_DOMAIN: u8 = 0x03;
const ATYP_IPV4: u8 = 0x01;
const ATYP_IPV6: u8 = 0x04;
const REP_SUCCEEDED: u8 = 0x00;

/// Open a relayed stream to `host:port` through the SOCKS5 proxy at
/// `proxy_addr`. The whole exchange (proxy TCP connect + greeting + CONNECT)
/// runs under `timeout`; on success the returned stream carries raw bytes to
/// the target and no SOCKS5 framing remains.
// connect_via_socks5:start
//   purpose: Dial host:port through a SOCKS5 proxy by domain name and return the relayed stream.
//   input: proxy_addr: &str — proxy "host:port"; host: &str — target domain (.onion); port: u16; timeout: Duration
//   output: ZResult<(TcpStream, std::net::SocketAddr)> — relayed stream and the local proxy-side socket address
//   sideEffects: Opens a TCP connection to the proxy
// connect_via_socks5:end
pub async fn connect_via_socks5(
    proxy_addr: &str,
    host: &str,
    port: u16,
    timeout: Duration,
) -> ZResult<(TcpStream, std::net::SocketAddr)> {
    let fut = async {
        let (stream, _local) = proxy_connect(proxy_addr).await?;
        socks5_connect(stream, host, port).await
    };
    tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| zerror!("SOCKS5 connect to {host}:{port} via {proxy_addr} timed out after {timeout:?} (mailbox cold start may need a longer budget — see connect_timeout_secs)"))?
}

/// TCP-connect the proxy, returning the stream and its local address.
// proxy_connect:start
//   purpose: Open the TCP connection to the SOCKS5 proxy.
//   input: proxy_addr: &str
//   output: ZResult<(TcpStream, std::net::SocketAddr)>
//   sideEffects: none beyond the connect itself
// proxy_connect:end
async fn proxy_connect(proxy_addr: &str) -> ZResult<(TcpStream, std::net::SocketAddr)> {
    let stream = TcpStream::connect(proxy_addr)
        .await
        .map_err(|e| zerror!("Cannot connect to SOCKS5 proxy {proxy_addr}: {e}"))?;
    stream
        .set_nodelay(true)
        .map_err(|e| zerror!("Cannot set NODELAY on SOCKS5 proxy connection: {e}"))?;
    let local = stream.local_addr()?;
    Ok((stream, local))
}

/// SOCKS5 greeting + CONNECT exchange on an open proxy connection.
///
/// Greeting offers ONLY "no authentication required": a tor/arti SOCKS
/// listener does not authenticate local clients, and username/password auth
/// would leak a secret into a link where none is needed. A proxy demanding
/// auth fails the link with a clear error instead of falling back.
// socks5_connect:start
//   purpose: Perform the SOCKS5 handshake and CONNECT-by-domain on the proxy stream.
//   input: stream: TcpStream; host: &str — target domain (.onion); port: u16
//   output: ZResult<(TcpStream, std::net::SocketAddr)> — relayed stream and local proxy-side address
//   sideEffects: Reads and writes the SOCKS5 handshake on the stream
// socks5_connect:end
async fn socks5_connect(
    mut stream: TcpStream,
    host: &str,
    port: u16,
) -> ZResult<(TcpStream, std::net::SocketAddr)> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // -- greeting: version 5, one method: no-auth
    stream
        .write_all(&[SOCKS5_VERSION, 1, METHOD_NO_AUTH])
        .await
        .map_err(|e| zerror!("SOCKS5 greeting write failed: {e}"))?;
    let mut reply = [0u8; 2];
    stream
        .read_exact(&mut reply)
        .await
        .map_err(|e| zerror!("SOCKS5 greeting read failed: {e}"))?;
    if reply[0] != SOCKS5_VERSION {
        bail!("SOCKS5 proxy replied with wrong version {} (want {SOCKS5_VERSION})", reply[0]);
    }
    if reply[1] != METHOD_NO_AUTH {
        bail!(
            "SOCKS5 proxy chose method {} — only no-auth ({METHOD_NO_AUTH}) is supported; \
             local SOCKS listeners (tor/arti) do not authenticate",
            reply[1]
        );
    }

    // -- CONNECT by domain name (ATYP=3): the proxy resolves the .onion host.
    if host.len() > 255 {
        bail!("SOCKS5 target host too long: {} bytes", host.len());
    }
    let mut req = Vec::with_capacity(7 + host.len());
    req.extend_from_slice(&[SOCKS5_VERSION, CMD_CONNECT, 0x00, ATYP_DOMAIN]);
    req.push(host.len() as u8);
    req.extend_from_slice(host.as_bytes());
    req.extend_from_slice(&port.to_be_bytes());
    stream
        .write_all(&req)
        .await
        .map_err(|e| zerror!("SOCKS5 CONNECT write failed: {e}"))?;

    // -- reply: VER REP RSV ATYP BND.ADDR BND.PORT
    let mut head = [0u8; 4];
    stream
        .read_exact(&mut head)
        .await
        .map_err(|e| zerror!("SOCKS5 CONNECT reply read failed: {e}"))?;
    if head[0] != SOCKS5_VERSION {
        bail!("SOCKS5 CONNECT reply version {} (want {SOCKS5_VERSION})", head[0]);
    }
    if head[1] != REP_SUCCEEDED {
        bail!("SOCKS5 CONNECT refused, reply code {} (0x00 = success)", head[1]);
    }
    let addr_len: usize = match head[3] {
        ATYP_IPV4 => 4,
        ATYP_IPV6 => 16,
        ATYP_DOMAIN => {
            let mut l = [0u8; 1];
            stream
                .read_exact(&mut l)
                .await
                .map_err(|e| zerror!("SOCKS5 CONNECT reply (domain len) read failed: {e}"))?;
            l[0] as usize
        }
        other => bail!("SOCKS5 CONNECT reply has unknown address type {other}"),
    };
    // BND.ADDR (addr_len) + BND.PORT (2): bound address of the relay, discarded.
    let mut tail = vec![0u8; addr_len + 2];
    stream
        .read_exact(&mut tail)
        .await
        .map_err(|e| zerror!("SOCKS5 CONNECT reply (bound addr) read failed: {e}"))?;

    let local = stream.local_addr()?;
    Ok((stream, local))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    // CONTRACT: A minimal SOCKS5 stub: no-auth, CONNECT-by-domain forwarded to a
    // local echo listener; the target host is ignored (stub resolves nothing).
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
                    // read CONNECT head (4), domain (len+host), port (2)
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
                            let _ = s
                                .write_all(&[5, 1, 0, 1, 0, 0, 0, 0, 0, 0])
                                .await;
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

    // dial_succeeds_and_relays_bytes:start
    //   purpose: The full SOCKS5 exchange succeeds against the stub and bytes relay both ways.
    // dial_succeeds_and_relays_bytes:end
    #[tokio::test]
    async fn dial_succeeds_and_relays_bytes() {
        let echo = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echo_addr = echo.local_addr().unwrap();
        let proxy = stub_proxy(echo_addr).await;
        tokio::spawn(async move {
            let (mut s, _) = echo.accept().await.unwrap();
            let mut b = [0u8; 5];
            s.read_exact(&mut b).await.unwrap();
            s.write_all(&b).await.unwrap();
        });
        let (mut stream, _local) =
            connect_via_socks5(&proxy.to_string(), "stubinvalidname.onion", 7447, Duration::from_secs(5))
                .await
                .unwrap();
        stream.write_all(b"hello").await.unwrap();
        let mut buf = [0u8; 5];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello");
    }

    // auth_demanding_proxy_is_refused:start
    //   purpose: A proxy that answers the greeting with an auth method fails the link with a clear error.
    // auth_demanding_proxy_is_refused:end
    #[tokio::test]
    async fn auth_demanding_proxy_is_refused() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut b = [0u8; 3];
            let _ = s.read_exact(&mut b).await;
            // choose method 0x02 (username/password) — unsupported by our client
            let _ = s.write_all(&[5, 2]).await;
        });
        let r = connect_via_socks5(&addr.to_string(), "x.onion", 1, Duration::from_secs(5)).await;
        assert!(r.is_err());
        assert!(format!("{:?}", r.unwrap_err()).contains("only no-auth"));
    }

    // timeout_is_reported_as_timeout:start
    //   purpose: A proxy that accepts but never answers the CONNECT hits the deadline and the error names the budget.
    // timeout_is_reported_as_timeout:end
    #[tokio::test]
    async fn timeout_is_reported_as_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Accept, read the greeting, then answer nothing: the CONNECT reply read hangs.
        tokio::spawn(async move {
            let (mut s, _) = listener.accept().await.unwrap();
            let mut b = [0u8; 3];
            let _ = s.read_exact(&mut b).await;
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        let t0 = std::time::Instant::now();
        let r = connect_via_socks5(&addr.to_string(), "x.onion", 1, Duration::from_millis(400)).await;
        let dt = t0.elapsed();
        assert!(r.is_err());
        assert!(format!("{}", r.unwrap_err()).contains("timed out"));
        // The deadline, not the (30 s) stub sleep, ended the wait.
        assert!(dt < Duration::from_secs(5), "{dt:?}");
    }
}
