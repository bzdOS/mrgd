// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/ssh.rs
// PURPOSE: ssh:// for libgit2 in process: russh carries the bytes of the smart
//          protocol, with no external ssh or git program.
// INTENT: The server's key must be the one the connection names, and the
//         device signs in with its own ed25519 key. The identity belongs to
//         the calling thread for the length of one call, so two hubs in one
//         process never see each other's. libgit2 calls block, and so does
//         this: the caller runs it on a thread outside any async runtime.
// DEPENDENCIES: git2 (smart subtransport), russh, tokio
// PUBLIC_API (crate): Identity, Heard, with
// END_AI_HEADER

use std::cell::{Cell, RefCell};
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Once};
use std::time::Duration;

use git2::transport::{Service, SmartSubtransport, SmartSubtransportStream, Transport};
use russh::client::AuthResult;
use russh::client::{self, Handle, Msg};
use russh::keys::{Algorithm, PrivateKey, PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate};
use russh::{ChannelMsg, ChannelReadHalf, ChannelWriteHalf};

use crate::hub_error::kind;

// Most of what the server writes about a failure that is kept.
const SAID_MAX: usize = 2048;

/// What a repository address is reached with.
#[derive(Clone)]
pub(crate) struct Identity {
    pub host_key: PublicKey,
    pub device_key: Arc<PrivateKey>,
    /// Longest silence before the connection counts as lost.
    pub idle: Duration,
    /// Set to give up a wait for the server at once.
    pub stop: Arc<AtomicBool>,
}

/// What the calls of one `with` learned of the server.
#[derive(Clone, Default)]
pub(crate) struct Heard {
    /// What it wrote on stderr.
    pub said: String,
    /// The kind of what failed here, where this side knows it: "address",
    /// "silent", "revoked" or "server-key".
    pub fault: Option<&'static str>,
    /// It answered in the git protocol: the address leads to a repository.
    pub answered: bool,
    /// It ended the command with an error before any answer.
    pub denied: bool,
}

thread_local! {
    static CURRENT: RefCell<Option<Identity>> = const { RefCell::new(None) };
    static SAID: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static FAULT: Cell<Option<&'static str>> = const { Cell::new(None) };
    static ANSWERED: Cell<bool> = const { Cell::new(false) };
    static DENIED: Cell<bool> = const { Cell::new(false) };
}

// with:start
//   purpose: Run git calls whose ssh:// remotes use `identity`.
//   input:  identity (None for an address that needs none), the calls
//   output: what the calls returned and what was heard of the server
//   sideEffects: registers the ssh transport once per process
// with:end
pub(crate) fn with<T>(identity: Option<Identity>, work: impl FnOnce() -> T) -> (T, Heard) {
    register();
    CURRENT.set(identity);
    SAID.take();
    FAULT.set(None);
    ANSWERED.set(false);
    DENIED.set(false);
    let value = work();
    CURRENT.set(None);
    let said = String::from_utf8_lossy(&SAID.take()).into_owned();
    let heard = Heard {
        said,
        fault: FAULT.get(),
        answered: ANSWERED.get(),
        denied: DENIED.get(),
    };
    (value, heard)
}

// register:start
//   purpose: Make libgit2 use this module for ssh://.
//   input:  none
//   output: none; a failed registration leaves ssh:// unsupported, which the
//           next fetch reports
//   sideEffects: process-wide, once
// register:end
fn register() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        // SAFETY: registration happens once, and every ssh remote is made
        // inside `with`, which comes here first.
        let _ = unsafe {
            git2::transport::register("ssh", |remote| Transport::smart(remote, false, Ssh))
        };
    });
}

#[derive(Debug)]
struct Address {
    user: String,
    host: String,
    port: u16,
    path: String,
}

// parse:start
//   purpose: Split ssh://user@host[:port]/path; a path under the login's home is written /~name.
//   input:  address
//   output: its parts, or why it cannot be used (a quote in the path would end the quoting of the command)
//   sideEffects: none
// parse:end
fn parse(url: &str) -> Result<Address, String> {
    let rest = url.strip_prefix("ssh://").ok_or("not an ssh:// address")?;
    let (authority, path) = rest.split_once('/').ok_or("the address has no path")?;
    let (user, host_port) = authority.split_once('@').ok_or("the address has no user")?;
    let (host, port) = if let Some(v6) = host_port.strip_prefix('[') {
        let (host, tail) = v6.split_once(']').ok_or("unclosed [")?;
        (host, tail.strip_prefix(':'))
    } else {
        match host_port.rsplit_once(':') {
            Some((h, p)) => (h, Some(p)),
            None => (host_port, None),
        }
    };
    let port = match port {
        Some(p) => p.parse().map_err(|_| "bad port")?,
        None => 22,
    };
    // git's own convention: "/~..." names a path under the login's home.
    let path = if path.starts_with('~') { path.to_string() } else { format!("/{path}") };
    if user.is_empty() || host.is_empty() || path.contains('\'') {
        return Err("the address is not usable".into());
    }
    Ok(Address { user: user.into(), host: host.into(), port, path })
}

/// Why an ssh:// address cannot be used, without going to the network.
pub(crate) fn check(url: &str) -> Result<(), String> {
    parse(url).map(|_| ())
}

struct HostCheck {
    expected: PublicKey,
    refused: Arc<AtomicBool>,
}

impl client::Handler for HostCheck {
    type Error = russh::Error;

    async fn check_server_key(&mut self, key: &PublicKeyOrCertificate) -> Result<bool, Self::Error> {
        let same = matches!(key, PublicKeyOrCertificate::PublicKey { key, .. }
            if key.key_data() == self.expected.key_data());
        if !same {
            self.refused.store(true, Ordering::SeqCst);
        }
        Ok(same)
    }
}

struct Ssh;

impl SmartSubtransport for Ssh {
    fn action(&self, url: &str, service: Service) -> Result<Box<dyn SmartSubtransportStream>, git2::Error> {
        let command = match service {
            Service::UploadPackLs | Service::UploadPack => "git-upload-pack",
            Service::ReceivePackLs | Service::ReceivePack => "git-receive-pack",
        };
        let identity = CURRENT
            .with_borrow(Clone::clone)
            .ok_or_else(|| net("ssh: no key for this address".into()))?;
        let stream = Stream::open(url, command, identity).map_err(net)?;
        Ok(Box::new(stream))
    }

    fn close(&self) -> Result<(), git2::Error> {
        Ok(())
    }
}

fn net(message: String) -> git2::Error {
    git2::Error::new(git2::ErrorCode::GenericError, git2::ErrorClass::Net, message)
}

struct Stream {
    runtime: tokio::runtime::Runtime,
    // Dropping the handle ends the session.
    _session: Handle<HostCheck>,
    reader: ChannelReadHalf,
    writer: ChannelWriteHalf<Msg>,
    inbound: Inbound,
    idle: Duration,
    stop: Arc<AtomicBool>,
}

impl Drop for Stream {
    fn drop(&mut self) {
        // The server's last words may still be on the way.
        let (reader, inbound) = (&mut self.reader, &mut self.inbound);
        self.runtime.block_on(async {
            let rest = async {
                while !inbound.closed {
                    inbound.take(reader.wait().await);
                    inbound.data.clear();
                }
            };
            if !self.stop.load(Ordering::SeqCst) {
                let _ = tokio::time::timeout(Duration::from_secs(5), rest).await;
            }
        });
        if !self.inbound.answered && self.inbound.exit.is_some_and(|code| code != 0) {
            DENIED.set(true);
        }
        SAID.with_borrow_mut(|said| said.extend_from_slice(&self.inbound.stderr));
    }
}

/// Bytes received and not yet taken, plus what the server said about failing.
#[derive(Default)]
struct Inbound {
    data: std::collections::VecDeque<bytes::Bytes>,
    stderr: Vec<u8>,
    exit: Option<u32>,
    closed: bool,
    /// Any byte of the protocol has come.
    answered: bool,
}

impl Inbound {
    fn take(&mut self, message: Option<ChannelMsg>) {
        match message {
            Some(ChannelMsg::Data { data }) => {
                self.answered = true;
                ANSWERED.set(true);
                self.data.push_back(data)
            }
            Some(ChannelMsg::ExtendedData { data, .. }) => {
                let room = SAID_MAX.saturating_sub(self.stderr.len());
                self.stderr.extend_from_slice(&data[..data.len().min(room)]);
            }
            Some(ChannelMsg::ExitStatus { exit_status }) => self.exit = Some(exit_status),
            Some(ChannelMsg::Failure) => {
                self.stderr.extend_from_slice(b"the server refused the command");
                self.closed = true;
            }
            Some(ChannelMsg::Close) | None => self.closed = true,
            Some(_) => {}
        }
    }

    fn failure(&self) -> String {
        let said = String::from_utf8_lossy(&self.stderr);
        match said.trim() {
            "" => "the connection closed".into(),
            said => format!("the server said: {said}"),
        }
    }
}

impl Stream {
// open:start
//   purpose: Sign in and start one git service on the repository.
//   input:  address, service command, identity
//   output: the stream of that command, or why it did not start
//   sideEffects: network
// open:end
    fn open(url: &str, command: &str, identity: Identity) -> Result<Stream, String> {
        let address = parse(url).inspect_err(|_| FAULT.set(Some(kind::ADDRESS)))?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .map_err(|e| format!("ssh: {e}"))?;
        let (idle, stop) = (identity.idle, identity.stop.clone());
        let (session, reader, writer) = runtime.block_on(async {
            unless_stopped(&stop, idle, connect(&address, command, identity))
                .await
                .ok_or_else(|| silent("ssh: the server did not answer in time"))?
        })?;
        let inbound = Inbound::default();
        Ok(Stream { runtime, _session: session, reader, writer, inbound, idle, stop })
    }
}

// CONTRACT: Say that the server stopped answering.
fn silent(message: &str) -> String {
    FAULT.set(Some(kind::SILENT));
    message.to_string()
}

// CONTRACT: What `work` returns, or None after `idle` or once `stop` is set.
async fn unless_stopped<T>(
    stop: &AtomicBool,
    idle: Duration,
    work: impl std::future::Future<Output = T>,
) -> Option<T> {
    let asked = async {
        while !stop.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::select! {
        done = work => Some(done),
        _ = tokio::time::sleep(idle) => None,
        _ = asked => None,
    }
}

// connect:start
//   purpose: Connect, check the server's key, sign in and run the command.
//   input:  address, command, identity
//   output: the session and the two halves of its channel
//   sideEffects: network
// connect:end
async fn connect(
    address: &Address,
    command: &str,
    identity: Identity,
) -> Result<(Handle<HostCheck>, ChannelReadHalf, ChannelWriteHalf<Msg>), String> {
    let mut config = client::Config::default();
    config.keepalive_interval = Some(Duration::from_secs(15));
    config.keepalive_max = 4;
    // Ask for the pinned key's algorithm only (a connection pins an ed25519
    // key): of a server's several keys the one compared must be the one proven.
    config.preferred.key = vec![Algorithm::Ed25519].into();
    let config = Arc::new(config);
    let refused = Arc::new(AtomicBool::new(false));
    let check = HostCheck { expected: identity.host_key, refused: refused.clone() };
    // Asked apart from the connection: an unknown name and a dead link differ.
    let target = (address.host.as_str(), address.port);
    if let Err(e) = tokio::net::lookup_host(target).await {
        FAULT.set(Some(kind::ADDRESS));
        return Err(format!("ssh: the host name does not resolve: {e}"));
    }
    let mut session = client::connect(config, target, check)
        .await
        .map_err(|e| {
            if refused.load(Ordering::SeqCst) {
                FAULT.set(Some(kind::SERVER_KEY));
                "ssh: the host key is not the one of this connection".to_string()
            } else {
                format!("ssh connect: {e}")
            }
        })?;
    let key = PrivateKeyWithHashAlg::new(identity.device_key, None);
    let auth = session
        .authenticate_publickey(address.user.clone(), key)
        .await
        .map_err(|e| format!("ssh authentication: {e}"))?;
    // A refusal of the server names the methods it would still take. russh
    // reports a connection that closed before any answer as a failure with none,
    // and that says nothing about the key.
    match auth {
        AuthResult::Success => {}
        AuthResult::Failure { remaining_methods, .. } if !remaining_methods.is_empty() => {
            FAULT.set(Some(kind::REVOKED));
            return Err("ssh: the server does not accept this device's key".into());
        }
        AuthResult::Failure { .. } => return Err("ssh: the connection was lost during sign-in".into()),
    }
    let channel = session.channel_open_session().await.map_err(|e| format!("ssh channel: {e}"))?;
    channel
        .exec(true, format!("{command} '{}'", address.path))
        .await
        .map_err(|e| format!("ssh exec: {e}"))?;
    let (reader, writer) = channel.split();
    Ok((session, reader, writer))
}

fn lost(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, message)
}

impl Read for Stream {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        loop {
            if let Some(chunk) = self.inbound.data.front_mut() {
                let n = chunk.len().min(out.len());
                out[..n].copy_from_slice(&chunk.split_to(n));
                if chunk.is_empty() {
                    self.inbound.data.pop_front();
                }
                return Ok(n);
            }
            // The protocol says itself where it ends: a close while libgit2
            // still wants bytes is a failure.
            if self.inbound.closed {
                return Err(lost(self.inbound.failure()));
            }
            let (reader, idle, stop) = (&mut self.reader, self.idle, &self.stop);
            let message = self
                .runtime
                .block_on(unless_stopped(stop, idle, reader.wait()))
                .ok_or_else(|| lost(silent("the server went silent")))?;
            self.inbound.take(message);
        }
    }
}

impl Write for Stream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.inbound.closed {
            return Err(lost(self.inbound.failure()));
        }
        let (reader, writer, inbound, idle) =
            (&mut self.reader, &self.writer, &mut self.inbound, self.idle);
        let data = bytes::Bytes::copy_from_slice(bytes);
        self.runtime.block_on(async {
            let send = writer.data_bytes(data);
            tokio::pin!(send);
            loop {
                // What the server sends meanwhile is taken, or a full channel
                // would stop the session and with it this send.
                tokio::select! {
                    sent = &mut send => return sent.map_err(|e| lost(e.to_string())),
                    message = reader.wait(), if !inbound.closed => inbound.take(message),
                    _ = tokio::time::sleep(idle) => return Err(lost(silent("the server stopped taking data"))),
                }
            }
        })?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
