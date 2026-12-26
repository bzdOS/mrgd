// START_AI_HEADER
// MODULE: crates/runtime/src/hub_sync/peer.rs
// PURPOSE: The hub between two mrgd nodes over their own zenoh carriers: a
//          shallow first load, then only new commits, and the way back into a
//          mailbox repository. The serving side only reads the hub.
// INTENT: Nothing of an exchange is readable on the wire, whatever the carrier:
//         a handshake (channel) comes first, the node proves it holds the key of
//         the invite, and the request and the answer travel sealed. A request is
//         signed with the asking device's key and names the node it is for and
//         the channel it is sent on; whether that key is served is hub_invite's
//         answer, which the first request of a join may earn with the invite's
//         one-time code. A first load is packed once per branch tip into a file
//         of the node's state directory and sent from there; the device indexes
//         it as it arrives. Neither side holds the pack in memory. Addresses come from the invite's carrier table
//         (contract d'); a pre-shared obfs key, when the run has one, is handed
//         over separately and only changes the link the same address is dialled
//         on. A carrier of kind "direct" is not a zenoh link but the exchange
//         over plain TCP (hub_sync::direct), where a device is admitted before
//         the node takes more than one record from it.
// DEPENDENCIES: zenoh, mrgd_core::{carriers, zenoh_session, node_auth},
//          crate::{git_sync, hub_invite, hub_sync::{channel, direct}}, sha2
// PUBLIC_API: serve, serve_command, Server, join, fetch and push (through
//          git_sync for mrgd-node:// remotes), progress, traffic, unsent,
//          verdict
// END_AI_HEADER

use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use mrgd_core::sync::Mutex;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use git2::Oid;
use mrgd_core::carriers::{self, CarrierEntry};
use mrgd_core::substrate::node_auth::NodeSigner;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::channel::{self, Channel, Hello};
use super::direct;
use crate::git_sync::{self, NODE_SCHEME};
use crate::hub_error::{kind, HubError};
use crate::hub_invite::{self, Invite, Refusal};

/// Name of the git remote a joined hub syncs with.
pub const REMOTE: &str = "fleet";
const STATE_DIR: &str = "mrgd-peer";
const CHUNK: usize = 1 << 20;
// The version of the exchange, named in every envelope. It grows only with a
// change an older end cannot work with; an added field an end may ignore does
// not count. The envelope itself stays readable by every version. A message
// naming none is from before versions.
const VERSION: u32 = 1;
// What a node from before the channel says to a handshake.
const UNREADABLE: &str = "hub peer: malformed message";
// Parts waiting between the two ends of a transfer: what either side holds.
const QUEUED: usize = 4;
const PACKS_DIR: &str = "packs";
// What a build may hold. libgit2 1.9 also takes deltaCacheSize as the size above
// which a file is stored whole instead of being compared with others.
const PACK_LIMITS: &str = "[pack]\n\tdeltaCacheSize = 8m\n\twindowMemory = 8m\n";
// Mapped parts of the repository's own packs that stay resident.
const PACK_WINDOW: usize = 4 << 20;
const PACK_MAPPED: usize = 16 << 20;
const MAX_PUSH: usize = 64 << 20;
// Over "direct", where a stranger reaches the port: the most a handshake is, the
// node's answer to it, and a part of a reply.
const MAX_HELLO: usize = 1024;
const MAX_GREETING: usize = 4096;
const MAX_PART: usize = CHUNK + (64 << 10);
// Handshakes waiting for their request.
const MAX_PENDING: usize = 64;
const PENDING_SECS: u64 = 60;
const QUERY_TIMEOUT: Duration = Duration::from_secs(900);

static PROGRESS: LazyLock<Mutex<HashMap<PathBuf, (u64, u64)>>> = LazyLock::new(Default::default);
static TRAFFIC: LazyLock<Mutex<(u64, u64)>> = LazyLock::new(Default::default);

/// Where the hub side leaves its answer about a device's commits, in the
/// mailbox: refs/heads/verdict/<node>, a parentless commit holding one file,
/// verdict.json ([`Verdict`]).
const VERDICT_REF: &str = "refs/heads/verdict/";

// CONTRACT: The hub side's answer about a device's head.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Verdict {
    pub node: String,
    /// The device commit answered.
    pub head: String,
    pub ok: bool,
    #[serde(default)]
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Request {
    op: String,
    /// The node the request is for, and the channel it is sent on.
    to: String,
    channel: String,
    /// The asking device and its public key (base64url).
    node_id: String,
    #[serde(rename = "pub")]
    pubkey: String,
    /// The invite's one-time code, sent only while joining.
    #[serde(default)]
    code: String,
    branch: String,
    have: Vec<String>,
    tip: String,
    data_sha256: String,
    #[serde(default)]
    sig: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Reply {
    kind: String,
    #[serde(default)]
    branch: String,
    #[serde(default)]
    tip: String,
    #[serde(default)]
    total: u64,
    #[serde(default)]
    seq: u64,
    #[serde(default)]
    boundary: Vec<String>,
    /// The hub side's answer to this device, if it left one.
    #[serde(default)]
    verdict: Option<Verdict>,
    /// Why the request was refused ("refused" parts).
    #[serde(default)]
    reason: String,
}

/// What travels outside the channel: the handshake, and which channel a sealed
/// request belongs to.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Envelope {
    #[serde(default)]
    version: u32,
    #[serde(default)]
    step: String,
    #[serde(default)]
    session: String,
    /// Length of the node's handshake message; its sealed proof follows it.
    #[serde(default)]
    handshake: usize,
}

fn valid_node_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

fn sign(signer: &NodeSigner, bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(signer.sign(bytes))
}

fn public_key(signer: &NodeSigner) -> String {
    URL_SAFE_NO_PAD.encode(signer.verifying_key_bytes())
}

// Timeline of one transfer on stderr, when MRGD_HUB_PEER_TRACE is set.
fn stage(name: &str) {
    if std::env::var_os("MRGD_HUB_PEER_TRACE").is_some() {
        let at = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        eprintln!("hub peer trace: {name} {:.2}", at.as_secs_f64() % 100_000.0);
    }
}

// frame:start
//   purpose: One message: header length, JSON header, raw bytes.
// frame:end
fn frame<T: Serialize>(header: &T, data: &[u8]) -> Vec<u8> {
    let header = serde_json::to_vec(header).unwrap_or_default();
    let mut out = Vec::with_capacity(4 + header.len() + data.len());
    out.extend_from_slice(&(header.len() as u32).to_be_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(data);
    out
}

fn unframe<T: for<'de> Deserialize<'de>>(message: &[u8]) -> Result<(T, &[u8]), String> {
    let bad = || "hub peer: malformed message".to_string();
    let length = message.get(..4).ok_or_else(bad)?;
    let length = u32::from_be_bytes(length.try_into().map_err(|_| bad())?) as usize;
    let header = message
        .get(4..4usize.saturating_add(length))
        .ok_or_else(bad)?;
    let header = serde_json::from_slice(header).map_err(|_| bad())?;
    Ok((header, &message[4 + length..]))
}

fn key_expr(server_id: &str) -> String {
    format!("mrgd/hubgit/{server_id}")
}

// session:start
//   purpose: A zenoh session on the carrier table's ends for this node, on a
//            runtime of its own so that synchronous callers can use it.
//   input:  carriers, this node's id
//   output: (runtime, session)
//   sideEffects: opens links
// session:end
fn session(
    entries: &[CarrierEntry],
    node_id: &str,
) -> Result<(tokio::runtime::Runtime, zenoh::Session), String> {
    let mut map = carriers::map_carriers(entries, node_id, None)?;
    if std::env::var("BSDOS_OBFS_PSK").is_ok_and(|key| !key.trim().is_empty()) {
        for end in map.connect.iter_mut().chain(map.listen.iter_mut()) {
            if let Some(address) = end.strip_prefix("tcp/") {
                *end = format!("obfs/{address}");
            }
        }
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| format!("hub peer: runtime: {e}"))?;
    let session = runtime
        .block_on(mrgd_core::zenoh_session::open_carrier_session(&map))
        .map_err(|e| format!("hub peer: carrier: {e}"))?;
    Ok((runtime, session))
}

// Run `work` off any async runtime the caller may be on: a runtime cannot be
// entered or dropped from inside another one.
fn off_runtime<T: Send>(work: impl FnOnce() -> T + Send) -> T {
    std::thread::scope(|scope| {
        scope
            .spawn(work)
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

fn signer(state: &Path, node_id: &str) -> Result<NodeSigner, String> {
    if !valid_node_id(node_id) {
        return Err(format!("hub peer: bad node id {node_id:?}"));
    }
    crate::hub_write::create_dir_all(state).map_err(|e| format!("{}: {e}", state.display()))?;
    NodeSigner::load_or_generate(state, node_id.to_string())
}

// node_key:start
//   purpose: The key pair this hub directory asks with; created on first use,
//            inside .git, together with the remembered node id.
//   input:  hub directory, node id
//   output: the key
//   sideEffects: may initialise the repository and write the key (0600)
// node_key:end
fn node_key(hub_dir: &Path, node_id: &str) -> Result<NodeSigner, String> {
    if !hub_dir.join(".git").exists() {
        git_sync::init(hub_dir)?;
    }
    let state = hub_dir.join(".git").join(STATE_DIR);
    let signer = signer(&state, node_id)?;
    crate::hub_write::write(&state.join("node_id"), node_id)
        .map_err(|e| format!("{}: {e}", state.display()))?;
    Ok(signer)
}

struct Served {
    signer: NodeSigner,
    state: PathBuf,
    hub: PathBuf,
    mailbox: PathBuf,
    node_id: String,
    pending: Mutex<HashMap<String, (Instant, Channel)>>,
    /// One first-load pack is built at a time; who else asks waits for it.
    building: Mutex<()>,
}

/// A running hub server; dropping it closes the links.
pub struct Server {
    _link: Link,
}

enum Link {
    Carrier { _open: Carrier },
    Direct { _open: direct::Listener },
}

struct Carrier {
    runtime: Option<tokio::runtime::Runtime>,
    session: zenoh::Session,
}

impl Drop for Carrier {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            off_runtime(|| {
                let _ = runtime.block_on(async { self.session.close().await });
                drop(runtime);
            });
        }
    }
}

// serve:start
//   purpose: Answer admitted nodes: packs out of the hub (read only), their own
//            commits into refs/heads/device/<node> of the mailbox.
//   input:  key and trust dir, this node's id, hub repository, mailbox repository,
//           carrier kind and address to listen on
//   output: the running server
//   sideEffects: creates the mailbox; listens on the address and records it for
//           the invites issued afterwards
// serve:end
pub fn serve(
    state: &Path,
    server_id: &str,
    hub: &Path,
    mailbox: &Path,
    kind: &str,
    addr: &str,
) -> Result<Server, String> {
    let signer = signer(state, server_id)?;
    git_sync::init_mailbox(mailbox, hub)?;
    let entry = CarrierEntry {
        kind: kind.to_string(),
        addr: addr.to_string(),
        node_id: server_id.to_string(),
        pubkey: public_key(&signer),
    };
    let served = Arc::new(Served {
        signer,
        state: state.to_path_buf(),
        hub: hub.to_path_buf(),
        mailbox: mailbox.to_path_buf(),
        node_id: server_id.to_string(),
        pending: Mutex::new(HashMap::new()),
        building: Mutex::new(()),
    });
    if kind == direct::KIND {
        let open = direct::Listener::open(addr, move |peer| {
            if let Some(line) = serve_direct(&served, peer) {
                mrgd_core::wall_eprintln!("[mrgd] hub peer: {line}");
            }
        })?;
        hub_invite::record_listening(state, kind, addr).map_err(|r| r.explain().to_string())?;
        return Ok(Server {
            _link: Link::Direct { _open: open },
        });
    }
    off_runtime(|| {
        let (runtime, session) = session(&[entry], server_id)?;
        let queryable = runtime
            .block_on(async { session.declare_queryable(key_expr(server_id)).await })
            .map_err(|e| format!("hub peer: serve: {e}"))?;
        hub_invite::record_listening(state, kind, addr).map_err(|r| r.explain().to_string())?;
        runtime.spawn(async move {
            while let Ok(query) = queryable.recv_async().await {
                let served = served.clone();
                tokio::spawn(answer(served, query));
            }
        });
        let open = Carrier {
            runtime: Some(runtime),
            session,
        };
        Ok(Server {
            _link: Link::Carrier { _open: open },
        })
    })
}

const SERVE_USAGE: &str = "usage:
  hub-serve --state DIR --node ID --hub REPO --mailbox DIR --addr HOST:PORT [--kind stub|direct]
  (stub, the default, is loopback only; direct listens on the one ip:port given)";

// serve_command:start
//   purpose: The node command over serve ("matrix-hs hub-serve ...").
//   input:  "--name value ..." arguments
//   output: the running server, or one error line
//   sideEffects: as serve
// serve_command:end
pub fn serve_command(args: &[String]) -> Result<Server, String> {
    let mut args = args.iter();
    let mut flags = HashMap::new();
    while let Some(name) = args.next() {
        let name = name.strip_prefix("--").ok_or(SERVE_USAGE)?;
        flags.insert(name, args.next().ok_or(SERVE_USAGE)?.as_str());
    }
    let flag = |name: &str| {
        flags
            .get(name)
            .copied()
            .ok_or_else(|| format!("--{name} is required\n{SERVE_USAGE}"))
    };
    // Process-wide: this command is a process of its own.
    // The Windows GNU target is `gnu` too and has no glibc allocator.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    unsafe {
        // A build's large buffers go back to the system when it ends, instead of
        // staying in allocator arenas for the next one to add to.
        libc::mallopt(libc::M_MMAP_THRESHOLD, 1 << 20);
        libc::mallopt(libc::M_ARENA_MAX, 2);
    }
    unsafe {
        git2::opts::set_mwindow_size(PACK_WINDOW)
            .and_then(|()| git2::opts::set_mwindow_mapped_limit(PACK_MAPPED))
            .map_err(|e| format!("hub peer: {e}"))?;
    }
    serve(
        Path::new(flag("state")?),
        flag("node")?,
        Path::new(flag("hub")?),
        Path::new(flag("mailbox")?),
        flags.get("kind").copied().unwrap_or("stub"),
        flag("addr")?,
    )
}

async fn answer(served: Arc<Served>, query: zenoh::query::Query) {
    let message = query
        .payload()
        .map(|p| p.to_bytes().into_owned())
        .unwrap_or_default();
    let (parts, mut queued) = tokio::sync::mpsc::channel(QUEUED);
    let work = tokio::task::spawn_blocking(move || {
        respond(&served, &message, &mut |part| {
            parts
                .blocking_send(part)
                .map_err(|_| "the reply was dropped".to_string())
        })
    });
    let key = query.key_expr().clone();
    while let Some(part) = queued.recv().await {
        if query.reply(key.clone(), part).await.is_err() {
            break;
        }
    }
    drop(queued);
    let outcome = work
        .await
        .unwrap_or_else(|e| Err(format!("request failed: {e}")));
    if let Err(reason) = outcome {
        mrgd_core::wall_eprintln!("[mrgd] hub peer: refused: {reason}");
        let _ = query.reply_err(reason).await;
    }
}

// greet:start
//   purpose: Open a channel for one request.
//   input:  server, the device's handshake message
//   output: the channel, its name, and the reply: name, handshake message,
//           sealed proof
//   sideEffects: none
// greet:end
fn greet(served: &Served, message: &[u8]) -> Result<(Channel, String, Vec<u8>), String> {
    let (channel, mut answer, proof) = channel::accept(message, &served.signer)?;
    let session = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 16]>());
    let envelope = Envelope {
        version: VERSION,
        session: session.clone(),
        handshake: answer.len(),
        ..Envelope::default()
    };
    answer.extend_from_slice(&proof);
    Ok((channel, session, frame(&envelope, &answer)))
}

// remember:start
//   purpose: Keep a channel until its request comes: on a carrier the two
//            arrive as separate queries.
//   input:  server, channel name, channel
//   output: none
//   sideEffects: the oldest waiting one gives way
// remember:end
fn remember(served: &Served, session: String, channel: Channel) {
    let mut pending = served.pending.lock().unwrap_or_else(|e| e.into_inner());
    pending.retain(|_, (since, _)| since.elapsed().as_secs() < PENDING_SECS);
    if pending.len() >= MAX_PENDING {
        let oldest = pending
            .iter()
            .min_by_key(|(_, (since, _))| *since)
            .map(|(id, _)| id.clone());
        if let Some(oldest) = oldest {
            pending.remove(&oldest);
        }
    }
    pending.insert(session, (Instant::now(), channel));
}

// What a reply carries after its head.
enum Body {
    Bytes(std::io::Cursor<Vec<u8>>),
    File(std::fs::File),
}

impl Read for Body {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Body::Bytes(bytes) => bytes.read(buffer),
            Body::File(file) => file.read(buffer),
        }
    }
}

// respond:start
//   purpose: Answer one message of a carrier: a handshake, or the sealed request
//            of a channel opened before.
//   input:  server, message, where each reply part goes
//   output: Ok, or an error when there is no channel to seal it or the pack
//           cannot be read any more
//   sideEffects: as greet and reply; a channel is used once
// respond:end
fn respond(
    served: &Served,
    message: &[u8],
    emit: &mut dyn FnMut(Vec<u8>) -> Result<(), String>,
) -> Result<(), String> {
    let (envelope, body): (Envelope, &[u8]) = unframe(message)?;
    understood(envelope.version)?;
    if envelope.step == "hello" {
        let (channel, session, answer) = greet(served, body)?;
        remember(served, session, channel);
        return emit(answer);
    }
    let waiting = served
        .pending
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&envelope.session);
    let Some((_, mut channel)) = waiting else {
        return Err("no channel for this request".to_string());
    };
    let request = channel.open(body)?;
    let refused = reply(served, &mut channel, &request, &mut |out| match out {
        Out::Admitted(_) => Ok(()),
        Out::Part(part) => emit(part),
    })?;
    if let Some(reason) = refused {
        mrgd_core::wall_eprintln!("[mrgd] hub peer: refused: {reason}");
    }
    Ok(())
}

/// What serving a request hands to its link as it goes.
enum Out<'a> {
    /// The device is let in; what it asked for is still to be made.
    Admitted(&'a str),
    Part(Vec<u8>),
}

// reply:start
//   purpose: Serve an opened request. Whatever it earns, a refusal too, goes
//            back sealed, part by part.
//   input:  server, its channel, the request, where the admission and each reply
//           part go
//   output: the refusal sent, if it was one; an error when the pack cannot be
//           read any more or nobody takes the parts
//   sideEffects: as admit and handle
// reply:end
fn reply(
    served: &Served,
    channel: &mut Channel,
    request: &[u8],
    out: &mut dyn FnMut(Out) -> Result<(), String>,
) -> Result<Option<String>, String> {
    let outcome = unframe::<Request>(request).and_then(|(request, data)| {
        let node = admit(served, channel.binding(), &request, data)?;
        // Before the pack is made: a first load takes long.
        out(Out::Admitted(&node))?;
        handle(served, &node, &request, data)
    });
    let (mut head, mut data) = match outcome {
        Ok(reply) => reply,
        Err(reason) => {
            let refused = Reply {
                kind: "refused".into(),
                reason: reason.clone(),
                ..Reply::default()
            };
            out(Out::Part(channel.seal(&frame(&refused, &[]))?))?;
            return Ok(Some(reason));
        }
    };
    head.kind = "head".into();
    out(Out::Part(channel.seal(&frame(&head, &[]))?))?;
    let mut chunk = vec![0u8; CHUNK];
    for seq in 0.. {
        let n = data.read(&mut chunk).map_err(|e| format!("pack: {e}"))?;
        if n == 0 {
            break;
        }
        let part = Reply {
            kind: "data".into(),
            seq,
            ..Reply::default()
        };
        out(Out::Part(channel.seal(&frame(&part, &chunk[..n]))?))?;
    }
    let end = Reply {
        kind: "end".into(),
        ..Reply::default()
    };
    out(Out::Part(channel.seal(&frame(&end, &[]))?))?;
    Ok(None)
}

// serve_direct:start
//   purpose: One exchange over "direct". The handshake and the first record of
//            the request are all a connection may send before its device is
//            known to be served; only then is the rest of a request taken.
//   input:  server, connection
//   output: a line for the log when a device of the trust list was refused or its
//           exchange failed; nothing for anyone else
//   sideEffects: as greet and reply; network
// serve_direct:end
fn serve_direct(served: &Served, mut peer: direct::Peer) -> Option<String> {
    let mut who: Option<String> = None;
    let mut exchange = || -> Result<(), String> {
        let gone = |e: std::io::Error| format!("direct: {e}");
        let malformed = || "hub peer: malformed message".to_string();
        let mut message = Vec::new();
        let length = peer.expect(MAX_HELLO).map_err(gone)?;
        peer.take(length, &mut message).map_err(gone)?;
        let (envelope, body): (Envelope, &[u8]) = unframe(&message)?;
        if let Err(why) = understood(envelope.version) {
            return peer.refuse(&why).map_err(gone);
        }
        let (mut channel, _, answer) = greet(served, body)?;
        peer.part(&answer).map_err(gone)?;

        // A request is its envelope in the clear and the sealed records.
        let length = peer
            .expect(MAX_HELLO + MAX_PUSH + (1 << 20))
            .map_err(gone)?;
        let mut header = Vec::new();
        peer.take(length.min(4), &mut header).map_err(gone)?;
        let header = <[u8; 4]>::try_from(header.as_slice())
            .map(u32::from_be_bytes)
            .map_err(|_| malformed())? as usize;
        if header > MAX_HELLO || header > length - 4 {
            return Err(malformed());
        }
        peer.take(header, &mut Vec::new()).map_err(gone)?;
        let mut left = length - 4 - header;
        let mut record = Vec::new();
        let first = left.min(channel::RECORD);
        peer.take(first, &mut record).map_err(gone)?;
        left -= first;
        let mut request = channel.open(&record)?;
        let (known, served_already) = served_device(served, channel.binding(), &request);
        who = known;
        match served_already {
            Ok(()) => peer.admitted(),
            // More than one record: only a device already served sends that much.
            Err(why) if left > 0 => {
                // Read past, not kept: closing on unread bytes would lose the
                // answer on the way. The deadline still holds.
                peer.discard(left).map_err(gone)?;
                let refused = Reply {
                    kind: "refused".into(),
                    reason: why.clone(),
                    ..Reply::default()
                };
                let sealed = channel.seal(&frame(&refused, &[]))?;
                peer.part(&sealed).map_err(gone)?;
                return Err(why);
            }
            // A join is admitted by its code, in reply.
            Err(_) => {}
        }
        if left > 0 {
            let mut rest = Vec::new();
            peer.take(left, &mut rest).map_err(gone)?;
            request.extend_from_slice(&channel.open(&rest)?);
        }
        let refused = reply(served, &mut channel, &request, &mut |out| match out {
            Out::Admitted(node) => {
                who = Some(node.to_string());
                peer.admitted();
                Ok(())
            }
            Out::Part(part) => peer.part(&part).map_err(gone),
        })?;
        refused.map_or(Ok(()), Err)
    };
    // A stranger earns no line: it could fill the log with them.
    let reason = exchange().err()?;
    who.map(|node| format!("device {node}: {reason}"))
}

// first_load:start
//   purpose: The pack of a branch tip for a node that holds nothing: built once
//            into a file of the state directory, the file of an older tip
//            removed when the new one is ready.
//   input:  server, branch ("" = the hub's head)
//   output: (the pack without its data, the open file)
//   sideEffects: writes and removes files under <state>/packs
// first_load:end
fn first_load(served: &Served, branch: &str) -> Result<(git_sync::Pack, std::fs::File), String> {
    let branch = if branch.is_empty() {
        git_sync::head_branch(&served.hub)?
    } else {
        branch.to_string()
    };
    let tip = ref_oid(&served.hub, &format!("refs/heads/{branch}"))
        .ok_or_else(|| "pack: no such branch".to_string())?;
    let dir = served.state.join(PACKS_DIR);
    let io = |e: std::io::Error| format!("pack: {}: {e}", dir.display());
    // Files of one branch share a prefix no other branch has.
    let prefix = URL_SAFE_NO_PAD.encode(Sha256::digest(branch.as_bytes()));
    let name = |tip: Oid| format!("{prefix}.{tip}.pack");
    let _one = served.building.lock().unwrap_or_else(|e| e.into_inner());
    let ready = dir.join(name(tip));
    if let Ok(file) = crate::hub_write::open(&ready) {
        // A first load ends at the one commit it brought.
        let pack = git_sync::Pack {
            branch,
            tip,
            data: Vec::new(),
            boundary: vec![tip],
        };
        return Ok((pack, file));
    }
    std::fs::create_dir_all(&dir).map_err(io)?;
    let next = dir.join(format!("{prefix}.next"));
    let mut out = std::io::BufWriter::new(std::fs::File::create(&next).map_err(io)?);
    stage("pack requested");
    let limits = dir.join("limits");
    std::fs::write(&limits, PACK_LIMITS).map_err(io)?;
    let pack = git_sync::pack_into(&served.hub, &branch, &[], Some(&limits), &mut out)?
        .ok_or_else(|| "pack: nothing to send".to_string())?;
    out.into_inner().map_err(|e| io(e.into_error()))?.sync_all().map_err(io)?;
    stage("pack built");
    let ready = dir.join(name(pack.tip));
    std::fs::rename(&next, &ready).map_err(io)?;
    for entry in crate::hub_write::read_dir(&dir).map_err(io)?.flatten() {
        let old = entry.file_name().to_string_lossy().into_owned();
        if old.starts_with(&format!("{prefix}.")) && old != name(pack.tip) {
            let _ = std::fs::remove_file(entry.path());
        }
    }
    let file = crate::hub_write::open(&ready).map_err(io)?;
    Ok((pack, file))
}

// authentic:start
//   purpose: Whether a request is signed by the key it names and meant for this
//            node, on this channel.
//   input:  server, the channel's binding, request
//   output: the device's node id, or why not
//   sideEffects: none
// authentic:end
fn authentic<'a>(served: &Served, binding: &str, request: &'a Request) -> Result<&'a str, String> {
    let refused = |why: &str| Err(why.to_string());
    let mut unsigned = request.clone();
    unsigned.sig = String::new();
    let bytes = serde_json::to_vec(&unsigned).map_err(|e| e.to_string())?;
    let signature = URL_SAFE_NO_PAD.decode(&request.sig).unwrap_or_default();
    if !channel::verify(&request.pubkey, &bytes, &signature) {
        return refused("the request is not signed with the device key");
    }
    if request.to != served.node_id {
        return refused("the request is addressed to another node");
    }
    if request.channel != binding {
        return refused("the request was made for another exchange");
    }
    let node = request.node_id.as_str();
    if !valid_node_id(node) {
        return refused(Refusal::Malformed.code());
    }
    Ok(node)
}

// served_device:start
//   purpose: Whether the start of a request comes from a device already served,
//            before the rest of it is taken.
//   input:  server, the channel's binding, the opened start of the request
//   output: (the device id, if the signature holds and the trust list has the
//           key, revoked or not; Ok, or why it is not served)
//   sideEffects: none
// served_device:end
fn served_device(
    served: &Served,
    binding: &str,
    start: &[u8],
) -> (Option<String>, Result<(), String>) {
    let signed = unframe::<Request>(start).and_then(|(request, _)| {
        let node = authentic(served, binding, &request)?.to_string();
        Ok((node, request.pubkey))
    });
    let (node, pubkey) = match signed {
        Ok(signed) => signed,
        Err(why) => return (None, Err(why)),
    };
    let standing = hub_invite::admits(&served.state, &node, &pubkey);
    let known = matches!(standing, Ok(()) | Err(Refusal::Revoked)).then_some(node);
    (known, standing.map_err(|refusal| refusal.code().to_string()))
}

// admit:start
//   purpose: Decide whether a request comes from an admitted device and is meant
//            for this node, on this channel.
//   input:  server, the channel's binding, request, payload
//   output: the device's node id, or why not (a short code for invite refusals)
//   sideEffects: a join spends the invite's code
// admit:end
fn admit(served: &Served, binding: &str, request: &Request, data: &[u8]) -> Result<String, String> {
    let node = authentic(served, binding, request)?;
    if request.data_sha256 != URL_SAFE_NO_PAD.encode(Sha256::digest(data)) {
        return Err("payload does not match the signature".to_string());
    }
    // A join repeated after a cut link is already admitted and spends nothing.
    match hub_invite::admits(&served.state, node, &request.pubkey) {
        Ok(()) => {}
        Err(_) if !request.code.is_empty() => {
            hub_invite::redeem(&served.state, &request.code, node, &request.pubkey)
                .map_err(|r| r.to_string())?;
        }
        Err(refusal) => return Err(refusal.code().to_string()),
    }
    Ok(node.to_string())
}

fn parse_oid(text: &str) -> Result<Oid, String> {
    Oid::from_str(text).map_err(|_| "bad object id".to_string())
}

// handle:start
//   purpose: Serve one admitted request.
//   input:  server, the device it was admitted as, request, payload
//   output: (reply head, pack to send)
//   sideEffects: "push" writes into the mailbox; "fetch" only reads the hub
// handle:end
fn handle(
    served: &Served,
    node: &str,
    request: &Request,
    data: &[u8],
) -> Result<(Reply, Body), String> {
    let mut head = Reply::default();
    let mut out = Body::Bytes(Default::default());
    match request.op.as_str() {
        "fetch" => {
            let have = request
                .have
                .iter()
                .map(|id| parse_oid(id))
                .collect::<Result<Vec<_>, _>>()?;
            let pack = if have.is_empty() {
                let (pack, file) = first_load(served, &request.branch)?;
                head.total = file.metadata().map_err(|e| format!("pack: {e}"))?.len();
                out = Body::File(file);
                Some(pack)
            } else {
                git_sync::pack_since(&served.hub, &request.branch, &have)?.map(|mut pack| {
                    let data = std::mem::take(&mut pack.data);
                    head.total = data.len() as u64;
                    out = Body::Bytes(std::io::Cursor::new(data));
                    pack
                })
            };
            match pack {
                Some(pack) => {
                    head.branch = pack.branch;
                    head.tip = pack.tip.to_string();
                    head.boundary = pack.boundary.iter().map(Oid::to_string).collect();
                }
                // Current: the tip is one the node already holds.
                None => {
                    head.branch = request.branch.clone();
                    head.tip = have.first().map(Oid::to_string).unwrap_or_default();
                }
            }
        }
        "push" => {
            if data.len() > MAX_PUSH {
                return Err("push too large".into());
            }
            let tip = parse_oid(&request.tip)?;
            git_sync::store_pack(&served.mailbox, data, tip, &[])?;
            git_sync::set_ref(&served.mailbox, &format!("refs/heads/device/{node}"), tip)?;
            head.tip = tip.to_string();
        }
        _ => return Err("unknown request".into()),
    }
    head.verdict = git_sync::read_ref_file(
        &served.mailbox,
        &format!("{VERDICT_REF}{node}"),
        "verdict.json",
    )?
    .and_then(|bytes| serde_json::from_slice(&bytes).ok());
    Ok((head, out))
}

struct Joined {
    signer: NodeSigner,
    node_id: String,
    /// The stored invite; its code is blank.
    invite: Invite,
}

fn joined(hub_dir: &Path) -> Result<Joined, String> {
    let state = hub_dir.join(".git").join(STATE_DIR);
    let read = |name: &str| {
        crate::hub_write::read_to_string(state.join(name))
            .map_err(|_| "hub peer: this hub has not joined a node".to_string())
    };
    let invite: Invite =
        serde_json::from_str(&read("invite.json")?).map_err(|e| format!("invite: {e}"))?;
    let node_id = read("node_id")?.trim().to_string();
    let signer = signer(&state, &node_id)?;
    Ok(Joined {
        signer,
        node_id,
        invite,
    })
}

/// The hub side's last answer about a commit this hub sent.
pub fn verdict(hub_dir: &Path) -> Option<Verdict> {
    let file = hub_dir.join(".git").join(STATE_DIR).join("verdict.json");
    serde_json::from_slice(&crate::hub_write::read(file).ok()?).ok()
}

// The answer as the node last gave it; none clears the stored one.
fn keep_verdict(hub_dir: &Path, verdict: Option<&Verdict>) -> Result<(), String> {
    let file = hub_dir.join(".git").join(STATE_DIR).join("verdict.json");
    let written = match verdict {
        Some(verdict) => serde_json::to_vec(verdict)
            .map_err(std::io::Error::from)
            .and_then(|bytes| crate::hub_write::write(&file, bytes)),
        None => match crate::hub_write::remove_file(&file) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            other => other,
        },
    };
    written.map_err(|e| format!("{}: {e}", file.display()))
}

// The parts of one reply as they come in, whatever link brings them.
struct Incoming<'a> {
    channel: Channel,
    parts: &'a std::sync::mpsc::SyncSender<Vec<u8>>,
    hub_dir: &'a Path,
    head: Option<Reply>,
    taken: u64,
    next: u64,
}

impl<'a> Incoming<'a> {
    fn new(
        channel: Channel,
        parts: &'a std::sync::mpsc::SyncSender<Vec<u8>>,
        hub_dir: &'a Path,
    ) -> Self {
        Self {
            channel,
            parts,
            hub_dir,
            head: None,
            taken: 0,
            next: 0,
        }
    }

    // take:start
    //   purpose: Take one sealed part of the answer.
    //   input:  the part
    //   output: the reply head once the answer is complete
    //   sideEffects: passes the pack on; updates progress and the stored verdict
    // take:end
    fn take(&mut self, bytes: &[u8]) -> Result<Option<Reply>, HubError> {
        let opened = self.channel.open(bytes)?;
        let (part, chunk): (Reply, &[u8]) = unframe(&opened)?;
        match part.kind.as_str() {
            "head" => self.head = Some(part),
            "data" if part.seq == self.next => {
                self.next += 1;
                self.parts
                    .send(chunk.to_vec())
                    .map_err(|_| "hub peer: the pack could not be stored".to_string())?;
                self.taken += chunk.len() as u64;
                if let Some(head) = &self.head {
                    PROGRESS
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(self.hub_dir.to_path_buf(), (self.taken, head.total));
                }
            }
            "end" => {
                let head = self.head.take().ok_or("hub peer: reply without a head")?;
                if self.taken != head.total {
                    return Err(HubError::new(
                        kind::OFFLINE,
                        "hub peer: the transfer was cut short",
                    ));
                }
                keep_verdict(self.hub_dir, head.verdict.as_ref())?;
                return Ok(Some(head));
            }
            "refused" => return Err(said(&part.reason)),
            _ => return Err("hub peer: replies out of order".into()),
        }
        Ok(None)
    }
}

// The request of a channel just opened: signed for it, sealed, in its envelope.
fn sealed_request(
    node: &Joined,
    request: &mut Request,
    channel: &mut Channel,
    session: String,
    data: &[u8],
) -> Result<Vec<u8>, String> {
    request.channel = channel.binding().to_string();
    let bytes = serde_json::to_vec(&request).map_err(|e| e.to_string())?;
    request.sig = sign(&node.signer, &bytes);
    let envelope = Envelope {
        version: VERSION,
        step: "request".into(),
        session,
        ..Envelope::default()
    };
    Ok(frame(&envelope, &channel.seal(&frame(&*request, data))?))
}

fn hello_message() -> Result<(Hello, Vec<u8>), String> {
    let (hello, message) = Hello::new()?;
    let envelope = Envelope {
        version: VERSION,
        step: "hello".into(),
        ..Envelope::default()
    };
    Ok((hello, frame(&envelope, &message)))
}

// The node's answer to a hello, checked against the key of the invite.
fn greeted(hello: Hello, bytes: &[u8], node_pub: &str) -> Result<(Channel, String), String> {
    let (envelope, body): (Envelope, &[u8]) = unframe(bytes)?;
    node_version(envelope.version)?;
    let (answer, proof) = body
        .split_at_checked(envelope.handshake)
        .ok_or("hub peer: malformed message")?;
    Ok((hello.finish(answer, proof, node_pub)?, envelope.session))
}

// direct_exchange:start
//   purpose: exchange over "direct": one connection, a handshake, the request,
//            the parts of the answer.
//   input:  joined node, the node's address, request, payload, where the pack's
//           parts go, hub dir, counters
//   output: the reply head
//   sideEffects: network
// direct_exchange:end
#[allow(clippy::too_many_arguments)]
fn direct_exchange(
    node: &Joined,
    addr: &str,
    request: &mut Request,
    data: &[u8],
    parts: &std::sync::mpsc::SyncSender<Vec<u8>>,
    hub_dir: &Path,
    sent: &mut u64,
    received: &mut u64,
) -> Result<Reply, HubError> {
    let silent = || no_answer(&node.invite.node_id);
    let mut stream =
        direct::connect(addr, QUERY_TIMEOUT).map_err(|why| HubError::new(kind::OFFLINE, why))?;
    let (hello, message) = hello_message()?;
    *sent += message.len() as u64;
    direct::send(&mut stream, &message).map_err(|_| silent())?;
    let answer = direct::receive(&mut stream, MAX_GREETING)
        .ok_or_else(silent)?
        .map_err(|why| greeting_said(&why))?;
    *received += answer.len() as u64;
    let (mut channel, session) = greeted(hello, &answer, &node.invite.pub_)?;
    let message = sealed_request(node, request, &mut channel, session, data)?;
    *sent += message.len() as u64;
    // A node that refuses a long request answers before it has read it all.
    let written = direct::send(&mut stream, &message);
    let mut incoming = Incoming::new(channel, parts, hub_dir);
    while let Some(part) = direct::receive(&mut stream, MAX_PART) {
        let bytes = part.map_err(|why| said(&why))?;
        *received += bytes.len() as u64;
        if let Some(head) = incoming.take(&bytes)? {
            return Ok(head);
        }
    }
    written.map_err(|e| HubError::new(kind::OFFLINE, format!("hub peer: send: {e}")))?;
    Err(HubError::new(
        kind::OFFLINE,
        "hub peer: the transfer was cut short",
    ))
}

// CONTRACT: The node was reached for and said nothing.
fn no_answer(node_id: &str) -> HubError {
    HubError::new(
        kind::SILENT,
        format!("hub peer: node {node_id} does not answer"),
    )
}

// greeting:start
//   purpose: Open a channel to the invited node.
//   input:  session, key expression, node's public key, counters
//   output: (channel, its name on the node)
//   sideEffects: network
// greeting:end
async fn greeting(
    session: &zenoh::Session,
    key: &str,
    node_pub: &str,
    sent: &mut u64,
    received: &mut u64,
) -> Result<Option<(Channel, String)>, HubError> {
    let (hello, message) = hello_message()?;
    // The queryable's declaration reaches a fresh link a moment after the link
    // itself: ask again while nobody answers at all.
    for _ in 0..20 {
        *sent += message.len() as u64;
        let replies = session
            .get(key)
            .payload(message.clone())
            .timeout(QUERY_TIMEOUT)
            .await
            .map_err(|e| HubError::new(kind::OFFLINE, format!("hub peer: query: {e}")))?;
        if let Ok(reply) = replies.recv_async().await {
            let sample = reply.result().map_err(greeting_refused)?;
            let bytes = sample.payload().to_bytes();
            *received += bytes.len() as u64;
            return Ok(Some(greeted(hello, &bytes, node_pub)?));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Ok(None)
}

fn said(why: &str) -> HubError {
    let refusal = Refusal::from_code(why);
    let kind = match &refusal {
        Some(Refusal::Revoked) => kind::REVOKED,
        _ => kind::REFUSED,
    };
    let text = refusal.as_ref().map(Refusal::explain);
    HubError::new(kind, format!("hub peer: refused: {}", text.unwrap_or(why)))
}

fn refusal(error: &zenoh::query::ReplyError) -> HubError {
    said(&String::from_utf8_lossy(&error.payload().to_bytes()))
}

// understood:start
//   purpose: The node's side of the version check.
//   input:  version the device's envelope names
//   output: Ok, or what to reply: a code the device explains; to a device from
//           before versions, which shows the text as it is, the sentence itself
//   sideEffects: none
// understood:end
fn understood(version: u32) -> Result<(), String> {
    match version {
        VERSION => Ok(()),
        0 => Err(Refusal::AppOlder.explain().to_string()),
        v if v < VERSION => Err(Refusal::AppOlder.code().to_string()),
        _ => Err(Refusal::HubOlder.code().to_string()),
    }
}

// node_version:start
//   purpose: The device's side of the version check.
//   input:  version the node's envelope names
//   output: Ok, or which of the two is older
//   sideEffects: none
// node_version:end
fn node_version(version: u32) -> Result<(), HubError> {
    match version.cmp(&VERSION) {
        std::cmp::Ordering::Equal => Ok(()),
        std::cmp::Ordering::Less => Err(said(Refusal::HubOlder.code())),
        std::cmp::Ordering::Greater => Err(said(Refusal::AppOlder.code())),
    }
}

// A node from before the channel cannot read a handshake and says only that.
fn greeting_said(why: &str) -> HubError {
    match why {
        UNREADABLE => said(Refusal::HubOlder.code()),
        why => said(why),
    }
}

fn greeting_refused(error: &zenoh::query::ReplyError) -> HubError {
    greeting_said(&String::from_utf8_lossy(&error.payload().to_bytes()))
}

// exchange:start
//   purpose: Open a channel, send one signed request on it and collect the
//            answer.
//   input:  joined node, operation, join code or "", branch, commits held, tip
//           and pack to send, hub dir whose progress to report, where the pack
//           of the answer goes
//   output: the reply head
//   sideEffects: network; updates the progress and traffic counters
// exchange:end
fn exchange(
    node: &Joined,
    op: &str,
    code: &str,
    branch: &str,
    have: Vec<String>,
    tip: String,
    data: &[u8],
    hub_dir: &Path,
    out: &mut dyn Write,
) -> Result<Reply, HubError> {
    let mut request = Request {
        op: op.to_string(),
        to: node.invite.node_id.clone(),
        channel: String::new(),
        node_id: node.node_id.clone(),
        pubkey: public_key(&node.signer),
        code: code.to_string(),
        branch: branch.to_string(),
        have,
        tip,
        data_sha256: URL_SAFE_NO_PAD.encode(Sha256::digest(data)),
        sig: String::new(),
    };
    let (mut sent, mut received) = (0u64, 0u64);
    let key = key_expr(&node.invite.node_id);
    // The network runs on a thread of its own (a runtime cannot be entered from
    // inside another one); what it receives is stored by the caller's thread, a
    // few parts behind at most.
    let (parts, queued) = std::sync::mpsc::sync_channel::<Vec<u8>>(QUEUED);
    let (request, sent_so_far, received_so_far) = (&mut request, &mut sent, &mut received);
    let answer = std::thread::scope(|scope| {
        let link = scope.spawn(move || -> Result<Reply, HubError> {
            let carriers = &node.invite.carriers;
            if let Some(to) = carriers.iter().find(|c| c.kind == direct::KIND) {
                return direct_exchange(
                    node,
                    &to.addr,
                    request,
                    data,
                    &parts,
                    hub_dir,
                    sent_so_far,
                    received_so_far,
                );
            }
            let (runtime, session) = session(&node.invite.carriers, &node.node_id)?;
            let result = runtime.block_on(async {
                let greeted = greeting(
                    &session,
                    &key,
                    &node.invite.pub_,
                    sent_so_far,
                    received_so_far,
                );
                let Some((mut channel, name)) = greeted.await? else {
                    return Err(no_answer(&node.invite.node_id));
                };
                let message = sealed_request(node, request, &mut channel, name, data)?;
                *sent_so_far += message.len() as u64;
                // The default handler would take in hundreds of parts while the
                // indexer is behind; a short one makes the link wait instead.
                let replies = session
                    .get(&key)
                    .with(zenoh::handlers::FifoChannel::new(QUEUED))
                    .payload(message)
                    .consolidation(zenoh::query::ConsolidationMode::None)
                    .timeout(QUERY_TIMEOUT)
                    .await
                    .map_err(|e| HubError::new(kind::OFFLINE, format!("hub peer: query: {e}")))?;
                let mut incoming = Incoming::new(channel, &parts, hub_dir);
                while let Ok(reply) = replies.recv_async().await {
                    let sample = reply.result().map_err(refusal)?;
                    let bytes = sample.payload().to_bytes();
                    *received_so_far += bytes.len() as u64;
                    if let Some(head) = incoming.take(&bytes)? {
                        return Ok(head);
                    }
                }
                Err(HubError::new(
                    kind::OFFLINE,
                    "hub peer: the transfer was cut short",
                ))
            });
            let _ = runtime.block_on(async { session.close().await });
            result
        });
        let mut stored = Ok(());
        for chunk in queued {
            if let Err(e) = out.write_all(&chunk) {
                stored = Err(HubError::io(hub_dir, e).said_after("store pack: "));
                break;
            }
        }
        let answer = link
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        stored.and(answer)
    });
    PROGRESS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(hub_dir);
    let mut traffic = TRAFFIC.lock().unwrap_or_else(|e| e.into_inner());
    traffic.0 += sent;
    traffic.1 += received;
    answer
}

/// Bytes of requests sent and answers received by this process.
pub fn traffic() -> (u64, u64) {
    *TRAFFIC.lock().unwrap_or_else(|e| e.into_inner())
}

/// `(done, total)` bytes of the transfer into `hub_dir` now running.
pub fn progress(hub_dir: &Path) -> Option<(u64, u64)> {
    PROGRESS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(hub_dir)
        .copied()
}

fn ref_oid(hub_dir: &Path, name: &str) -> Option<Oid> {
    git_sync::ref_target(hub_dir, name).and_then(|sha| Oid::from_str(&sha).ok())
}

// receive:start
//   purpose: Ask for what is new since `have` and store it.
//   input:  joined node, hub dir, join code or "", branch ("" = the server's),
//           commit held
//   output: (branch, tip)
//   sideEffects: writes objects, the shallow file, the tracking ref, FETCH_HEAD
// receive:end
fn receive(
    node: &Joined,
    hub_dir: &Path,
    code: &str,
    branch: &str,
    have: Option<Oid>,
) -> Result<(String, Oid), HubError> {
    let have: Vec<String> = have.iter().map(Oid::to_string).collect();
    // The pack is indexed while it arrives.
    // index_pack passes on a sentence; the failure of the exchange is kept here.
    let mut failure = None;
    let indexed = git_sync::index_pack(hub_dir, |pack| {
        exchange(
            node,
            "fetch",
            code,
            branch,
            have,
            String::new(),
            &[],
            hub_dir,
            pack,
        )
        .map_err(|e| {
            let message = e.message.clone();
            failure = Some(e);
            message
        })
    });
    let head = indexed.map_err(|why| failure.unwrap_or_else(|| why.into()))?;
    let tip = parse_oid(&head.tip)?;
    stage("received");
    if head.total > 0 {
        let boundary = head
            .boundary
            .iter()
            .map(|id| parse_oid(id))
            .collect::<Result<Vec<_>, _>>()?;
        git_sync::end_history(hub_dir, tip, &boundary)?;
        stage("stored");
    }
    git_sync::set_ref(
        hub_dir,
        &format!("refs/remotes/{REMOTE}/{}", head.branch),
        tip,
    )?;
    let record = hub_dir.join(".git").join("FETCH_HEAD");
    crate::hub_write::write(
        &record,
        format!(
            "{tip}\t\tbranch '{}' of {}\n",
            head.branch, node.invite.node_id
        ),
    )
    .map_err(|e| format!("write {}: {e}", record.display()))?;
    Ok((head.branch, tip))
}

/// git_sync::fetch for an mrgd-node:// remote.
pub(crate) fn fetch(hub_dir: &Path, remote: &str, branch: &str) -> Result<Option<Oid>, HubError> {
    let node = joined(hub_dir)?;
    let have = ref_oid(hub_dir, &format!("refs/remotes/{remote}/{branch}"));
    receive(&node, hub_dir, "", branch, have).map(|(_, tip)| Some(tip))
}

// push:start
//   purpose: git_sync::push for an mrgd-node:// remote: send the commits the
//            node has made to the server's mailbox.
//   input:  hub dir, remote, branch
//   output: Ok once the mailbox holds HEAD
//   sideEffects: network; records refs/remotes/<remote>/sent
// push:end
pub(crate) fn push(hub_dir: &Path, remote: &str, branch: &str) -> Result<(), HubError> {
    let node = joined(hub_dir)?;
    let head = git_sync::head_oid(hub_dir)?;
    let sent_ref = format!("refs/remotes/{remote}/sent");
    let held: Vec<Oid> = [
        ref_oid(hub_dir, &format!("refs/remotes/{remote}/{branch}")),
        ref_oid(hub_dir, &sent_ref),
    ]
    .into_iter()
    .flatten()
    .collect();
    if held.contains(&head) {
        return Ok(());
    }
    let Some(pack) = git_sync::pack_since(hub_dir, branch, &held)? else {
        return Ok(());
    };
    let answer = exchange(
        &node,
        "push",
        "",
        branch,
        Vec::new(),
        pack.tip.to_string(),
        &pack.data,
        hub_dir,
        &mut std::io::sink(),
    )?;
    if answer.tip != pack.tip.to_string() {
        return Err("hub peer: the mailbox did not take the commit".into());
    }
    Ok(git_sync::set_ref(hub_dir, &sent_ref, pack.tip)?)
}

// unsent:start
//   purpose: Whether the hub holds changes the fleet node has not received:
//            files not yet committed, or commits neither side of the node has.
//   input:  hub dir
//   output: bool (false for a hub that never joined)
//   sideEffects: none
// unsent:end
pub fn unsent(hub_dir: &Path) -> Result<bool, String> {
    let repo = git_sync::open(hub_dir)?;
    if repo.find_remote(REMOTE).is_err() {
        return Ok(false);
    }
    let dirty = repo
        .statuses(Some(git2::StatusOptions::new().include_untracked(true)))
        .map_err(|e| format!("git status: {}", e.message()))?
        .iter()
        .next()
        .is_some();
    if dirty {
        return Ok(true);
    }
    let head = git_sync::head_oid(hub_dir)?;
    let branch = git_sync::head_branch(hub_dir)?;
    // A commit the hub side refused has reached the mailbox, not the hub.
    if let Some(Verdict { head: tip, ok, .. }) = verdict(hub_dir) {
        if !ok {
            let tip = parse_oid(&tip)?;
            if tip == head || repo.graph_descendant_of(head, tip).unwrap_or(false) {
                return Ok(true);
            }
        }
    }
    for name in [branch.as_str(), "sent"] {
        if let Some(held) = ref_oid(hub_dir, &format!("refs/remotes/{REMOTE}/{name}")) {
            if held == head || repo.graph_descendant_of(held, head).unwrap_or(false) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

// drop_placeholder:start
//   purpose: A hub opened before it joined holds only what opening it made (the
//            first project card, the seed commit of an early sync). Remove it,
//            so it neither blocks the join nor travels to the fleet hub.
//   input:  hub directory
//   output: Ok; anything a person wrote is left in place
//   sideEffects: may delete the placeholder card, .gitignore and .git
// drop_placeholder:end
fn drop_placeholder(hub_dir: &Path) -> Result<(), String> {
    let card = hub_dir.join("projects").join("home.md");
    let mut own = Vec::new();
    for dir in [hub_dir.to_path_buf(), hub_dir.join("projects")] {
        let Ok(entries) = crate::hub_write::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if !matches!(
                entry.file_name().to_str(),
                Some(".git" | ".mxstate" | "projects")
            ) {
                own.push(path);
            }
        }
    }
    let placeholder = |path: &PathBuf| {
        let text = crate::hub_write::read_to_string(path).unwrap_or_default();
        (path == &card && text == "# Home\n")
            || (path == &hub_dir.join(".gitignore") && text == ".mxstate/\n")
    };
    let remote = git_sync::open(hub_dir)
        .is_ok_and(|repo| repo.remotes().is_ok_and(|names| !names.is_empty()));
    if remote || !own.iter().all(placeholder) {
        return Ok(());
    }
    for path in &own {
        crate::hub_write::remove_file(path).map_err(|e| format!("{}: {e}", path.display()))?;
    }
    let git = hub_dir.join(".git");
    if git.exists() && !git.join(STATE_DIR).join("invite.json").exists() {
        crate::hub_write::remove_dir_all(&git).map_err(|e| format!("{}: {e}", git.display()))?;
    }
    Ok(())
}

// join:start
//   purpose: Attach a hub directory to a fleet node by its invite and load the
//            hub: shallow, one commit and its files. Later syncs are ordinary
//            HubSync::sync calls.
//   input:  hub directory without commits, this device's node id, invite JSON
//   output: Ok once the files are checked out
//   sideEffects: network; spends the invite; writes the repository, the invite
//           without its code (inside .git), the remote, the local excludes and
//           the worktree
// join:end
pub fn join(hub_dir: &Path, node_id: &str, invite_json: &str) -> Result<(), HubError> {
    crate::hub_write::check(hub_dir).map_err(|e| HubError::new(kind::READ_ONLY, e.to_string()))?;
    let mut invite =
        hub_invite::parse(invite_json).map_err(|r| HubError::new(kind::RECORD, r.explain()))?;
    drop_placeholder(hub_dir)?;
    node_key(hub_dir, node_id)?;
    if git_sync::head_oid(hub_dir).is_ok() {
        return Err(HubError::new(
            kind::JOINED,
            "join: this hub already has a history of its own",
        ));
    }
    let code = std::mem::take(&mut invite.code);
    let state = hub_dir.join(".git").join(STATE_DIR);
    let stored = serde_json::to_string(&invite).map_err(|e| e.to_string())?;
    crate::hub_write::write(&state.join("invite.json"), stored)
        .map_err(|e| format!("{}: {e}", state.display()))?;
    let node = joined(hub_dir)?;
    let (branch, tip) = receive(&node, hub_dir, &code, "", None)?;
    let info = hub_dir.join(".git").join("info");
    crate::hub_write::create_dir_all(&info).map_err(|e| format!("{}: {e}", info.display()))?;
    crate::hub_write::write(&info.join("exclude"), ".mxstate/\n")
        .map_err(|e| format!("{}: {e}", info.display()))?;
    let repo = git_sync::open(hub_dir)?;
    git_sync::check_names(&repo, tip).map_err(|why| HubError::new(kind::REFUSED, why))?;
    #[cfg(feature = "hub-git")]
    super::space::require_checkout(&repo, None, tip)?;
    super::unpack::checkout_first(&repo, &branch, tip, &|_, _| ())?;
    stage("checked out");
    let url = format!("{NODE_SCHEME}{}", node.invite.node_id);
    Ok(git_sync::add_remote(hub_dir, REMOTE, &url)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    // A request the device signed for one node, shown to another node and on
    // another channel.
    #[test]
    fn a_request_is_good_for_one_node_and_one_channel() {
        let root = test_dir::TestDir::new(format!("hub-peer-admit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let device = signer(&root.join("device"), "phone").unwrap();
        let mut request = Request {
            op: "fetch".into(),
            to: "node-a".into(),
            channel: "first".into(),
            node_id: "phone".into(),
            pubkey: public_key(&device),
            code: String::new(),
            branch: String::new(),
            have: Vec::new(),
            tip: String::new(),
            data_sha256: URL_SAFE_NO_PAD.encode(Sha256::digest([])),
            sig: String::new(),
        };
        request.sig = sign(&device, &serde_json::to_vec(&request).unwrap());
        let node = |name: &str| Served {
            signer: signer(&root.join(name), name).unwrap(),
            state: root.join(name),
            hub: root.clone(),
            mailbox: root.clone(),
            node_id: name.to_string(),
            pending: Mutex::new(HashMap::new()),
            building: Mutex::new(()),
        };
        let other = admit(&node("node-b"), "first", &request, &[]).unwrap_err();
        assert!(other.contains("another node"), "{other}");
        let again = admit(&node("node-a"), "second", &request, &[]).unwrap_err();
        assert!(again.contains("another exchange"), "{again}");
        // Meant for this node and channel: only the unknown device is left.
        let unknown = admit(&node("node-a"), "first", &request, &[]).unwrap_err();
        assert_eq!(unknown, Refusal::UnknownDevice.code());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn ends_of_different_versions_say_which_one_is_older() {
        // The node: a device naming no version, and a newer one.
        assert_eq!(
            understood(0).unwrap_err(),
            "the app is older than the hub: update the app"
        );
        assert_eq!(
            said(&understood(VERSION + 1).unwrap_err()).message,
            "hub peer: refused: the hub is older than the app: update the hub"
        );
        assert!(understood(VERSION).is_ok());
        // The device: a node naming no version, a newer one, and one from before
        // the channel.
        let hub_older = "hub peer: refused: the hub is older than the app: update the hub";
        assert_eq!(node_version(0).unwrap_err().message, hub_older);
        assert_eq!(greeting_said(UNREADABLE).message, hub_older);
        assert_eq!(
            node_version(VERSION + 1).unwrap_err().message,
            "hub peer: refused: the app is older than the hub: update the app"
        );
    }

    // A node on "direct" with its hub and an invite; the lines it would log are
    // kept.
    #[allow(clippy::type_complexity)]
    fn direct_node(
        name: &str,
    ) -> (test_dir::TestDir, Arc<Served>, direct::Listener, String, Arc<Mutex<Vec<String>>>) {
        let root = test_dir::TestDir::new(format!("hub-peer-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let (hub, mailbox, state) = (
            root.join("hub"),
            root.join("mailbox.git"),
            root.join("state"),
        );
        let mut options = git2::RepositoryInitOptions::new();
        let repo = git2::Repository::init_opts(&hub, options.initial_head("main")).unwrap();
        let mut tree = repo.treebuilder(None).unwrap();
        tree.insert("home.md", repo.blob(b"# Fleet home\n").unwrap(), 0o100644)
            .unwrap();
        let tree = repo.find_tree(tree.write().unwrap()).unwrap();
        let who = git2::Signature::now("fleet", "fleet@local").unwrap();
        repo.commit(Some("HEAD"), &who, &who, "fleet", &tree, &[])
            .unwrap();
        git_sync::init_mailbox(&mailbox, &hub).unwrap();
        let served = Arc::new(Served {
            signer: signer(&state, "node1").unwrap(),
            state: state.clone(),
            hub,
            mailbox,
            node_id: "node1".into(),
            pending: Mutex::new(HashMap::new()),
            building: Mutex::new(()),
        });
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let addr = format!("127.0.0.1:{port}");
        let lines = Arc::new(Mutex::new(Vec::new()));
        let (node, kept) = (served.clone(), lines.clone());
        let listener = direct::Listener::open(&addr, move |peer| {
            kept.lock().unwrap().extend(serve_direct(&node, peer));
        })
        .unwrap();
        let invite = hub_invite::issue(&state, "node1", "direct", &addr, "fleet", 600).unwrap();
        (root, served, listener, invite, lines)
    }

    // A device that joins by its code keeps its place through the first load,
    // however many strangers arrive meanwhile.
    #[test]
    fn a_joining_device_does_not_give_way_to_waiting_strangers() {
        let (root, served, listener, invite, _) = direct_node("crowd");
        let packing = served.building.lock().unwrap();
        let (device, text) = (root.join("device"), invite.clone());
        let joining = std::thread::spawn(move || join(&device, "bc-test0008", &text));
        let admitted = || {
            std::fs::read_dir(&served.state).unwrap().flatten().any(|e| {
                std::fs::read_to_string(e.path()).is_ok_and(|t| t.contains("bc-test0008"))
            })
        };
        let started = Instant::now();
        while !admitted() {
            assert!(started.elapsed().as_secs() < 30, "the join never came");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        std::thread::sleep(std::time::Duration::from_millis(300));
        listener.crowd(1000);
        drop(packing);
        joining.join().unwrap().unwrap();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_refusal_is_logged_for_a_known_device_only() {
        let (root, served, _listener, invite, lines) = direct_node("lines");
        let logged = || {
            std::thread::sleep(std::time::Duration::from_millis(300));
            std::mem::take(&mut *lines.lock().unwrap())
        };
        let mut forged: serde_json::Value = serde_json::from_str(&invite).unwrap();
        forged["code"] = "made-up".into();
        join(&root.join("stranger"), "bc-test0009", &forged.to_string()).unwrap_err();
        assert_eq!(logged(), Vec::<String>::new());
        let device = root.join("device");
        join(&device, "bc-test0010", &invite).unwrap();
        assert_eq!(logged(), Vec::<String>::new());
        hub_invite::revoke(&served.state, "node1", "bc-test0010").unwrap();
        super::super::HubSync::new(&device).sync().ok();
        let lines = logged();
        let revoked = format!("device bc-test0010: {}", Refusal::Revoked.code());
        assert!(lines.contains(&revoked), "{lines:?}");
        let _ = std::fs::remove_dir_all(&root);
    }
}
