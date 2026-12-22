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
//         one-time code. Addresses come from the invite's carrier table
//         (contract d'); a pre-shared obfs key, when the run has one, is handed
//         over separately and only changes the link the same address is dialled
//         on.
// DEPENDENCIES: zenoh, mrgd_core::{carriers, zenoh_session, node_auth},
//          crate::{git_sync, hub_invite, hub_sync::channel}, sha2
// PUBLIC_API: serve, serve_command, Server, join, fetch and push (through
//          git_sync for mrgd-node:// remotes), progress, traffic, unsent,
//          verdict
// END_AI_HEADER

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use git2::Oid;
use mrgd_core::carriers::{self, CarrierEntry};
use mrgd_core::substrate::node_auth::NodeSigner;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::channel::{self, Channel, Hello};
use crate::git_sync::{self, NODE_SCHEME};
use crate::hub_invite::{self, Invite, Refusal};

/// Name of the git remote a joined hub syncs with.
pub const REMOTE: &str = "fleet";
const STATE_DIR: &str = "mrgd-peer";
const CHUNK: usize = 1 << 20;
const MAX_PUSH: usize = 64 << 20;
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
    std::fs::create_dir_all(state).map_err(|e| format!("{}: {e}", state.display()))?;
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
    std::fs::write(state.join("node_id"), node_id)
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
}

/// A running hub server; dropping it closes the links.
pub struct Server {
    runtime: Option<tokio::runtime::Runtime>,
    session: zenoh::Session,
}

impl Drop for Server {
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
    });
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
        Ok(Server {
            runtime: Some(runtime),
            session,
        })
    })
}

const SERVE_USAGE: &str = "usage:
  hub-serve --state DIR --node ID --hub REPO --mailbox DIR --addr HOST:PORT [--kind stub]";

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
    let work = tokio::task::spawn_blocking(move || respond(&served, &message));
    let outcome = work
        .await
        .unwrap_or_else(|e| Err(format!("request failed: {e}")));
    let key = query.key_expr().clone();
    match outcome {
        Ok(messages) => {
            for message in messages {
                if query.reply(key.clone(), message).await.is_err() {
                    return;
                }
            }
        }
        Err(reason) => {
            mrgd_core::wall_eprintln!("[mrgd] hub peer: refused: {reason}");
            let _ = query.reply_err(reason).await;
        }
    }
}

// greet:start
//   purpose: Open a channel and keep it for the one request that follows.
//   input:  server, the device's handshake message
//   output: the reply: channel name, handshake message, sealed proof
//   sideEffects: remembers the channel; the oldest waiting one gives way
// greet:end
fn greet(served: &Served, message: &[u8]) -> Result<Vec<u8>, String> {
    let (channel, mut answer, proof) = channel::accept(message, &served.signer)?;
    let session = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 16]>());
    let envelope = Envelope {
        session: session.clone(),
        handshake: answer.len(),
        ..Envelope::default()
    };
    answer.extend_from_slice(&proof);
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
    Ok(frame(&envelope, &answer))
}

// respond:start
//   purpose: Answer one message: a handshake, or the sealed request of a channel
//            opened before. Whatever a request earns, a refusal too, goes back
//            sealed.
//   input:  server, message
//   output: the reply messages, or an error when there is no channel to seal it
//   sideEffects: as greet and handle; a channel is used once
// respond:end
fn respond(served: &Served, message: &[u8]) -> Result<Vec<Vec<u8>>, String> {
    let (envelope, body): (Envelope, &[u8]) = unframe(message)?;
    if envelope.step == "hello" {
        return Ok(vec![greet(served, body)?]);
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
    match handle(served, channel.binding(), &request) {
        Ok((mut head, data)) => {
            head.kind = "head".into();
            head.total = data.len() as u64;
            let mut messages = vec![channel.seal(&frame(&head, &[]))?];
            for (seq, chunk) in data.chunks(CHUNK).enumerate() {
                let part = Reply {
                    kind: "data".into(),
                    seq: seq as u64,
                    ..Reply::default()
                };
                messages.push(channel.seal(&frame(&part, chunk))?);
            }
            let end = Reply {
                kind: "end".into(),
                ..Reply::default()
            };
            messages.push(channel.seal(&frame(&end, &[]))?);
            Ok(messages)
        }
        Err(reason) => {
            mrgd_core::wall_eprintln!("[mrgd] hub peer: refused: {reason}");
            let refused = Reply {
                kind: "refused".into(),
                reason,
                ..Reply::default()
            };
            Ok(vec![channel.seal(&frame(&refused, &[]))?])
        }
    }
}

// admit:start
//   purpose: Decide whether a request comes from an admitted device and is meant
//            for this node, on this channel.
//   input:  server, the channel's binding, request, payload
//   output: the device's node id, or why not (a short code for invite refusals)
//   sideEffects: a join spends the invite's code
// admit:end
fn admit(served: &Served, binding: &str, request: &Request, data: &[u8]) -> Result<String, String> {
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
    if request.data_sha256 != URL_SAFE_NO_PAD.encode(Sha256::digest(data)) {
        return refused("payload does not match the signature");
    }
    let node = request.node_id.as_str();
    if !valid_node_id(node) {
        return refused(Refusal::Malformed.code());
    }
    // A join repeated after a cut link is already admitted and spends nothing.
    match hub_invite::admits(&served.state, node, &request.pubkey) {
        Ok(()) => {}
        Err(_) if !request.code.is_empty() => {
            hub_invite::redeem(&served.state, &request.code, node, &request.pubkey)
                .map_err(|r| r.to_string())?;
        }
        Err(refusal) => return refused(refusal.code()),
    }
    Ok(node.to_string())
}

fn parse_oid(text: &str) -> Result<Oid, String> {
    Oid::from_str(text).map_err(|_| "bad object id".to_string())
}

// handle:start
//   purpose: Serve one admitted request.
//   input:  server, the channel's binding, the opened request
//   output: (reply head, pack bytes)
//   sideEffects: "push" writes into the mailbox; "fetch" only reads
// handle:end
fn handle(served: &Served, binding: &str, message: &[u8]) -> Result<(Reply, Vec<u8>), String> {
    let (request, data): (Request, &[u8]) = unframe(message)?;
    let node = admit(served, binding, &request, data)?;
    let mut head = Reply::default();
    let mut out = Vec::new();
    match request.op.as_str() {
        "fetch" => {
            let have = request
                .have
                .iter()
                .map(|id| parse_oid(id))
                .collect::<Result<Vec<_>, _>>()?;
            stage("pack requested");
            let pack = git_sync::pack_since(&served.hub, &request.branch, &have)?;
            stage("pack built");
            match pack {
                Some(pack) => {
                    head.branch = pack.branch;
                    head.tip = pack.tip.to_string();
                    head.boundary = pack.boundary.iter().map(Oid::to_string).collect();
                    out = pack.data;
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
        std::fs::read_to_string(state.join(name))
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
    serde_json::from_slice(&std::fs::read(file).ok()?).ok()
}

// The answer as the node last gave it; none clears the stored one.
fn keep_verdict(hub_dir: &Path, verdict: Option<&Verdict>) -> Result<(), String> {
    let file = hub_dir.join(".git").join(STATE_DIR).join("verdict.json");
    let written = match verdict {
        Some(verdict) => serde_json::to_vec(verdict)
            .map_err(std::io::Error::from)
            .and_then(|bytes| std::fs::write(&file, bytes)),
        None => match std::fs::remove_file(&file) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            other => other,
        },
    };
    written.map_err(|e| format!("{}: {e}", file.display()))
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
) -> Result<Option<(Channel, String)>, String> {
    let (hello, message) = Hello::new()?;
    let envelope = Envelope {
        step: "hello".into(),
        ..Envelope::default()
    };
    // The queryable's declaration reaches a fresh link a moment after the link
    // itself: ask again while nobody answers at all.
    let message = frame(&envelope, &message);
    for _ in 0..20 {
        *sent += message.len() as u64;
        let replies = session
            .get(key)
            .payload(message.clone())
            .timeout(QUERY_TIMEOUT)
            .await
            .map_err(|e| format!("hub peer: query: {e}"))?;
        if let Ok(reply) = replies.recv_async().await {
            let sample = reply.result().map_err(refusal)?;
            let bytes = sample.payload().to_bytes();
            *received += bytes.len() as u64;
            let (envelope, body): (Envelope, &[u8]) = unframe(&bytes)?;
            let (answer, proof) = body
                .split_at_checked(envelope.handshake)
                .ok_or("hub peer: malformed message")?;
            let channel = hello.finish(answer, proof, node_pub)?;
            return Ok(Some((channel, envelope.session)));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Ok(None)
}

fn said(why: &str) -> String {
    let text = Refusal::from_code(why);
    let text = text.as_ref().map(Refusal::explain);
    format!("hub peer: refused: {}", text.unwrap_or(why))
}

fn refusal(error: &zenoh::query::ReplyError) -> String {
    said(&String::from_utf8_lossy(&error.payload().to_bytes()))
}

// exchange:start
//   purpose: Open a channel, send one signed request on it and collect the
//            answer.
//   input:  joined node, operation, join code or "", branch, commits held, tip
//           and pack to send, hub dir whose progress to report
//   output: (reply head, pack)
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
) -> Result<(Reply, Vec<u8>), String> {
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
    let answer = off_runtime(|| -> Result<(Reply, Vec<u8>), String> {
        let (runtime, session) = session(&node.invite.carriers, &node.node_id)?;
        let result = runtime.block_on(async {
            let greeted = greeting(&session, &key, &node.invite.pub_, &mut sent, &mut received);
            let Some((mut channel, name)) = greeted.await? else {
                return Err(format!(
                    "hub peer: node {} does not answer",
                    node.invite.node_id
                ));
            };
            request.channel = channel.binding().to_string();
            let bytes = serde_json::to_vec(&request).map_err(|e| e.to_string())?;
            request.sig = sign(&node.signer, &bytes);
            let envelope = Envelope {
                step: "request".into(),
                session: name,
                ..Envelope::default()
            };
            let message = frame(&envelope, &channel.seal(&frame(&request, data))?);
            sent += message.len() as u64;
            let replies = session
                .get(&key)
                .payload(message)
                .consolidation(zenoh::query::ConsolidationMode::None)
                .timeout(QUERY_TIMEOUT)
                .await
                .map_err(|e| format!("hub peer: query: {e}"))?;
            let mut head: Option<Reply> = None;
            let mut pack = Vec::new();
            let mut next = 0;
            while let Ok(reply) = replies.recv_async().await {
                let sample = reply.result().map_err(refusal)?;
                let bytes = sample.payload().to_bytes();
                received += bytes.len() as u64;
                let opened = channel.open(&bytes)?;
                let (part, chunk): (Reply, &[u8]) = unframe(&opened)?;
                match part.kind.as_str() {
                    "head" => head = Some(part),
                    "data" if part.seq == next => {
                        next += 1;
                        pack.extend_from_slice(chunk);
                        if let Some(head) = &head {
                            PROGRESS
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .insert(hub_dir.to_path_buf(), (pack.len() as u64, head.total));
                        }
                    }
                    "end" => {
                        let head = head.ok_or("hub peer: reply without a head")?;
                        if pack.len() as u64 != head.total {
                            return Err("hub peer: the transfer was cut short".to_string());
                        }
                        keep_verdict(hub_dir, head.verdict.as_ref())?;
                        return Ok((head, pack));
                    }
                    "refused" => return Err(said(&part.reason)),
                    _ => return Err("hub peer: replies out of order".to_string()),
                }
            }
            Err("hub peer: the transfer was cut short".to_string())
        });
        let _ = runtime.block_on(async { session.close().await });
        result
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
) -> Result<(String, Oid), String> {
    let have: Vec<String> = have.iter().map(Oid::to_string).collect();
    let (head, pack) = exchange(
        node,
        "fetch",
        code,
        branch,
        have,
        String::new(),
        &[],
        hub_dir,
    )?;
    let tip = parse_oid(&head.tip)?;
    stage("received");
    if !pack.is_empty() {
        let boundary = head
            .boundary
            .iter()
            .map(|id| parse_oid(id))
            .collect::<Result<Vec<_>, _>>()?;
        git_sync::store_pack(hub_dir, &pack, tip, &boundary)?;
        stage("stored");
    }
    git_sync::set_ref(
        hub_dir,
        &format!("refs/remotes/{REMOTE}/{}", head.branch),
        tip,
    )?;
    let record = hub_dir.join(".git").join("FETCH_HEAD");
    std::fs::write(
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
pub(crate) fn fetch(hub_dir: &Path, remote: &str, branch: &str) -> Result<Option<Oid>, String> {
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
pub(crate) fn push(hub_dir: &Path, remote: &str, branch: &str) -> Result<(), String> {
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
    let (answer, _) = exchange(
        &node,
        "push",
        "",
        branch,
        Vec::new(),
        pack.tip.to_string(),
        &pack.data,
        hub_dir,
    )?;
    if answer.tip != pack.tip.to_string() {
        return Err("hub peer: the mailbox did not take the commit".into());
    }
    git_sync::set_ref(hub_dir, &sent_ref, pack.tip)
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
        let Ok(entries) = std::fs::read_dir(&dir) else {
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
        let text = std::fs::read_to_string(path).unwrap_or_default();
        (path == &card && text == "# Home\n")
            || (path == &hub_dir.join(".gitignore") && text == ".mxstate/\n")
    };
    let remote = git_sync::open(hub_dir)
        .is_ok_and(|repo| repo.remotes().is_ok_and(|names| !names.is_empty()));
    if remote || !own.iter().all(placeholder) {
        return Ok(());
    }
    for path in &own {
        std::fs::remove_file(path).map_err(|e| format!("{}: {e}", path.display()))?;
    }
    let git = hub_dir.join(".git");
    if git.exists() && !git.join(STATE_DIR).join("invite.json").exists() {
        std::fs::remove_dir_all(&git).map_err(|e| format!("{}: {e}", git.display()))?;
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
pub fn join(hub_dir: &Path, node_id: &str, invite_json: &str) -> Result<(), String> {
    let mut invite = hub_invite::parse(invite_json).map_err(|r| r.explain().to_string())?;
    drop_placeholder(hub_dir)?;
    node_key(hub_dir, node_id)?;
    if git_sync::head_oid(hub_dir).is_ok() {
        return Err("join: this hub already has a history of its own".into());
    }
    let code = std::mem::take(&mut invite.code);
    let state = hub_dir.join(".git").join(STATE_DIR);
    let stored = serde_json::to_string(&invite).map_err(|e| e.to_string())?;
    std::fs::write(state.join("invite.json"), stored)
        .map_err(|e| format!("{}: {e}", state.display()))?;
    let node = joined(hub_dir)?;
    let (branch, tip) = receive(&node, hub_dir, &code, "", None)?;
    let info = hub_dir.join(".git").join("info");
    std::fs::create_dir_all(&info).map_err(|e| format!("{}: {e}", info.display()))?;
    std::fs::write(info.join("exclude"), ".mxstate/\n")
        .map_err(|e| format!("{}: {e}", info.display()))?;
    git_sync::checkout_first(hub_dir, &branch, tip)?;
    stage("checked out");
    let url = format!("{NODE_SCHEME}{}", node.invite.node_id);
    git_sync::add_remote(hub_dir, REMOTE, &url)
}

#[cfg(test)]
mod tests {
    use super::*;

    // A request the device signed for one node, shown to another node and on
    // another channel.
    #[test]
    fn a_request_is_good_for_one_node_and_one_channel() {
        let root = std::env::temp_dir().join(format!("hub-peer-admit-{}", std::process::id()));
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
}
