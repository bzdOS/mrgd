// START_AI_HEADER
// MODULE: crates/runtime/src/hub_invite.rs
// PURPOSE: Who may take the hub of a node: invites with a one-time code, the
//          admitted devices (trust.jsonl) and their revocation, and the node
//          command over them.
// INTENT: An invite names where the node is (carrier table, contract d') and the
//         node's public key, and carries a code that admits one device once. It
//         holds no link key. The device is known by its own key afterwards
//         (contract c). The files keep a hash of the code, never the code, and
//         nothing here prints a code or a key: the invite itself is the only
//         place a code appears.
//          Where contract c/d' is silent: the invite is {v, carriers, node_id,
//          pub, hub, code, expires}, the serving node first in carriers; a
//          device admitted by a code has source "tofu"; a revocation is {at,
//          sig} in the device's row; times are unix seconds. The carrier kind is
//          passed through unchecked: it is the carriers' own vocabulary.
// DEPENDENCIES: mrgd_core::{carriers, node_auth}, sha2, serde
// PUBLIC_API: Invite, Refusal, Device, issue, parse, redeem, admits, revoke,
//          devices, record_listening, command
// END_AI_HEADER

use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use mrgd_core::carriers::CarrierEntry;
use mrgd_core::substrate::node_auth::NodeSigner;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};

const TRUST_FILE: &str = "trust.jsonl";
const INVITES_FILE: &str = "invites.jsonl";
const LOCK_FILE: &str = "trust.lock";
const LISTEN_FILE: &str = "listen.json";
const DEFAULT_TTL_SECS: u64 = 24 * 60 * 60;

// CONTRACT: The invite handed to a device. `code` is the secret of it.
#[derive(Clone, Serialize, Deserialize)]
pub struct Invite {
    pub v: u32,
    /// The serving node first.
    pub carriers: Vec<CarrierEntry>,
    pub node_id: String,
    /// The serving node's public key (base64url).
    #[serde(rename = "pub")]
    pub pub_: String,
    pub hub: String,
    pub code: String,
    /// Unix seconds.
    pub expires: u64,
}

impl std::fmt::Debug for Invite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Invite")
            .field("node_id", &self.node_id)
            .field("hub", &self.hub)
            .field("expires", &self.expires)
            .finish_non_exhaustive()
    }
}

// CONTRACT: Why a device or an invite is turned away. Display is the short name
// that goes over the wire; `explain` is the text for a person.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    Malformed,
    Expired,
    Used,
    UnknownCode,
    UnknownDevice,
    Revoked,
    KeyConflict,
    /// The two ends speak different versions of the exchange.
    AppOlder,
    HubOlder,
    /// The node's own files cannot be read or written; the detail stays on it.
    Storage(String),
}

impl Refusal {
    const WIRE: [Refusal; 9] = [
        Refusal::Malformed,
        Refusal::Expired,
        Refusal::Used,
        Refusal::UnknownCode,
        Refusal::UnknownDevice,
        Refusal::Revoked,
        Refusal::KeyConflict,
        Refusal::AppOlder,
        Refusal::HubOlder,
    ];

    pub fn code(&self) -> &'static str {
        match self {
            Refusal::Malformed => "malformed",
            Refusal::Expired => "expired",
            Refusal::Used => "used",
            Refusal::UnknownCode => "unknown_code",
            Refusal::UnknownDevice => "unknown_device",
            Refusal::Revoked => "revoked",
            Refusal::KeyConflict => "key_conflict",
            Refusal::AppOlder => "app_older",
            Refusal::HubOlder => "hub_older",
            Refusal::Storage(_) => "storage",
        }
    }

    /// The refusal a node named over the wire.
    pub fn from_code(code: &str) -> Option<Refusal> {
        if code == "storage" {
            return Some(Refusal::Storage(String::new()));
        }
        Self::WIRE.into_iter().find(|r| r.code() == code)
    }

    pub fn explain(&self) -> &'static str {
        match self {
            Refusal::Malformed => "the invite or the request is malformed",
            Refusal::Expired => "the invite has expired",
            Refusal::Used => "the invite was already used",
            Refusal::UnknownCode => "the invite was not issued by this node",
            Refusal::UnknownDevice => "this device was not admitted to the node",
            Refusal::Revoked => "this device was revoked",
            Refusal::KeyConflict => "the device id and the key do not match the admitted ones",
            Refusal::AppOlder => "the app is older than the hub: update the app",
            Refusal::HubOlder => "the hub is older than the app: update the hub",
            Refusal::Storage(_) => "the node cannot read or write its trust files",
        }
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for Refusal {}

// CONTRACT: One row of trust.jsonl (contract c).
#[derive(Clone, Serialize, Deserialize)]
pub struct Device {
    pub node_id: String,
    pub ed25519_pub: String,
    /// Unix seconds.
    pub first_seen: u64,
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked: Option<Revocation>,
}

// CONTRACT: The signed record of a revocation: the node's signature over
// "revoke\n<node_id>\n<ed25519_pub>\n<at>".
#[derive(Clone, Serialize, Deserialize)]
pub struct Revocation {
    pub at: u64,
    pub sig: String,
}

#[derive(Serialize, Deserialize)]
struct Issued {
    code_sha256: String,
    expires: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    used_by: Option<String>,
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn valid_node_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
}

fn valid_key(key: &str) -> bool {
    URL_SAFE_NO_PAD.decode(key).is_ok_and(|k| k.len() == 32)
}

fn hash(code: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(code.as_bytes()))
}

fn storage(path: &Path, e: impl std::fmt::Display) -> Refusal {
    mrgd_core::wall_eprintln!("[mrgd] hub invite: {}: {e}", path.display());
    Refusal::Storage(format!("{}: {e}", path.display()))
}

fn private(options: &mut std::fs::OpenOptions) -> &mut std::fs::OpenOptions {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
}

// CONTRACT: Exclusive hold of the node's trust files, across threads and
// processes, until the returned file is dropped.
fn lock(state: &Path) -> Result<std::fs::File, Refusal> {
    std::fs::create_dir_all(state).map_err(|e| storage(state, e))?;
    let path = state.join(LOCK_FILE);
    let file = private(std::fs::OpenOptions::new().create(true).append(true))
        .open(&path)
        .map_err(|e| storage(&path, e))?;
    file.lock().map_err(|e| storage(&path, e))?;
    Ok(file)
}

// CONTRACT: The rows of a file; none when it does not exist. A line that does
// not parse fails the read: it could be a revocation.
fn rows<T: DeserializeOwned>(state: &Path, name: &str) -> Result<Vec<T>, Refusal> {
    let path = state.join(name);
    let text = match crate::hub_write::read_to_string(&path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(storage(&path, e)),
    };
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).map_err(|_| storage(&path, "unreadable row")))
        .collect()
}

// CONTRACT: Replace a file with these rows, mode 0600, atomically. The caller
// holds the lock.
fn save<T: Serialize>(state: &Path, name: &str, rows: &[T]) -> Result<(), Refusal> {
    let path = state.join(name);
    let next = state.join(format!("{name}.tmp"));
    let write = || -> std::io::Result<()> {
        let _ = std::fs::remove_file(&next);
        let mut file =
            private(std::fs::OpenOptions::new().create_new(true).write(true)).open(&next)?;
        for row in rows {
            serde_json::to_writer(&mut file, row)?;
            file.write_all(b"\n")?;
        }
        file.sync_all()?;
        std::fs::rename(&next, &path)
    };
    write().map_err(|e| storage(&path, e))
}

// What the serving side of this node listens on.
#[derive(Serialize, Deserialize)]
struct Listening {
    kind: String,
    addr: String,
}

// record_listening:start
//   purpose: Note the carrier the node serves the hub on, so that invites name
//            it without being told.
//   input:  node key dir, carrier kind and address
//   output: Ok
//   sideEffects: writes the record
// record_listening:end
pub fn record_listening(state: &Path, kind: &str, addr: &str) -> Result<(), Refusal> {
    let _held = lock(state)?;
    let row = Listening {
        kind: kind.to_string(),
        addr: addr.to_string(),
    };
    save(state, LISTEN_FILE, &[row])
}

// issue:start
//   purpose: Write out an invite of this node for one device.
//   input:  node key dir and id, carrier kind and address, hub name, lifetime
//   output: invite JSON (the only place the code appears)
//   sideEffects: may create the node key; records the hash of the code
// issue:end
pub fn issue(
    state: &Path,
    server_id: &str,
    kind: &str,
    addr: &str,
    hub: &str,
    ttl_secs: u64,
) -> Result<String, String> {
    if !valid_node_id(server_id) || addr.is_empty() || hub.is_empty() {
        return Err(Refusal::Malformed.explain().into());
    }
    let explained = |r: Refusal| r.explain().to_string();
    let _held = lock(state).map_err(explained)?;
    let signer = NodeSigner::load_or_generate(state, server_id.to_string())?;
    let pub_ = URL_SAFE_NO_PAD.encode(signer.verifying_key_bytes());
    let code = URL_SAFE_NO_PAD.encode(rand::random::<[u8; 16]>());
    let expires = now().saturating_add(ttl_secs);
    let mut issued: Vec<Issued> = rows(state, INVITES_FILE).map_err(explained)?;
    // An expired code admits nobody; its row only tells "expired" from
    // "unknown", for a week.
    issued.retain(|i| i.expires.saturating_add(7 * DEFAULT_TTL_SECS) > now());
    issued.push(Issued {
        code_sha256: hash(&code),
        expires,
        used_by: None,
    });
    save(state, INVITES_FILE, &issued).map_err(explained)?;
    let invite = Invite {
        v: 1,
        carriers: vec![CarrierEntry {
            kind: kind.to_string(),
            addr: addr.to_string(),
            node_id: server_id.to_string(),
            pubkey: pub_.clone(),
        }],
        node_id: server_id.to_string(),
        pub_,
        hub: hub.to_string(),
        code,
        expires,
    };
    serde_json::to_string(&invite).map_err(|e| e.to_string())
}

// parse:start
//   purpose: Read an invite on the receiving device.
//   input:  invite text
//   output: the invite, or Malformed / Expired
//   sideEffects: none
// parse:end
pub fn parse(text: &str) -> Result<Invite, Refusal> {
    let invite: Invite = serde_json::from_str(text.trim()).map_err(|_| Refusal::Malformed)?;
    if invite.v != 1
        || invite.carriers.is_empty()
        || !valid_node_id(&invite.node_id)
        || !valid_key(&invite.pub_)
        || invite.code.is_empty()
    {
        return Err(Refusal::Malformed);
    }
    if invite.expires < now() {
        return Err(Refusal::Expired);
    }
    Ok(invite)
}

// CONTRACT: What the trust rows say about a device id with a key: admitted,
// revoked (the key stays refused), taken (the id or the key stands for something
// else) or unknown.
fn standing(devices: &[Device], node_id: &str, pubkey: &str) -> Result<(), Refusal> {
    if devices
        .iter()
        .any(|d| d.ed25519_pub == pubkey && d.revoked.is_some())
    {
        return Err(Refusal::Revoked);
    }
    if devices
        .iter()
        .any(|d| d.node_id == node_id && d.ed25519_pub == pubkey)
    {
        return Ok(());
    }
    if devices
        .iter()
        .any(|d| d.node_id == node_id || d.ed25519_pub == pubkey)
    {
        mrgd_core::wall_eprintln!("[mrgd] hub invite: key conflict for device {node_id}");
        return Err(Refusal::KeyConflict);
    }
    Err(Refusal::UnknownDevice)
}

// admits:start
//   purpose: Whether the holder of this key may be served. The caller has
//            already checked that the request is signed with the key.
//   input:  node key dir, device id, device public key
//   output: Ok, or UnknownDevice / Revoked / KeyConflict
//   sideEffects: logs a key conflict
// admits:end
pub fn admits(state: &Path, node_id: &str, pubkey: &str) -> Result<(), Refusal> {
    if !valid_node_id(node_id) || !valid_key(pubkey) {
        return Err(Refusal::Malformed);
    }
    standing(&rows(state, TRUST_FILE)?, node_id, pubkey)
}

// redeem:start
//   purpose: Spend a code and admit the device that presents it. The caller has
//            already checked that the request is signed with the key.
//   input:  node key dir, code, device id, device public key
//   output: Ok once the device is admitted, or why not
//   sideEffects: marks the code used, adds the trust row
// redeem:end
pub fn redeem(state: &Path, code: &str, node_id: &str, pubkey: &str) -> Result<(), Refusal> {
    if !valid_node_id(node_id) || !valid_key(pubkey) {
        return Err(Refusal::Malformed);
    }
    let _held = lock(state)?;
    let mut issued: Vec<Issued> = rows(state, INVITES_FILE)?;
    let wanted = hash(code);
    let invite = issued
        .iter_mut()
        .find(|i| i.code_sha256 == wanted)
        .ok_or(Refusal::UnknownCode)?;
    if invite.used_by.is_some() {
        return Err(Refusal::Used);
    }
    if invite.expires < now() {
        return Err(Refusal::Expired);
    }
    let mut devices: Vec<Device> = rows(state, TRUST_FILE)?;
    let new = match standing(&devices, node_id, pubkey) {
        Ok(()) => false,
        Err(Refusal::UnknownDevice) => true,
        Err(refusal) => return Err(refusal),
    };
    invite.used_by = Some(node_id.to_string());
    // The code is spent first: a crash in between costs an invite, not a
    // second admission.
    save(state, INVITES_FILE, &issued)?;
    if new {
        devices.push(Device {
            node_id: node_id.to_string(),
            ed25519_pub: pubkey.to_string(),
            first_seen: now(),
            source: "tofu".into(),
            revoked: None,
        });
        save(state, TRUST_FILE, &devices)?;
    }
    Ok(())
}

// revoke:start
//   purpose: Take a device's admission away; its key stays refused.
//   input:  node key dir and id, device id
//   output: Ok, or UnknownDevice
//   sideEffects: writes the signed revocation into the device's row
// revoke:end
pub fn revoke(state: &Path, server_id: &str, node_id: &str) -> Result<(), Refusal> {
    let _held = lock(state)?;
    let signer =
        NodeSigner::load_or_generate(state, server_id.to_string()).map_err(Refusal::Storage)?;
    let mut devices: Vec<Device> = rows(state, TRUST_FILE)?;
    let at = now();
    let mut found = false;
    for device in devices.iter_mut().filter(|d| d.node_id == node_id) {
        found = true;
        if device.revoked.is_none() {
            let record = format!("revoke\n{node_id}\n{}\n{at}", device.ed25519_pub);
            device.revoked = Some(Revocation {
                at,
                sig: URL_SAFE_NO_PAD.encode(signer.sign(record.as_bytes())),
            });
        }
    }
    if !found {
        return Err(Refusal::UnknownDevice);
    }
    save(state, TRUST_FILE, &devices)
}

/// Every device ever admitted, revoked ones included.
pub fn devices(state: &Path) -> Result<Vec<Device>, Refusal> {
    rows(state, TRUST_FILE)
}

const USAGE: &str = "usage:
  hub-invite issue   --state DIR --node ID --hub NAME [--kind KIND --addr ADDR] [--ttl SECS]
                     (without --kind/--addr: what hub-serve listens on)
  hub-invite devices --state DIR
  hub-invite revoke  --state DIR --node ID --device ID";

// command:start
//   purpose: The node command over the functions above.
//   input:  "verb --name value ..." arguments
//   output: the text to print, or one error line
//   sideEffects: per verb
// command:end
pub fn command(args: &[String]) -> Result<String, String> {
    let mut args = args.iter();
    let verb = args.next().ok_or(USAGE)?;
    let mut flags = HashMap::new();
    while let Some(name) = args.next() {
        let name = name.strip_prefix("--").ok_or(USAGE)?;
        flags.insert(name, args.next().ok_or(USAGE)?.as_str());
    }
    let flag = |name: &str| {
        flags
            .get(name)
            .copied()
            .ok_or_else(|| format!("--{name} is required\n{USAGE}"))
    };
    let state = Path::new(flag("state")?);
    match verb.as_str() {
        "issue" => {
            let ttl = match flags.get("ttl") {
                Some(value) => value.parse().map_err(|_| "--ttl: not a number")?,
                None => DEFAULT_TTL_SECS,
            };
            let served = rows::<Listening>(state, LISTEN_FILE)
                .map_err(|r| r.explain())?
                .pop();
            let carrier = |name: &str, recorded: Option<&String>| {
                flags
                    .get(name)
                    .map(|value| value.to_string())
                    .or_else(|| recorded.cloned())
                    .ok_or_else(|| {
                        format!("the node has not served its hub yet: give --{name}\n{USAGE}")
                    })
            };
            let kind = carrier("kind", served.as_ref().map(|s| &s.kind))?;
            let addr = carrier("addr", served.as_ref().map(|s| &s.addr))?;
            issue(state, flag("node")?, &kind, &addr, flag("hub")?, ttl)
        }
        "devices" => {
            let lines: Vec<String> = devices(state)
                .map_err(|r| r.explain())?
                .iter()
                .map(|d| {
                    let revoked = d
                        .revoked
                        .as_ref()
                        .map(|r| format!(" revoked={}", r.at))
                        .unwrap_or_default();
                    format!(
                        "{} first_seen={} source={}{revoked}",
                        d.node_id, d.first_seen, d.source
                    )
                })
                .collect();
            Ok(lines.join("\n"))
        }
        "revoke" => {
            let device = flag("device")?;
            revoke(state, flag("node")?, device).map_err(|r| r.explain())?;
            Ok(format!("revoked {device}"))
        }
        _ => Err(USAGE.to_string()),
    }
}
