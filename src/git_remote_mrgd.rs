// START_AI_HEADER
// MODULE: src/git_remote_mrgd.rs
// PURPOSE: git remote helper «mrgd://» — list+fetch. Communicates with peers
//          through a Matrix transport room on a loopback homeserver. Supports two
//          modes: SERVE (refs announcer + FETCH-REQ responder) and FETCH (git-remote
//          helper stdin/stdout protocol). Object transfer is a git bundle over mxc media.
// DEPENDENCIES: tokio, serde, serde_json, reqwest, base64, std::process::{Command,Stdio}, std::fs
// PUBLIC_API: run() (git-remote mode of matrix-hs)
// END_AI_HEADER

use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::time::{Duration, SystemTime};

// ── Transport-room message types ──────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomMessage {
    pub seq: u64,
    #[serde(rename = "type")]
    pub msg_type: MessageType,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<MessagePayload>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MessageType {
    RefsDeclare,
    FetchReq,
    PackOffer,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MessagePayload {
    #[serde(default)]
    pub refs: Vec<String>,
    #[serde(default)]
    pub have: Vec<String>,
    #[serde(default)]
    pub mxc: Option<String>,
    #[serde(default)]
    pub self_node: Option<String>,
}

/// Configuration derived from env vars.
struct Config {
    mat_base: String,
    token: Option<String>,
    room_name: String,
    user: String,
    self_node: String,
    serve_mode: bool,
    repo_dir: Option<PathBuf>,
}

fn load_config() -> Result<Config, String> {
    let mat_base = std::env::var("MRGD_GIT_HS")
        .or_else(|_| std::env::var("MRGD_MAT_BASE"))
        .unwrap_or_else(|_| "http://127.0.0.1:8448".into());
    let token = std::env::var("MRGD_GIT_TOKEN").ok();
    let room_name = std::env::var("MRGD_GIT_ROOM").unwrap_or_else(|_| "mrgd-git-transport".into());
    let user = std::env::var("MRGD_GIT_USER").unwrap_or_else(|_| "@git-bot:localhost".into());
    let self_node = std::env::var("MRGD_GIT_SELF").unwrap_or_else(|_| "dev".into());
    let serve_mode = std::env::var("MRGD_GIT_SERVE").ok().is_some_and(|v| !v.is_empty());
    let repo_dir = std::env::var("MRGD_GIT_REPO_DIR")
        .ok()
        .map(PathBuf::from);
    Ok(Config {
        mat_base, token, room_name, user, self_node, serve_mode, repo_dir,
    })
}

// ── Matrix client ─────────────────────────────────────────────────────────────

async fn mat_req<T: serde::de::DeserializeOwned + std::fmt::Debug>(
    method: &str, path: &str, body: Option<&serde_json::Value>,
) -> Result<T, String> {
    let url = format!("{}{}", config_ref().mat_base, path);
    let client = reqwest::Client::new();
    let mut builder = match method {
        "POST" => client.post(&url),
        "GET" => client.get(&url),
        "PUT" => client.put(&url),
        _ => return Err(format!("unsupported HTTP method: {}", method)),
    };
    if let Some(token) = &config_ref().token {
        builder = builder.bearer_auth(token);
    }
    if let Some(b) = body {
        builder = builder.json(b);
    }
    let resp = builder.send().await.map_err(|e| format!("{method} {url}: {e}"))?;
    if !resp.status().is_success() {
        let s = resp.status();
        let t = resp.text().await.unwrap_or_default();
        return Err(format!("{method} {url}: {s} {t}"));
    }
    resp.json::<T>().await.map_err(|e| format!("parse JSON: {e}"))
}

// download_mxc:start
//   purpose: Fetch raw bytes of an mxc:// URI through THIS node's homeserver
//            (the server pulls the blob off the mesh when it is held elsewhere).
//   input:  mxc URI "mxc://<server>/<media-id>"
//   output: raw bytes of the stored upload
//   sideEffects: one GET /_matrix/media/v3/download/<server>/<media-id>
// download_mxc:end
async fn download_mxc(mxc: &str) -> Result<Vec<u8>, String> {
    let rest = mxc.strip_prefix("mxc://").ok_or(format!("bad mxc uri: {mxc}"))?;
    let url = format!("{}/_matrix/media/v3/download/{}", config_ref().mat_base, rest);
    let client = reqwest::Client::new();
    let mut builder = client.get(&url);
    if let Some(token) = &config_ref().token {
        builder = builder.bearer_auth(token);
    }
    let resp = builder.send().await.map_err(|e| format!("media download {mxc}: {e}"))?;
    if !resp.status().is_success() {
        let s = resp.status();
        let t = resp.text().await.unwrap_or_default();
        return Err(format!("media download {mxc}: {s} {t}"));
    }
    let bytes = resp.bytes().await.map_err(|e| format!("media body {mxc}: {e}"))?;
    Ok(bytes.to_vec())
}

/// Get current config reference (thread-local style via cell pattern not needed here
/// since config is loaded once at start and all functions are single-threaded).
static mut CONFIG: Option<Config> = None;
fn config_ref<'a>() -> &'a Config {
    // SAFETY: CONFIG is set in main() before any async work begins.
    unsafe { CONFIG.as_ref().expect("config not initialized") }
}

// ── Git operations ────────────────────────────────────────────────────────────

// list_refs:start
//   purpose: Head refs of a repo as git-helper list lines "<sha1> <refname>".
//            Uses for-each-ref so packed refs are covered (a bare walk of
//            .git/refs misses them).
//   input:  repo_dir (worktree or .git dir)
//   output: Vec of "<sha1> refs/heads/<name>"; empty when the repo is unreadable
//   sideEffects: runs git for-each-ref
// list_refs:end
fn list_refs(repo_dir: &PathBuf) -> Vec<String> {
    let out = std::process::Command::new("git")
        .args(["-C", &repo_dir.to_string_lossy(), "for-each-ref",
               "--format=%(objectname) %(refname)", "refs/heads"])
        .output();
    match out {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout)
            .lines().map(|l| l.to_string()).collect(),
        _ => Vec::new(),
    }
}

/// Resolve what the local repo already holds for a remote ref name:
/// first the remote-tracking ref of this remote, then the local branch.
fn local_have(remote_name: &str, refname: &str) -> Option<String> {
    let tail = refname.strip_prefix("refs/heads/").unwrap_or("");
    let mut cands: Vec<String> = Vec::new();
    if !remote_name.is_empty() && !tail.is_empty() {
        cands.push(format!("refs/remotes/{remote_name}/{tail}"));
    }
    if !tail.is_empty() {
        cands.push(format!("refs/heads/{tail}"));
    }
    for c in cands {
        let out = std::process::Command::new("git")
            .args(["rev-parse", "--verify", "--quiet", &c])
            .output();
        if let Ok(o) = out {
            if o.status.success() {
                let sha = String::from_utf8_lossy(&o.stdout).trim().to_string();
                if sha.len() == 40 {
                    return Some(sha);
                }
            }
        }
    }
    None
}

// make_bundle:start
//   purpose: Bundle the objects of `want` (or HEAD) the peer lacks: "^have want"
//            when have is a real object, plain `want` otherwise. Ok(None) means
//            nothing new to send (git refuses an empty bundle).
//   input:  repo_dir, optional have sha1, want refname ("refs/heads/main")
//   output: Ok(Some(bundle bytes)) | Ok(None) up-to-date | Err(bundle failure)
//   sideEffects: runs git bundle create
// make_bundle:end
fn make_bundle(repo_dir: &PathBuf, have: Option<&str>, want: &str) -> Result<Option<Vec<u8>>, String> {
    let refspec = if want.is_empty() { "HEAD" } else { want };
    let run = |have_arg: Option<&str>| -> Result<Option<std::process::Output>, String> {
        let mut args: Vec<String> = vec!["-C".into(), repo_dir.to_string_lossy().into_owned(),
                                         "bundle".into(), "create".into(), "-".into()];
        if let Some(h) = have_arg {
            args.push(format!("^{h}"));
        }
        args.push(refspec.into());
        let out = std::process::Command::new("git").args(&args).output()
            .map_err(|e| format!("git bundle create: {e}"))?;
        Ok(Some(out))
    };
    if let Some(h) = have.filter(|h| *h != "0000000000000000000000000000000000000000") {
        let out = run(Some(h))?.unwrap();
        if out.status.success() {
            return Ok(Some(out.stdout));
        }
        let err = String::from_utf8_lossy(&out.stderr).to_lowercase();
        if err.contains("empty bundle") {
            return Ok(None);
        }
        // have unknown to this repo (peer diverged) — send the full ref
    }
    let out = run(None)?.unwrap();
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(format!("git bundle failed: {err}"));
    }
    Ok(Some(out.stdout))
}

// upload_bundle:start
//   purpose: Store bundle bytes as media on this node's homeserver, returning the
//            mxc:// content URI (POST /_matrix/media/v3/upload — the only media
//            upload mount this server serves; r0 is not mounted).
//   input:  bundle bytes
//   output: mxc URI
//   sideEffects: one media upload; blob persisted under the server's data dir
// upload_bundle:end
async fn upload_bundle(bundle: &[u8]) -> Result<String, String> {
    let upload_url = format!("{}/_matrix/media/v3/upload", config_ref().mat_base);
    let client = reqwest::Client::new();
    let mut req_builder = client.post(&upload_url);
    if let Some(token) = &config_ref().token {
        req_builder = req_builder.bearer_auth(token);
    }
    req_builder = req_builder
        .header("Content-Type", "application/octet-stream")
        .query(&[("filename", "bundle.git")])
        .body(bundle.to_vec());
    let upload_resp = req_builder.send().await
        .map_err(|e| format!("media upload: {e}"))?;
    if !upload_resp.status().is_success() {
        let s = upload_resp.status();
        let t = upload_resp.text().await.unwrap_or_default();
        return Err(format!("media upload {s}: {t}"));
    }
    let upload_body: serde_json::Value = upload_resp.json().await
        .map_err(|e| format!("parse upload response: {e}"))?;
    let mxc = upload_body.get("content_uri")
        .and_then(|v| v.as_str())
        .ok_or("no content_uri in upload response")?
        .to_string();
    Ok(mxc)
}

// ingest_bundle:start
//   purpose: Move bundle objects into the LOCAL object store: write the bundle to
//            a temp file and run `git fetch <bundle> <refname>` for each fetched
//            ref, then verify every expected sha1 resolves — the caller may only
//            report the batch complete after that.
//   input:  bundle bytes, Vec of (expected sha1, refname)
//   output: Ok when all sha1s exist locally
//   sideEffects: temp file (removed), objects written under $GIT_DIR/objects
// ingest_bundle:end
fn ingest_bundle(data: &[u8], pairs: &[(String, String)]) -> Result<(), String> {
    let path = std::env::temp_dir().join(format!("mrgd-bundle-{}.git", next_seq()));
    fs::write(&path, data).map_err(|e| format!("bundle temp write: {e}"))?;
    let p = path.to_string_lossy().into_owned();
    let mut result = Ok(());
    for (sha, name) in pairs {
        let f = std::process::Command::new("git")
            .args(["fetch", "-q", "--no-tags", &p, name])
            .output();
        match f {
            Ok(o) if o.status.success() => {}
            Ok(o) => {
                result = Err(format!("git fetch bundle {name}: {}", String::from_utf8_lossy(&o.stderr)));
                break;
            }
            Err(e) => { result = Err(format!("git fetch bundle spawn: {e}")); break; }
        }
        let c = std::process::Command::new("git")
            .args(["cat-file", "-e", sha])
            .output();
        if !matches!(c, Ok(o) if o.status.success()) {
            result = Err(format!("object {sha} missing after bundle ingest"));
            break;
        }
    }
    let _ = fs::remove_file(&path);
    result
}

// post_room_message:start
//   purpose: Send one RoomMessage into the transport room as an m.room.message
//            event (PUT /send/{txn} — the server registers send as PUT only).
//   input:  room_id, RoomMessage (carried as JSON text in content.body + msgpack)
//   output: Ok on 200, Err with status and body otherwise
//   sideEffects: one room event published on the room's replicated timeline
// post_room_message:end
async fn post_room_message(room_id: &str, msg: &RoomMessage) -> Result<(), String> {
    let seq_str = msg.seq.to_string();
    let body = serde_json::json!({
        "msgtype": "m.mrgd.git",
        "body": serde_json::to_string(msg).unwrap_or_default(),
        "msgpack": serde_json::to_value(msg).unwrap_or_default(),
    });
    let path = format!("/_matrix/client/v3/rooms/{}/send/m.room.message/{}", pct_encode(room_id), seq_str);
    mat_req::<serde_json::Value>("PUT", &path, Some(&body)).await?;
    Ok(())
}

// ensure_room:start
//   purpose: Find the shared git transport room on THIS node. Order: name match in
//            the /sync join section (state events ride a fresh sync); else name
//            match in joined_rooms state; else join a pending invite replicated to
//            this node; else create it with a deterministic alias (localpart =
//            MRGD_GIT_ROOM) so the peer resolves the same room, never a twin.
//   input:  Config (room_name, token, mat_base)
//   output: room_id of the shared transport room
//   sideEffects: POST /_matrix/client/v3/join/{roomId} on the invite path;
//                POST /createRoom (room_alias_name) + power_levels on the create path
// ensure_room:end
async fn ensure_room(config: &Config) -> Result<String, String> {
    let want_name = format!("git-transport-{}", config.room_name);

    // Phase 1: joined rooms visible in a fresh /sync, by m.room.name state.
    let sync: serde_json::Value =
        mat_req("GET", "/_matrix/client/v3/sync?timeout=1000&filter=%7B%22room%22%3A%7B%22timeline%22%3A%7B%22limit%22%3A1%7D%7D%7D", None).await?;
    if let Some(join) = sync.get("rooms").and_then(|v| v.get("join")).and_then(|v| v.as_object()) {
        for (rid, info) in join {
            let named = info
                .get("state")
                .and_then(|s| s.get("events"))
                .and_then(|v| v.as_array())
                .map(|evs| evs.iter().any(|ev| {
                    ev.get("type").and_then(|t| t.as_str()) == Some("m.room.name")
                        && ev.get("content")
                            .and_then(|c| c.get("name"))
                            .and_then(|n| n.as_str())
                            .is_some_and(|n| n.contains(&config.room_name))
                }))
                .unwrap_or(false);
            if named {
                eprintln!("found joined transport room: {}", rid);
                return Ok(rid.clone());
            }
        }
    }
    // Phase 2: name match in joined_rooms (state endpoint).
    let joined: serde_json::Value = mat_req("GET", "/_matrix/client/v3/joined_rooms", None).await?;
    let rooms = joined.get("joined_rooms").and_then(|v| v.as_array()).cloned().unwrap_or_default();
    for rid in &rooms {
        if let Some(s) = rid.as_str() {
            let state_path = format!("/_matrix/client/v3/rooms/{}/state/m.room.name", pct_encode(s));
            if let Ok(state_resp) = mat_req::<serde_json::Value>("GET", &state_path, None).await {
                if let Some(name) = state_resp.get("name").and_then(|v| v.as_str()) {
                    if name.contains(&config.room_name) {
                        eprintln!("found existing transport room: {}", s);
                        return Ok(s.to_string());
                    }
                }
            }
        }
    }

    // Phase 3: the room lives on the peer node and reaches us as a pending
    // invite; the invite delivery + join-404 catch-up materialise it here.
    // Retry a few seconds: the invite publisher covers ~2s and the catch-up
    // budget is 800ms.
    for _ in 0..20 {
        let sync: serde_json::Value =
            mat_req("GET", "/_matrix/client/v3/sync?timeout=1000", None).await?;
        let invites = sync
            .get("rooms")
            .and_then(|r| r.get("invite"))
            .and_then(|v| v.as_object())
            .cloned()
            .unwrap_or_default();
        for (rid, info) in &invites {
            let named = info
                .get("invite_state")
                .and_then(|v| v.get("events"))
                .and_then(|v| v.as_array())
                .map(|evs| {
                    evs.iter().any(|ev| {
                        ev.get("type").and_then(|t| t.as_str()) == Some("m.room.name")
                            && ev.get("content")
                                .and_then(|c| c.get("name"))
                                .and_then(|n| n.as_str())
                                .is_some_and(|n| n == want_name || n.contains(&config.room_name))
                    })
                })
                .unwrap_or(false);
            if !named {
                continue;
            }
            let path = format!("/_matrix/client/v3/join/{}", pct_encode(rid));
            match mat_req::<serde_json::Value>("POST", &path, None).await {
                Ok(_) => {
                    eprintln!("joined shared transport room from invite: {}", rid);
                    return Ok(rid.clone());
                }
                Err(e) => eprintln!("join invite room {rid} failed: {e}"),
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    // Phase 4: create it with the deterministic alias; on 409 (alias already
    // taken on the peer) resolve the alias through the directory and join.
    let create_body = serde_json::json!({
        "name": want_name,
        "topic": format!("Git remote helper transport ({})", config.room_name),
        "preset": "trusted_private_chat",
        "room_alias_name": config.room_name,
    });
    let rid = match mat_req::<serde_json::Value>("POST", "/_matrix/client/v3/createRoom", Some(&create_body)).await {
        Ok(resp) => resp.get("room_id")
            .and_then(|v| v.as_str())
            .ok_or("no room_id in create response")?
            .to_string(),
        Err(e) => {
            let alias = format!("#{}:{}", config.room_name,
                config_ref().mat_base.rsplit(':').next().unwrap_or("localhost"));
            let dir_path = format!("/_matrix/client/v3/directory/room/{}", pct_encode(&alias));
            match mat_req::<serde_json::Value>("GET", &dir_path, None).await {
                Ok(d) => {
                    let rid = d.get("room_id").and_then(|v| v.as_str())
                        .ok_or_else(|| format!("create failed ({e}) and directory returned no room_id"))?
                        .to_string();
                    let _ = mat_req::<serde_json::Value>(
                        "POST", &format!("/_matrix/client/v3/join/{}", pct_encode(&rid)), None).await;
                    rid
                }
                Err(_) => return Err(format!("createRoom failed: {e}")),
            }
        }
    };
    eprintln!("created transport room: {}", rid);

    // Set power levels so anyone can post
    let pl = serde_json::json!({
        "users": {},
        "users_default": 0,
        "state_default": 0,
    });
    let _ = mat_req::<serde_json::Value>(
        "PUT",
        &format!("/_matrix/client/v3/rooms/{}/state/m.room.power_levels", pct_encode(&rid)),
        Some(&pl),
    ).await;

    Ok(rid)
}

// poll_messages:start
//   purpose: One GET /sync poll of the transport room: keep the since-token across
//            polls, tolerate a missing room section (transient → empty, not error),
//            return protocol messages newer than after_seq and matching msg_types.
//            With log_other, plain m.text events seen in the poll are printed —
//            the acceptance evidence that this node's poll receives the peer's room.
//   input:  room_id, after_seq, poll duration, wanted msg types, since-token (in/out),
//           log_other flag
//   output: Vec<RoomMessage> matching filter
//   sideEffects: advances since-token; prints m.text previews when log_other is set
// poll_messages:end
async fn poll_messages(
    room_id: &str,
    after_seq: u64,
    dur: Duration,
    msg_types: &[MessageType],
    since: &mut Option<String>,
    log_other: bool,
) -> Result<Vec<RoomMessage>, String> {
    let filter = serde_json::json!({
        "room": {
            "timeline": {"limit": 50},
        },
    });
    let filter_s = serde_json::to_string(&filter).unwrap_or_default();
    let mut path = format!(
        "/_matrix/client/v3/sync?timeout={}&filter={}",
        dur.as_millis(),
        pct_encode(&filter_s),
    );
    if let Some(s) = since.as_deref() {
        path.push_str(&format!("&since={}", pct_encode(s)));
    }
    let resp: serde_json::Value = mat_req("GET", &path, None).await?;

    if let Some(nb) = resp.get("next_batch").and_then(|v| v.as_str()) {
        *since = Some(nb.to_string());
    }

    // Tolerant: room absent from join section (not yet joined / no events yet) → empty.
    let timeline = resp.get("rooms")
        .and_then(|v| v.get("join"))
        .and_then(|v| v.get(room_id))
        .and_then(|v| v.get("timeline"))
        .and_then(|v| v.get("events"))
        .and_then(|v| v.as_array());
    let timeline = match timeline {
        Some(t) => t,
        None => return Ok(Vec::new()),
    };

    let mut result = Vec::new();
    for event in timeline {
        let ev_type = event.get("type").and_then(|v| v.as_str()).unwrap_or("");
        if ev_type != "m.room.message" { continue; }

        let content = match event.get("content") {
            Some(c) => c,
            None => continue,
        };
        if log_other && content.get("msgtype").and_then(|v| v.as_str()) == Some("m.text") {
            let sender = event.get("sender").and_then(|v| v.as_str()).unwrap_or("?");
            let body = content.get("body").and_then(|v| v.as_str()).unwrap_or("");
            let preview: String = body.chars().take(80).collect();
            println!("POLL: m.text from {}: {}", sender, preview);
            continue;
        }
        // Try msgpack first, fall back to content
        let payload_val = match content.get("msgpack") {
            Some(v) => v,
            None => content,
        };

        let msg: RoomMessage = match serde_json::from_value(payload_val.clone()) {
            Ok(m) => m,
            Err(_) => continue,
        };

        if msg.seq > after_seq && msg_types.contains(&msg.msg_type) {
            result.push(msg);
        }
    }

    Ok(result)
}

/// Percent-encode a query value (unreserved chars pass through).
fn pct_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

// ── GIT remote helper protocol ────────────────────────────────────────────────

// emit_caps:start
//   purpose: Answer the `capabilities` command: one capability per line ending
//            with a blank line (gitremote-helpers: git always sends `capabilities`
//            as the first command). Only `fetch` is supported (list+fetch, no
//            push/option/connect).
//   input:  none (writes stdout)
//   output: flushed capability block
//   sideEffects: stdout protocol write
// emit_caps:end
fn emit_caps() {
    println!("fetch");
    println!();
    flush();
}

fn flush() {
    io::stdout().flush().expect("stdout flush");
}

enum Input {
    Eof,
    Blank,
    Cmd(String, Vec<String>),
}

fn read_input() -> Input {
    let stdin = io::stdin();
    let mut lock = stdin.lock();
    let mut line = String::new();
    if lock.read_line(&mut line).unwrap_or(0) == 0 { return Input::Eof; }
    let line = line.trim_end_matches('\n').trim_end_matches('\r');
    if line.is_empty() { return Input::Blank; }
    let parts: Vec<&str> = line.split_whitespace().collect();
    if parts.is_empty() { return Input::Blank; }
    Input::Cmd(parts[0].to_string(), parts[1..].iter().map(|s| s.to_string()).collect())
}

fn fatal(msg: String) -> ! {
    eprintln!("FATAL: {msg}");
    flush();
    std::process::exit(1);
}

// run_serve:start
//   purpose: Serve leg — announce head refs, re-announce whenever they move, and
//            hold a GET /sync poll on the shared transport room answering foreign
//            FETCH-REQs with PACK-OFFER (bundle over mxc; an offer with mxc=null
//            means "nothing new"). Plain m.text events seen in the poll are
//            logged (room-sharing evidence).
//   input:  Config, room_id of the shared transport room
//   output: Ok only on poll error path (loop runs until killed or /sync fails)
//   sideEffects: posts RefsDeclare/PACK-OFFER to the room; prints serve log
// run_serve:end
async fn run_serve(config: &Config, room_id: &str) -> Result<(), String> {
    println!("SERVE: listening on room={} node={}", room_id, config.self_node);
    flush();

    let repo = config.repo_dir.clone().unwrap_or_else(|| PathBuf::from("."));
    // First announce our refs ("<sha1> <refname>" lines, tagged with self_node
    // so a fetch leg can tell whose announce it is).
    let mut announced = list_refs(&repo);
    let refs_declare = RoomMessage {
        seq: next_seq(),
        msg_type: MessageType::RefsDeclare,
        payload: Some(MessagePayload {
            refs: announced.clone(),
            self_node: Some(config.self_node.clone()),
            ..Default::default()
        }),
    };
    if let Err(e) = post_room_message(room_id, &refs_declare).await {
        return Err(format!("announce failed: {e}"));
    }
    println!("SERVE: announced {} refs", announced.len());
    flush();

    // Listen for FETCH-REQ; re-announce on ref movement between polls.
    let mut last_seq = refs_declare.seq;
    let mut since: Option<String> = None;
    loop {
        let msgs = poll_messages(room_id, last_seq, Duration::from_secs(2), &[MessageType::FetchReq], &mut since, true).await?;
        for msg in msgs {
            if let Some(payload) = &msg.payload {
                // A FETCH-REQ from this very node is our own fetch leg — never
                // serve it (the room is shared by both directions).
                if payload.self_node.as_deref() == Some(config.self_node.as_str()) {
                    last_seq = msg.seq;
                    continue;
                }
                let want_refs = &payload.refs;
                let have = payload.have.iter().map(|s| s.as_str()).find(|s| *s != "0000000000000000000000000000000000000000");
                println!("SERVE: FETCH-REQ seq={} want=[{}] have=[{}]", msg.seq, want_refs.join(","), have.unwrap_or(""));
                flush();

                let want = want_refs.first().cloned().unwrap_or_default();
                match make_bundle(&repo, have, &want) {
                    Ok(None) => {
                        println!("SERVE: nothing new for {:?}", want_refs);
                        let empty_offer = RoomMessage {
                            seq: next_seq(),
                            msg_type: MessageType::PackOffer,
                            payload: Some(MessagePayload {
                                refs: want_refs.to_vec(),
                                mxc: None,
                                self_node: Some(config.self_node.clone()),
                                ..Default::default()
                            }),
                        };
                        let _ = post_room_message(room_id, &empty_offer).await;
                        println!("SERVE: posted empty PACK-OFFER seq={}", empty_offer.seq);
                    }
                    Ok(Some(bundle_data)) => {
                        match upload_bundle(&bundle_data).await {
                            Ok(mxc_uri) => {
                                println!("SERVE: pack offer mxc={} ({} bytes)", mxc_uri, bundle_data.len());
                                let pack_offer = RoomMessage {
                                    seq: next_seq(),
                                    msg_type: MessageType::PackOffer,
                                    payload: Some(MessagePayload {
                                        refs: want_refs.to_vec(),
                                        mxc: Some(mxc_uri),
                                        self_node: Some(config.self_node.clone()),
                                        ..Default::default()
                                    }),
                                };
                                if let Err(e) = post_room_message(room_id, &pack_offer).await {
                                    println!("SERVE: offer post failed: {e}");
                                } else {
                                    println!("SERVE: posted PACK-OFFER seq={}", pack_offer.seq);
                                }
                            }
                            Err(e) => println!("SERVE: upload failed: {e}"),
                        }
                    }
                    Err(e) => println!("SERVE: bundle failed: {e}"),
                }
                flush();
                last_seq = msg.seq;
            }
        }

        let cur = list_refs(&repo);
        if cur != announced {
            let announce = RoomMessage {
                seq: next_seq(),
                msg_type: MessageType::RefsDeclare,
                payload: Some(MessagePayload {
                    refs: cur.clone(),
                    self_node: Some(config.self_node.clone()),
                    ..Default::default()
                }),
            };
            if post_room_message(room_id, &announce).await.is_ok() {
                println!("SERVE: re-announced {} refs (seq {})", cur.len(), announce.seq);
                flush();
                announced = cur;
            }
        }
    }
}

fn next_seq() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

// list_from_room:start
//   purpose: Build the `list` output for git from the transport room: poll for
//            the foreign node's RefsDeclare (never the local repo_dir — refs must
//            arrive from the peer), take the highest-seq announce per node.
//   input:  room_id, self_node, since-token (in/out)
//   output: Vec of "<sha1> <refname>" lines as announced by the peer
//   sideEffects: advances since-token through polls
// list_from_room:end
async fn list_from_room(
    room_id: &str,
    self_node: &str,
    since: &mut Option<String>,
) -> Result<Vec<String>, String> {
    let mut best: Option<(u64, Vec<String>)> = None;
    for _ in 0..4 {
        let msgs = poll_messages(room_id, 0, Duration::from_millis(2500), &[MessageType::RefsDeclare], since, false).await?;
        for m in msgs {
            let Some(p) = m.payload else { continue };
            if p.self_node.as_deref() == Some(self_node) { continue; }
            if best.as_ref().is_none_or(|(seq, _)| m.seq >= *seq) {
                best = Some((m.seq, p.refs));
            }
        }
        if best.is_some() {
            return Ok(best.unwrap().1);
        }
    }
    Err(format!("no RefsDeclare from the peer within poll budget (room {room_id})"))
}

// run_fetch:start
//   purpose: Fetch leg of a batch of `fetch <sha1> <name>` commands: post one
//            FETCH-REQ (want names + local have shas), poll this batch's
//            PACK-OFFER from the peer, download the mxc bundle and ingest it
//            into the local object store. Ok only after every expected sha1
//            resolves locally — the caller prints the batch terminator only
//            then. An offer with mxc=null means the peer has nothing new.
//   input:  Config, room_id, Vec of (expected sha1, refname), remote name for the
//           have lookup, since-token (in/out)
//   output: Ok when the object store holds every expected sha1
//   sideEffects: posts FETCH-REQ; media download; temp bundle file; objects added
//                to the local odb; advances since-token
// run_fetch:end
async fn run_fetch(
    config: &Config,
    room_id: &str,
    pairs: &[(String, String)],
    remote_name: &str,
    since: &mut Option<String>,
) -> Result<(), String> {
    let names: Vec<String> = pairs.iter().map(|(_, n)| n.clone()).collect();
    let have: Vec<String> = names.iter()
        .filter_map(|n| local_have(remote_name, n))
        .collect();
    let seq = next_seq();
    let fetch_req = RoomMessage {
        seq,
        msg_type: MessageType::FetchReq,
        payload: Some(MessagePayload {
            refs: names.clone(),
            have: have.clone(),
            mxc: None,
            self_node: Some(config.self_node.clone()),
        }),
    };
    eprintln!("FETCH: posting FETCH-REQ seq={} refs=[{}] have=[{}]", seq, names.join(","), have.join(","));
    post_room_message(room_id, &fetch_req).await.map_err(|e| format!("FETCH-REQ post: {e}"))?;

    // Wait for this batch's PACK-OFFER from the peer.
    let offer = 'outer: {
        for _ in 0..10 {
            let offers = poll_messages(room_id, seq, Duration::from_secs(3), &[MessageType::PackOffer], since, false).await?;
            for o in offers {
                if o.payload.as_ref().and_then(|p| p.self_node.as_deref()) == Some(config.self_node.as_str()) {
                    continue; // never our own serve leg's echo
                }
                if let Some(o) = o.payload {
                    break 'outer o;
                }
            }
        }
        return Err("no PACK-OFFER within poll budget".into());
    };

    let Some(mxc) = offer.mxc else {
        eprintln!("FETCH: peer has nothing new (empty PACK-OFFER)");
        return Ok(());
    };
    eprintln!("FETCH: PACK-OFFER mxc={mxc}");
    let bundle = download_mxc(&mxc).await?;
    eprintln!("FETCH: downloaded {} bundle bytes", bundle.len());
    ingest_bundle(&bundle, pairs)
}

// ── Main entry point ──────────────────────────────────────────────────────────

// run:start
//   purpose: Entry point of the git-remote-mrgd helper (serve + fetch legs).
//            run() is called from the #[tokio::main] thread of matrix-hs, so
//            block_on here would panic ("Cannot start a runtime from within a
//            runtime … block_on attempted to block"). The whole async body
//            therefore runs on a plain OS thread under ONE tokio Runtime:
//            serve mode — block_on(ensure_room) + block_on(run_serve); helper
//            leg reuses the same rt for room_id_lazy/list/fetch; Result comes
//            back through thread::join.
//   input:  env MRGD_GIT_* (mat_base, token, room, user, self_node, serve)
//   output: Result<(), Box<dyn Error>> — Ok after serve loop ends / helper EOF,
//           Err on config or runtime failure; a thread panic surfaces as Err
//   sideEffects: Matrix transport room (create/join/poll), git helper stdio,
//           ref announces and PACK-OFFER posts in serve mode
// run:end
pub fn run() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize global config
    let config = load_config()?;
    // SAFETY: single-threaded program, config set once before async
    unsafe { CONFIG = Some(config); }

    // ONE Runtime on a plain OS thread: the caller (tokio::main thread) already
    // rides a runtime, so block_on on this thread would panic; the spawned thread
    // has no outer runtime and owns block_on exclusively.
    std::thread::spawn(move || -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let rt = tokio::runtime::Runtime::new()?;
        let cfg = config_ref();

        if cfg.serve_mode {
            println!("mrgd git remote helper: node={} room={}", cfg.self_node, cfg.room_name);
            flush();

            // Find or create transport room
            let room_id = rt.block_on(ensure_room(config_ref()))?;

            // Run serve loop (blocks forever)
            rt.block_on(run_serve(cfg, &room_id))
                .map_err(|e| Box::<dyn std::error::Error + Send + Sync>::from(format!("SERVE ERROR: {e}")))?;
            return Ok(());
        }

        // Git helper stdin/stdout protocol. argv: <remote-name-or-url> <URL>.
        let args: Vec<String> = std::env::args().skip(1).collect();
        let remote_name = args.first()
            .filter(|a| !a.contains("://"))
            .cloned()
            .unwrap_or_default();

        // git sends `capabilities` as the first command and reads the block until
        // the blank line; answer it there (see gitremote-helpers INPUT FORMAT).
        let mut room: Option<String> = None;
        let mut since: Option<String> = None;

        loop {
            let (cmd, cmd_args) = match read_input() {
                Input::Eof => break,
                Input::Blank => continue,
                Input::Cmd(c, a) => (c, a),
            };
            match cmd.as_str() {
                "capabilities" => emit_caps(),
                "list" => {
                    let rid = room_id_lazy(&rt, cfg, &mut room);
                    let refs = match rt.block_on(list_from_room(rid, &cfg.self_node, &mut since)) {
                        Ok(r) => r,
                        Err(e) => fatal(e),
                    };
                    for line in refs {
                        println!("{line}");
                    }
                    println!();
                    flush();
                }
                "fetch" => {
                    // Batch: `fetch <sha1> <name>` lines until the blank line.
                    let mut pairs: Vec<(String, String)> = Vec::new();
                    let mut eof = false;
                    if cmd_args.len() >= 2 {
                        pairs.push((cmd_args[0].clone(), cmd_args[1].clone()));
                    }
                    loop {
                        match read_input() {
                            Input::Cmd(c, a) if c == "fetch" && a.len() >= 2 => {
                                pairs.push((a[0].clone(), a[1].clone()));
                            }
                            Input::Blank => break,
                            Input::Eof => { eof = true; break; }
                            Input::Cmd(_, _) => break,
                        }
                    }
                    if !pairs.is_empty() {
                        let rid = room_id_lazy(&rt, cfg, &mut room);
                        if let Err(e) = rt.block_on(run_fetch(cfg, rid, &pairs, &remote_name, &mut since)) {
                            fatal(e);
                        }
                        eprintln!("fetch done");
                    }
                    println!();
                    flush();
                    if eof { break; }
                }
                "option" => {
                    println!("unsupported");
                    flush();
                }
                unknown => {
                    eprintln!("ERROR: unsupported command '{}'", unknown);
                    flush();
                }
            }
        }
        Ok(())
    }).join()
    .map_err(|_| -> Box<dyn std::error::Error> { "git-remote-mrgd: runtime thread panicked".into() })?
    .map_err(|e| e as Box<dyn std::error::Error>)
}

// room_id_lazy:start
//   purpose: Resolve the transport room once per helper process.
//   input:  runtime, Config, memo slot
//   output: &str room_id (fatal exit when the room cannot be reached)
//   sideEffects: first call runs ensure_room against the homeserver
// room_id_lazy:end
fn room_id_lazy<'a>(rt: &tokio::runtime::Runtime, cfg: &Config, room: &'a mut Option<String>) -> &'a str {
    if room.is_none() {
        *room = Some(rt.block_on(ensure_room(cfg)).unwrap_or_else(|e| fatal(format!("ensure_room: {e}"))));
    }
    room.as_deref().unwrap()
}