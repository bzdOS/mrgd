// START_AI_HEADER
// MODULE: crates/mrgd-repl/src/stream_log.rs
// PURPOSE: A position of the sync stream outlives the server: what a client was
//          handed keeps its position after a restart, what it was not handed is
//          above its token. A token says which stream its number belongs to (one
//          node's data directory) and is exact for that stream only; it carries
//          along the numbers of the other nodes its holder has been on, so that
//          a client moving between nodes goes on from where it was on each.
//          <data_dir>/stream.jsonl holds the stream's number (with the node and
//          the file it was given to: a copied directory gets a new one), one
//          line per position of a timeline event or a device-list change, and
//          the high water below which every position was taken, written ahead
//          in blocks, so that a clock set back cannot reuse one. A line is
//          written before the position can be read, without fsync: a line lost
//          with the power means the event is handed out again, not skipped.
// DEPENDENCIES: crate::state::AppState
// PUBLIC_API: StreamLog, AppState::{open_stream, begin_stream, finish_stream,
//             take_pos, event_pos, device_list_pos, next_token, read_token}
// END_AI_HEADER

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use mrgd_core::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use crate::state::AppState;

const FILE: &str = "stream.jsonl";
/// Positions reserved by one high-water line.
const BLOCK: u64 = 10_000;
/// Nodes a token remembers, its own included.
const NODES_IN_TOKEN: usize = 4;

/// The stored side of the stream; empty until a data directory is replayed.
#[derive(Default)]
pub struct StreamLog {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    path: PathBuf,
    file: Option<File>,
    /// This stream's number; made at first use unless the data directory has one.
    id: String,
    /// Every position taken is below this, and so says the file.
    reserved: u64,
    /// (room, event) -> position, for the events the replay has still to load.
    known: HashMap<(String, String), u64>,
}

// Positions of a run start at the clock, so that they are above those of any
// earlier run also when its last lines did not reach the disk.
fn now_us() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64)
}

fn create(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.append(true).create(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

fn id(inner: &mut Inner) -> &str {
    if inner.id.is_empty() {
        inner.id = format!("{:016x}", rand::random::<u64>());
    }
    &inner.id
}

// Which file it is: a copy of a data directory holds another one.
fn file_number(file: &File) -> u64 {
    #[cfg(unix)]
    return file.metadata().map_or(0, |m| std::os::unix::fs::MetadataExt::ino(&m));
    #[cfg(not(unix))]
    0
}

// One `s<position>_<stream>` part of a token.
fn part(text: &str) -> Option<(u64, &str)> {
    let (pos, stream) = text.split_once('_')?;
    let known = stream.len() == 16 && stream.bytes().all(|b| b.is_ascii_hexdigit());
    Some((pos.parse().ok()?, stream)).filter(|_| known)
}

fn append(inner: &mut Inner, line: Value) {
    let Some(file) = inner.file.as_mut() else {
        return;
    };
    if let Err(e) = file.write_all(format!("{line}\n").as_bytes()) {
        mrgd_core::wall_eprintln!("[matrix-hs] stream positions {}: {e}", inner.path.display());
    }
}

impl AppState {
    // CONTRACT: A server that keeps nothing: a new stream at every start.
    pub fn begin_stream(&self) {
        self.stream_pos.fetch_max(now_us(), Ordering::SeqCst);
    }

    fn node_name(&self) -> String {
        format!("{}/{}", self.server_name, std::env::var("MATRIX_HS_NODE_ID").unwrap_or_default())
    }

    // AppState::open_stream:start
    //   purpose: Before anything takes a position: read the stored ones, so that
    //            the replay gives every event its own again, and continue above.
    //   input:  data_dir
    //   output: Err when the file cannot be read; a second call does nothing
    //   sideEffects: reads and appends to <data_dir>/stream.jsonl; fills
    //                device_list_changes
    // AppState::open_stream:end
    pub fn open_stream(&self, data_dir: &Path) -> Result<(), String> {
        let mut inner = self.stream.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.file.is_some() {
            return Ok(());
        }
        inner.path = data_dir.join(FILE);
        let (mut owner, mut last) = (None, 0);
        let mut devices = HashMap::new();
        {
            let bytes = crate::persist::read_journal_file(&inner.path)?;
            for line in bytes.split(|&b| b == b'\n') {
                let Ok(rec) = serde_json::from_slice::<Value>(line) else {
                    continue;
                };
                if let (Some(stream), Some(file), Some(node)) =
                    (rec["stream"].as_str(), rec["file"].as_u64(), rec["node"].as_str())
                {
                    owner = Some((stream.to_string(), file, node.to_string()));
                }
                last = last.max(rec["h"].as_u64().unwrap_or(0));
                let Some(pos) = rec["p"].as_u64() else {
                    continue;
                };
                last = last.max(pos);
                if let (Some(room), Some(event)) = (rec["r"].as_str(), rec["e"].as_str()) {
                    inner.known.insert((room.to_string(), event.to_string()), pos);
                } else if let Some(user) = rec["u"].as_str() {
                    devices.insert(user.to_string(), pos);
                }
            }
        }
        let start = now_us().max(last + 1);
        self.stream_pos.fetch_max(start, Ordering::SeqCst);
        match create(&inner.path) {
            Ok(file) => {
                let number = file_number(&file);
                inner.file = Some(file);
                let node = self.node_name();
                match owner {
                    Some((stream, file, of)) if file == number && of == node => inner.id = stream,
                    _ => {
                        let stream = id(&mut inner).to_string();
                        append(&mut inner, json!({ "stream": stream, "file": number, "node": node }));
                    }
                }
                inner.reserved = start + BLOCK;
                let high = inner.reserved;
                append(&mut inner, json!({ "h": high }));
            }
            Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] stream positions {}: {e}", inner.path.display()),
        }
        drop(inner);
        if let Ok(mut changes) = self.e2ee.device_list_changes.lock() {
            changes.extend(devices);
        }
        Ok(())
    }

    // AppState::finish_stream:start
    //   purpose: After the replay: put each timeline in the order of its
    //            positions and drop the lines of events no longer held.
    //   input:  none
    //   output: none
    //   sideEffects: sorts room_timeline; rewrites stream.jsonl
    // AppState::finish_stream:end
    pub fn finish_stream(&self) {
        // Positions are taken under these locks, so none is taken meanwhile.
        let mut timelines = self.room_timeline.lock().unwrap_or_else(|e| e.into_inner());
        let devices = self.e2ee.device_list_changes.lock().unwrap_or_else(|e| e.into_inner());
        let mut inner = self.stream.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.known = HashMap::new();
        for timeline in timelines.values_mut() {
            timeline.sort_by_pos();
        }
        if inner.file.is_none() {
            return;
        }
        let tmp = inner.path.with_extension("jsonl.tmp");
        let written = (|| -> std::io::Result<File> {
            let _ = std::fs::remove_file(&tmp);
            let mut out = BufWriter::new(create(&tmp)?);
            let header = json!({ "stream": id(&mut inner), "file": file_number(out.get_ref()),
                                 "node": self.node_name() });
            writeln!(out, "{header}")?;
            inner.reserved = self.stream_pos.load(Ordering::SeqCst) + BLOCK;
            writeln!(out, "{}", json!({ "h": inner.reserved }))?;
            for (room, timeline) in timelines.iter() {
                for entry in timeline.iter() {
                    writeln!(out, "{}", json!({ "p": entry.pos, "r": room, "e": &*entry.event_id }))?;
                }
            }
            for (user, pos) in devices.iter() {
                writeln!(out, "{}", json!({ "p": pos, "u": user }))?;
            }
            let file = out.into_inner().map_err(|e| e.into_error())?;
            file.sync_data()?;
            std::fs::rename(&tmp, &inner.path)?;
            Ok(file)
        })();
        match written {
            Ok(file) => inner.file = Some(file),
            Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] stream positions {}: {e}", inner.path.display()),
        }
    }

    fn take(&self, inner: &mut Inner) -> u64 {
        let pos = self.stream_pos.fetch_add(1, Ordering::SeqCst);
        if pos >= inner.reserved {
            inner.reserved = pos + BLOCK;
            let high = inner.reserved;
            append(inner, json!({ "h": high }));
        }
        pos
    }

    // CONTRACT: The next position, for what has no line of its own here.
    pub fn take_pos(&self) -> u64 {
        self.take(&mut self.stream.inner.lock().unwrap_or_else(|e| e.into_inner()))
    }

    // CONTRACT: The position of a timeline event: the one it had before the
    // restart, else the next. Call it under the room_timeline lock.
    pub fn event_pos(&self, room_id: &str, event_id: &str) -> u64 {
        let mut inner = self.stream.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !inner.known.is_empty() {
            if let Some(pos) = inner.known.remove(&(room_id.to_string(), event_id.to_string())) {
                return pos;
            }
        }
        let pos = self.take(&mut inner);
        append(&mut inner, json!({ "p": pos, "r": room_id, "e": event_id }));
        pos
    }

    // CONTRACT: The position of a device-list change. Call it under the
    // device_list_changes lock.
    pub fn device_list_pos(&self, user_id: &str) -> u64 {
        let mut inner = self.stream.inner.lock().unwrap_or_else(|e| e.into_inner());
        let pos = self.take(&mut inner);
        append(&mut inner, json!({ "p": pos, "u": user_id }));
        pos
    }

    // CONTRACT: The token for position `pos` of this stream, answering a request
    // that came with `since`.
    pub fn next_token(&self, pos: u64, since: Option<&str>) -> String {
        let mut inner = self.stream.inner.lock().unwrap_or_else(|e| e.into_inner());
        let own = id(&mut inner);
        let others = since.and_then(|s| s.strip_prefix('s')).unwrap_or("");
        let others = others.split('-').filter(|p| part(p).is_some_and(|(_, stream)| stream != own));
        let mut token = format!("s{pos}_{own}");
        for other in others.take(NODES_IN_TOKEN - 1) {
            token.push('-');
            token.push_str(other);
        }
        token
    }

    // CONTRACT: The position in this stream up to which the holder of `token`
    // has been handed everything; None when the token does not tell.
    pub fn read_token(&self, token: &str) -> Option<u64> {
        let mut inner = self.stream.inner.lock().unwrap_or_else(|e| e.into_inner());
        let own = id(&mut inner);
        let mut parts = token.strip_prefix('s')?.split('-').filter_map(part);
        let (pos, _) = parts.find(|(_, stream)| *stream == own)?;
        Some(pos).filter(|&pos| pos <= self.stream_pos.load(Ordering::SeqCst))
    }
}
