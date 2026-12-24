// START_AI_HEADER
// MODULE: crates/mrgd-repl/src/stream_log.rs
// PURPOSE: A position of the sync stream outlives the server: what a client was
//          handed keeps its position after a restart, what it was not handed is
//          above its token. <data_dir>/stream.jsonl holds, after a header with
//          the floor, one line per position taken by a timeline event or a
//          device-list change. A line is written before the position can be
//          read, without fsync: a line lost with the power means the event is
//          handed out again, never that it is skipped. A token below the floor
//          was issued before positions were stored (an earlier version, or a
//          server without a data directory) and says nothing about what its
//          holder has.
// DEPENDENCIES: crate::state::AppState
// PUBLIC_API: StreamLog, AppState::{open_stream, begin_stream, finish_stream,
//             event_pos, device_list_pos, token_is_exact}
// END_AI_HEADER

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use crate::state::AppState;

const FILE: &str = "stream.jsonl";

/// The stored side of the stream; empty until a data directory is replayed.
#[derive(Default)]
pub struct StreamLog {
    floor: AtomicU64,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    path: PathBuf,
    file: Option<File>,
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

fn append(inner: &mut Inner, line: Value) {
    let Some(file) = inner.file.as_mut() else {
        return;
    };
    if let Err(e) = file.write_all(format!("{line}\n").as_bytes()) {
        mrgd_core::wall_eprintln!("[matrix-hs] stream positions {}: {e}", inner.path.display());
    }
}

impl AppState {
    // CONTRACT: A server that keeps nothing: tokens of an earlier run are below
    // its floor.
    pub fn begin_stream(&self) {
        let start = now_us();
        self.stream.floor.store(start, Ordering::SeqCst);
        self.stream_pos.fetch_max(start, Ordering::SeqCst);
    }

    // AppState::open_stream:start
    //   purpose: Before anything takes a position: read the stored ones, so that
    //            the replay gives every event its own again, and continue above.
    //   input:  data_dir
    //   output: none; a second call does nothing
    //   sideEffects: reads and appends to <data_dir>/stream.jsonl; fills
    //                device_list_changes
    // AppState::open_stream:end
    pub fn open_stream(&self, data_dir: &Path) {
        let mut inner = self.stream.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.file.is_some() {
            return;
        }
        inner.path = data_dir.join(FILE);
        let (mut floor, mut last) = (None, 0);
        let mut devices = HashMap::new();
        if let Ok(file) = File::open(&inner.path) {
            for line in BufReader::new(file).lines().map_while(Result::ok) {
                let Ok(rec) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                if let Some(at) = rec["floor"].as_u64() {
                    floor = Some(at);
                }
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
        self.stream.floor.store(floor.unwrap_or(start), Ordering::SeqCst);
        match create(&inner.path) {
            Ok(file) => inner.file = Some(file),
            Err(e) => mrgd_core::wall_eprintln!("[matrix-hs] stream positions {}: {e}", inner.path.display()),
        }
        if floor.is_none() {
            append(&mut inner, json!({ "floor": start }));
        }
        drop(inner);
        if let Ok(mut changes) = self.e2ee.device_list_changes.lock() {
            changes.extend(devices);
        }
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
            writeln!(out, "{}", json!({ "floor": self.stream.floor.load(Ordering::SeqCst) }))?;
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

    // CONTRACT: The position of a timeline event: the one it had before the
    // restart, else the next. Call it under the room_timeline lock.
    pub fn event_pos(&self, room_id: &str, event_id: &str) -> u64 {
        let mut inner = self.stream.inner.lock().unwrap_or_else(|e| e.into_inner());
        if !inner.known.is_empty() {
            if let Some(pos) = inner.known.remove(&(room_id.to_string(), event_id.to_string())) {
                return pos;
            }
        }
        let pos = self.stream_pos.fetch_add(1, Ordering::SeqCst);
        append(&mut inner, json!({ "p": pos, "r": room_id, "e": event_id }));
        pos
    }

    // CONTRACT: The position of a device-list change. Call it under the
    // device_list_changes lock.
    pub fn device_list_pos(&self, user_id: &str) -> u64 {
        let mut inner = self.stream.inner.lock().unwrap_or_else(|e| e.into_inner());
        let pos = self.stream_pos.fetch_add(1, Ordering::SeqCst);
        append(&mut inner, json!({ "p": pos, "u": user_id }));
        pos
    }

    // CONTRACT: Whether a client's token tells what it has been handed.
    pub fn token_is_exact(&self, token: u64) -> bool {
        token >= self.stream.floor.load(Ordering::SeqCst) && token <= self.stream_pos.load(Ordering::SeqCst)
    }
}
