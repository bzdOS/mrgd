// START_AI_HEADER
// MODULE: mrgd-repl/src/state/pushers.rs
// PURPOSE: The registered pushers: who is notified, by which device's asking,
//          kept across restarts.
// INTENT: A pusher belongs to the device that set it, so that ending a session
//         ends its notifications. The whole set is rewritten on each change: it
//         is small, and a file of current pushers never needs compaction.
// DEPENDENCIES: AppState, serde_json
// PUBLIC_API: PusherRecord, AppState::{set_pusher, delete_pusher, change_pushers,
//             pushers_for_user, load_pushers}
// END_AI_HEADER

use std::collections::HashMap;
use std::io::Write as _;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::AppState;

const PUSHERS_FILE: &str = "pushers.json";

// PusherRecord:start
//   purpose: One registered pusher (POST /pushers/set), keyed by (user_id, app_id,
//            pushkey). Mirrors the Matrix Pusher object; `data` is stored opaquely
//            (only data.url is read, routes/push.rs::dispatch_push).
//   input:  constructed by routes/pushers.rs::post_pushers_set
//   output: PusherRecord value
//   sideEffects: none
// PusherRecord:end
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PusherRecord {
    pub app_id: String,
    pub pushkey: String,
    pub kind: String,
    pub app_display_name: String,
    pub device_display_name: String,
    pub lang: String,
    /// Opaque client-supplied pusher data, e.g. {"url": "https://gw/_matrix/push/v1/notify", "format": "event_id_only"}.
    pub data: Value,
    /// Registration time (ms since epoch) — echoed back as devices[].pushkey_ts in
    /// outbound notify POSTs per the Push Gateway API.
    pub pushkey_ts: u64,
    /// The device whose session set it.
    pub device_id: String,
}

#[derive(Serialize, Deserialize)]
struct Stored {
    user_id: String,
    #[serde(flatten)]
    record: PusherRecord,
}

type Pushers = HashMap<(String, String, String), PusherRecord>;

fn key(user_id: &str, record: &PusherRecord) -> (String, String, String) {
    (user_id.to_string(), record.app_id.clone(), record.pushkey.clone())
}

// CONTRACT: Replace the file with `map`, whole or not at all, owner-readable only
// (a pushkey lets its holder wake the phone).
fn write(dir: &Path, map: &Pushers) -> std::io::Result<()> {
    let stored: Vec<Stored> = map
        .iter()
        .map(|(k, record)| Stored { user_id: k.0.clone(), record: record.clone() })
        .collect();
    let tmp = dir.join(format!("{PUSHERS_FILE}.tmp"));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&tmp)?;
    file.write_all(&serde_json::to_vec(&stored)?)?;
    file.sync_all()?;
    std::fs::rename(&tmp, dir.join(PUSHERS_FILE))?;
    // A directory cannot be opened for a sync elsewhere.
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

impl AppState {
    // change_pushers:start
    //   purpose: Every change of the set: on disk first, then in memory.
    //   input:  change — edits the map
    //   output: Err when it could not be stored; the set is then unchanged
    //   sideEffects: rewrites pushers.json when something changed
    // change_pushers:end
    pub fn change_pushers(&self, change: impl FnOnce(&mut Pushers)) -> Result<(), String> {
        let mut guard = self.push.pushers.lock().map_err(|e| e.to_string())?;
        let mut next = guard.clone();
        change(&mut next);
        if next == *guard {
            return Ok(());
        }
        if let Some(dir) = self.persist.data_dir.as_deref() {
            crate::persist::off_executor(|| write(dir, &next)).map_err(|e| format!("pushers: {e}"))?;
        }
        *guard = next;
        Ok(())
    }

    // CONTRACT: Upsert by (user, app_id, pushkey), the spec's pusher identity.
    pub fn set_pusher(&self, user_id: &str, record: PusherRecord) -> Result<(), String> {
        self.change_pushers(|map| {
            map.insert(key(user_id, &record), record);
        })
    }

    // CONTRACT: Remove one pusher (POST /pushers/set with kind null).
    pub fn delete_pusher(&self, user_id: &str, app_id: &str, pushkey: &str) -> Result<(), String> {
        self.change_pushers(|map| {
            map.remove(&(user_id.to_string(), app_id.to_string(), pushkey.to_string()));
        })
    }

    // CONTRACT: Every pusher of `user_id` (GET /pushers, dispatch_push).
    pub fn pushers_for_user(&self, user_id: &str) -> Vec<PusherRecord> {
        let Ok(guard) = self.push.pushers.lock() else {
            return Vec::new();
        };
        guard
            .iter()
            .filter(|((uid, _, _), _)| uid == user_id)
            .map(|(_, rec)| rec.clone())
            .collect()
    }

    // CONTRACT: Read pushers.json at startup; absent means none were set.
    pub fn load_pushers(&self, dir: &Path) {
        let path = dir.join(PUSHERS_FILE);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(e) => {
                mrgd_core::wall_eprintln!("[matrix-hs] pushers: read {}: {e}", path.display());
                return;
            }
        };
        let stored: Vec<Stored> = match serde_json::from_slice(&bytes) {
            Ok(stored) => stored,
            Err(e) => {
                mrgd_core::wall_eprintln!("[matrix-hs] pushers: parse {}: {e}", path.display());
                return;
            }
        };
        if let Ok(mut guard) = self.push.pushers.lock() {
            for s in stored {
                guard.insert(key(&s.user_id, &s.record), s.record);
            }
        }
    }
}
