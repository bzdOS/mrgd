// START_AI_HEADER
// MODULE: crates/mrgd-repl/src/account_journal.rs
// PURPOSE: What an account was told is saved stays saved over a restart:
//          account data, room tags, read receipts and fully-read markers,
//          cross-signing keys and signatures, devices, room reports. Each change
//          is a line {"set": kind, "k": [..], "v": value} of account_state.jsonl
//          (next to the deactivations and revocation epochs), written before the
//          change can be read; the last line of a kind and key counts, a null
//          value takes it away. Synced at once, except receipts and markers,
//          which follow the journals' fsync interval. Rewritten at start without
//          the lines a later one replaced. Lines have no "localpart", so an
//          earlier version passes over them.
// DEPENDENCIES: crate::state::AppState, crate::persist
// PUBLIC_API: AccountJournal, AppState::load_account_journal
// END_AI_HEADER

use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use mrgd_core::sync::Mutex;

use serde_json::{json, Value};

use crate::persist::{forget_append_handle, off_executor, read_journal, ACCOUNT_STATE_JOURNAL};
use crate::state::AppState;

#[derive(Default)]
pub struct AccountJournal {
    /// Set while the journals are read back: what is applied then is on disk.
    pub(crate) replaying: AtomicBool,
    /// Held from the line to the change, so that both happen in one order.
    pub(crate) order: Mutex<()>,
}

impl AppState {
    // AppState::remember:start
    //   purpose: Make a change to account state that survives a restart: the
    //            line first, then `apply`.
    //   input:  kind, key, value — the line; durable — sync it now;
    //           changes — whether `value` differs from what is held, asked so
    //           that repeating a write adds no line; apply — the change
    //   output: Err when the line did not reach the disk; nothing changes then
    //   sideEffects: appends to <data_dir>/account_state.jsonl; runs apply
    // AppState::remember:end
    pub(crate) fn remember<R>(
        &self,
        (kind, key, value): (&str, &[&str], Value),
        durable: bool,
        changes: impl FnOnce() -> bool,
        apply: impl FnOnce() -> Result<R, String>,
    ) -> Result<R, String> {
        let journal = &self.account_journal;
        if journal.replaying.load(Ordering::SeqCst) || self.persist.data_dir.is_none() {
            return apply();
        }
        // Off the executor as a whole: waiting for another's sync must not park
        // a worker either.
        off_executor(|| {
            let _order = journal.order.lock().unwrap_or_else(|e| e.into_inner());
            if changes() {
                self.write_account_line(&json!({ "set": kind, "k": key, "v": value }), durable)?;
            }
            apply()
        })
    }

    // AppState::load_account_journal:start
    //   purpose: After the other journals: apply the account state, and rewrite
    //            the file without what later lines replaced.
    //   input:  data_dir
    //   output: Err when the file cannot be read to its end; it is then left as it
    //           is (lines that are not records are kept and reported)
    //   sideEffects: the account state maps; rewrites account_state.jsonl, 0600
    // AppState::load_account_journal:end
    pub fn load_account_journal(&self, data_dir: &Path) -> Result<(), String> {
        let path = data_dir.join(ACCOUNT_STATE_JOURNAL);
        self.load_account_lines(std::fs::File::open(&path), &path)
    }

    fn load_account_lines(&self, source: std::io::Result<impl Read>, path: &Path) -> Result<(), String> {
        let bytes = read_journal(source, path)?;
        let mut lines: Vec<Option<(Vec<u8>, Value)>> = Vec::new();
        let mut last: HashMap<String, usize> = HashMap::new();
        {
            for (line_no, line) in bytes.split(|&b| b == b'\n').enumerate() {
                if line.trim_ascii().is_empty() {
                    continue;
                }
                let rec: Value = serde_json::from_slice(line).unwrap_or(Value::Null);
                let key = if rec["set"].is_string() {
                    Some(format!("{} {}", rec["set"], rec["k"]))
                } else if let Some(who) = rec["localpart"].as_str() {
                    let what = if rec["deactivated"] == true { "gone" } else { "epoch" };
                    Some(format!("{what} {who}"))
                } else {
                    mrgd_core::wall_eprintln!("[matrix-hs] replay: {}: unreadable line {}", path.display(), line_no + 1);
                    None
                };
                if let Some(earlier) = key.and_then(|key| last.insert(key, lines.len())) {
                    lines[earlier] = None;
                }
                lines.push(Some((line.to_vec(), rec)));
            }
        }
        let mut kept = Vec::new();
        for (line, rec) in lines.into_iter().flatten() {
            if rec["set"].is_string() {
                // A closed account takes its settings with it; its keys and
                // devices stay, old messages are checked against them.
                let owner = rec["k"][0].as_str().and_then(|id| id.strip_prefix('@')?.split(':').next());
                if matches!(rec["set"].as_str(), Some("account_data" | "tag"))
                    && owner.is_some_and(|name| self.is_deactivated(name))
                {
                    continue;
                }
                self.apply_account_line(&rec);
                // A null device stays: the account's own line names the device.
                if rec["v"].is_null() && rec["set"] != "device" {
                    continue;
                }
            }
            kept.push(line);
        }
        if let Err(e) = rewrite(path, &kept) {
            mrgd_core::wall_eprintln!("[matrix-hs] compacting {}: {e}", path.display());
        }
        Ok(())
    }

    fn apply_account_line(&self, rec: &Value) {
        let key: Vec<&str> = rec["k"].as_array().map_or_else(Vec::new, |k| k.iter().filter_map(Value::as_str).collect());
        let v = rec["v"].clone();
        let text = |i: usize| v[i].as_str().unwrap_or_default();
        let done = match (rec["set"].as_str().unwrap_or_default(), key.as_slice()) {
            ("account_data", [user, "", kind]) => self.set_account_data_global(user, kind, v.clone()),
            ("account_data", [user, room, kind]) => self.set_account_data_room(user, room, kind, v.clone()),
            ("tag", [user, room, tag]) if v.is_null() => self.delete_room_tag(user, room, tag).map(|_| ()),
            ("tag", [user, room, tag]) => self.set_room_tag(user, room, tag, v.clone()),
            ("receipt", [room, user, kind]) => {
                self.set_receipt(room, user, kind, text(0), v[1].as_u64().unwrap_or(0)).map(|_| ())
            }
            ("fully_read", [room, user]) => self.set_fully_read(room, user, text(0)),
            ("cross_keys", [user, which]) => {
                let one = |name: &str| (*which == name).then(|| v.clone());
                self.set_cross_signing_keys(user, one("master"), one("self_signing"), one("user_signing"))
            }
            ("signature", [user, target]) => self.store_cross_signature(user, target, v.clone()),
            ("device", [user, device]) if v.is_null() => {
                if let Ok(mut devices) = self.devices.lock() {
                    devices.entry(user.to_string()).or_default().remove(*device);
                }
                Ok(())
            }
            ("device", [user, device]) => {
                if let Ok(mut devices) = self.devices.lock() {
                    devices.entry(user.to_string()).or_default().insert(device.to_string());
                }
                Ok(())
            }
            ("report", [room, moderator, ..]) => self.add_room_report(room, moderator, v.clone()),
            (kind, _) => Err(format!("unknown account record {kind:?}")),
        };
        if let Err(e) = done {
            mrgd_core::wall_eprintln!("[matrix-hs] replay: account state: {e}");
        }
    }
}

fn rewrite(path: &Path, lines: &[Vec<u8>]) -> std::io::Result<()> {
    let tmp = path.with_extension("jsonl.tmp");
    let _ = std::fs::remove_file(&tmp);
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&tmp)?;
    for line in lines {
        file.write_all(line)?;
        file.write_all(b"\n")?;
    }
    file.sync_all()?;
    std::fs::rename(&tmp, path)?;
    forget_append_handle(path);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // Gives some of the journal, then fails as a bad disk does.
    struct Breaks(Option<&'static [u8]>);

    impl Read for Breaks {
        fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
            let Some(first) = self.0.filter(|first| !first.is_empty()) else {
                return Err(std::io::Error::other("bad sector"));
            };
            let n = first.len().min(into.len());
            into[..n].copy_from_slice(&first[..n]);
            self.0 = Some(&first[n..]);
            Ok(n)
        }
    }

    #[test]
    fn an_error_in_the_middle_of_a_read_rewrites_nothing() {
        let dir = test_dir::TestDir::new("account-journal-half");
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join(ACCOUNT_STATE_JOURNAL);
        let held = "{\"localpart\":\"a\",\"deactivated\":true}\n{\"localpart\":\"b\",\"epoch\":2}\n";
        std::fs::write(&path, held).expect("journal");
        let state = AppState::new();
        let half = Breaks(Some(b"{\"localpart\":\"a\",\"deactivated\":true}\n"));
        let said = state.load_account_lines(Ok(half), &path).expect_err("refused");
        assert!(said.contains(ACCOUNT_STATE_JOURNAL) && said.contains("bad sector"), "{said}");
        assert_eq!(std::fs::read_to_string(&path).expect("journal"), held);
    }
}
