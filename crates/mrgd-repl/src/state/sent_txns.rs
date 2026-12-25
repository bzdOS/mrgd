// START_AI_HEADER
// MODULE: mrgd-repl/src/state/sent_txns.rs
// PURPOSE: Which event each client transaction id produced: a request repeated
//          after a lost answer gets the same event, and the sending device can
//          recognise its own event.
// INTENT: The id is written into the event's journal line (never into what other
//         readers get), so the table comes back with the replay and there is no
//         second file to keep in step. Node-local, like the session that sent.
// DEPENDENCIES: AppState, serde_json
// PUBLIC_API: SentTxns, TxnKey, TXN_KEY, journal_txn, AppState::echo_txn
// END_AI_HEADER

use std::collections::{BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use mrgd_core::sync::Mutex;

use serde_json::{json, Value};

/// The journal line's private field.
pub const TXN_KEY: &str = "mrgd_txn";
/// Transactions remembered, the oldest forgotten first. A client repeats a
/// request within minutes; this many later sends of one homeserver lie far
/// beyond that, and cost a few megabytes.
const LIMIT: usize = 10_000;
/// Requests take turns by key, over this many locks.
const TURNS: usize = 64;

/// What makes a request the same request.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TxnKey {
    pub user_id: String,
    pub device_id: String,
    pub room_id: String,
    /// The endpoint and its other path parameters.
    pub scope: String,
    pub txn_id: String,
}

// CONTRACT: The value of TXN_KEY for an event sent by this request.
pub fn journal_txn(key: &TxnKey) -> Value {
    json!({ "device_id": key.device_id, "scope": key.scope, "txn_id": key.txn_id })
}

#[derive(Default)]
struct Table {
    by_key: HashMap<TxnKey, (String, u64)>,
    by_event: HashMap<String, TxnKey>,
    /// (timestamp, event_id), oldest first.
    age: BTreeSet<(u64, String)>,
}

pub struct SentTxns {
    table: Mutex<Table>,
    turns: [tokio::sync::Mutex<()>; TURNS],
}

impl Default for SentTxns {
    fn default() -> Self {
        SentTxns {
            table: Mutex::default(),
            turns: std::array::from_fn(|_| tokio::sync::Mutex::new(())),
        }
    }
}

impl SentTxns {
    // CONTRACT: Held from the lookup to the event, so that two equal requests
    // at once make one event.
    pub async fn turn(&self, key: &TxnKey) -> tokio::sync::MutexGuard<'_, ()> {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        self.turns[hasher.finish() as usize % TURNS].lock().await
    }

    // CONTRACT: The event this request already produced.
    pub fn find(&self, key: &TxnKey) -> Option<String> {
        let table = self.table.lock().unwrap_or_else(|e| e.into_inner());
        table.by_key.get(key).map(|(event_id, _)| event_id.clone())
    }

    // note:start
    //   purpose: Remember a journal line's transaction, live or replayed.
    //   input:  event — the client event; txn — its TXN_KEY value
    //   sideEffects: forgets the oldest beyond LIMIT
    // note:end
    pub(crate) fn note(&self, event: &Value, txn: &Value) {
        let text = |v: &Value, name: &str| v.get(name).and_then(Value::as_str).map(str::to_string);
        let (Some(event_id), Some(user_id), Some(room_id), Some(device_id), Some(scope), Some(txn_id)) = (
            text(event, "event_id"),
            text(event, "sender"),
            text(event, "room_id"),
            text(txn, "device_id"),
            text(txn, "scope"),
            text(txn, "txn_id"),
        ) else {
            return;
        };
        let ts = event.get("origin_server_ts").and_then(Value::as_u64).unwrap_or(0);
        let key = TxnKey { user_id, device_id, room_id, scope, txn_id };
        let mut table = self.table.lock().unwrap_or_else(|e| e.into_inner());
        table.age.insert((ts, event_id.clone()));
        table.by_event.insert(event_id.clone(), key.clone());
        table.by_key.insert(key, (event_id, ts));
        while table.age.len() > LIMIT {
            let Some((_, oldest)) = table.age.pop_first() else { break };
            if let Some(key) = table.by_event.remove(&oldest) {
                table.by_key.remove(&key);
            }
        }
    }
}

impl super::AppState {
    // echo_txn:start
    //   purpose: unsigned.transaction_id on the events of a response that this
    //            very device sent, and on no one else's.
    //   input:  events — client events about to be returned; the caller
    //   sideEffects: edits `events`
    // echo_txn:end
    pub fn echo_txn(&self, events: &mut [Value], user_id: &str, device_id: &str) {
        let table = self.sent.table.lock().unwrap_or_else(|e| e.into_inner());
        for event in events {
            let Some(key) = event
                .get("event_id")
                .and_then(Value::as_str)
                .and_then(|id| table.by_event.get(id))
            else {
                continue;
            };
            if key.user_id != user_id || key.device_id != device_id {
                continue;
            }
            if let Some(object) = event.as_object_mut() {
                let unsigned = object.entry("unsigned").or_insert_with(|| json!({}));
                if let Some(unsigned) = unsigned.as_object_mut() {
                    unsigned.insert("transaction_id".into(), Value::String(key.txn_id.clone()));
                }
            }
        }
    }
}
