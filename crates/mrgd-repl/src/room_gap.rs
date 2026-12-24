// START_AI_HEADER
// MODULE: mrgd-repl/src/room_gap.rs
// PURPOSE: A node that holds an event whose ancestor it never got asks its peers
//          for the ancestor until it has it, and says so meanwhile.
// INTENT: Publications can be lost (a subscription a peer learns of late, a
//         dropped link); RoomLog hides everything after a lost event, so without
//         this the node stays behind without a word. Events are never shown
//         before their ancestors. No task keeps the state alive: all of them
//         end when it is dropped.
// DEPENDENCIES: zenoh, serde_json, AppState, ClusterState, substrate::matrix_events
// PUBLIC_API: RoomGap, start, GAP_LEAF
// END_AI_HEADER

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use crate::state::{AppState, ClusterState};
use crate::substrate::matrix_events::{delta_from_bytes, delta_to_bytes, RoomLogDelta};

/// The last segment of the key a gap is asked on: "<prefix>/<room>/gap".
pub const GAP_LEAF: &str = "gap";
/// Ids in one question, and events in one answer.
const BATCH: usize = 64;
const TICK: Duration = Duration::from_millis(500);
const FIRST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);
const ANSWER_WAIT: Duration = Duration::from_secs(5);
/// A new room is asked for its newest events this long after it appears: a gap
/// it shows is asked about first, and its stored events have replayed.
const NEWEST_AFTER: Duration = Duration::from_secs(3);
/// The longest pause before asking for newest events again: the periodic
/// catch-up covers the same ground, so this one may be slow.
const NEWEST_LONGEST_WAIT: Duration = Duration::from_secs(300);
/// The question, with nobody answering the gap key, that also asks for the whole
/// history (peers that do not know the gap key serve it), and how often again.
const HISTORY_FIRST: u32 = 3;
const HISTORY_EVERY: u32 = 10;

/// A room with events waiting for an ancestor, as status reports it.
#[derive(Debug, Clone, serde::Serialize)]
pub struct RoomGap {
    pub room_id: String,
    /// Events held back.
    pub waiting: usize,
    /// Ancestors not held.
    pub missing: Vec<String>,
    /// Questions sent since `missing` last changed.
    pub asked: u32,
}

// A question's task, ended with whoever waits for it.
struct Flight(tokio::task::JoinHandle<bool>);

impl Drop for Flight {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Pending {
    due: Instant,
    wait: Duration,
    /// The question in flight; one at a time for a room.
    ask: Option<Flight>,
}

impl Pending {
    fn at(due: Instant) -> Self {
        Pending { due, wait: FIRST_WAIT, ask: None }
    }
}

// start:start
//   purpose: Serve other nodes' gap questions and watch this node's rooms.
//   input:  state with a cluster
//   sideEffects: one queryable and two tasks; both end with the state
// start:end
pub fn start(state: &Arc<AppState>) {
    let Some(cluster) = state.cluster.as_ref() else {
        return;
    };
    let session = cluster.session();
    let prefix = cluster.key_prefix().to_string();
    tokio::spawn(serve(
        Arc::downgrade(state),
        session.clone(),
        prefix.clone(),
        cluster.shutdown_signal(),
    ));
    tokio::spawn(watch(Arc::downgrade(state), session, prefix, cluster.shutdown_signal()));
}

// CONTRACT: Answer "<prefix>/<room>/gap" with the wanted events this node holds
// and their ancestors; an empty delta when it holds none of them.
async fn serve(
    state: Weak<AppState>,
    session: zenoh::Session,
    prefix: String,
    mut shutdown: tokio::sync::watch::Receiver<()>,
) {
    let wild = format!("{prefix}/*/{GAP_LEAF}");
    let queryable = session
        .declare_queryable(&wild)
        .allowed_origin(zenoh::sample::Locality::Remote)
        .await;
    let queryable = match queryable {
        Ok(q) => q,
        Err(e) => {
            mrgd_core::wall_eprintln!("[matrix-hs] room gap: declare_queryable({wild}): {e}");
            return;
        }
    };
    loop {
        let query = tokio::select! {
            query = queryable.recv_async() => match query {
                Ok(query) => query,
                Err(_) => return,
            },
            _ = shutdown.changed() => return,
        };
        let Some(state) = state.upgrade() else { return };
        let Some(room_id) =
            ClusterState::room_from_key(query.key_expr().as_str(), &prefix, GAP_LEAF)
        else {
            continue;
        };
        let wanted: Vec<String> = query
            .payload()
            .and_then(|p| serde_json::from_slice(&p.to_bytes()).ok())
            .unwrap_or_default();
        let wanted = &wanted[..wanted.len().min(BATCH)];
        let Some(mut delta) = state.lock_rooms().get(&room_id).map(|l| l.ancestry(wanted, BATCH))
        else {
            continue;
        };
        // A RAM window leaves older events on disk only.
        if delta.pdus.len() < wanted.len() && state.roomlog_ram_window > 0 {
            if let Some(dir) = state.persist.data_dir.clone() {
                let room = room_id.clone();
                let stored = crate::persist::off_executor(move || {
                    crate::persist::read_room_journal_delta(&dir, &room)
                });
                delta.pdus.extend(
                    stored.pdus.into_iter().filter(|p| wanted.contains(&p.event_id)),
                );
            }
        }
        if let Err(e) = query.reply(query.key_expr().clone(), delta_to_bytes(&delta)).await {
            mrgd_core::wall_eprintln!("[matrix-hs] room gap: reply for {room_id}: {e}");
        }
    }
}

// CONTRACT: Keep ClusterState::gaps equal to what the room logs wait for, and
// ask for it: at once after progress, then at doubling intervals. Each room is
// also asked once for its newest events when it appears (stored rooms replay in
// the background): a node that fell behind without holding anything later would
// otherwise not know.
async fn watch(
    weak: Weak<AppState>,
    session: zenoh::Session,
    prefix: String,
    mut shutdown: tokio::sync::watch::Receiver<()>,
) {
    let mut sizes: HashMap<String, u64> = HashMap::new();
    let mut pending: HashMap<String, Pending> = HashMap::new();
    let mut newest: HashMap<String, Pending> = HashMap::new();
    loop {
        tokio::select! {
            _ = tokio::time::sleep(TICK) => {}
            _ = shutdown.changed() => return,
        }
        let Some(state) = weak.upgrade() else { return };
        let Some(cluster) = state.cluster.clone() else { return };
        for room_id in scan(&state, &cluster, &mut sizes, &mut pending) {
            newest.insert(room_id, Pending::at(Instant::now() + NEWEST_AFTER));
        }
        let now = Instant::now();
        let ask = |gap: RoomGap| {
            let ask = Ask {
                state: weak.clone(),
                cluster: cluster.clone(),
                session: session.clone(),
                prefix: prefix.clone(),
                gap,
            };
            Flight(tokio::spawn(ask.run()))
        };
        for (room_id, p) in pending.iter_mut() {
            if p.due > now || p.ask.as_ref().is_some_and(|a| !a.0.is_finished()) {
                continue;
            }
            let Some(gap) = cluster.gaps.lock().ok().and_then(|mut gaps| {
                gaps.get_mut(room_id).map(|g| {
                    g.asked += 1;
                    g.clone()
                })
            }) else {
                continue;
            };
            p.due = now + p.wait;
            p.wait = (p.wait * 2).min(LONGEST_WAIT);
            mrgd_core::wall_eprintln!(
                "[matrix-hs] room gap: room={room_id} waiting={} missing={} (of {}) asked={}",
                gap.waiting,
                gap.missing.first().map(String::as_str).unwrap_or("?"),
                gap.missing.len(),
                gap.asked
            );
            p.ask = Some(ask(gap));
        }
        let mut answered = Vec::new();
        for (room_id, p) in newest.iter_mut() {
            if p.ask.as_ref().is_some_and(|a| !a.0.is_finished()) {
                continue;
            }
            if let Some(mut done) = p.ask.take() {
                if (&mut done.0).await.unwrap_or(false) {
                    answered.push(room_id.clone());
                    continue;
                }
            }
            if p.due <= now {
                p.due = now + p.wait;
                p.wait = (p.wait * 2).min(NEWEST_LONGEST_WAIT);
                p.ask = Some(ask(RoomGap {
                    room_id: room_id.clone(),
                    waiting: 0,
                    missing: Vec::new(),
                    asked: 0,
                }));
            }
        }
        for room_id in answered {
            newest.remove(&room_id);
        }
    }
}

// CONTRACT: Recompute the gap of every room that grew, shrank or had one.
// Returns the rooms seen for the first time.
fn scan(
    state: &AppState,
    cluster: &ClusterState,
    sizes: &mut HashMap<String, u64>,
    pending: &mut HashMap<String, Pending>,
) -> Vec<String> {
    let mut appeared = Vec::new();
    let mut found: Vec<(String, Option<(usize, Vec<String>)>)> = Vec::new();
    {
        let rooms = state.lock_rooms();
        for (room_id, log) in rooms.iter() {
            let changed = sizes.get(room_id) != Some(&log.grown());
            if !changed && !pending.contains_key(room_id) {
                continue;
            }
            // An entry may exist before its first event: that one is the sight.
            if sizes.insert(room_id.clone(), log.grown()).unwrap_or(0) == 0 && log.grown() > 0 {
                appeared.push(room_id.clone());
            }
            let missing: Vec<String> = log.missing_prevs().into_iter().collect();
            let gap = (!missing.is_empty()).then(|| {
                let same = cluster
                    .gaps
                    .lock()
                    .ok()
                    .and_then(|g| {
                        g.get(room_id)
                            .filter(|g| !changed && g.missing == missing)
                            .map(|g| g.waiting)
                    });
                (same.unwrap_or_else(|| log.len() - log.ordered().len()), missing)
            });
            found.push((room_id.clone(), gap));
        }
    }
    let Ok(mut gaps) = cluster.gaps.lock() else { return appeared };
    for (room_id, gap) in found {
        match gap {
            None => {
                pending.remove(&room_id);
                if gaps.remove(&room_id).is_some() {
                    mrgd_core::wall_eprintln!("[matrix-hs] room gap: room={room_id} closed");
                }
            }
            Some((waiting, missing)) => {
                let known = gaps.get(&room_id).filter(|g| g.missing == missing);
                let asked = known.map(|g| g.asked);
                if asked.is_none() {
                    // A moment for a publication still on its way, then ask.
                    let mut next = Pending::at(Instant::now() + TICK);
                    next.ask = pending.remove(&room_id).and_then(|p| p.ask);
                    pending.insert(room_id.clone(), next);
                }
                gaps.insert(
                    room_id.clone(),
                    RoomGap { room_id, waiting, missing, asked: asked.unwrap_or(0) },
                );
            }
        }
    }
    appeared
}

struct Ask {
    state: Weak<AppState>,
    cluster: Arc<ClusterState>,
    session: zenoh::Session,
    prefix: String,
    gap: RoomGap,
}

impl Ask {
    // CONTRACT: Ask all peers for what `gap.missing` names (nothing named: their
    // newest events) and go on while the answers bring older gaps. True when a
    // peer answered.
    async fn run(mut self) -> bool {
        let mut answered = false;
        loop {
            let want: Vec<&String> = self.gap.missing.iter().take(BATCH).collect();
            let Ok(payload) = serde_json::to_vec(&want) else { return answered };
            let held = self.taken_in();
            let answers = self.get(GAP_LEAF, Some(payload)).await;
            answered |= answers > 0;
            // The whole room is heavy: asked rarely.
            if answers == 0 && self.gap.asked % HISTORY_EVERY == HISTORY_FIRST {
                self.get("history", None).await;
            }
            if self.taken_in() <= held {
                return answered;
            }
            let missing = self.state.upgrade().and_then(|state| {
                state.lock_rooms().get(&self.gap.room_id).map(|l| l.missing_prevs())
            });
            match missing {
                Some(m) if !m.is_empty() => self.gap.missing = m.into_iter().collect(),
                _ => return answered,
            }
        }
    }

    fn taken_in(&self) -> u64 {
        self.state.upgrade().map_or(0, |state| {
            state.lock_rooms().get(&self.gap.room_id).map_or(0, |l| l.grown())
        })
    }

    // CONTRACT: One question; answers are merged as catch-up history is
    // (verified, shown only after their ancestors, stored). Returns their number.
    async fn get(&self, leaf: &str, payload: Option<Vec<u8>>) -> usize {
        let room_id = &self.gap.room_id;
        let key = format!(
            "{}/{}/{leaf}",
            self.prefix,
            crate::substrate::keyexpr::encode_segment(room_id)
        );
        let counter = if self.gap.missing.is_empty() {
            &self.cluster.newest_queries
        } else {
            &self.cluster.gap_queries
        };
        counter.fetch_add(1, Ordering::Relaxed);
        let mut query = self
            .session
            .get(&key)
            .target(zenoh::query::QueryTarget::All)
            .consolidation(zenoh::query::ConsolidationMode::None)
            .timeout(ANSWER_WAIT);
        if let Some(payload) = payload {
            query = query.payload(payload);
        }
        let replies = match query.await {
            Ok(r) => r,
            Err(e) => {
                mrgd_core::wall_eprintln!("[matrix-hs] room gap: get {key}: {e}");
                return 0;
            }
        };
        let mut answers = 0;
        while let Ok(reply) = replies.recv_async().await {
            let Ok(sample) = reply.result() else { continue };
            let Some(delta) = delta_from_bytes(&sample.payload().to_bytes()) else {
                continue;
            };
            answers += 1;
            self.merge(delta).await;
        }
        answers
    }

    async fn merge(&self, delta: RoomLogDelta) {
        if delta.pdus.is_empty() {
            return;
        }
        let Some(state) = self.state.upgrade() else { return };
        let room_id = self.gap.room_id.clone();
        let merged = tokio::task::spawn_blocking(move || {
            let dir = state.persist.data_dir.clone();
            let mut stats = Default::default();
            crate::catchup::merge_catchup_delta(&state, &room_id, &delta, dir.as_deref(), &mut stats);
        });
        if let Err(e) = merged.await {
            mrgd_core::wall_eprintln!("[matrix-hs] room gap: merge {}: {e}", self.gap.room_id);
        }
    }
}
