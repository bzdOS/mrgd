// START_AI_HEADER
// MODULE: src/sweep_alloc.rs
// PURPOSE: Per-site allocation accounting for the cluster sweep path — the bytes that
//          `catchup_pass` (src/main.rs) and `merge_catchup_delta` allocate while walking
//          every known room, so the step amplitude of a sweep can be attributed to places
//          instead of guessed at. Window-D measurements showed the peak of a sweep growing
//          with the number of EVENTS in rooms while staying flat when twelve EMPTY rooms
//          were added, which pointed here: three `HashSet<String>` rebuilds per room per
//          sweep (`known_ids`, `before_ids`, `after_ids`) each clone every event_id.
//          Those three are gone (commit 1c78791); what the live window left unattributed is
//          now attributed too: the two sites the residual actually sits in —
//          `delta_from_bytes` (parsing every reply blob into owned PDUs) and
//          `apply_delta_verified` (re-hashing and re-cloning every PDU on the way in).
//          Each of those two sites also records an INPUT gauge, so a summary can print
//          bytes-in next to bytes-out: the residual was measured at 46-72x the reply
//          payload, which is an amplification claim, and an amplification claim needs a
//          denominator on the same line or it is just a big number.
//          This module only COUNTS; it changes no behaviour and allocates nothing itself.
//          Counters are plain relaxed atomics, so the cost on the hot path is a few adds.
// PUBLIC_API: Site, Scope, add, add_str_set, calibrate_input, input_bytes, snapshot, reset, totals, format_summary
// END_AI_HEADER

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

/// Per-entry overhead of a `HashSet<String>` bucket: `String` header is 24 bytes on
/// 64-bit, hashbrown stores one control byte per bucket and load factor is 7/8, so a set
/// entry costs ~48 bytes of table on top of the string's own heap bytes. Used only for
/// estimation and stated as such in every summary this module prints.
pub const HASH_SET_ENTRY_OVERHEAD: u64 = 48;

/// One allocation site inside the sweep path.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Site {
    /// `catchup_pass`: `sample.key_expr().as_str().to_string()` per reply.
    ReplyKeyString,
    /// `catchup_pass`: `sample.payload().to_bytes()` per reply.
    PayloadBytes,
    /// `catchup_pass`: `converged.insert(room_id.to_string())` per room.
    ConvergedRoomId,
    /// `merge_catchup_delta`: the `known_ids` rebuild (one `event_id` clone per timeline entry).
    KnownIds,
    /// `merge_catchup_delta`: the `before_ids` rebuild (one `event_id` clone per log PDU).
    BeforeIds,
    /// `merge_catchup_delta`: the `after_ids` rebuild (one `event_id` clone per log PDU).
    AfterIds,
    /// `merge_catchup_delta`: `serde_json::from_slice(&pdu.content)` input size per new PDU.
    JsonContentParse,
    /// `merge_catchup_delta`: the small Vec of candidate PDU references kept across the
    /// merge (replaces the two full-room id sets; kept so the accounting stays complete).
    CandidateRefs,
    /// `delta_from_bytes`: owned heap built while parsing one reply blob — the `Vec<Pdu>`
    /// table plus every String/Vec field it moves out of the wire format. This and
    /// `ApplyDeltaVerified` are the two sites the post-1c78791 residual sits in.
    DeltaFromBytes,
    /// `apply_delta_verified`: per PDU — the canonical bytes hashed for `compute_id`, the
    /// base64 + `format!` id strings it returns, the `event_id` clone made for the entry
    /// API, and the full PDU clone when the event was not held yet.
    ApplyDeltaVerified,
    /// `catchup_pass`: one `session.get` issued. Counts the cost of ASKING, which no
    /// byte site can see: a pass that asks nothing spends nothing on replies, so
    /// without this counter "payload fell to zero" and "we stopped asking" look alike.
    CatchupQueries,
}

impl Site {
    pub const ALL: [Site; 11] = [
        Site::ReplyKeyString,
        Site::PayloadBytes,
        Site::ConvergedRoomId,
        Site::KnownIds,
        Site::BeforeIds,
        Site::AfterIds,
        Site::JsonContentParse,
        Site::CandidateRefs,
        Site::CatchupQueries,
        Site::DeltaFromBytes,
        Site::ApplyDeltaVerified,
    ];

    /// Sites that carry an INPUT gauge (bytes handed to the function, next to the bytes
    /// it allocated). Printed as `name=outB(in=inB)` so one token stays one site.
    pub const CALIBRATED: [Site; 2] = [Site::DeltaFromBytes, Site::ApplyDeltaVerified];

    pub fn as_str(self) -> &'static str {
        match self {
            Site::ReplyKeyString => "catchup.reply_key_string",
            Site::PayloadBytes => "catchup.payload_bytes",
            Site::ConvergedRoomId => "catchup.converged_room_id",
            Site::KnownIds => "merge.known_ids",
            Site::BeforeIds => "merge.before_ids",
            Site::AfterIds => "merge.after_ids",
            Site::JsonContentParse => "merge.json_content_parse",
            Site::CandidateRefs => "merge.candidate_refs",
            Site::CatchupQueries => "catchup.queries",
            Site::DeltaFromBytes => "catchup.delta_from_bytes",
            Site::ApplyDeltaVerified => "merge.apply_delta_verified",
        }
    }

    fn counter(self) -> &'static AtomicU64 {
        match self {
            Site::ReplyKeyString => &REPLY_KEY,
            Site::PayloadBytes => &PAYLOAD,
            Site::ConvergedRoomId => &CONVERGED,
            Site::KnownIds => &KNOWN_IDS,
            Site::BeforeIds => &BEFORE_IDS,
            Site::AfterIds => &AFTER_IDS,
            Site::JsonContentParse => &JSON_PARSE,
            Site::CandidateRefs => &CANDIDATE_REFS,
            Site::CatchupQueries => &CATCHUP_QUERIES,
            Site::DeltaFromBytes => &DELTA_FROM_BYTES,
            Site::ApplyDeltaVerified => &APPLY_DELTA_VERIFIED,
        }
    }
}

static REPLY_KEY: AtomicU64 = AtomicU64::new(0);
static PAYLOAD: AtomicU64 = AtomicU64::new(0);
static CONVERGED: AtomicU64 = AtomicU64::new(0);
static KNOWN_IDS: AtomicU64 = AtomicU64::new(0);
static BEFORE_IDS: AtomicU64 = AtomicU64::new(0);
static AFTER_IDS: AtomicU64 = AtomicU64::new(0);
static JSON_PARSE: AtomicU64 = AtomicU64::new(0);
static CANDIDATE_REFS: AtomicU64 = AtomicU64::new(0);
/// One per `session.get` issued this pass; see `Site::CatchupQueries`.
static CATCHUP_QUERIES: AtomicU64 = AtomicU64::new(0);
static DELTA_FROM_BYTES: AtomicU64 = AtomicU64::new(0);
static APPLY_DELTA_VERIFIED: AtomicU64 = AtomicU64::new(0);

/// INPUT gauges: bytes handed to the two calibrated sites since the last `reset`.
/// Kept out of `Site::ALL` on purpose — they are denominators, not allocations, and
/// adding them to `totals()` would double-count the very thing they calibrate.
static DELTA_FROM_BYTES_IN: AtomicU64 = AtomicU64::new(0);
static APPLY_DELTA_VERIFIED_IN: AtomicU64 = AtomicU64::new(0);

/// Rooms and replies seen since the last `reset`, so a summary can state per-cycle
/// denominators next to the byte totals.
static ROOMS: AtomicU64 = AtomicU64::new(0);
static REPLIES: AtomicU64 = AtomicU64::new(0);

/// Per-thread capture used by `Scope`. `None` outside a scope, so production threads pay
/// one thread-local check per `add` and nothing else.
struct Local {
    sites: [u64; 11],
    inputs: [u64; 2],
}

thread_local! {
    static LOCAL: std::cell::RefCell<Option<Local>> = const { std::cell::RefCell::new(None) };
}

fn site_index(site: Site) -> usize {
    Site::ALL.iter().position(|s| *s == site).unwrap_or(0)
}

/// Scope:start
///   purpose: Measurement window private to the creating thread. While alive, every
///            `add` / `calibrate_input` made ON THIS THREAD is also recorded locally;
///            allocations by other threads (parallel tests) never reach it. The global
///            counters are updated exactly as before, so production output is unchanged.
///   input:  none (see `Scope::begin`)
///   output: guard; dropping it ends the capture
///   sideEffects: installs / clears a thread-local capture
/// Scope:end
pub struct Scope {
    _not_send: std::marker::PhantomData<*const ()>,
}

impl Scope {
    /// begin:start
    ///   purpose: Start a thread-local capture, zeroed. Replaces any capture already open
    ///            on this thread.
    ///   input:  none
    ///   output: Scope
    ///   sideEffects: sets the thread-local capture
    /// begin:end
    pub fn begin() -> Scope {
        LOCAL.with(|l| {
            *l.borrow_mut() = Some(Local { sites: [0; 11], inputs: [0; 2] });
        });
        Scope { _not_send: std::marker::PhantomData }
    }

    /// scope_snapshot:start
    ///   purpose: Per-site bytes captured on this thread since `begin`, in `Site::ALL` order.
    ///   input:  self
    ///   output: Vec<(Site, u64)>
    ///   sideEffects: none
    /// scope_snapshot:end
    pub fn snapshot(&self) -> Vec<(Site, u64)> {
        LOCAL.with(|l| {
            let l = l.borrow();
            Site::ALL
                .iter()
                .map(|s| (*s, l.as_ref().map_or(0, |x| x.sites[site_index(*s)])))
                .collect()
        })
    }

    /// scope_input_bytes:start
    ///   purpose: Input gauge of a calibrated site captured on this thread; 0 for others.
    ///   input:  self, site
    ///   output: u64
    ///   sideEffects: none
    /// scope_input_bytes:end
    pub fn input_bytes(&self, site: Site) -> u64 {
        LOCAL.with(|l| {
            let l = l.borrow();
            match (l.as_ref(), site) {
                (Some(x), Site::DeltaFromBytes) => x.inputs[0],
                (Some(x), Site::ApplyDeltaVerified) => x.inputs[1],
                _ => 0,
            }
        })
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        let _ = LOCAL.try_with(|l| *l.borrow_mut() = None);
    }
}

/// add:start
///   purpose: Record `bytes` allocated at `site`. Relaxed ordering: these counters are
///            statistics for a report, never synchronisation.
///   input:  site — allocation site; bytes — estimated heap bytes
///   output: ()
///   sideEffects: increments one global counter (and this thread's `Scope`, if open)
/// add:end
#[inline]
pub fn add(site: Site, bytes: u64) {
    site.counter().fetch_add(bytes, Ordering::Relaxed);
    let _ = LOCAL.try_with(|l| {
        if let Some(x) = l.borrow_mut().as_mut() {
            x.sites[site_index(site)] += bytes;
        }
    });
}

/// add_str_set:start
///   purpose: Record a `HashSet<String>` rebuild: `entries` cloned ids whose own bytes
///            are `string_bytes`, plus `HASH_SET_ENTRY_OVERHEAD` per entry for the table.
///   input:  site, entries, string_bytes
///   output: ()
///   sideEffects: increments one global counter
/// add_str_set:end
#[inline]
pub fn add_str_set(site: Site, entries: u64, string_bytes: u64) {
    add(
        site,
        string_bytes + entries.saturating_mul(HASH_SET_ENTRY_OVERHEAD),
    );
}

/// calibrate_input:start
///   purpose: Record the bytes handed to a calibrated site — the reply blob
///            `delta_from_bytes` parses, or the PDU bytes `apply_delta_verified` walks —
///            so the summary can print bytes-in next to the bytes it allocated. A
///            residual that reads "46x the payload" is an amplification claim; without
///            the denominator on the same line it is an unexplained number.
///   input:  site — must be one of `Site::CALIBRATED`; bytes — input bytes for this call
///   output: ()
///   sideEffects: increments one input gauge; ignored for uncalibrated sites
/// calibrate_input:end
#[inline]
pub fn calibrate_input(site: Site, bytes: u64) {
    match site {
        Site::DeltaFromBytes => DELTA_FROM_BYTES_IN.fetch_add(bytes, Ordering::Relaxed),
        Site::ApplyDeltaVerified => APPLY_DELTA_VERIFIED_IN.fetch_add(bytes, Ordering::Relaxed),
        _ => return,
    };
    let idx = if site == Site::DeltaFromBytes { 0 } else { 1 };
    let _ = LOCAL.try_with(|l| {
        if let Some(x) = l.borrow_mut().as_mut() {
            x.inputs[idx] += bytes;
        }
    });
}

/// input_bytes:start
///   purpose: Input gauge of a calibrated site since the last `reset`; 0 for the others.
///   input:  site
///   output: u64
///   sideEffects: none
/// input_bytes:end
#[inline]
pub fn input_bytes(site: Site) -> u64 {
    match site {
        Site::DeltaFromBytes => DELTA_FROM_BYTES_IN.load(Ordering::Relaxed),
        Site::ApplyDeltaVerified => APPLY_DELTA_VERIFIED_IN.load(Ordering::Relaxed),
        _ => 0,
    }
}

/// count_room:start
///   purpose: Note that one more room was merged in this cycle.
///   input:  ()
///   output: ()
///   sideEffects: increments ROOMS
/// count_room:end
#[inline]
pub fn count_room() {
    ROOMS.fetch_add(1, Ordering::Relaxed);
}

/// count_reply:start
///   purpose: Note one more cluster reply consumed in this cycle.
///   input:  ()
///   output: ()
///   sideEffects: increments REPLIES
/// count_reply:end
#[inline]
pub fn count_reply() {
    REPLIES.fetch_add(1, Ordering::Relaxed);
}

/// snapshot:start
///   purpose: Read all counters without resetting them.
///   input:  ()
///   output: Vec<(Site, u64)> in `Site::ALL` order
///   sideEffects: none
/// snapshot:end
pub fn snapshot() -> Vec<(Site, u64)> {
    Site::ALL
        .iter()
        .map(|s| (*s, s.counter().load(Ordering::Relaxed)))
        .collect()
}

/// reset:start
///   purpose: Zero every counter so the next measurement covers exactly one sweep cycle.
///   input:  ()
///   output: ()
///   sideEffects: clears all counters
/// reset:end
pub fn reset() {
    for s in Site::ALL {
        s.counter().store(0, Ordering::Relaxed);
    }
    ROOMS.store(0, Ordering::Relaxed);
    REPLIES.store(0, Ordering::Relaxed);
    DELTA_FROM_BYTES_IN.store(0, Ordering::Relaxed);
    APPLY_DELTA_VERIFIED_IN.store(0, Ordering::Relaxed);
}

/// rooms:start
///   purpose: Rooms merged since the last `reset`.
///   input:  none
///   output: u64
///   sideEffects: none
/// rooms:end
pub fn rooms() -> u64 {
    ROOMS.load(Ordering::Relaxed)
}

/// replies:start
///   purpose: Replies consumed since the last `reset`.
///   input:  none
///   output: u64
///   sideEffects: none
/// replies:end
pub fn replies() -> u64 {
    REPLIES.load(Ordering::Relaxed)
}

/// totals:start
///   purpose: Sum of all site counters since the last `reset`.
///   input:  none
///   output: u64
///   sideEffects: none
/// totals:end
pub fn totals() -> u64 {
    snapshot().iter().map(|(_, v)| *v).sum()
}

/// is_empty_line:start
///   purpose: True when a summary describes a pass that did nothing: no room merged, no
///            reply consumed, and at most the two bytes an empty query key leaves behind.
///            Such a pass is the quiet branch of the sweep, and its line must not be
///            printed on the ordinary path (the soak diagnostics sit on the NON-empty
///            lines, which keep printing exactly as before).
///   input:  rooms, replies, total bytes
///   output: bool
///   sideEffects: none
/// is_empty_line:end
pub fn is_empty_line(rooms: u64, replies: u64, total: u64) -> bool {
    rooms == 0 && replies == 0 && total <= 2
}

/// format_summary:start
///   purpose: One line suitable for the node log: every site with its bytes, the total,
///            and the per-room / per-reply denominators. Deterministic site order so two
///            runs can be diffed line by line. A calibrated site prints as
///            `name=outB(in=inB)` — still one token and one site, with the input the
///            output can be divided by.
///   input:  label — what the cycle was (e.g. "sweep")
///   output: String, no trailing newline
///   sideEffects: none
/// format_summary:end
/// The sweep-alloc line for a pass that is about to start, or that asked nothing.
///
/// Reset and format in ONE call on purpose. A line has to describe one pass: a line
/// formatted without resetting first carries the previous pass's bytes, which is how a
/// skipped pass came to print the previous full pass — 525 105 B under a [skip] label —
/// and made "asked nothing" look like the most expensive line in the log.
pub fn reset_and_format(label: &str) -> String {
    reset();
    format_summary(label)
}

pub fn format_summary(label: &str) -> String {
    format_line(label, rooms(), replies(), snapshot(), input_bytes)
}

/// format_summary_if_worth_it:start
///   purpose: The ordinary-path summary: an empty pass prints nothing, a non-empty one
///            prints exactly what `format_summary` always printed. The empty-pass check
///            runs on the counters BEFORE formatting, so the soak diagnostics that read
///            the non-empty lines are unchanged. `MATRIX_HS_SWEEP_ALLOC_EMPTY=1` keeps the
///            empty lines for a deliberate measurement.
///   input:  label — what the cycle was
///   output: Option<String>; None when the pass was empty and the env gate is off
///   sideEffects: none
/// format_summary_if_worth_it:end
pub fn format_summary_if_worth_it(label: &str) -> Option<String> {
    if std::env::var_os("MATRIX_HS_SWEEP_ALLOC_EMPTY").is_some() {
        return Some(format_summary(label));
    }
    format_line_if_worth_it(label, rooms(), replies(), snapshot(), input_bytes)
}

/// format_line_if_worth_it:start
///   purpose: `format_line` for a pass that did something; None for an empty one, so the
///            caller can skip printing it. Same rendering as `format_line` otherwise.
///   input:  label, rooms, replies, snap, input_bytes
///   output: Option<String>
///   sideEffects: none
/// format_line_if_worth_it:end
pub fn format_line_if_worth_it(
    label: &str,
    rooms: u64,
    replies: u64,
    snap: Vec<(Site, u64)>,
    input_bytes: impl Fn(Site) -> u64,
) -> Option<String> {
    let total: u64 = snap.iter().map(|(_, v)| *v).sum();
    if is_empty_line(rooms, replies, total) {
        return None;
    }
    Some(format_line(label, rooms, replies, snap, input_bytes))
}

/// Renders one summary line from explicit values; `format_summary` feeds it the global
/// counters, a thread-local `Scope` can feed it its own capture.
pub fn format_line(
    label: &str,
    rooms: u64,
    replies: u64,
    snap: Vec<(Site, u64)>,
    input_bytes: impl Fn(Site) -> u64,
) -> String {
    let total: u64 = snap.iter().map(|(_, v)| *v).sum();
    let mut sites = String::new();
    for (site, bytes) in snap {
        if Site::CALIBRATED.contains(&site) {
            let _ = write!(
                sites,
                " {}={}B(in={}B)",
                site.as_str(),
                bytes,
                input_bytes(site)
            );
        } else {
            let _ = write!(sites, " {}={}B", site.as_str(), bytes);
        }
    }
    crate::wall_format!(
        "[matrix-hs] sweep-alloc {label}: rooms={rooms} replies={replies} total={total}B{sites}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    // observ_wall_sweep_line:start
    //   purpose: The sweep-alloc summary ends in its wall mark, after the site list.
    //   input:  one site with bytes
    //   output: assertions on the line
    //   sideEffects: none
    // observ_wall_sweep_line:end
    #[test]
    fn observ_wall_sweep_line() {
        let site = Site::CALIBRATED[0];
        let line = format_line("t", 1, 2, vec![(site, 5)], |_| 4);
        let (head, wall) = line.rsplit_once(" wall=").expect("wall mark");
        assert!(head.starts_with("[matrix-hs] sweep-alloc t: rooms=1 replies=2 total=5B "), "{line}");
        assert!(head.ends_with("=5B(in=4B)"), "{line}");
        assert!(wall.parse::<u64>().is_ok(), "{line}");
    }
}
