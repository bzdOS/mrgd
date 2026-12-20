// START_AI_HEADER
// MODULE: matrix-hs/src/requery_backoff.rs
// PURPOSE: Backoff for the mid-life re-query loop (binary's main.rs) so that a peer
//          whose PDUs are systematically rejected (TOFU key mismatch, bad signature)
//          does not get a full-history re-query every MATRIX_HS_CATCHUP_INTERVAL_SECS
//          forever. Each catch-up pass materialises every room's whole history on both
//          sides (main.rs catchup_pass + the history queryable), so a peer that can
//          never be applied is paid for in memory and disk churn for nothing.
//
//          Two pieces, both pure so they can be tested without a cluster:
//            CatchupStats   — per-pass counters (applied / rejected PDUs).
//            RequeryBackoff — doubles the wait while a pass applies nothing and
//                             rejects something, resets to the base interval on any
//                             applied progress, and caps at base × MAX_MULTIPLE.
//          A "peer appeared" event still forces an immediate pass: a healed partition
//          is exactly when the backoff must not hold us back — but the backoff then
//          keeps the FOLLOWING passes from repeating at full rate.
//
//          FullRoundBackoff paces the clock-driven full pass by what it moves: a
//          round that asked keys but answered and merged nothing doubles the wait
//          (cap base × 5), any answer or merge resets it; FullRoundLogThrottle keeps
//          that round's progress line to one per 10 minutes.
//
// DEPENDENCIES: none (std only)
// END_AI_HEADER

/// Per-pass catch-up counters, filled in by the catch-up path and consumed by the
/// backoff. Reset before every pass so each decision sees one pass only.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CatchupStats {
    /// PDUs that verification accepted and that were new to us.
    pub applied: usize,
    /// PDUs refused by signature/sender-binding verification.
    pub rejected: usize,
    /// State events merged into room_state by the catch-up state channel.
    pub state_applied: usize,
    /// State events the LWW applier declined (older or duplicate).
    pub state_skipped: usize,
    /// State events the applier could not use (parse or store error).
    pub state_denied: usize,
    /// Rooms in this node's catch-up set this pass.
    pub rooms: usize,
    /// Query keys the pass sent, across every channel.
    pub asked: usize,
    /// Replies received, summed over rooms.
    pub answered: usize,
    /// Rooms whose reply was merged into local state.
    pub merged: usize,
}

impl CatchupStats {
    pub fn reset(&mut self) {
        *self = CatchupStats::default();
    }

    /// The pass as the full-round backoff and the log throttle see it.
    pub fn round(&self) -> RoundAggregate {
        RoundAggregate {
            rooms: self.rooms,
            asked: self.asked,
            answered: self.answered,
            merged: self.merged,
        }
    }

    /// A pass that rejected something and applied nothing is the "systematic reject"
    /// signal: the peer is answering, we just cannot use a single event it sends.
    pub fn is_systematic_reject(&self) -> bool {
        self.rejected > 0 && self.applied == 0
    }
}

/// Floor between two wildcard passes when no periodic interval is configured at all.
///
/// It paces only the `[skip]` line, never a pass: with
/// `MATRIX_HS_CATCHUP_INTERVAL_SECS=0` the clock trigger is off (see `full_pass_due`)
/// and a node asks for everything only when a peer appears.
pub const CATCHUP_FULL_MIN_INTERVAL_SECS: u64 = 300;

/// Per-room fingerprint: how much the room holds. A change in any of the three means
/// the room can answer differently than it did last pass, so it is worth asking about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoomFingerprint {
    pub events: usize,
    pub state: usize,
    pub timeline: usize,
}

/// What one catch-up pass is allowed to ask for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PassScope {
    /// Wildcard on both channels. Used when a peer appeared, and on the periodic
    /// discovery pass (see `full_pass_due`).
    Full,
    /// Ask only these rooms, by name.
    Targeted(Vec<String>),
    /// Nothing changed since the last completed pass: do not issue a query at all.
    Skip,
}

impl PassScope {
    /// Short name for the sweep-alloc line, so a report says which kind of pass it was.
    pub fn label(&self) -> &'static str {
        match self {
            PassScope::Full => "full",
            PassScope::Targeted(_) => "targeted",
            PassScope::Skip => "skip",
        }
    }
}

/// Decide the scope of one pass. Pure: no clock, no I/O, no locks.
///
/// `full_due` is the discovery question — see `full_pass_due`. It is asked first and
/// it does not consult the dirty set: a wildcard is also how a room we have never
/// heard of gets found, so "nothing moved locally" is exactly when it still matters.
pub fn decide_scope(full_due: bool, dirty: &[String]) -> PassScope {
    if full_due {
        return PassScope::Full;
    }
    if dirty.is_empty() {
        return PassScope::Skip;
    }
    PassScope::Targeted(dirty.to_vec())
}

/// Whether this pass should ask for everything. Pure.
///
/// Two triggers. A peer appeared — immediate, nothing counted, that one predates this
/// function. And the interval elapsed since the last wildcard — a wall clock, and this
/// is the part that changed.
///
/// The rule used to be `peer_grew || (passes_since_full >= 12 && since_full >= interval)`,
/// and the conjunction is where a node stayed empty forever. `passes_since_full` only
/// grows when a pass EXECUTES, so take the order that really happens: the startup pass
/// runs before the peer's handshake lands, so it finds nothing; the loop then takes its
/// peer baseline with that peer already in it, so `peer_grew` is false from then on; and
/// with no local write there is no dirty room, so no pass executes, so the counter stays
/// at 0 and the wildcard never becomes due. The node has a peer, the peer has rooms, and
/// nothing in any log says a convergence was lost. A pass counter cannot cover every
/// order of events; a clock can, because it advances whether or not anybody passed.
///
/// `full_interval` is `MATRIX_HS_CATCHUP_INTERVAL_SECS` (default 300 s). Zero switches
/// the clock trigger off; the peer trigger stays.
pub fn full_pass_due(
    peer_grew: bool,
    since_full: std::time::Duration,
    full_interval: std::time::Duration,
) -> bool {
    if peer_grew {
        return true;
    }
    if full_interval.is_zero() {
        return false;
    }
    since_full >= full_interval
}

/// One poll of the re-query loop, as the planner sees it.
#[derive(Debug, Clone, Copy)]
pub struct PollTick<'a> {
    /// How much wall time this poll accounts for. Added to every clock exactly once,
    /// which is why the loop must not add it anywhere else.
    pub poll: std::time::Duration,
    /// A peer appeared since the previous poll.
    pub peer_grew: bool,
    /// Current backstop delay: the interval the full pass waits right now, which the
    /// zero-progress backoff stretches. Zero means no periodic pacing is configured.
    pub backstop_delay: std::time::Duration,
    /// Rooms whose fingerprint moved since the last completed pass.
    pub dirty: &'a [String],
}

/// What the loop should do with one poll.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PassPlan {
    pub scope: PassScope,
    /// Issue the queries. False for a skip — the branch a quiet node lives in.
    pub execute: bool,
    /// Print the sweep-alloc line although nothing is asked, at most once per
    /// interval: without it, a skip is invisible, and with it every poll it is noise.
    pub report_skip: bool,
    pub full_due: bool,
}

/// Owns the loop's clocks, so their arithmetic is testable without a runtime.
///
/// This exists because the clocks were the bug: a gate above the decision made two
/// thirds of `PassScope` unreachable, and a counter placed next to a 5 s sleep counted
/// polls instead of passes. Both are invisible in a code read and obvious in a test
/// that drives a planner over a simulated hour.
#[derive(Debug, Clone)]
pub struct PassPlanner {
    /// Executed passes since the last wildcard. Skips do not count. Reported, not a
    /// trigger: gating the wildcard on this is what left a node empty forever.
    passes_since_full: u32,
    /// Wall time since the last wildcard.
    since_full: std::time::Duration,
    /// Wall time since the last executed pass. Reset ONLY by an executed pass.
    since_pass: std::time::Duration,
    /// Wall time since the last printed line, executed or skipped.
    since_report: std::time::Duration,
    /// Clock floor between wildcards; zero means the clock trigger is off.
    full_interval: std::time::Duration,
    fulls: u32,
}

impl PassPlanner {
    pub fn new(full_interval: std::time::Duration) -> Self {
        PassPlanner {
            passes_since_full: 0,
            since_full: std::time::Duration::ZERO,
            since_pass: std::time::Duration::ZERO,
            since_report: std::time::Duration::ZERO,
            full_interval,
            fulls: 0,
        }
    }

    // plan:start
    //   purpose: Advance every clock by one poll and decide what this poll does. The
    //            full-pass interval is the backstop delay handed in (the zero-progress
    //            backoff), falling back to the constructed interval when it is zero.
    //   input:  self; tick (poll, peer_grew, backstop_delay, dirty)
    //   output: PassPlan (scope, execute, report_skip, full_due)
    //   sideEffects: advances since_pass / since_full / since_report
    // plan:end
    /// Advance every clock by exactly one poll, then decide. Call once per poll.
    pub fn plan(&mut self, tick: PollTick<'_>) -> PassPlan {
        self.since_pass = self.since_pass.saturating_add(tick.poll);
        self.since_full = self.since_full.saturating_add(tick.poll);
        self.since_report = self.since_report.saturating_add(tick.poll);
        // The full-round backoff arrives as the backstop delay: it is the interval to
        // use now, and the constructed interval is the floor when none is set.
        let full_interval = if tick.backstop_delay.is_zero() {
            self.full_interval
        } else {
            tick.backstop_delay
        };
        let full_due = full_pass_due(tick.peer_grew, self.since_full, full_interval);
        let scope = decide_scope(full_due, tick.dirty);
        let skip = matches!(scope, PassScope::Skip);
        // The [skip] line needs a floor of its own: a switched-off clock trigger leaves
        // full_interval zero, and "report every poll" would put a line in the log every
        // 5 s on a node that is correctly asking nothing.
        let report_interval = if tick.backstop_delay.is_zero() {
            if self.full_interval.is_zero() {
                std::time::Duration::from_secs(CATCHUP_FULL_MIN_INTERVAL_SECS)
            } else {
                self.full_interval
            }
        } else {
            tick.backstop_delay
        };
        PassPlan {
            scope,
            execute: !skip,
            report_skip: skip && self.since_report >= report_interval,
            full_due,
        }
    }

    /// A pass really ran. Only now does the clock since the last pass go back to zero,
    /// and only a wildcard clears the wildcard counters.
    pub fn note_executed(&mut self, full: bool) {
        self.since_pass = std::time::Duration::ZERO;
        self.since_report = std::time::Duration::ZERO;
        if full {
            self.passes_since_full = 0;
            self.since_full = std::time::Duration::ZERO;
            self.fulls = self.fulls.saturating_add(1);
        } else {
            self.passes_since_full = self.passes_since_full.saturating_add(1);
        }
    }

    /// A skip line was printed, so the next one waits out the interval.
    pub fn note_reported(&mut self) {
        self.since_report = std::time::Duration::ZERO;
    }

    pub fn passes_since_full(&self) -> u32 {
        self.passes_since_full
    }

    pub fn since_pass(&self) -> std::time::Duration {
        self.since_pass
    }

    pub fn since_report(&self) -> std::time::Duration {
        self.since_report
    }

    /// Wildcards issued so far. The number to watch: it is the expensive request.
    pub fn fulls(&self) -> u32 {
        self.fulls
    }
}

/// The keys one pass sends on one channel. Never a wildcard: the design asks one concrete
/// key per room of this node's set — the new-layout catch-up leaf
/// `<prefix>/r/<hash>/catchup` when the room's hash is known, else the legacy
/// `<prefix>/<room>/<leaf>` pair for a set room that carries no secret (release N
/// migration, docs/selective-replication.md sections 7, 8). `Targeted` names rooms and
/// therefore asks only those; `Skip` asks nothing.
///
/// `rooms` is `(room_id, room_hash)`; an empty hash marks a room without a secret. A room
/// with a hash is asked for history on `<prefix>/r/<hash>/catchup`, where the selective
/// catch-up queryable serves the signed delta. State is always asked on the room-id key
/// `<prefix>/<room_id>/state`: that is where the state queryable serves the current
/// projection, including a peer's membership written after our restart. Leaving those
/// leaves unqueried for hashed rooms made both a peer's message and a peer's membership
/// PDU unreachable after a restart gap. The room id is one key segment; a `#`/`?`/`*`/`/`
/// inside it is
/// forbidden by the router, and an unescaped `/` would forge a deeper path. Encoded here
/// and decoded by the serving side (room_from_key).
pub fn query_keys(
    prefix: &str,
    leaf: &str,
    scope: &PassScope,
    rooms: &[(String, String)],
) -> Vec<String> {
    let picked: Vec<&(String, String)> = match scope {
        PassScope::Skip => return Vec::new(),
        PassScope::Full => rooms.iter().collect(),
        PassScope::Targeted(names) => rooms
            .iter()
            .filter(|(room_id, _)| names.iter().any(|n| n == room_id))
            .collect(),
    };
    let mut out = Vec::with_capacity(picked.len());
    for (room_id, hash) in picked {
        if leaf == "state" {
            // Both keys for a hashed room: the legacy room-id key is answered from a
            // peer's live room_state projection, and the hash key is answered even when
            // the peer lost its hash->room mapping (it recovers the hash from its own
            // secrets). After a warm restart either side may be the only one carrying
            // a peer's membership PDU, so neither key may be skipped.
            out.push(format!(
                "{prefix}/{}/{leaf}",
                crate::substrate::keyexpr::encode_segment(room_id)
            ));
            if hash.len() == 26 {
                out.push(format!("{prefix}/r/{hash}/{leaf}"));
            }
        } else if hash.len() == 26 {
            // The selective catch-up queryable serves the signed history delta here.
            out.push(format!("{prefix}/r/{hash}/catchup"));
        } else if leaf != "catchup" {
            // A room without a secret keeps only the legacy history/state leaves.
            out.push(format!(
                "{prefix}/{}/{leaf}",
                crate::substrate::keyexpr::encode_segment(room_id)
            ));
        }
    }
    out
}

/// Remembers the last observed fingerprint per room and reports which rooms differ.
#[derive(Debug, Default)]
pub struct DirtyTracker {
    seen: std::collections::HashMap<String, RoomFingerprint>,
}

impl DirtyTracker {
    /// Rooms whose fingerprint moved since the previous call, sorted for a stable
    /// report. The first call reports every room: with nothing observed yet, every
    /// room is potentially new to us.
    pub fn update(
        &mut self,
        observed: impl IntoIterator<Item = (String, RoomFingerprint)>,
    ) -> Vec<String> {
        let mut dirty = Vec::new();
        for (room, fp) in observed {
            match self.seen.get(&room) {
                Some(prev) if *prev == fp => {}
                _ => dirty.push(room.clone()),
            }
            self.seen.insert(room, fp);
        }
        dirty.sort();
        dirty
    }

    /// Forget a room (it is gone); it will be reported dirty if it ever comes back.
    pub fn forget(&mut self, room: &str) {
        self.seen.remove(room);
    }

    /// Rooms currently tracked.
    pub fn tracked(&self) -> usize {
        self.seen.len()
    }
}

// merge_dirty_hints:start
//   purpose: Merge externally announced rooms into the fingerprint-dirty set. A hint
//            names a room the relay just stored a deposit for; it is dirty even when no
//            local fingerprint moved. The result is sorted and deduplicated, the shape
//            the planner's Targeted scope expects.
//   input:  dirty — rooms whose fingerprint moved; hints — announced room ids
//   output: one sorted list, each room once
//   sideEffects: none
// merge_dirty_hints:end
pub fn merge_dirty_hints(dirty: Vec<String>, hints: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut out = dirty;
    for room in hints {
        if !out.contains(&room) {
            out.push(room);
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Ceiling for the backoff, as a multiple of the configured base interval.
pub const MAX_MULTIPLE: u64 = 8;

/// Delay schedule for the mid-life re-query loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequeryBackoff {
    base_secs: u64,
    current_secs: u64,
}

impl RequeryBackoff {
    /// `base_secs` is MATRIX_HS_CATCHUP_INTERVAL_SECS (the old fixed cadence).
    /// A zero base is clamped to 1 s so `delay_secs()` never returns 0 and the loop
    /// can never spin.
    pub fn new(base_secs: u64) -> Self {
        let base = base_secs.max(1);
        RequeryBackoff { base_secs: base, current_secs: base }
    }

    /// Feed the outcome of one finished pass. Any applied progress resets the delay;
    /// a systematic reject doubles it up to the ceiling.
    pub fn note_pass(&mut self, stats: CatchupStats) {
        if stats.is_systematic_reject() {
            let max_secs = self.base_secs.saturating_mul(MAX_MULTIPLE);
            self.current_secs = self.current_secs.saturating_mul(2).min(max_secs).max(self.base_secs);
        } else {
            self.current_secs = self.base_secs;
        }
    }

    /// Seconds the loop must wait before the next backstop-triggered pass.
    pub fn delay_secs(&self) -> u64 {
        self.current_secs
    }
}

/// Ceiling for the zero-progress backoff of full rounds, as a multiple of the base.
pub const FULL_ROUND_MAX_MULTIPLE: u64 = 5;

/// How often the full-round progress line may repeat while a round moves nothing.
pub const FULL_ROUND_LOG_WINDOW_SECS: u64 = 600;

// RoundAggregate:start
//   purpose: What one full round carries into the progress line and the backoff: the
//            rooms in the set, the keys asked, the replies answered and the rooms
//            merged.
//   input:  none
//   output: is_zero_progress() — asked keys with no answer and no merge
//   sideEffects: none
// RoundAggregate:end
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RoundAggregate {
    pub rooms: usize,
    pub asked: usize,
    pub answered: usize,
    pub merged: usize,
}

impl RoundAggregate {
    /// A round that asked keys but answered and merged nothing: the one whose log
    /// line repeats for hours under host pressure.
    pub fn is_zero_progress(&self) -> bool {
        self.asked > 0 && self.answered == 0 && self.merged == 0
    }

    fn absorb(&mut self, other: RoundAggregate) {
        self.rooms += other.rooms;
        self.asked += other.asked;
        self.answered += other.answered;
        self.merged += other.merged;
    }
}

// FullRoundBackoff:start
//   purpose: Slow the clock-driven full pass down while it moves nothing. A full
//            round that asked at least one key and got no answer and no merge
//            doubles the wait, up to base × FULL_ROUND_MAX_MULTIPLE; a round that
//            answered or merged anything is back to the base at once. A round that
//            asked nothing says nothing about the peer, so it leaves the schedule
//            alone.
//   input:  base_secs; then the RoundAggregate of each finished full round
//   output: delay_secs() — the interval the next full pass waits
//   sideEffects: none
// FullRoundBackoff:end
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FullRoundBackoff {
    base_secs: u64,
    current_secs: u64,
}

impl FullRoundBackoff {
    /// `base_secs` is MATRIX_HS_CATCHUP_INTERVAL_SECS. Zero is clamped to 1 s so the
    /// delay is always positive.
    pub fn new(base_secs: u64) -> Self {
        let base = base_secs.max(1);
        FullRoundBackoff { base_secs: base, current_secs: base }
    }

    /// Feed one finished full round.
    pub fn note_round(&mut self, round: RoundAggregate) {
        if round.answered > 0 || round.merged > 0 {
            self.current_secs = self.base_secs;
        } else if round.asked > 0 {
            let cap = self.base_secs.saturating_mul(FULL_ROUND_MAX_MULTIPLE);
            self.current_secs = self
                .current_secs
                .saturating_mul(2)
                .min(cap)
                .max(self.base_secs);
        }
    }

    /// Interval the next full pass waits.
    pub fn delay_secs(&self) -> u64 {
        self.current_secs
    }
}

// FullRoundLogThrottle:start
//   purpose: Keep the full-round lines from repeating while a round moves nothing.
//            With zero progress they print at most once per FULL_ROUND_LOG_WINDOW_SECS;
//            a round with progress prints every time and restarts the window. What
//            is held back is not lost: the aggregate (rooms / asked / answered /
//            merged) accumulates and rides on the next printed line. printed() is
//            the decision of the last round, so the caller's [751-RQ] line can obey
//            the same one.
//   input:  now (time since an arbitrary origin) and the round's RoundAggregate
//   output: Some(aggregate to print), or None when this round's line is throttled
//   sideEffects: remembers the last printed line and the held-back aggregate
// FullRoundLogThrottle:end
#[derive(Debug)]
pub struct FullRoundLogThrottle {
    origin: std::time::Instant,
    last: Option<std::time::Duration>,
    pending: RoundAggregate,
    printed: bool,
}

impl Default for FullRoundLogThrottle {
    fn default() -> Self {
        Self::new()
    }
}

impl FullRoundLogThrottle {
    pub fn new() -> Self {
        FullRoundLogThrottle {
            origin: std::time::Instant::now(),
            last: None,
            pending: RoundAggregate::default(),
            printed: true,
        }
    }

    /// Decide at an explicit time, so a test can drive it over simulated minutes.
    pub fn allow_at(
        &mut self,
        now: std::time::Duration,
        round: RoundAggregate,
    ) -> Option<RoundAggregate> {
        let window = std::time::Duration::from_secs(FULL_ROUND_LOG_WINDOW_SECS);
        let due = match self.last {
            Some(t) if now < t + window => false,
            _ => true,
        };
        if round.is_zero_progress() && !due {
            self.pending.absorb(round);
            self.printed = false;
            return None;
        }
        self.last = Some(now);
        self.printed = true;
        let mut out = round;
        out.absorb(self.pending);
        self.pending = RoundAggregate::default();
        Some(out)
    }

    /// Decide at wall time since this throttle was made.
    pub fn allow(&mut self, round: RoundAggregate) -> Option<RoundAggregate> {
        self.allow_at(self.origin.elapsed(), round)
    }

    /// Did the last round's line print?
    pub fn printed(&self) -> bool {
        self.printed
    }
}

// startup_no_peer_deadline_ms:start
//   purpose: How long the startup loop waits for the first peer: the key-wait time when CONNECT is
//            configured, else peer_wait_ms; 0 disables the wait.
//   input:  connect_configured, peer_wait_ms, key_wait_ms
//   output: deadline in ms
//   sideEffects: none
// startup_no_peer_deadline_ms:end
/// How long the startup loop waits for the FIRST peer to show up.
/// A node with an explicit MATRIX_HS_ZENOH_CONNECT has a peer by configuration, so
/// "no peer after 3 s" is a slow link, not a single-node setup: it waits as long
/// as it would wait for the peer's key (`key_wait_ms`). Without CONNECT the short
/// `peer_wait_ms` stays. `peer_wait_ms == 0` still disables the wait.
pub fn startup_no_peer_deadline_ms(
    connect_configured: bool,
    peer_wait_ms: u64,
    key_wait_ms: u64,
) -> u64 {
    if connect_configured && peer_wait_ms > 0 {
        peer_wait_ms.max(key_wait_ms)
    } else {
        peer_wait_ms
    }
}

/// Quiet time after the first discovery front before a pass may start: fronts that
/// land inside it ride on the same pass.
pub const FRONT_DEBOUNCE: std::time::Duration = std::time::Duration::from_secs(1);
/// Base spacing of Full passes attributed to one peer.
pub const FRONT_PEER_WINDOW_SECS: u64 = 30;
/// Ceiling on passes in any sliding `FRONT_CAP_SPAN`.
pub const FRONT_CAP: usize = 6;
pub const FRONT_CAP_SPAN: std::time::Duration = std::time::Duration::from_secs(60);

// FrontLimiter:start
//   purpose: Pure admission control for catch-up passes triggered by a peer appearing.
//            No clock of its own: every call carries `now` (time since an arbitrary
//            origin), so a test drives it over simulated hours.
//            Rules: a put for a peer already seen is an echo and changes nothing (the
//            first presence token of a zid is the exception: see token_front); a
//            delete clears "seen" and starts nothing; a new front waits FRONT_DEBOUNCE
//            (later fronts inside that wait share the pass); a peer is attributed at
//            most one pass per window (base 30 s, times the backoff multiple); at most
//            FRONT_CAP passes in any FRONT_CAP_SPAN. A front cut by the window or the
//            cap is kept as ONE pending entry per peer, never a queue, and runs when
//            the limit frees.
//   sideEffects: none
// FrontLimiter:end
#[derive(Debug, Clone)]
pub struct FrontLimiter {
    seen: std::collections::HashSet<String>,
    /// Peers whose presence token was already taken as a front (separate from `seen`:
    /// being on the transport, or in the poll's set, does not use up the first token).
    token_seen: std::collections::HashSet<String>,
    /// peer -> earliest time its debounce allows a pass.
    pending: std::collections::BTreeMap<String, std::time::Duration>,
    debounce_end: Option<std::time::Duration>,
    last_full: std::collections::HashMap<String, std::time::Duration>,
    recent: std::collections::VecDeque<std::time::Duration>,
    multiple: u64,
}

impl Default for FrontLimiter {
    fn default() -> Self {
        Self::new()
    }
}

impl FrontLimiter {
    pub fn new() -> Self {
        FrontLimiter {
            seen: Default::default(),
            token_seen: Default::default(),
            pending: Default::default(),
            debounce_end: None,
            last_full: Default::default(),
            recent: Default::default(),
            multiple: 1,
        }
    }

    /// Record a peer as already present (startup baseline) so its token history is an echo.
    pub fn mark_seen(&mut self, peer: &str) {
        self.seen.insert(peer.to_string());
    }

    /// Backoff multiple applied to the per-peer window; clamped to 1..=MAX_MULTIPLE.
    pub fn set_multiple(&mut self, m: u64) {
        self.multiple = m.clamp(1, MAX_MULTIPLE);
    }

    fn window(&self) -> std::time::Duration {
        std::time::Duration::from_secs(FRONT_PEER_WINDOW_SECS.saturating_mul(self.multiple))
    }

    /// A peer appeared. Returns false for an echo (peer already seen).
    pub fn front(&mut self, peer: &str, now: std::time::Duration) -> bool {
        if !self.seen.insert(peer.to_string()) {
            return false;
        }
        if self.pending.contains_key(peer) {
            return true;
        }
        let ready = match self.debounce_end {
            Some(d) if d > now => d,
            _ => {
                let d = now + FRONT_DEBOUNCE;
                self.debounce_end = Some(d);
                d
            }
        };
        self.pending.insert(peer.to_string(), ready);
        true
    }

    /// A presence token of `peer` arrived. The first token of a zid is always a front,
    /// even when the peer is already in `seen` (baseline or poll sighting): the token
    /// says its queryables answer now. It joins the same pending/window/cap rules, so
    /// inside the window it is kept as the one pending entry and runs once when the
    /// window frees. A repeated token of the same zid is an echo.
    pub fn token_front(&mut self, peer: &str, now: std::time::Duration) -> bool {
        if !self.token_seen.insert(peer.to_string()) {
            return false;
        }
        self.seen.insert(peer.to_string());
        if self.pending.contains_key(peer) {
            return true;
        }
        let ready = match self.debounce_end {
            Some(d) if d > now => d,
            _ => {
                let d = now + FRONT_DEBOUNCE;
                self.debounce_end = Some(d);
                d
            }
        };
        self.pending.insert(peer.to_string(), ready);
        true
    }

    /// A peer went away: forget that it was seen (by poll and by token). Starts no pass,
    /// drops no pending one.
    pub fn gone(&mut self, peer: &str) {
        self.seen.remove(peer);
        self.token_seen.remove(peer);
    }

    fn peer_ready_at(&self, peer: &str, ready: std::time::Duration) -> std::time::Duration {
        match self.last_full.get(peer) {
            Some(l) => ready.max(*l + self.window()),
            None => ready,
        }
    }

    /// Absolute time at which a pass is next admissible, or None when nothing is pending.
    fn admissible_at(&self) -> Option<std::time::Duration> {
        let t = self
            .pending
            .iter()
            .map(|(p, r)| self.peer_ready_at(p, *r))
            .min()?;
        if self.recent.len() >= FRONT_CAP {
            let e = self.recent[self.recent.len() - FRONT_CAP];
            return Some(t.max(e + FRONT_CAP_SPAN));
        }
        Some(t)
    }

    /// How long until `due` can next yield; None when idle (no timer needed at all).
    pub fn next_wake(&self, now: std::time::Duration) -> Option<std::time::Duration> {
        self.admissible_at().map(|t| t.saturating_sub(now))
    }

    /// If a pass may run now, take it: returns the peers it is attributed to and books it.
    pub fn due(&mut self, now: std::time::Duration) -> Option<Vec<String>> {
        if self.admissible_at()? > now {
            return None;
        }
        let peers: Vec<String> = self
            .pending
            .iter()
            .filter(|(p, r)| self.peer_ready_at(p, **r) <= now)
            .map(|(p, _)| p.clone())
            .collect();
        if peers.is_empty() {
            return None;
        }
        for p in &peers {
            self.pending.remove(p);
            self.last_full.insert(p.clone(), now);
        }
        self.recent.push_back(now);
        while self.recent.front().is_some_and(|e| *e + FRONT_CAP_SPAN <= now) {
            self.recent.pop_front();
        }
        if self.pending.is_empty() {
            self.debounce_end = None;
        }
        Some(peers)
    }
}

// requery_backoff_test:start
#[cfg(test)]
mod tests {
    use super::*;

    fn s(n: u64) -> std::time::Duration {
        std::time::Duration::from_secs(n)
    }
    fn ms(n: u64) -> std::time::Duration {
        std::time::Duration::from_millis(n)
    }

    /// Run the limiter over simulated time in 100 ms steps, feeding `events` (time, kind,
    /// peer) in order; returns the time of every pass.
    fn simulate(events: &[(std::time::Duration, bool, &str)], until: std::time::Duration) -> Vec<std::time::Duration> {
        let mut l = FrontLimiter::new();
        let mut passes = Vec::new();
        let mut t = std::time::Duration::ZERO;
        let mut i = 0;
        while t <= until {
            while i < events.len() && events[i].0 <= t {
                if events[i].1 {
                    l.front(events[i].2, t);
                } else {
                    l.gone(events[i].2);
                }
                i += 1;
            }
            if l.due(t).is_some() {
                passes.push(t);
            }
            t += ms(100);
        }
        passes
    }

    #[test]
    fn first_token_is_a_front_even_after_mark_seen_repeat_is_an_echo() {
        let mut l = FrontLimiter::new();
        l.mark_seen("a");
        assert!(!l.front("a", s(0)), "poll sighting of a baseline peer is an echo");
        assert!(l.token_front("a", s(1)), "its first token is a front");
        assert!(!l.token_front("a", s(2)), "a repeated token is an echo");
        assert_eq!(l.due(s(2)), Some(vec!["a".to_string()]));
        l.gone("a");
        assert!(l.token_front("a", s(100)), "after a delete the next token is a front again");
    }

    #[test]
    fn token_inside_the_window_runs_once_when_the_window_frees() {
        let mut l = FrontLimiter::new();
        let mut passes = Vec::new();
        let mut t = std::time::Duration::ZERO;
        while t <= s(120) {
            if t == s(0) {
                assert!(l.front("a", t), "poll front at t0");
            }
            if t == s(2) {
                assert!(l.token_front("a", t), "token inside the 30 s window");
            }
            if t == s(5) {
                assert!(!l.token_front("a", t), "repeated token");
            }
            if l.due(t).is_some() {
                passes.push(t);
            }
            t += ms(100);
        }
        assert_eq!(passes, vec![s(1), s(31)], "exactly one extra pass, not before the window frees");
        assert!(passes[1] <= s(30) + FRONT_DEBOUNCE + ms(100));
        assert!(l.next_wake(s(120)).is_none(), "nothing pending afterwards");
    }

    #[test]
    fn front_waits_out_the_debounce() {
        let p = simulate(&[(s(5), true, "a")], s(60));
        assert_eq!(p, vec![s(6)]);
    }

    #[test]
    fn fronts_inside_the_debounce_share_one_pass() {
        let p = simulate(&[(s(5), true, "a"), (ms(5400), true, "b"), (ms(5900), true, "c")], s(60));
        assert_eq!(p, vec![s(6)]);
    }

    #[test]
    fn echo_does_not_extend_the_window_or_start_a_pass() {
        let mut l = FrontLimiter::new();
        assert!(l.front("a", s(0)));
        assert!(!l.front("a", ms(900)), "second put for a seen peer is an echo");
        assert_eq!(l.next_wake(ms(900)), Some(ms(100)), "deadline stays at first front + 1 s");
        assert!(l.due(s(1)).is_some());
        assert!(!l.front("a", s(2)), "still seen after its pass");
        assert!(l.next_wake(s(2)).is_none() && l.due(s(100)).is_none());
    }

    #[test]
    fn flap_gives_one_pass() {
        let mut ev = Vec::new();
        for i in 0..20u64 {
            ev.push((ms(i * 40), true, "a"));
            ev.push((ms(i * 40 + 20), false, "a"));
        }
        assert_eq!(simulate(&ev, s(25)).len(), 1);
    }

    #[test]
    fn delete_alone_runs_nothing_but_makes_the_next_put_a_front() {
        let mut l = FrontLimiter::new();
        l.mark_seen("a");
        l.gone("a");
        assert!(l.due(s(100)).is_none() && l.next_wake(s(100)).is_none());
        assert!(l.front("a", s(100)), "after a delete the next put is a new front");
    }

    #[test]
    fn single_peer_is_held_to_one_full_per_window_and_the_cut_pass_survives_once() {
        // Pass at 1 s; the peer flaps five times inside its window.
        let mut ev = vec![(s(0), true, "a")];
        for i in 0..5u64 {
            ev.push((s(3 + i * 4), false, "a"));
            ev.push((s(4 + i * 4), true, "a"));
        }
        let p = simulate(&ev, s(120));
        // 1 s, then exactly one deferred pass when the 30 s window frees, then nothing.
        assert_eq!(p, vec![s(1), s(31)]);
    }

    #[test]
    fn storm_is_bounded_by_the_cap() {
        // 50 peers flapping every 200 ms for two minutes.
        let names: Vec<String> = (0..50).map(|i| format!("p{i}")).collect();
        let mut ev: Vec<(std::time::Duration, bool, &str)> = Vec::new();
        for step in 0..600u64 {
            let n = names[(step % 50) as usize].as_str();
            ev.push((ms(step * 200), true, n));
            ev.push((ms(step * 200 + 100), false, n));
        }
        let p = simulate(&ev, s(120));
        assert!(!p.is_empty());
        assert!(p.len() <= 2 * FRONT_CAP, "storm gave {} passes", p.len());
        for w in p.windows(FRONT_CAP + 1) {
            assert!(w[FRONT_CAP] - w[0] >= FRONT_CAP_SPAN, "more than {FRONT_CAP} in a minute");
        }
    }

    #[test]
    fn backoff_multiple_stretches_the_window_up_to_the_ceiling() {
        let mut l = FrontLimiter::new();
        let mut t = s(0);
        let mut gaps = Vec::new();
        let mut last: Option<std::time::Duration> = None;
        for m in [1u64, 2, 4, 8, 16] {
            l.set_multiple(m);
            l.gone("a");
            l.front("a", t);
            // advance until it fires
            loop {
                t += ms(100);
                if l.due(t).is_some() {
                    break;
                }
            }
            if let Some(prev) = last {
                gaps.push((t - prev).as_secs());
            }
            last = Some(t);
        }
        // Window is measured from the previous pass: 30 x multiple, multiple clamped at 8.
        assert_eq!(gaps, vec![60, 120, 240, 240]);
    }

    #[test]
    fn silence_is_zero_passes_for_ten_simulated_minutes() {
        let mut l = FrontLimiter::new();
        l.mark_seen("a");
        let mut t = s(0);
        while t <= s(600) {
            assert!(l.next_wake(t).is_none(), "idle limiter must not ask for a timer");
            assert!(l.due(t).is_none());
            t += ms(100);
        }
    }

    fn reject_pass() -> CatchupStats {
        CatchupStats { applied: 0, rejected: 3, ..Default::default() }
    }

    #[test]
    fn systematic_rejects_back_off_and_cap() {
        let mut b = RequeryBackoff::new(300);
        assert_eq!(b.delay_secs(), 300, "base interval is the first delay");
        let mut seen = vec![b.delay_secs()];
        for _ in 0..8 {
            b.note_pass(reject_pass());
            seen.push(b.delay_secs());
        }
        assert_eq!(
            seen,
            vec![300, 600, 1200, 2400, 2400, 2400, 2400, 2400, 2400],
            "delay must double per rejected pass and stop at base × {MAX_MULTIPLE}"
        );
    }

    #[test]
    fn applied_progress_resets_to_base() {
        let mut b = RequeryBackoff::new(300);
        b.note_pass(reject_pass());
        b.note_pass(reject_pass());
        assert_eq!(b.delay_secs(), 1200);
        b.note_pass(CatchupStats { applied: 7, rejected: 3, ..Default::default() });
        assert_eq!(b.delay_secs(), 300, "any applied progress resets the delay");
    }

    #[test]
    fn a_quiet_pass_does_not_back_off() {
        let mut b = RequeryBackoff::new(300);
        b.note_pass(CatchupStats { applied: 0, rejected: 0, ..Default::default() });
        assert_eq!(b.delay_secs(), 300, "no rejects is not a systematic reject");
        assert!(!CatchupStats { applied: 0, rejected: 0, ..Default::default() }.is_systematic_reject());
    }

    #[test]
    fn zero_base_is_clamped_so_the_loop_cannot_spin() {
        let b = RequeryBackoff::new(0);
        assert_eq!(b.delay_secs(), 1);
    }

    // zero_progress_full_rounds_reach_the_cap_and_stop_growing:start
    //   purpose: A full round that asked keys but moved nothing doubles the interval
    //            until base × FULL_ROUND_MAX_MULTIPLE, and further rounds keep it there.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // zero_progress_full_rounds_reach_the_cap_and_stop_growing:end
    fn agg(rooms: usize, asked: usize, answered: usize, merged: usize) -> RoundAggregate {
        RoundAggregate { rooms, asked, answered, merged }
    }

    #[test]
    fn zero_progress_full_rounds_reach_the_cap_and_stop_growing() {
        let mut b = FullRoundBackoff::new(300);
        assert_eq!(b.delay_secs(), 300, "the base interval is the first wait");
        let mut seen = vec![b.delay_secs()];
        for _ in 0..10 {
            b.note_round(agg(221, 880, 0, 0));
            seen.push(b.delay_secs());
        }
        assert_eq!(
            seen,
            vec![300, 600, 1200, 1500, 1500, 1500, 1500, 1500, 1500, 1500, 1500],
            "doubles per empty round, capped at base × {FULL_ROUND_MAX_MULTIPLE}"
        );
        assert_eq!(b.delay_secs(), 300 * FULL_ROUND_MAX_MULTIPLE);
    }

    // progress_resets_the_full_round_backoff:start
    //   purpose: Any answer or merge puts the full round back at the base interval,
    //            from any point of the schedule.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // progress_resets_the_full_round_backoff:end
    #[test]
    fn progress_resets_the_full_round_backoff() {
        let mut b = FullRoundBackoff::new(300);
        b.note_round(agg(221, 880, 0, 0));
        b.note_round(agg(221, 880, 0, 0));
        b.note_round(agg(221, 880, 0, 0));
        assert_eq!(b.delay_secs(), 1500);
        b.note_round(agg(221, 880, 1, 0));
        assert_eq!(b.delay_secs(), 300, "one answered round resets the wait");
        b.note_round(agg(221, 880, 0, 0));
        b.note_round(agg(221, 880, 0, 0));
        assert_eq!(b.delay_secs(), 1200);
        b.note_round(agg(221, 880, 0, 2));
        assert_eq!(b.delay_secs(), 300, "one merged round resets the wait");
    }

    // a_full_round_that_asked_nothing_leaves_the_backoff_alone:start
    //   purpose: Zero asked is not evidence about the peer: an empty room set must not
    //            stretch the interval, and must not reset one either.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // a_full_round_that_asked_nothing_leaves_the_backoff_alone:end
    #[test]
    fn a_full_round_that_asked_nothing_leaves_the_backoff_alone() {
        let mut b = FullRoundBackoff::new(300);
        b.note_round(agg(0, 0, 0, 0));
        assert_eq!(b.delay_secs(), 300);
        b.note_round(agg(221, 10, 0, 0));
        b.note_round(agg(221, 10, 0, 0));
        assert_eq!(b.delay_secs(), 1200);
        b.note_round(agg(0, 0, 0, 0));
        assert_eq!(b.delay_secs(), 1200, "an empty round neither doubles nor resets");
    }

    // zero_progress_full_round_log_is_throttled_to_once_per_ten_minutes:start
    //   purpose: The progress line of a full round that moves nothing prints at most
    //            once per FULL_ROUND_LOG_WINDOW_SECS, not once per round.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // zero_progress_full_round_log_is_throttled_to_once_per_ten_minutes:end
    #[test]
    fn zero_progress_full_round_log_is_throttled_to_once_per_ten_minutes() {
        let mut t = FullRoundLogThrottle::default();
        assert_eq!(
            t.allow_at(s(0), agg(221, 880, 0, 0)),
            Some(agg(221, 880, 0, 0)),
            "the first empty round prints"
        );
        assert_eq!(t.allow_at(s(299), agg(221, 880, 0, 0)), None);
        assert_eq!(
            t.allow_at(s(599), agg(221, 880, 0, 0)),
            None,
            "still inside the ten minutes"
        );
        assert_eq!(
            t.allow_at(s(600), agg(221, 880, 0, 0)),
            Some(agg(663, 2640, 0, 0)),
            "ten minutes later it prints, carrying the held-back aggregate"
        );
        assert_eq!(t.allow_at(s(900), agg(221, 880, 0, 0)), None);
        assert_eq!(
            t.allow_at(s(1200), agg(221, 880, 0, 0)),
            Some(agg(442, 1760, 0, 0))
        );
    }

    // a_progressing_full_round_always_prints_and_restarts_the_window:start
    //   purpose: A round that answered or merged is never throttled, and it restarts
    //            the window of the empty ones that follow it.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // a_progressing_full_round_always_prints_and_restarts_the_window:end
    #[test]
    fn a_progressing_full_round_always_prints_and_restarts_the_window() {
        let mut t = FullRoundLogThrottle::default();
        assert!(t.allow_at(s(0), agg(221, 880, 0, 0)).is_some());
        assert!(t.allow_at(s(60), agg(221, 880, 0, 0)).is_none());
        assert_eq!(
            t.allow_at(s(120), agg(221, 880, 2, 1)),
            Some(agg(442, 1760, 2, 1)),
            "progress is never throttled; the held-back aggregate rides with it"
        );
        assert!(
            t.allow_at(s(300), agg(221, 880, 0, 0)).is_none(),
            "the window restarts at the progress line"
        );
        assert!(t.allow_at(s(720), agg(221, 880, 0, 0)).is_some());
    }

    // the_throttle_reports_the_last_rounds_decision:start
    //   purpose: The caller's other per-round line ([751-RQ]) can obey the same decision.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // the_throttle_reports_the_last_rounds_decision:end
    #[test]
    fn the_throttle_reports_the_last_rounds_decision() {
        let mut t = FullRoundLogThrottle::default();
        assert!(t.printed(), "nothing held back yet");
        assert!(t.allow_at(s(0), agg(221, 880, 0, 0)).is_some());
        assert!(t.printed());
        assert!(t.allow_at(s(60), agg(221, 880, 0, 0)).is_none());
        assert!(!t.printed());
        assert!(t.allow_at(s(600), agg(221, 880, 0, 0)).is_some());
        assert!(t.printed());
    }

    // the_full_clock_follows_the_backstop_delay:start
    //   purpose: The planner uses the backstop delay it is handed as the full-pass
    //            interval, so a stretched backoff really spaces the wildcards out.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // the_full_clock_follows_the_backstop_delay:end
    #[test]
    fn the_full_clock_follows_the_backstop_delay() {
        let mut p = PassPlanner::new(s(300));
        let tick = |backstop| PollTick {
            poll: s(5),
            peer_grew: false,
            backstop_delay: backstop,
            dirty: &[],
        };
        let mut fulls = 0;
        for i in 1..=120u32 {
            let plan = p.plan(tick(s(600)));
            if plan.full_due {
                fulls += 1;
                assert_eq!(i, 120, "a 600 s backstop waits 600 s, not the constructed 300");
                p.note_executed(true);
            }
        }
        assert_eq!(fulls, 1);
        assert_eq!(p.fulls(), 1);
    }

    #[test]
    fn hourly_window_has_fewer_passes_than_the_flat_cadence() {
        // Simulate one hour of backstop-triggered passes under a peer that rejects
        // everything. Flat cadence: 3600 / 300 = 12 passes. With the backoff the
        // count must drop well below that — this is the acceptance property.
        let window_secs = 3600u64;
        let base = 300u64;

        // Flat cadence = the behaviour before this change: a fixed base interval.
        let mut backed = RequeryBackoff::new(base);
        let (mut t_flat, mut t_back) = (0u64, 0u64);
        let (mut n_flat, mut n_back) = (0u32, 0u32);
        while t_flat < window_secs {
            n_flat += 1;
            t_flat += base;
        }
        while t_back < window_secs {
            n_back += 1;
            t_back += backed.delay_secs();
            backed.note_pass(reject_pass());
        }
        assert_eq!(n_flat, 12, "flat cadence baseline over the hour");
        assert!(
            n_back <= 6,
            "backoff must cut passes in an hour: got {n_back} (flat {n_flat})"
        );
    }

    // ── Explicit-room passes ──────────────────────────────────────────────────
    //
    // These drive the planner the live loop uses, over simulated polls. The two
    // bugs they exist for were invisible in a code read and obvious here: a gate
    // above the decision that made Skip unreachable, and a pass counter sitting
    // next to a 5 s sleep, which counted polls and turned "every 12th pass" into
    // a wildcard every 60 s.

    // empty_dirty_set_asks_nothing:start
    //   purpose: A converged node with nothing to ask about must issue ZERO queries.
    //            Pinned on the decision AND on the keys: a Skip that still produced
    //            a key would cost exactly the bytes this change exists to remove.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // empty_dirty_set_asks_nothing:end
    #[test]
    fn empty_dirty_set_asks_nothing() {
        let scope = decide_scope(false, &[]);
        assert_eq!(scope, PassScope::Skip, "nothing dirty, no discovery due → ask nothing");
        assert_eq!(scope.label(), "skip");
        for leaf in ["history", "state"] {
            assert!(
                query_keys("p", leaf, &scope, &[]).is_empty(),
                "{leaf}: a skip must produce no keys at all"
            );
        }
    }

    // targeted_pass_names_rooms_without_wildcard:start
    //   purpose: A targeted pass must ask per room and must NOT contain a wildcard:
    //            the responder already answers a concrete room with that room alone,
    //            so a `*` here would undo the whole change.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // targeted_pass_names_rooms_without_wildcard:end
    #[test]
    fn targeted_pass_names_rooms_without_wildcard() {
        let rooms = vec!["!one:localhost".to_string(), "!two:localhost".to_string()];
        let scope = decide_scope(false, &rooms);
        assert_eq!(
            scope,
            PassScope::Targeted(rooms.clone()),
            "dirty rooms present, no discovery due → targeted"
        );
        assert_eq!(scope.label(), "targeted");
        let set = vec![
            ("!one:localhost".to_string(), String::new()),
            ("!two:localhost".to_string(), String::new()),
        ];
        let hist = query_keys("mrgd/matrix/room", "history", &scope, &set);
        assert_eq!(
            hist,
            vec![
                "mrgd/matrix/room/%21one%3Alocalhost/history",
                "mrgd/matrix/room/%21two%3Alocalhost/history",
            ]
        );
        for key in &hist {
            assert!(!key.contains('*'), "targeted key must not be a wildcard: {key}");
            assert!(!key.contains('!'), "the room segment must be encoded: {key}");
        }
        assert_eq!(query_keys("mrgd/matrix/room", "state", &scope, &set).len(), 2);
    }

    // a_discovery_pass_wins_over_an_empty_dirty_set:start
    //   purpose: "Nothing moved" is exactly when a wildcard still matters — it is how
    //            a room we have never heard of gets found. So the discovery question
    //            is asked first and does not consult the dirty set.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // a_discovery_pass_wins_over_an_empty_dirty_set:end
    #[test]
    fn a_discovery_pass_wins_over_an_empty_dirty_set() {
        assert_eq!(decide_scope(true, &[]), PassScope::Full, "dirty or not, discovery asks for everything");
        // Full now means "ask every room of my set", one concrete key each: the catch-up
        // leaf for a room whose hash is known, the legacy leaf for one that has no secret.
        let set = vec![
            ("!hashed:localhost".to_string(), "abcdefghijklmnopqrstuvwxyz".to_string()),
            ("!plain:localhost".to_string(), String::new()),
        ];
        let full = query_keys("p", "catchup", &PassScope::Full, &set);
        assert_eq!(full, vec!["p/r/abcdefghijklmnopqrstuvwxyz/catchup"]);
        let legacy = query_keys("p", "history", &PassScope::Full, &set);
        assert_eq!(
            legacy,
            vec![
                "p/r/abcdefghijklmnopqrstuvwxyz/catchup",
                "p/%21plain%3Alocalhost/history",
            ],
            "a selective room's history must be asked on its hash, not silently skipped"
        );
        let state = query_keys("p", "state", &PassScope::Full, &set);
        assert_eq!(
            state,
            vec![
                "p/%21hashed%3Alocalhost/state",
                "p/r/abcdefghijklmnopqrstuvwxyz/state",
                "p/%21plain%3Alocalhost/state",
            ],
            "a selective room's state PDU must have a catch-up key after a restart gap"
        );
        for key in full.iter().chain(legacy.iter()).chain(state.iter()) {
            assert!(!key.contains('*'), "no pass may sweep a wildcard any more: {key}");
        }
    }

    // an_idle_node_asks_nothing_between_the_clock_wildcards:start
    //   purpose: THE reachability test, with the new contract. Twenty minutes of an idle
    //            node at the real 5 s poll: between wildcards every poll must decide Skip
    //            and execute nothing, so the skip branch is a state the loop actually
    //            spends its life in. But the node MUST pay exactly one wildcard per
    //            interval — that is the fix: an idle node used to pay none, forever, and a
    //            node whose startup pass lost its peer's handshake stayed empty with no
    //            error anywhere.
    //   input:  none
    //   output: () — prints a one-line summary of the simulation
    //   sideEffects: none
    // an_idle_node_asks_nothing_between_the_clock_wildcards:end
    #[test]
    fn an_idle_node_asks_nothing_between_the_clock_wildcards() {
        const POLL: std::time::Duration = std::time::Duration::from_secs(5);
        const BACKSTOP: std::time::Duration = std::time::Duration::from_secs(300);
        let mut p = PassPlanner::new(BACKSTOP);
        let (mut polls, mut executed, mut wildcards, mut skips) = (0u32, 0u32, 0u32, 0u32);
        for i in 0..240 {
            let plan = p.plan(PollTick { poll: POLL, peer_grew: false, backstop_delay: BACKSTOP, dirty: &[] });
            polls += 1;
            if plan.execute {
                executed += 1;
                assert_eq!(
                    plan.scope,
                    PassScope::Full,
                    "poll {i}: an idle node's only pass is the clock wildcard"
                );
                assert!(plan.full_due, "poll {i}: a wildcard came from the clock");
                wildcards += 1;
                p.note_executed(plan.full_due);
            } else {
                skips += 1;
                assert_eq!(plan.scope, PassScope::Skip, "poll {i}: nothing moved, ask nothing");
                assert!(!plan.execute, "poll {i}: a skip must not run a pass");
                assert!(!plan.full_due, "poll {i}: the interval has not elapsed yet");
                if plan.report_skip {
                    p.note_reported();
                }
            }
        }
        assert_eq!(polls, 240);
        assert_eq!(wildcards, 4, "one wildcard per 300 s over 20 min, and no more");
        assert_eq!(executed, wildcards, "a clock wildcard is the only pass an idle node runs");
        assert_eq!(skips, 236, "every other poll asks nothing");
        assert_eq!(p.fulls(), 4);
        assert_eq!(
            p.since_pass(),
            std::time::Duration::ZERO,
            "poll 240 is itself the fourth wildcard, so the clock since the last pass is zero"
        );
        println!("idle node: {polls} polls, {executed} passes ({wildcards} wildcards), {skips} skips");
    }

    // since_pass_resets_only_on_an_executed_pass:start
    //   purpose: The clock arithmetic the loop depends on. A skip must not reset it
    //            (there was no pass), and a pass must reset it exactly once — the
    //            old loop added `poll` in two places and reset it before deciding.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // since_pass_resets_only_on_an_executed_pass:end
    #[test]
    fn since_pass_resets_only_on_an_executed_pass() {
        fn tick(dirty: &[String]) -> PollTick<'_> {
            PollTick {
                poll: std::time::Duration::from_secs(5),
                peer_grew: false,
                backstop_delay: std::time::Duration::from_secs(300),
                dirty,
            }
        }
        let mut p = PassPlanner::new(std::time::Duration::from_secs(300));

        // Three idle polls: the clock grows by 5 s each time and is never reset.
        for expected in [5u64, 10, 15] {
            let plan = p.plan(tick(&[]));
            assert!(!plan.execute);
            assert_eq!(p.since_pass().as_secs(), expected, "grows by exactly one poll");
        }
        // One room moved: a targeted pass runs and clears the clock.
        let moved = vec!["!a:localhost".to_string()];
        let plan = p.plan(tick(&moved));
        assert!(plan.execute, "a moved room is a reason to ask");
        assert_eq!(plan.scope, PassScope::Targeted(moved));
        assert!(!plan.full_due);
        p.note_executed(plan.full_due);
        assert_eq!(p.since_pass(), std::time::Duration::ZERO, "an executed pass resets it");
        assert_eq!(p.passes_since_full(), 1, "a targeted pass counts toward discovery");
        assert_eq!(p.fulls(), 0, "a targeted pass is not a wildcard");
    }

    // wildcards_never_outpace_the_minimum_interval:start
    //   purpose: The pass counter must not become a rate. An hour of a busy node at
    //            the real 5 s poll — 720 passes — must not buy 60 wildcards; the
    //            interval floor is what allows one, so the count is bounded by the
    //            hour, not by the number of passes.
    //   input:  none
    //   output: () — prints the measured wildcard count
    //   sideEffects: none
    // wildcards_never_outpace_the_minimum_interval:end
    #[test]
    fn wildcards_never_outpace_the_minimum_interval() {
        const POLL: std::time::Duration = std::time::Duration::from_secs(5);
        const BACKSTOP: std::time::Duration = std::time::Duration::from_secs(300);
        let mut p = PassPlanner::new(BACKSTOP);
        let moved = vec!["!busy:localhost".to_string()];
        let mut passes = 0u32;
        for i in 0..720 {
            let plan = p.plan(PollTick { poll: POLL, peer_grew: false, backstop_delay: BACKSTOP, dirty: &moved });
            if plan.execute {
                passes += 1;
                p.note_executed(plan.full_due);
            } else {
                assert!(!plan.execute && !plan.full_due, "poll {i}: a dirty room always asks");
            }
        }
        assert_eq!(passes, 720, "every poll of a busy node asks something");
        // One hour, floor 300 s: a wildcard is allowed at most once per interval, so
        // the hour bounds the count — not the 720 passes.
        let bound = (3600 / BACKSTOP.as_secs() + 1) as u32;
        assert!(
            p.fulls() <= bound,
            "{} wildcards in an hour with a {BACKSTOP:?} floor: bound is {bound}",
            p.fulls()
        );
        assert!(p.fulls() >= 1, "discovery must still happen on a busy node");
        println!("busy node: {passes} passes in an hour, {} wildcards (bound {bound})", p.fulls());
    }

    // peer_appearance_is_still_a_wildcard:start
    //   purpose: The one discovery trigger that predates this change must survive it:
    //            a peer (re)appearing is what a healed partition looks like from this
    //            side, and only a wildcard can see rooms a new peer never told us
    //            about. It is immediate, with no counter and no interval.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // peer_appearance_is_still_a_wildcard:end
    #[test]
    fn peer_appearance_is_still_a_wildcard() {
        assert!(full_pass_due(
            true,
            std::time::Duration::ZERO,
            std::time::Duration::from_secs(300)
        ));
        assert!(
            full_pass_due(true, std::time::Duration::ZERO, std::time::Duration::ZERO),
            "a peer appeared — that trigger is never switched off"
        );
        let mut p = PassPlanner::new(std::time::Duration::from_secs(300));
        let plan = p.plan(PollTick {
            poll: std::time::Duration::from_secs(5),
            peer_grew: true,
            backstop_delay: std::time::Duration::from_secs(300),
            dirty: &[],
        });
        assert!(plan.full_due);
        assert_eq!(plan.scope, PassScope::Full, "a new peer is asked for everything");
        assert!(plan.execute);
    }

    // full_pass_is_a_clock_not_a_count:start
    //   purpose: The trigger that was a conjunction with a pass counter is now the clock
    //            alone. These are the cases the conjunction got wrong in both directions:
    //            an hour of silence with zero executed passes MUST discover (it never
    //            did), and a zero interval MUST discover nothing on a timer (that is what
    //            MATRIX_HS_CATCHUP_INTERVAL_SECS=0 means).
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // full_pass_is_a_clock_not_a_count:end
    #[test]
    fn full_pass_is_a_clock_not_a_count() {
        let iv = std::time::Duration::from_secs(300);
        assert!(
            !full_pass_due(false, std::time::Duration::from_secs(295), iv),
            "one poll short of the interval"
        );
        assert!(
            full_pass_due(false, std::time::Duration::from_secs(300), iv),
            "at the interval, with no pass ever executed"
        );
        assert!(
            full_pass_due(false, std::time::Duration::from_secs(86_400), iv),
            "a day of silence still discovers"
        );
        assert!(
            !full_pass_due(false, std::time::Duration::from_secs(86_400), std::time::Duration::ZERO),
            "zero interval = the clock trigger is off"
        );
    }

    // dirty_tracker_reports_moved_rooms:start
    //   purpose: The dirty predicate itself — a room is dirty when its fingerprint moved
    //            since the previous completed pass, and the FIRST observation of a room
    //            is always dirty (we know nothing about it yet).
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // dirty_tracker_reports_moved_rooms:end
    #[test]
    fn dirty_tracker_reports_moved_rooms() {
        let fp = |e, s, t| RoomFingerprint { events: e, state: s, timeline: t };
        let mut t = DirtyTracker::default();
        let first = t.update(vec![
            ("!a:localhost".to_string(), fp(5, 1, 5)),
            ("!b:localhost".to_string(), fp(5, 1, 5)),
        ]);
        assert_eq!(first, vec!["!a:localhost".to_string(), "!b:localhost".to_string()], "first observation is all dirty");
        let quiet = t.update(vec![
            ("!a:localhost".to_string(), fp(5, 1, 5)),
            ("!b:localhost".to_string(), fp(5, 1, 5)),
        ]);
        assert!(quiet.is_empty(), "nothing moved → nothing to ask about: {quiet:?}");
        let moved = t.update(vec![
            ("!a:localhost".to_string(), fp(6, 1, 6)),
            ("!b:localhost".to_string(), fp(5, 1, 5)),
        ]);
        assert_eq!(moved, vec!["!a:localhost".to_string()], "only the moved room");
        let state_moved = t.update(vec![("!a:localhost".to_string(), fp(6, 2, 6))]);
        assert_eq!(state_moved, vec!["!a:localhost".to_string()], "a state-only change counts");
        assert_eq!(t.tracked(), 2);
        t.forget("!b:localhost");
        assert_eq!(t.tracked(), 1);
    }

    // merge_dirty_hints_dedups_and_sorts:start
    //   purpose: An announced room joins the fingerprint-dirty set exactly once, and the
    //            merged list stays sorted whatever order the two sources produced.
    //   input:  none
    //   output: ()
    //   sideEffects: none
    // merge_dirty_hints_dedups_and_sorts:end
    #[test]
    fn merge_dirty_hints_dedups_and_sorts() {
        let merged = merge_dirty_hints(
            vec!["!b:localhost".to_string(), "!d:localhost".to_string()],
            vec!["!c:localhost".to_string(), "!b:localhost".to_string(), "!c:localhost".to_string()],
        );
        assert_eq!(
            merged,
            vec![
                "!b:localhost".to_string(),
                "!c:localhost".to_string(),
                "!d:localhost".to_string()
            ],
            "announced rooms join once, sorted with the fingerprint-dirty ones"
        );
        assert_eq!(
            merge_dirty_hints(Vec::new(), vec!["!a:localhost".to_string()]),
            vec!["!a:localhost".to_string()],
            "a hint alone is dirty even with no fingerprint movement"
        );
        assert!(merge_dirty_hints(Vec::new(), Vec::<String>::new()).is_empty());
    }

    // startup_waits_for_configured_peer_past_peer_wait:start
    //   purpose: (A) With CONNECT configured the no-peer deadline is the key-wait one; without it,
    //            or with 0, it is unchanged.
    // startup_waits_for_configured_peer_past_peer_wait:end
    /// (A) With an explicit CONNECT the "no peer yet" deadline is the key-wait one.
    #[test]
    fn startup_waits_for_configured_peer_past_peer_wait() {
        assert_eq!(startup_no_peer_deadline_ms(true, 3000, 12000), 12000);
        // No CONNECT: single-node setups still notice the absence after 3 s.
        assert_eq!(startup_no_peer_deadline_ms(false, 3000, 12000), 3000);
        // 0 keeps meaning "do not wait".
        assert_eq!(startup_no_peer_deadline_ms(true, 0, 12000), 0);
        // An operator who raised the peer wait above the key wait keeps it.
        assert_eq!(startup_no_peer_deadline_ms(true, 20000, 12000), 20000);
    }
}
// requery_backoff_test:end
