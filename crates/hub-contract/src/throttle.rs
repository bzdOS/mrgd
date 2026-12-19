// START_AI_HEADER
// MODULE: crates/hub-rooms/src/throttle.rs
// PURPOSE: The quiet half's rate half: at most one service notice per room per
//          minute. A service line that arrives inside the gap is buffered by
//          the caller and flushed later, joined, once the gap has passed. The
//          clock is injected so the policy is testable and needs no tokio.
// DEPENDENCIES: none
// PUBLIC_API: NOTICE_GAP_MS_DEFAULT, NoticeThrottle
// END_AI_HEADER

/// Default minimum gap between two m.notice events of one room: one per minute.
pub const NOTICE_GAP_MS_DEFAULT: u64 = 60_000;

/// Per-room notice clock. `last_notice_ms` is None before the room's first
/// notice, so a fresh room may flush immediately; after that a flush is allowed
/// only once `min_gap_ms` has elapsed.
#[derive(Clone, Debug)]
pub struct NoticeThrottle {
    last_notice_ms: Option<u64>,
    min_gap_ms: u64,
}

impl Default for NoticeThrottle {
    fn default() -> Self {
        Self::new(NOTICE_GAP_MS_DEFAULT)
    }
}

impl NoticeThrottle {
    // NoticeThrottle::new:start
    //   purpose: A fresh clock that has not noticed yet (so its first flush is
    //            allowed immediately) with the given minimum gap.
    //   input:  min gap in ms
    //   output: the throttle
    //   sideEffects: none
    // NoticeThrottle::new:end
    pub fn new(min_gap_ms: u64) -> Self {
        Self {
            last_notice_ms: None,
            min_gap_ms,
        }
    }

    // min_gap_ms:start
    //   purpose: The gap this clock enforces.
    //   input:  none
    //   output: gap in ms
    //   sideEffects: none
    // min_gap_ms:end
    pub fn min_gap_ms(&self) -> u64 {
        self.min_gap_ms
    }

    // set_min_gap_ms:start
    //   purpose: Apply the configured gap (env override) to an entry created
    //            before the configuration was known.
    //   input:  gap in ms
    //   output: none
    //   sideEffects: changes the enforced gap only, not the last flush time
    // set_min_gap_ms:end
    pub fn set_min_gap_ms(&mut self, min_gap_ms: u64) {
        self.min_gap_ms = min_gap_ms;
    }

    // last_notice_ms:start
    //   purpose: The last flush stamp, None when the room has not noticed yet.
    //   input:  none
    //   output: Option<epoch ms>
    //   sideEffects: none
    // last_notice_ms:end
    pub fn last_notice_ms(&self) -> Option<u64> {
        self.last_notice_ms
    }

    // may_flush:start
    //   purpose: Whether a notice may be sent now: always before the first one,
    //            then only after a full gap has elapsed.
    //   input:  now (epoch ms)
    //   output: true when a flush is allowed
    //   sideEffects: none
    // may_flush:end
    pub fn may_flush(&self, now_ms: u64) -> bool {
        match self.last_notice_ms {
            None => true,
            Some(last) => now_ms.saturating_sub(last) >= self.min_gap_ms,
        }
    }

    // mark_flushed:start
    //   purpose: Record that a notice was sent at `now_ms`.
    //   input:  now (epoch ms)
    //   output: none
    //   sideEffects: advances the clock
    // mark_flushed:end
    pub fn mark_flushed(&mut self, now_ms: u64) {
        self.last_notice_ms = Some(now_ms);
    }

    // try_admit:start
    //   purpose: Admit one notice if the gap allows it and record the flush in
    //            the same call — the whole rate decision for a caller that does
    //            not need to separate the check from the write.
    //   input:  now (epoch ms)
    //   output: true when admitted (and the clock advanced), false when suppressed
    //   sideEffects: advances the clock on admission only
    // try_admit:end
    pub fn try_admit(&mut self, now_ms: u64) -> bool {
        if self.may_flush(now_ms) {
            self.mark_flushed(now_ms);
            true
        } else {
            false
        }
    }

    // reset:start
    //   purpose: Forget the last flush (fresh start / rebuilt thread cache), so
    //            the next line may flush immediately.
    //   input:  none
    //   output: none
    //   sideEffects: clears the clock
    // reset:end
    pub fn reset(&mut self) {
        self.last_notice_ms = None;
    }

    // clamp_future:start
    //   purpose: A stale/future stamp (clock skew or a long-lived process whose
    //            clock moved back) must not hold the room's notice hostage: a
    //            stamp ahead of now is cleared so the next line can flush.
    //   input:  now (epoch ms)
    //   output: none
    //   sideEffects: clears a stamp greater than now
    // clamp_future:end
    pub fn clamp_future(&mut self, now_ms: u64) {
        if let Some(last) = self.last_notice_ms {
            if last > now_ms {
                self.last_notice_ms = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // test:second_event_inside_one_minute_is_suppressed:start
    //   purpose: Two service events inside one minute yield one notice: the
    //            first is admitted, the second is suppressed.
    //   input:  gap 60_000; admissions at t=100_000 and t=130_000
    //   output: true then false
    //   sideEffects: none
    // test:second_event_inside_one_minute_is_suppressed:end
    #[test]
    fn second_event_inside_one_minute_is_suppressed() {
        let mut t = NoticeThrottle::new(NOTICE_GAP_MS_DEFAULT);
        assert!(t.try_admit(100_000));
        assert!(!t.try_admit(130_000));
        assert_eq!(t.last_notice_ms(), Some(100_000));
    }

    // test:event_after_the_gap_is_allowed:start
    //   purpose: Once a full minute has passed since the last notice, the next
    //            event is admitted again.
    //   input:  gap 60_000; admissions at t=100_000 and t=160_000
    //   output: true then true
    //   sideEffects: none
    // test:event_after_the_gap_is_allowed:end
    #[test]
    fn event_after_the_gap_is_allowed() {
        let mut t = NoticeThrottle::new(NOTICE_GAP_MS_DEFAULT);
        assert!(t.try_admit(100_000));
        assert!(t.try_admit(160_000));
        assert_eq!(t.last_notice_ms(), Some(160_000));
    }

    // test:reset_and_future_clamp_reopen_the_window:start
    //   purpose: A future stamp is cleared and a reset forgets the last flush,
    //            so neither can block a room forever.
    //   input:  flushed at 500_000; clamp at now=400_000; then reset
    //   output: may_flush true after each recovery
    //   sideEffects: none
    // test:reset_and_future_clamp_reopen_the_window:end
    #[test]
    fn reset_and_future_clamp_reopen_the_window() {
        let mut t = NoticeThrottle::new(NOTICE_GAP_MS_DEFAULT);
        t.mark_flushed(500_000);
        assert!(!t.may_flush(400_000));
        t.clamp_future(400_000);
        assert!(t.may_flush(400_000));
        t.mark_flushed(500_000);
        t.reset();
        assert!(t.may_flush(500_000));
    }
}
