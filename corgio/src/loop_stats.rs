//! The thread's loop statistics: rounds, time asleep in Poll, and the longest round. They are measured only from
//! the clock reads the loop already makes (`wait::poll_timeout` before sleeping, the timer step after waking).

use std::time::{Duration, Instant};

/// Statistics of the thread's event loop. Given by [`Context::loop_stats`](crate::Context::loop_stats).
///
/// `rounds` and `asleep` only grow; a reader keeps the previous values and takes differences over an interval
/// (for example, between two firings of a repeating timer). Over an interval of wall time `interval`:
///
/// - share of the time working = 1 - `asleep` difference / `interval`
/// - average round = (`interval` - `asleep` difference) / `rounds` difference
///
/// Clock reads around Poll happen only for timers or buffer reclamation. Clock reads for adaptive
/// receives are independent of these measurements.
/// In rounds without it, `asleep` and `longest_round` do not advance. A handler that wants them keeps a repeating
/// timer, which it needs anyway to read the statistics periodically.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LoopStats {
    /// The rounds of the loop this thread has run: each return from Poll is one round, except the last one, which
    /// sees the stop. Always counted.
    pub rounds: u64,
    /// The total time the thread waited in Poll: from the clock read before a wait to the clock read after it.
    /// A wait without one of the two reads adds nothing. A thread with work left does not wait (it only checks
    /// Poll). A thread without timers or buffer memory to release skips these clock reads.
    pub asleep: Duration,
    /// The longest time one round worked since the previous call of
    /// [`Context::loop_stats`](crate::Context::loop_stats), which sets it back to zero. A round's work is the time
    /// from the clock read after one wait to the clock read after the next, minus the time asleep in between; a
    /// round is counted only when the clock was read after both waits.
    pub longest_round: Duration,
}

/// The thread's counters behind [`LoopStats`], updated once per round by the loop.
#[derive(Default)]
pub(crate) struct LoopMeter {
    #[cfg(feature = "loop-profile")]
    pub(crate) completed: crate::LoopProfile,
    rounds: u64,
    asleep: Duration,
    longest_round: Duration,
    // The clock read after the previous wait; `None` when that round read no clock.
    woke: Option<Instant>,
}

impl LoopMeter {
    /// A round that read the clock after waking (`now`). `before` is the clock read before the same wait, if any.
    pub(crate) fn clocked(&mut self, before: Option<Instant>, now: Instant) {
        self.rounds += 1;
        // The previous round's work ended where this wait began, or at `now` if the wait was not measured.
        let worked_until = match before {
            Some(before) => {
                self.asleep += now.saturating_duration_since(before);
                before
            }
            None => now,
        };
        if let Some(woke) = self.woke {
            let worked = worked_until.saturating_duration_since(woke);
            self.longest_round = self.longest_round.max(worked);
        }
        self.woke = Some(now);
    }

    /// A round that read no clock after waking. The next round that reads it measures no work.
    pub(crate) fn unclocked(&mut self) {
        self.rounds += 1;
        self.woke = None;
    }

    /// The statistics now. Sets `longest_round` back to zero.
    pub(crate) fn take(&mut self) -> LoopStats {
        LoopStats {
            rounds: self.rounds,
            asleep: self.asleep,
            longest_round: std::mem::take(&mut self.longest_round),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::LoopMeter;
    use std::time::{Duration, Instant};

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn rounds_sleep_and_work_come_from_the_given_reads() {
        let t = Instant::now();
        let mut meter = LoopMeter::default();
        // The first clocked round has no previous wake: it sleeps 10 ms and measures no work.
        meter.clocked(Some(t), t + ms(10));
        // Worked 5 ms (10..15), then slept 20 ms (15..35).
        meter.clocked(Some(t + ms(15)), t + ms(35));
        // A busy round: no read before the wait, so 35..38 counts as work and nothing as sleep.
        meter.clocked(None, t + ms(38));
        let stats = meter.take();
        assert_eq!(stats.rounds, 3);
        assert_eq!(stats.asleep, ms(30));
        assert_eq!(stats.longest_round, ms(5));
        // Taking sets only the longest round back to zero.
        meter.clocked(Some(t + ms(39)), t + ms(40));
        let stats = meter.take();
        assert_eq!(
            (stats.rounds, stats.asleep, stats.longest_round),
            (4, ms(31), ms(1))
        );
    }

    #[test]
    fn a_round_without_the_clock_drops_the_previous_wake() {
        let t = Instant::now();
        let mut meter = LoopMeter::default();
        meter.clocked(None, t);
        meter.unclocked();
        // 100 ms passed in rounds that read no clock. The next clocked round measures no work.
        meter.clocked(None, t + ms(100));
        let stats = meter.take();
        assert_eq!(
            (stats.rounds, stats.asleep, stats.longest_round),
            (3, ms(0), ms(0))
        );
    }
}
