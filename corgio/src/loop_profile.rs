//! Optional wall-clock accounting. A callback can submit an immediate write, so measuring the
//! callback and the write independently would count the same time twice.

use std::time::{Duration, Instant};

/// Cumulative wall time on one thread, through the last finished round. Available with `loop-profile`.
///
/// Take differences between two [`Context::loop_profile`](crate::Context::loop_profile) snapshots.
/// The categories are exclusive: for example, a socket write during a timer callback counts only
/// in `writes`, the rest of the callback in `handlers`, and the timer machinery in `timers`.
/// This includes time descheduled and the cost of profiling. It is not CPU time.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LoopProfile {
    /// Completed rounds. Unlike [`LoopStats::rounds`](crate::LoopStats::rounds), excludes the current one.
    pub rounds: u64,
    /// Total profiled work after Poll in those rounds, including all the categories below.
    pub work: Duration,
    /// Checking the read queues, reading sockets and queuing the results.
    pub reads: Duration,
    /// Driving socket writes, whether from a request or from a readiness event.
    pub writes: Duration,
    /// Taking completions off the queue and finishing pending requests before delivery.
    pub completions: Duration,
    /// All handler callbacks, including TLS processing done there, excluding socket writes.
    pub handlers: Duration,
    /// Collecting and dispatching due timers, including listener retries.
    pub timers: Duration,
    /// Checking for and releasing unused pool memory when the pool has a deadline.
    pub reclamation: Duration,
    /// Other loop work, including readiness, accepting, mailbox and file result processing.
    pub other: Duration,
}

pub(crate) struct Start {
    at: Instant,
    accounted: Duration,
}

impl LoopProfile {
    pub(crate) fn start(&self) -> Start {
        Start {
            at: Instant::now(),
            accounted: self.work,
        }
    }

    pub(crate) fn finish(&mut self, start: Start, category: fn(&mut Self) -> &mut Duration) {
        self.record(start, Instant::now(), category);
    }

    fn record(&mut self, start: Start, end: Instant, category: fn(&mut Self) -> &mut Duration) {
        let nested = self.work - start.accounted;
        let own = end.duration_since(start.at).saturating_sub(nested);
        *category(self) += own;
        self.work += own;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_timer_callback_and_its_writes_are_charged_only_once() {
        let mut p = LoopProfile::default();
        let origin = Instant::now();
        let at = |n| origin + Duration::from_millis(n);
        let start = |p: &LoopProfile, n| Start {
            at: at(n),
            accounted: p.work,
        };
        let timer = start(&p, 0);
        let callback = start(&p, 1);
        p.record(start(&p, 2), at(5), |p| &mut p.writes);
        p.record(start(&p, 6), at(7), |p| &mut p.writes);
        p.record(callback, at(10), |p| &mut p.handlers);
        p.record(timer, at(12), |p| &mut p.timers);
        assert_eq!(p.writes, Duration::from_millis(4));
        assert_eq!(p.handlers, Duration::from_millis(5));
        assert_eq!(p.timers, Duration::from_millis(3));
        assert_eq!(p.work, Duration::from_millis(12));
    }
}
