//! Waiting: a thread's seat (Poll, waker, message queue) and how long to wait in Poll.

use crate::handle::{Mail, Remote};
use mio::{Events, Poll, Token, Waker};
use std::io::{self, ErrorKind};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

// The waker's token. Being `usize::MAX`, it overlaps neither socket numbers (a number whose slot part is
// `u32::MAX` is never used, `slab::Slab::insert`) nor listening socket tokens (`run::listener_token`).
pub(crate) const WAKER: Token = Token(usize::MAX);

// The upper bound on messages taken from the message queue in one cycle. It keeps other work on the same thread
// from being held back even when messages flood in.
pub(crate) const INBOX_BATCH: usize = 256;

// The upper bound on one wait in Poll (about 11.6 days). macOS kevent returns EINVAL if the wait is too long.
// The Go runtime cuts kqueue waits at the same value (1e6 seconds) for the same reason
// (runtime/netpoll_kqueue.go). A thread whose nearest deadline is further away wakes once per this interval, sees
// nothing to fire, and sleeps again. This value is enough for Windows too. `mio` passes the wait to IOCP in
// milliseconds (u32) and cuts it at `u32::MAX` milliseconds (about 49.7 days), and on Windows that value means
// "no deadline" (INFINITE). This bound (one billion milliseconds) is smaller than that.
const MAX_POLL_WAIT: Duration = Duration::from_secs(1_000_000);

/// A thread's seat: the Poll that thread uses and the receiving end of its message queue.
pub(crate) struct Seat<M> {
    pub(crate) poll: Poll,
    pub(crate) inbox: Receiver<Mail<M>>,
}

/// Creates a thread's seat and the endpoint other threads use to put messages to that thread and wake it.
/// A Poll can have only one waker.
pub(crate) fn seat<M>() -> io::Result<(Seat<M>, Remote<M>)> {
    let poll = Poll::new()?;
    let waker = Waker::new(poll.registry(), WAKER)?;
    let (sender, inbox) = mpsc::channel();
    Ok((Seat { poll, inbox }, Remote::new(sender, waker)))
}

/// How long to wait in Poll. If work remains (`busy`), it does not wait and only checks. Otherwise it waits until
/// the nearest timer deadline, and if there are no timers either, it sleeps without a deadline until an event
/// arrives (`None`). The second value is the clock read to measure the wait, if it was read.
pub(crate) fn poll_timeout(
    busy: bool,
    next_deadline: Option<Instant>,
) -> (Option<Duration>, Option<Instant>) {
    if busy {
        return (Some(Duration::ZERO), None);
    }
    match next_deadline {
        Some(deadline) => {
            let now = Instant::now();
            (Some(wait_until(deadline, now)), Some(now))
        }
        None => (None, None),
    }
}

/// How long to wait in Poll until `deadline` when the current time is `now`.
///
/// The remaining time is passed as is, neither rounded up nor cut. A deadline already past becomes 0. `mio`
/// rounds this value up to milliseconds on epoll and IOCP (0 stays 0) and passes it down to the nanosecond on
/// kqueue. So a remainder under 1 millisecond is never cut to 0, which would spin until the deadline. On epoll
/// it wakes late by the rounding (under 1 millisecond), and on IOCP late by up to the system timer tick (usually
/// 15.6 milliseconds). Even if it wakes early, a timer fires only when the current time is at or past its
/// deadline (`Timers::collect_due`), so it never fires before the deadline.
///
/// However, it never waits longer than [`MAX_POLL_WAIT`]. After that it wakes, and if the deadline is still far
/// away, it sleeps again.
fn wait_until(deadline: Instant, now: Instant) -> Duration {
    deadline.saturating_duration_since(now).min(MAX_POLL_WAIT)
}

/// Receives a batch of events from Poll.
pub(crate) fn wait(
    poll: &mut Poll,
    events: &mut Events,
    timeout: Option<Duration>,
) -> io::Result<()> {
    after_poll(poll.poll(events, timeout))
}

/// Turns the result of poll into the result of one cycle. An interruption by a signal (EINTR) is treated not as
/// an error but as a wakeup without events. `mio` clears the batch before making the system call, so the batch
/// is empty then.
///
/// poll must not be called again here with the same timeout. The timeout was measured before the interruption,
/// so every retry delays timers by that much, and with frequent signals they never fire. Instead it returns to
/// the loop so it checks due timers and measures the timeout again.
fn after_poll(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == ErrorKind::Interrupted => Ok(()),
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::{after_poll, poll_timeout, wait_until, MAX_POLL_WAIT};
    use std::io::{self, ErrorKind};
    use std::time::{Duration, Instant};

    #[test]
    fn interrupted_poll_ends_the_wait_instead_of_repeating_it() {
        // A poll interrupted by a signal is a wakeup without events. The loop checks timers and measures the
        // timeout again.
        assert!(after_poll(Err(ErrorKind::Interrupted.into())).is_ok());
        assert!(after_poll(Ok(())).is_ok());
        // Any other error propagates as is and ends the thread.
        let error = after_poll(Err(io::Error::from_raw_os_error(9))).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(9));
    }

    #[test]
    fn poll_waits_until_the_nearest_deadline_but_not_too_long() {
        let now = Instant::now();
        // The remaining time is neither rounded up nor cut. A past deadline is 0.
        let remainder = Duration::new(3, 123_456_789);
        assert_eq!(wait_until(now + remainder, now), remainder);
        assert_eq!(wait_until(now, now + remainder), Duration::ZERO);
        // A far deadline (10 years away) is cut at the upper bound.
        let years = Duration::from_secs(10 * 365 * 24 * 3600);
        assert_eq!(wait_until(now + years, now), MAX_POLL_WAIT);
        assert_eq!(MAX_POLL_WAIT, Duration::from_secs(1_000_000));

        // With work remaining it does not wait, and with no timers it sleeps without a deadline.
        // The clock is read only when it waits until a deadline.
        assert_eq!(
            poll_timeout(true, Some(now + years)),
            (Some(Duration::ZERO), None)
        );
        assert_eq!(poll_timeout(true, None), (Some(Duration::ZERO), None));
        assert_eq!(poll_timeout(false, None), (None, None));
        let (timeout, read) = poll_timeout(false, Some(now + years));
        assert_eq!(timeout, Some(MAX_POLL_WAIT));
        assert!(read.is_some_and(|read| read >= now));
    }
}
