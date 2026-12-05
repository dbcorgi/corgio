//! Releasing unused buffer memory to the OS. The free buffer stack ([`FreeBufs`]) of the buffer pool, and its
//! constants.
//!
//! When: decided by time, regardless of whether the thread is idle. It keeps the peak usage over the last
//! [`KEEP_WINDOW`] plus 10% (at least [`KEEP_MIN`] bytes), and releases the rest, at most [`RELEASE_SLICE`] every
//! [`RELEASE_TICK`] (1% of the thread's time). Free buffers unused the longest are released first. The free buffer
//! stack takes out the most recently returned buffer first, so its bottom holds the ones unused the longest.
//!
//! The pool decides how to release: on Linux `MADV_DONTNEED` on the buffer's range, on macOS `MADV_FREE_REUSABLE`
//! (`mem`; `MADV_FREE_REUSE` when a buffer without memory is taken out again), and on Windows the buffer's `Box`
//! is dropped. A thread whose page is larger than a buffer does not release (`madvise` does not accept a start
//! address that is not on a page boundary).
//!
//! When there is neither a window nor a release time, the pool does not want the clock. The loop then sleeps
//! without reading the clock, just as it does now.
//!
//! If a release fails even once, that thread releases no more (it remembers the failure, as `sysUnusedOS` in the
//! Go runtime's `runtime/mem_linux.go` does). Retrying with the same buffer would wake an idle thread every 10 ms
//! forever (for example, on Linux `MADV_DONTNEED` on a mapping locked with `mlockall` is always `EINVAL`).

use crate::buf::Sizes;
use std::io;
use std::time::{Duration, Instant};

/// The buffer memory always kept (bytes).
pub(crate) const KEEP_MIN: usize = 4 << 20;

/// The window over which peak usage is measured. As much as was used during it is kept.
#[cfg(not(test))]
pub(crate) const KEEP_WINDOW: Duration = Duration::from_secs(10);
/// The window over which peak usage is measured (test build).
#[cfg(test)]
pub(crate) const KEEP_WINDOW: Duration = Duration::from_millis(200);

/// The interval until the next release while there is still something to release.
pub(crate) const RELEASE_TICK: Duration = Duration::from_millis(10);

/// The limit on the time spent releasing at once. It is 1% of `RELEASE_TICK`.
pub(crate) const RELEASE_SLICE: Duration = Duration::from_micros(100);

/// The number of buffers to keep when the window's peak usage is `peak`: `peak` plus 10%, at least `keep_min`,
/// at most `count`.
pub(crate) fn keep_bufs(peak: usize, count: usize, keep_min: usize) -> usize {
    count.min(keep_min.max(peak + peak.div_ceil(10)))
}

/// The earlier of two times. A missing one is ignored.
pub(crate) fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The free buffer stack and the release state. Buffers are taken from the end and pushed onto the end.
///
/// Invariant: the bottom `cold` buffers of the stack have no memory, and those above them have memory attached.
pub(crate) struct FreeBufs {
    stack: Vec<u16>,
    // The thread's buffer count.
    count: usize,
    // The number of buffers always kept.
    keep_min: usize,
    // Whether this thread releases memory (not if a page is larger than a buffer, and never again after a release
    // fails).
    releases: bool,
    // The number of buffers without memory, counted from the bottom of the stack.
    cold: usize,
    // The minimum of free buffers since the current window started: buffers not in use.
    min_idle: usize,
    // The number of buffers to keep with memory attached. Releasing raises `cold` until no more
    // are kept.
    keep: usize,
    // The time the window ends. `None` means the window is off.
    window_end: Option<Instant>,
    // The next release time. `None` means there is nothing to release.
    tick_at: Option<Instant>,
}

impl FreeBufs {
    /// A stack with every buffer free. Buffer 0 is on top, so it goes out first. No buffer has been touched, so
    /// none has memory.
    pub(crate) fn new(sizes: Sizes, releases: bool) -> FreeBufs {
        FreeBufs {
            stack: sizes.bids().rev().collect(),
            count: sizes.count,
            keep_min: (KEEP_MIN / sizes.buffer).max(1),
            releases,
            cold: sizes.count,
            min_idle: sizes.count,
            keep: sizes.count,
            window_end: None,
            tick_at: None,
        }
    }

    /// The number of free buffers.
    pub(crate) fn len(&self) -> usize {
        self.stack.len()
    }

    // The number of buffers with memory attached (in use and free).
    fn warm(&self) -> usize {
        self.count - self.cold
    }

    // The `cold` that releasing aims for: then `keep` buffers have memory attached.
    fn release_to(&self) -> usize {
        self.count.saturating_sub(self.keep)
    }

    /// Takes out the free buffer on top. `None` if empty. The second value is whether that buffer had no memory
    /// (it was within the bottom `cold` of the stack; this includes buffers never used). If more than `keep_min`
    /// buffers have memory attached and the window is off, reads the clock once here and turns the window on.
    pub(crate) fn pop(&mut self) -> Option<(u16, bool)> {
        let cold = self.stack.len() <= self.cold;
        let bid = self.stack.pop()?;
        let free = self.stack.len();
        if free < self.cold {
            self.cold = free;
        }
        self.min_idle = self.min_idle.min(free);
        if self.releases && self.window_end.is_none() && self.warm() > self.keep_min {
            self.window_end = Some(Instant::now() + KEEP_WINDOW);
            self.min_idle = free;
        }
        Some((bid, cold))
    }

    /// Pushes a returned buffer on top.
    pub(crate) fn push(&mut self, bid: u16) {
        self.stack.push(bid);
    }

    /// The earliest time the loop must read the clock and call [`due`](FreeBufs::due). `None` means no clock is
    /// needed.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        earliest(self.window_end, self.tick_at)
    }

    /// With the current time `now`, decides again how much to keep if the window has ended, and releases if the
    /// release time has come. `release` releases one buffer's memory, or returns its error if it fails. On failure
    /// this turns off releasing for this thread (it is never turned back on) and returns that error.
    pub(crate) fn due(
        &mut self,
        now: Instant,
        mut release: impl FnMut(u16) -> io::Result<()>,
    ) -> io::Result<()> {
        if self.window_end.is_some_and(|end| now >= end) {
            let peak = self.count - self.min_idle;
            self.keep = keep_bufs(peak, self.count, self.keep_min);
            self.min_idle = self.stack.len();
            if self.cold < self.release_to() && self.tick_at.is_none() {
                self.tick_at = Some(now);
            }
            self.window_end = (self.warm() > self.keep_min).then(|| now + KEEP_WINDOW);
        }
        if self.tick_at.is_some_and(|at| now >= at) {
            let start = now;
            let release_to = self.release_to();
            loop {
                if self.cold >= release_to || self.cold >= self.stack.len() {
                    break;
                }
                // It is the oldest of those with memory attached.
                if let Err(error) = release(self.stack[self.cold]) {
                    self.releases = false;
                    self.window_end = None;
                    self.tick_at = None;
                    return Err(error);
                }
                self.cold += 1;
                if Instant::now() - start >= RELEASE_SLICE {
                    break;
                }
            }
            self.tick_at = (self.cold < release_to && self.cold < self.stack.len())
                .then(|| start + RELEASE_TICK);
        }
        Ok(())
    }

    /// The number of buffers with memory attached (test build).
    #[cfg(test)]
    pub(crate) fn warm_bufs(&self) -> usize {
        self.warm()
    }

    /// The number of buffers always kept (test build).
    #[cfg(test)]
    pub(crate) fn keep_min_bufs(&self) -> usize {
        self.keep_min
    }

    /// Whether this thread releases memory (test build).
    #[cfg(test)]
    pub(crate) fn releases(&self) -> bool {
        self.releases
    }
}

/// If releasing on thread `thread` was turned off because a release failed, prints one line to standard error
/// when the `logging` feature is on (the same way as the pinning failure notice `runtime::report_failures`).
pub(crate) fn report(thread: usize, released: io::Result<()>) {
    #[cfg(feature = "logging")]
    if let Err(error) = released {
        eprintln!(
            "corgio: thread {thread} stops returning buffer memory to the OS: release failed ({error})"
        );
    }
    #[cfg(not(feature = "logging"))]
    let _ = (thread, released);
}

#[cfg(test)]
mod tests;
