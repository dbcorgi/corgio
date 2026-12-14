//! Remember recent bulk traffic for continuous receives. These decisions only size the next
//! read. The actual number of bytes read still determines readiness and completion delivery.

use crate::buf::Sizes;
use crate::slab::Key;
use crate::ReadPolicy;
use std::io::{self, ErrorKind};
use std::time::{Duration, Instant};

const BULK: usize = 64 * 1024;
const SMALL: usize = 4 * 1024;
const IDLE: Duration = Duration::from_millis(100);

// Keep the default socket table unchanged. Only the opt-in path needs a parallel array.
// Slots are indexed only after the socket table has checked the generation.
pub(super) struct Windows(Option<Vec<Window>>);

impl Windows {
    pub(super) fn new(policy: ReadPolicy, sizes: Sizes) -> Self {
        Self((policy == ReadPolicy::Adaptive && sizes.read_bufs > 1).then(Vec::new))
    }

    pub(super) fn insert(&mut self, key: Key) {
        if let Some(slots) = &mut self.0 {
            if key.slot() == slots.len() {
                slots.push(Window::default());
            } else {
                slots[key.slot()] = Window::default();
            }
        }
    }

    pub(super) fn get(&mut self, key: Key) -> Option<&mut Window> {
        self.0.as_mut().map(|slots| &mut slots[key.slot()])
    }
}

#[derive(Default)]
pub(super) struct Window {
    last_bulk: Option<Instant>,
    streak: u32,
    full: bool,
    small: bool,
}

impl Window {
    pub(super) fn target(&mut self, sizes: Sizes) -> usize {
        if self.last_bulk.is_some_and(|last| last.elapsed() >= IDLE) {
            *self = Self::default();
        }
        if self.full {
            sizes.read_bufs
        } else if self.last_bulk.is_some() {
            BULK.div_ceil(sizes.buffer).min(sizes.read_bufs)
        } else {
            1
        }
    }

    fn gap(&mut self) {
        self.streak = 0;
        self.full = false;
    }

    pub(super) fn record(&mut self, result: &io::Result<usize>, capacity: usize, limited: bool) {
        let n = match *result {
            Err(ref e) if e.kind() == ErrorKind::Interrupted => return,
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => return self.gap(),
            Ok(0) | Err(_) => {
                *self = Self::default();
                return;
            }
            Ok(n) => n,
        };
        // A short read can finish a burst. Count its bytes before ending the run.
        self.streak = (self.streak as usize + n).min(BULK) as u32;
        if self.last_bulk.is_some() || self.streak as usize == BULK {
            if self.small && n <= SMALL {
                *self = Self::default();
                return;
            }
            self.small = n <= SMALL;
            self.last_bulk = Some(Instant::now());
        }
        if n < capacity {
            self.gap();
        } else if !limited {
            self.full = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::slab::Slab;

    const BUFFER: usize = 16 * 1024;

    fn sizes(buffer: usize, read: usize) -> Sizes {
        Sizes::new(buffer, read, buffer * 64).unwrap()
    }

    #[test]
    fn a_short_tail_counts_toward_bulk_but_a_gap_ends_the_run() {
        let sizes = sizes(BUFFER, 16 * BUFFER);
        let mut w = Window::default();
        assert_eq!(w.target(sizes), 1);
        w.record(&Ok(BUFFER), BUFFER, false);
        assert_eq!(w.target(sizes), 16);
        w.record(&Ok(BULK - BUFFER - 1), 16 * BUFFER, false);
        assert_eq!(w.target(sizes), 1);
        w.record(&Ok(BUFFER), BUFFER, false);
        w.record(&Err(ErrorKind::WouldBlock.into()), 16 * BUFFER, false);
        assert_eq!(w.target(sizes), 1);
        w.record(&Ok(BUFFER), BUFFER, false);
        w.record(&Err(ErrorKind::Interrupted.into()), 16 * BUFFER, false);
        assert_eq!(w.target(sizes), 16);
        w.record(&Ok(BULK - BUFFER), 16 * BUFFER, false);
        assert_eq!(w.target(sizes), 4);
        w.record(&Ok(BUFFER), BUFFER, true);
        assert_eq!(w.target(sizes), 4, "a pool-limited fill must not promote");
        w.record(&Ok(BULK), BULK, false);
        assert_eq!(w.target(sizes), 16);
        w.record(&Ok(SMALL), 16 * BUFFER, false);
        w.record(&Err(ErrorKind::WouldBlock.into()), BULK, false);
        assert_eq!(w.target(sizes), 4);
        w.record(&Ok(64), BULK, false);
        assert_eq!(w.target(sizes), 1);
    }

    #[test]
    fn idle_eof_and_errors_clear_bulk_history() {
        let sizes = sizes(BUFFER, 16 * BUFFER);
        let mut w = Window::default();
        w.record(&Ok(BULK), BULK, false);
        w.last_bulk = Some(Instant::now() - IDLE);
        assert_eq!(w.target(sizes), 1);
        for result in [Ok(0), Err(ErrorKind::ConnectionReset.into())] {
            w.record(&Ok(BULK), BULK, false);
            w.record(&result, 16 * BUFFER, false);
            assert_eq!(w.target(sizes), 1);
        }
    }

    #[test]
    fn the_resume_target_is_in_bytes_and_respects_the_read_ceiling() {
        for (buffer, ceiling, resume) in [
            (16, 256, 4),
            (16, 48, 3),
            (32, 256, 2),
            (64, 256, 1),
            (128, 512, 1),
        ] {
            let sizes = sizes(buffer * 1024, ceiling * 1024);
            let mut w = Window::default();
            for _ in 0..BULK.div_ceil(sizes.buffer) {
                w.record(&Ok(sizes.buffer), sizes.buffer, false);
            }
            assert_eq!(w.target(sizes), ceiling / buffer);
            w.record(&Err(ErrorKind::WouldBlock.into()), sizes.buffer, false);
            assert_eq!(w.target(sizes), resume);
        }
    }

    #[test]
    fn history_is_optional_and_does_not_follow_a_reused_slot() {
        let sizes = sizes(BUFFER, 16 * BUFFER);
        let mut table = Slab::new();
        let old = table.insert(());
        let other = table.insert(());
        let mut default = Windows::new(ReadPolicy::default(), sizes);
        default.insert(old);
        assert!(default.get(old).is_none());
        let mut windows = Windows::new(ReadPolicy::Adaptive, sizes);
        windows.insert(old);
        windows.insert(other);
        windows.get(old).unwrap().record(&Ok(BULK), BULK, false);
        assert_eq!(windows.get(old).unwrap().target(sizes), 16);
        assert_eq!(windows.get(other).unwrap().target(sizes), 1);
        table.remove(old);
        let new = table.insert(());
        assert_eq!(old.slot(), new.slot());
        windows.insert(new);
        assert_eq!(windows.get(new).unwrap().target(sizes), 1);
    }
}
