//! The timers of one thread. Holds one-shot timers in deadline order.
//!
//! Only that thread touches its timers, so there are no locks. Set timers live in a sorted set keyed by
//! `(deadline, number)`. Setting, cancelling, and moving are inserts and removals in the set, so they are
//! O(log n), and the nearest deadline is at the front of the set. Even when most timers are cancelled or pushed
//! back before they fire, no leftovers remain.
//!
//! Like [`Sock`](crate::Sock), a number carries a slot number and a generation. The number of a timer that fired
//! or was cancelled is dead, and even when the same slot is reused, the generation differs so the old number
//! does not match. A slot whose generation is at its maximum is not used again. Generations start at 1, so no
//! number is 0 (`TimerId` keeps 0 free for `Option<TimerId>`).

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::time::Instant;

// number = generation (upper 32 bits) | slot number (lower 32 bits).
const _: () = assert!(usize::BITS == 64);

/// The most timers one round of the loop fires. Like the limit on completions delivered per round, it keeps a
/// burst of timers due at once from holding the thread before it reads and writes.
pub(crate) const TIMER_BATCH: usize = 256;

/// The number of a set timer.
///
/// Returned by [`Context::set_timer`](crate::Context::set_timer), and passed to
/// [`Handler::timer`](crate::Handler::timer) when the timer fires. A number has meaning only on the thread that
/// created it.
///
/// When the timer fires or is cancelled, the number is dead. Cancelling or moving with a dead number does
/// nothing and returns `false`, and cannot touch another timer set after it.
///
/// `Option<TimerId>` is the same size as `TimerId`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct TimerId(NonZeroUsize);

impl TimerId {
    // The generation is at least 1, so the number is not 0.
    fn new(slot: usize, generation: u32) -> TimerId {
        TimerId::from_raw((generation as usize) << 32 | slot)
    }

    // A number kept as an integer in `Timers::queue` and `Timers::due`.
    fn from_raw(raw: usize) -> TimerId {
        TimerId(NonZeroUsize::new(raw).expect("a timer number is not 0"))
    }

    fn raw(self) -> usize {
        self.0.get()
    }

    fn slot(self) -> usize {
        self.raw() as u32 as usize
    }

    fn generation(self) -> u32 {
        (self.raw() >> 32) as u32
    }
}

/// Who a timer goes to when it fires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Owner {
    /// A timer the handler set. Goes to [`Handler::timer`](crate::Handler::timer) with the value given when it was
    /// set.
    Handler(usize),
    /// A retry timer set after an accept failed. When it fires, the listening socket with this number, which
    /// this thread owns, accepts again.
    ListenRetry(usize),
}

#[derive(Clone, Copy)]
enum State {
    // Empty.
    Vacant,
    // In `queue` with this deadline.
    Queued(Instant),
    // Live but without a deadline, so not in `queue`. Does not fire until a move gives it a deadline.
    Never,
    // Its deadline came, so it was moved from `queue` to `due`, and it waits for its turn to fire.
    Due,
}

struct Slot {
    generation: u32,
    state: State,
    owner: Owner,
}

/// The timers of one thread. One slot is given up after 2^32 - 1 uses: when its generation would wrap, the slot
/// stays empty for good, so an old number never matches a live timer.
#[derive(Default)]
pub(crate) struct Timers {
    slots: Vec<Slot>,
    // Free slot numbers.
    free: Vec<usize>,
    // Set timers. Earlier deadlines come first; equal deadlines are ordered by number value.
    queue: BTreeSet<(Instant, usize)>,
    // The timers to fire this time. In deadline order; `next_due` takes them out one by one from `due_at`.
    due: Vec<usize>,
    due_at: usize,
}

impl Timers {
    /// Sets a timer to fire at `deadline`. If `deadline` is `None`, it is a timer without a deadline. It gets a
    /// live number, but does not fire until a move ([`reset`](Timers::reset)) gives it a deadline.
    pub(crate) fn set(&mut self, deadline: Option<Instant>, owner: Owner) -> TimerId {
        let slot = self.free.pop().unwrap_or_else(|| {
            assert!(self.slots.len() < u32::MAX as usize, "too many timers");
            self.slots.push(Slot {
                generation: 1,
                state: State::Vacant,
                owner,
            });
            self.slots.len() - 1
        });
        let id = TimerId::new(slot, self.slots[slot].generation);
        self.slots[slot].owner = owner;
        self.slots[slot].state = match deadline {
            Some(deadline) => {
                self.queue.insert((deadline, id.raw()));
                State::Queued(deadline)
            }
            None => State::Never,
        };
        id
    }

    // The slot of a live number. `None` for a dead number.
    fn live(&mut self, id: TimerId) -> Option<&mut Slot> {
        let slot = self.slots.get_mut(id.slot())?;
        let live = slot.generation == id.generation() && !matches!(slot.state, State::Vacant);
        live.then_some(slot)
    }

    /// The owner of a timer that has not fired yet. `None` for a dead number.
    pub(crate) fn owner(&mut self, id: TimerId) -> Option<Owner> {
        self.live(id).map(|slot| slot.owner)
    }

    /// Cancels a timer. `true` if it had not fired yet, `false` for a dead number.
    pub(crate) fn cancel(&mut self, id: TimerId) -> bool {
        let Some(slot) = self.live(id) else {
            return false;
        };
        let state = slot.state;
        self.release(id);
        if let State::Queued(deadline) = state {
            self.queue.remove(&(deadline, id.raw()));
        }
        true
    }

    /// Changes the deadline of a timer that has not fired yet to `deadline`. The number and owner stay the same.
    /// `false` for a dead number.
    pub(crate) fn reset(&mut self, id: TimerId, deadline: Instant) -> bool {
        let Some(slot) = self.live(id) else {
            return false;
        };
        // A timer already moved to `due` is set again too. `next_due` skips entries whose state is not Due.
        let old = std::mem::replace(&mut slot.state, State::Queued(deadline));
        if let State::Queued(old) = old {
            self.queue.remove(&(old, id.raw()));
        }
        self.queue.insert((deadline, id.raw()));
        true
    }

    /// The nearest deadline. `None` if no timer is set.
    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        self.queue.first().map(|&(deadline, _)| deadline)
    }

    /// Moves the timers whose deadline is at or before `now` to the list to fire, earliest first, up to
    /// [`TIMER_BATCH`]. The due timers beyond that stay set: their deadline is past, so the loop does not sleep
    /// and the next round takes them. Timers set or moved after this do not enter this list even if their
    /// deadline has passed.
    pub(crate) fn collect_due(&mut self, now: Instant) {
        self.due.clear();
        self.due_at = 0;
        while self.due.len() < TIMER_BATCH {
            let Some(&(deadline, raw)) = self.queue.first() else {
                break;
            };
            if deadline > now {
                break;
            }
            self.queue.pop_first();
            self.slots[TimerId::from_raw(raw).slot()].state = State::Due;
            self.due.push(raw);
        }
    }

    /// Takes the next timer out of the list to fire. The number of the taken timer is dead. Timers cancelled or
    /// moved after entering the list are skipped.
    pub(crate) fn next_due(&mut self) -> Option<(TimerId, Owner)> {
        while let Some(&raw) = self.due.get(self.due_at) {
            self.due_at += 1;
            let id = TimerId::from_raw(raw);
            let slot = &self.slots[id.slot()];
            if slot.generation == id.generation() && matches!(slot.state, State::Due) {
                let owner = slot.owner;
                self.release(id);
                return Some((id, owner));
            }
        }
        None
    }

    // Frees the slot and bumps the generation so this number never matches again. If the generation is at its
    // maximum, the slot is not put back on the free list, so it stays empty and this number matches nothing.
    fn release(&mut self, id: TimerId) {
        let slot = &mut self.slots[id.slot()];
        slot.state = State::Vacant;
        if let Some(generation) = slot.generation.checked_add(1) {
            slot.generation = generation;
            self.free.push(id.slot());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    // Takes everything out of the list to fire.
    fn fire(timers: &mut Timers, now: Instant) -> Vec<TimerId> {
        timers.collect_due(now);
        std::iter::from_fn(|| timers.next_due().map(|(id, _)| id)).collect()
    }

    #[test]
    fn fires_in_deadline_order_and_not_before() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut timers = Timers::default();
        let late = timers.set(Some(at(30)), Owner::Handler(0));
        let early = timers.set(Some(at(10)), Owner::Handler(0));
        let middle = timers.set(Some(at(20)), Owner::Handler(0));

        assert_eq!(timers.next_deadline(), Some(at(10)));
        assert_eq!(fire(&mut timers, at(9)), []);
        // It fires at a time equal to the deadline.
        assert_eq!(fire(&mut timers, at(20)), [early, middle]);
        assert_eq!(timers.next_deadline(), Some(at(30)));
        assert_eq!(fire(&mut timers, at(1000)), [late]);
        assert_eq!(timers.next_deadline(), None);
        assert_eq!(fire(&mut timers, at(2000)), []);
    }

    #[test]
    fn one_round_fires_at_most_a_batch_and_the_rest_stay_due() {
        let start = Instant::now();
        let mut timers = Timers::default();
        let set: Vec<TimerId> = (0..TIMER_BATCH + 3)
            .map(|at| {
                let deadline = start + Duration::from_micros(at as u64);
                timers.set(Some(deadline), Owner::Handler(0))
            })
            .collect();
        let now = start + Duration::from_secs(1);

        assert_eq!(fire(&mut timers, now), set[..TIMER_BATCH]);
        // The rest keep their past deadline, so the loop comes straight back for them.
        assert_eq!(
            timers.next_deadline(),
            Some(start + Duration::from_micros(TIMER_BATCH as u64))
        );
        assert_eq!(fire(&mut timers, now), set[TIMER_BATCH..]);
        assert_eq!(timers.next_deadline(), None);
    }

    #[test]
    fn cancelled_timer_never_fires_and_its_id_is_dead() {
        let start = Instant::now();
        let mut timers = Timers::default();
        let cancelled = timers.set(Some(start), Owner::Handler(0));
        let kept = timers.set(Some(start), Owner::Handler(0));

        assert!(timers.cancel(cancelled));
        assert!(!timers.cancel(cancelled));
        assert!(!timers.reset(cancelled, start));
        assert_eq!(timers.owner(cancelled), None);

        // A new timer reusing the same slot does not equal the old number and cannot be touched with the old
        // number.
        let reused = timers.set(Some(start), Owner::ListenRetry(7));
        assert_ne!(reused, cancelled);
        assert!(!timers.cancel(cancelled));
        assert_eq!(timers.owner(reused), Some(Owner::ListenRetry(7)));

        let fired = fire(&mut timers, start);
        assert_eq!(fired.len(), 2);
        assert!(fired.contains(&kept) && fired.contains(&reused));
    }

    #[test]
    fn fired_id_is_dead() {
        let start = Instant::now();
        let mut timers = Timers::default();
        let id = timers.set(Some(start), Owner::Handler(0));
        assert_eq!(fire(&mut timers, start), [id]);

        assert!(!timers.cancel(id));
        assert!(!timers.reset(id, start));
        assert_eq!(fire(&mut timers, start + Duration::from_secs(1)), []);
    }

    #[test]
    fn slot_at_the_last_generation_is_retired() {
        let start = Instant::now();
        let mut timers = Timers::default();
        // Without a deadline the timer is not in the queue, whose entries carry the number.
        let first = timers.set(None, Owner::Handler(0));
        timers.slots[first.slot()].generation = u32::MAX;
        let old = TimerId::new(first.slot(), u32::MAX);
        assert!(timers.cancel(old));
        let new = timers.set(Some(start), Owner::Handler(1));

        assert_ne!(new.slot(), old.slot());
        assert_eq!(timers.owner(old), None);
        assert!(!timers.cancel(old));
        assert!(!timers.reset(old, start));
        assert_eq!(timers.owner(new), Some(Owner::Handler(1)));
        assert_eq!(fire(&mut timers, start), [new]);
    }

    #[test]
    fn timer_without_a_deadline_fires_only_after_it_gets_one() {
        let start = Instant::now();
        let far = start + Duration::from_secs(3600);
        let mut timers = Timers::default();
        let never = timers.set(None, Owner::Handler(7));

        // The number is live, but there is no deadline to wait for, and it never fires however long passes.
        assert_eq!(timers.owner(never), Some(Owner::Handler(7)));
        assert_eq!(timers.next_deadline(), None);
        assert_eq!(fire(&mut timers, far), []);

        // Once given a deadline, it is like any other timer.
        assert!(timers.reset(never, start));
        assert_eq!(timers.next_deadline(), Some(start));
        assert_eq!(fire(&mut timers, start), [never]);

        // A timer without a deadline can be cancelled too, and cancelling makes its number dead.
        let cancelled = timers.set(None, Owner::Handler(0));
        assert!(timers.cancel(cancelled));
        assert!(!timers.reset(cancelled, start));
        assert_eq!(fire(&mut timers, far), []);
    }

    #[test]
    fn owner_and_its_value_survive_a_reset() {
        let start = Instant::now();
        let mut timers = Timers::default();
        let id = timers.set(Some(start), Owner::Handler(42));
        assert!(timers.reset(id, start + Duration::from_millis(5)));

        timers.collect_due(start + Duration::from_millis(5));
        assert_eq!(timers.next_due(), Some((id, Owner::Handler(42))));
        assert_eq!(timers.next_due(), None);
    }

    #[test]
    fn reset_moves_the_deadline_and_keeps_the_id() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut timers = Timers::default();
        let pushed_back = timers.set(Some(at(10)), Owner::Handler(0));
        let pulled_in = timers.set(Some(at(500)), Owner::Handler(0));

        assert!(timers.reset(pushed_back, at(100)));
        assert!(timers.reset(pulled_in, at(50)));
        assert_eq!(timers.next_deadline(), Some(at(50)));

        assert_eq!(fire(&mut timers, at(10)), []);
        assert_eq!(fire(&mut timers, at(60)), [pulled_in]);
        assert_eq!(fire(&mut timers, at(99)), []);
        assert_eq!(fire(&mut timers, at(100)), [pushed_back]);
        assert_eq!(timers.next_deadline(), None);
    }

    #[test]
    fn timer_cancelled_or_moved_after_it_became_due_does_not_fire_now() {
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let mut timers = Timers::default();
        let first = timers.set(Some(at(1)), Owner::Handler(0));
        let cancelled = timers.set(Some(at(2)), Owner::Handler(0));
        let moved = timers.set(Some(at(3)), Owner::Handler(0));
        let last = timers.set(Some(at(4)), Owner::Handler(0));

        // All four are in the list to fire. After the first fires (inside the handler), the second is cancelled
        // and the third is moved.
        timers.collect_due(at(10));
        assert_eq!(timers.next_due(), Some((first, Owner::Handler(0))));
        assert!(timers.cancel(cancelled));
        assert!(timers.reset(moved, at(50)));
        // A timer set at this point enters the next list even though its deadline has passed.
        let added = timers.set(Some(at(5)), Owner::Handler(0));

        assert_eq!(timers.next_due(), Some((last, Owner::Handler(0))));
        assert_eq!(timers.next_due(), None);
        assert_eq!(timers.next_deadline(), Some(at(5)));
        assert_eq!(fire(&mut timers, at(10)), [added]);
        assert_eq!(fire(&mut timers, at(50)), [moved]);
    }

    #[test]
    fn timers_with_the_same_deadline_each_fire_once() {
        let start = Instant::now();
        let mut timers = Timers::default();
        let ids: Vec<TimerId> = (0..100)
            .map(|_| timers.set(Some(start), Owner::Handler(0)))
            .collect();

        let mut fired = fire(&mut timers, start);
        fired.sort_unstable_by_key(|id| id.0);
        let mut expected = ids;
        expected.sort_unstable_by_key(|id| id.0);
        assert_eq!(fired, expected);
    }
}
