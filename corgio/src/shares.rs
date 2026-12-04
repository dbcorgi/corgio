//! The groups and shares of one thread. Picks, among the groups with jobs in their queues, the group to work next.
//!
//! Each group has a queue (first in, first out), a share, and a virtual time. After a group's job runs, the
//! cost of that job (the bytes received) divided by the share is added to the group's virtual time, and the next
//! job is taken from the group with the smallest virtual time among those whose queues are not empty.
//! So groups whose queues stay full split the cost in proportion to their shares, and a group that alone has a
//! full queue uses everything regardless of its share. This is the method used by glommio's task queues
//! (`TaskQueue::account_vruntime` and `run_one_task_queue` in `executor/mod.rs`) and by Linux CFS.
//!
//! A group whose queue was empty cannot save up its share while it rests. When it gets work again, its virtual
//! time is not set lower than the smallest virtual time of the groups working at that moment (`floor`). glommio
//! (`maybe_activate`) overwrites the virtual time with that value at this point, forgetting even what the group
//! overused, but here the larger of the two is used, as CFS (`place_entity`) does. A group whose reads arrive
//! sparsely empties its queue often, so forgetting the overuse each time it empties would break the shares. The
//! overuse is at most the cost of one job (a job is not cut off midway).
//!
//! `floor` is the value when a job was last taken out, so it is the position before that job's cost is charged.
//! So a group that re-enters the queue while a job runs can start from a position ahead by the cost of that one
//! job. Only groups that used less get this position, so it does not accumulate.
//!
//! This module does not look at the clock and does not know what goes into the queues. The caller measures and
//! gives the cost.

use std::cmp::Reverse;
use std::collections::binary_heap::PeekMut;
use std::collections::{BinaryHeap, VecDeque};
use std::io;

// number = generation (upper 32 bits) | slot number (lower 32 bits).
const _: () = assert!(usize::BITS == 64);

/// The largest share a group can have. A share is an integer from 1 up to this value
/// ([`Context::create_group`](crate::Context::create_group),
/// [`Context::set_share`](crate::Context::set_share)). The same range as `cpu.weight` in Linux cgroup v2.
pub const MAX_SHARE: u32 = 10_000;

/// The share the default group ([`Group::default`]) starts with. Set the shares of other groups relative to this
/// value. The same as the default of `cpu.weight`.
pub const DEFAULT_SHARE: u32 = 100;

/// The number of a group whose sockets on a thread split the bytes they receive by share.
///
/// Used to bundle the connections a thread handles by criteria the user code chooses, so that a bundle with many
/// connections or much to receive cannot take over the thread. Create a group with a share using
/// [`Context::create_group`](crate::Context::create_group), and put sockets into it with
/// [`Context::set_group`](crate::Context::set_group). Groups exist separately per thread. A number has meaning
/// only on the thread that created it, and shares are not balanced across threads.
///
/// # What is shared
///
/// What is shared is the bytes received.
///
/// - Splitting happens only when two or more groups have sockets with receives armed. With one such group or
///   none, shares are not consulted and each socket with a receive armed is read once per loop round (one buffer,
///   or `read_size` worth if the previous read filled its buffer). The count is of groups with receives armed,
///   not of groups created.
/// - When splitting, the bytes read in one loop round are capped (512 KiB, which can be exceeded by one last
///   receive), and the groups with something to read split those bytes in proportion to their shares. If only
///   one group has something to read, that group gets everything. A group that was resting cannot save up its
///   share.
/// - In one round a socket reads at most one read (at most `read_size`, 64 KiB by default). So shares take
///   effect when there are more sockets to read than it takes to fill a round's cap (8 with the defaults), and a
///   group with fewer busy sockets than that can get less than its share.
/// - The time spent in handler calls is not measured. So a group whose work per byte is heavy (it uses TLS, it
///   parses what it receives) uses more CPU than its share.
/// - Sends, timers, messages, and accepts are delivered regardless of shares.
///
/// # The default group
///
/// [`Group::default`] is the default group every thread has from the start. Its initial share is
/// [`DEFAULT_SHARE`], and it cannot be removed. A socket joins it when it enters this thread's table. The default
/// group's number is the same on every thread. If no groups are created, every socket is in this one group, so
/// there is nothing to split.
///
/// # Dead numbers
///
/// When a group is removed ([`Context::remove_group`](crate::Context::remove_group)), its number is dead. Even
/// when the same slot is reused, the new number has a different generation and does not equal the old one, so a
/// dead number cannot touch the new group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Group(usize);

impl Group {
    fn new(slot: usize, generation: u32) -> Group {
        Group((generation as usize) << 32 | slot)
    }

    pub(crate) fn slot(self) -> usize {
        self.0 as u32 as usize
    }

    fn generation(self) -> u32 {
        (self.0 >> 32) as u32
    }
}

impl Default for Group {
    /// The default group.
    fn default() -> Group {
        Group::new(0, 0)
    }
}

struct State<T> {
    share: u32,
    // The accumulated costs charged to this group's jobs, divided by its share. The smaller, the sooner it works.
    vruntime: u64,
    // The number of sources registered in this group.
    sources: usize,
    queue: VecDeque<T>,
}

struct Slot<T> {
    generation: u32,
    state: Option<State<T>>,
}

pub(crate) struct Shares<T> {
    slots: Vec<Slot<T>>,
    // Free slot numbers.
    free: Vec<usize>,
    // (virtual time, slot number) of the groups whose queues are not empty. The smallest is on top. `running` is
    // not here.
    active: BinaryHeap<Reverse<(u64, usize)>>,
    // The slot number of the group whose job was taken out last. After that job's cost is charged, it goes back
    // to `active` when the next job is taken out.
    running: Option<usize>,
    // The smallest virtual time when a job was last taken out. It never decreases.
    floor: u64,
    // The number of entries in all groups' queues.
    queued: usize,
}

impl<T> Shares<T> {
    /// The state with only the default group.
    pub(crate) fn new() -> Shares<T> {
        let mut shares = Shares {
            slots: Vec::new(),
            free: Vec::new(),
            active: BinaryHeap::new(),
            running: None,
            floor: 0,
            queued: 0,
        };
        let default = shares.create(DEFAULT_SHARE).expect("share in range");
        debug_assert_eq!(default, Group::default());
        shares
    }

    /// Creates a group with share `share`. If the share is out of range (1~[`MAX_SHARE`]), the error is
    /// `InvalidInput`.
    pub(crate) fn create(&mut self, share: u32) -> io::Result<Group> {
        check(share)?;
        let slot = self.free.pop().unwrap_or_else(|| {
            assert!(self.slots.len() < u32::MAX as usize, "too many groups");
            self.slots.push(Slot {
                generation: 0,
                state: None,
            });
            self.slots.len() - 1
        });
        self.slots[slot].state = Some(State {
            share,
            // A new group also starts at the same position as a group that got work after resting (`push` sets
            // it).
            vruntime: 0,
            sources: 0,
            queue: VecDeque::new(),
        });
        Ok(Group::new(slot, self.slots[slot].generation))
    }

    fn state(&self, group: Group) -> io::Result<&State<T>> {
        self.slots
            .get(group.slot())
            .filter(|slot| slot.generation == group.generation())
            .and_then(|slot| slot.state.as_ref())
            .ok_or_else(not_found)
    }

    fn state_mut(&mut self, group: Group) -> io::Result<&mut State<T>> {
        self.slots
            .get_mut(group.slot())
            .filter(|slot| slot.generation == group.generation())
            .and_then(|slot| slot.state.as_mut())
            .ok_or_else(not_found)
    }

    /// Changes the group's share. Costs charged after this are divided by the new share. `NotFound` for a dead
    /// number, `InvalidInput` if the share is out of range, and in either case nothing changes.
    pub(crate) fn set_share(&mut self, group: Group, share: u32) -> io::Result<()> {
        let state = self.state_mut(group)?;
        check(share)?;
        state.share = share;
        Ok(())
    }

    /// The group's share. `NotFound` for a dead number.
    pub(crate) fn share(&self, group: Group) -> io::Result<u32> {
        Ok(self.state(group)?.share)
    }

    /// Removes the group. `NotFound` for a dead number, `InvalidInput` for the default group, `ResourceBusy` if
    /// registered sources remain, and in any of these cases nothing changes.
    ///
    /// Whatever is left in the queue is discarded. No sources are registered, so everything left belongs to
    /// registrations already released.
    pub(crate) fn remove(&mut self, group: Group) -> io::Result<()> {
        let state = self.state(group)?;
        let (sources, queued) = (state.sources, state.queue.len());
        if group == Group::default() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the default group cannot be removed",
            ));
        }
        if sources > 0 {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "group still has registered sources",
            ));
        }
        let slot = group.slot();
        self.queued -= queued;
        if self.running == Some(slot) {
            self.running = None;
        } else if queued > 0 {
            self.active.retain(|&Reverse((_, active))| active != slot);
        }
        self.slots[slot].state = None;
        self.slots[slot].generation = self.slots[slot].generation.wrapping_add(1);
        self.free.push(slot);
        Ok(())
    }

    /// One source was registered in the group. `NotFound` for a dead number.
    pub(crate) fn join(&mut self, group: Group) -> io::Result<()> {
        self.state_mut(group)?.sources += 1;
        Ok(())
    }

    /// One source was unregistered from the group.
    pub(crate) fn leave(&mut self, group: Group) {
        let state = self.state_mut(group).expect("a source's group is alive");
        state.sources -= 1;
    }

    /// Pushes onto the back of the group's queue. The group must be live.
    pub(crate) fn push(&mut self, group: Group, item: T) {
        let (slot, floor) = (group.slot(), self.floor);
        let idle = self.running != Some(slot);
        let state = self
            .state_mut(group)
            .expect("a queued source's group is alive");
        let activated = idle && state.queue.is_empty();
        state.queue.push_back(item);
        if activated {
            // Keeps the group from saving up, as share, the work other groups did while it rested.
            state.vruntime = state.vruntime.max(floor);
            let key = Reverse((state.vruntime, slot));
            self.active.push(key);
        }
        self.queued += 1;
    }

    /// Takes out the next job: the front of the group with the smallest virtual time among those whose queues
    /// are not empty. On equal virtual times, the group with the smaller slot number. `None` if nothing is queued.
    ///
    /// A [`charge`](Shares::charge) called after this is charged to this group.
    pub(crate) fn pop(&mut self) -> Option<T> {
        // If the group that worked before has something left in its queue, it is compared again with the other
        // groups using its virtual time with the cost charged.
        let waiting = self.running.take().and_then(|slot| {
            let state = self.slots[slot].state.as_ref().expect("running group");
            (!state.queue.is_empty()).then_some((state.vruntime, slot))
        });
        let (vruntime, slot) = match (waiting, self.active.peek_mut()) {
            // There is a smaller group. Takes it out and puts the group that worked before in its place.
            (Some(key), Some(mut top)) if top.0 < key => {
                std::mem::replace(&mut *top, Reverse(key)).0
            }
            // The group that worked before is still the smallest. With only one group that has work, it is always
            // this case, and the heap is not touched.
            (Some(key), _) => key,
            (None, Some(top)) => PeekMut::pop(top).0,
            (None, None) => return None,
        };
        self.floor = vruntime;
        self.running = Some(slot);
        self.queued -= 1;
        let state = self.slots[slot].state.as_mut().expect("active group");
        state.queue.pop_front()
    }

    /// Charges the cost of the job just taken out to that job's group. If that group was removed in the meantime,
    /// does nothing.
    pub(crate) fn charge(&mut self, cost: u64) {
        let Some(state) = self
            .running
            .and_then(|slot| self.slots[slot].state.as_mut())
        else {
            return;
        };
        // The larger the share, the slower virtual time advances. For the group with the largest share, virtual
        // time advances by the cost as is. Even when the cost measures as 0 (the clock is not that fine-grained),
        // virtual time advances, so that one group is not picked over and over.
        let scaled = cost.saturating_mul(u64::from(MAX_SHARE)) / u64::from(state.share);
        let scaled = scaled.max(1);
        if let Some(vruntime) = state.vruntime.checked_add(scaled) {
            state.vruntime = vruntime;
            return;
        }
        // Virtual time overflows u64. Makes room by pulling every group's virtual time back by `floor`. The
        // differences between groups stay the same. Groups below `floor` become 0, but those are only groups with
        // empty queues, and they are set to `floor` anyway when they get work.
        let floor = std::mem::take(&mut self.floor);
        for state in self.slots.iter_mut().filter_map(|slot| slot.state.as_mut()) {
            state.vruntime = state.vruntime.saturating_sub(floor);
        }
        self.active = std::mem::take(&mut self.active)
            .into_iter()
            .map(|Reverse((vruntime, slot))| Reverse((vruntime.saturating_sub(floor), slot)))
            .collect();
        let state = self
            .running
            .and_then(|slot| self.slots[slot].state.as_mut());
        let state = state.expect("running group");
        state.vruntime = state.vruntime.saturating_add(scaled);
    }

    /// The number of entries in all groups' queues.
    pub(crate) fn queued(&self) -> usize {
        self.queued
    }

    /// Empties every group's queue and appends the entries to `into`. Groups with smaller virtual times come
    /// first, and within a group in the order pushed.
    ///
    /// Charges nothing, and touches neither the virtual times, `floor`, nor the group that worked before
    /// (`running`). Emptying by taking out with [`pop`](Shares::pop) would raise `floor` to the largest virtual
    /// time among the remaining groups, so every group would restart from the same line at the next push (the
    /// accumulated leads would be erased).
    pub(crate) fn drain(&mut self, into: &mut Vec<T>) {
        if let Some(slot) = self.running {
            let state = self.slots[slot].state.as_mut().expect("running group");
            into.extend(state.queue.drain(..));
        }
        while let Some(Reverse((_, slot))) = self.active.pop() {
            let state = self.slots[slot].state.as_mut().expect("active group");
            into.extend(state.queue.drain(..));
        }
        self.queued = 0;
    }

    /// The number of live groups. At least 1, since the default group exists.
    #[cfg(test)]
    pub(crate) fn groups(&self) -> usize {
        self.slots.len() - self.free.len()
    }
}

fn check(share: u32) -> io::Result<()> {
    if (1..=MAX_SHARE).contains(&share) {
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "share must be between 1 and 10000",
    ))
}

fn not_found() -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, "group does not exist")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;

    // One group's job: what goes into the queue is the group's index, and the cost of one job is `cost`.
    struct Load {
        group: Group,
        share: u32,
        cost: u64,
    }

    fn load(shares: &mut Shares<usize>, share: u32, cost: u64) -> Load {
        let group = shares.create(share).unwrap();
        Load { group, share, cost }
    }

    // Runs groups that always have work `picks` times and returns the cost charged to each group. A job taken
    // out is pushed back after its cost is charged. After each job, checks that no group, relative to its share,
    // is ahead of any other group by more than the cost of one of its own jobs.
    fn run(shares: &mut Shares<usize>, loads: &[Load], picks: usize) -> Vec<u64> {
        let mut got = vec![0_u64; loads.len()];
        for _ in 0..picks {
            let at = shares.pop().expect("every group has work");
            shares.charge(loads[at].cost);
            got[at] += loads[at].cost;
            shares.push(loads[at].group, at);
            for i in 0..loads.len() {
                for j in 0..loads.len() {
                    // got_i / share_i <= got_j / share_j + cost_i / share_i
                    let (share_i, share_j) =
                        (u128::from(loads[i].share), u128::from(loads[j].share));
                    let ahead = u128::from(got[i]) * share_j;
                    let limit = u128::from(got[j]) * share_i + u128::from(loads[i].cost) * share_j;
                    assert!(ahead <= limit, "group {i} ran ahead of group {j}");
                }
            }
        }
        got
    }

    // Starts by pushing one job per group.
    fn start(shares: &mut Shares<usize>, loads: &[Load]) {
        for (at, load) in loads.iter().enumerate() {
            shares.push(load.group, at);
        }
    }

    // The fraction of the total.
    fn fractions(got: &[u64]) -> Vec<f64> {
        let total: u64 = got.iter().sum();
        got.iter().map(|&got| got as f64 / total as f64).collect()
    }

    fn assert_close(got: f64, want: f64) {
        assert!((got - want).abs() < 0.01, "got {got}, want {want}");
    }

    #[test]
    fn equal_shares_split_the_cost_evenly_whatever_one_item_costs() {
        let mut shares = Shares::new();
        // One side's job is 64 times heavier. The cost, not the count, must be split in half.
        let loads = [
            load(&mut shares, 100, 64_000),
            load(&mut shares, 100, 1_000),
        ];
        start(&mut shares, &loads);
        let got = run(&mut shares, &loads, 10_000);
        let fractions = fractions(&got);
        assert_close(fractions[0], 0.5);
        assert_close(fractions[1], 0.5);
    }

    #[test]
    fn shares_one_to_three_split_the_cost_one_to_three() {
        let mut shares = Shares::new();
        let loads = [
            load(&mut shares, 100, 30_000),
            load(&mut shares, 300, 30_000),
        ];
        start(&mut shares, &loads);
        let got = run(&mut shares, &loads, 10_000);
        let fractions = fractions(&got);
        assert_close(fractions[0], 0.25);
        assert_close(fractions[1], 0.75);
    }

    #[test]
    fn three_groups_split_the_cost_by_their_shares() {
        let mut shares = Shares::new();
        let loads = [
            load(&mut shares, 100, 5_000),
            load(&mut shares, 200, 40_000),
            load(&mut shares, 500, 1_000),
        ];
        start(&mut shares, &loads);
        let got = run(&mut shares, &loads, 30_000);
        let fractions = fractions(&got);
        assert_close(fractions[0], 0.125);
        assert_close(fractions[1], 0.25);
        assert_close(fractions[2], 0.625);
    }

    #[test]
    fn group_alone_gets_everything_whatever_its_share() {
        let mut shares = Shares::new();
        // The group with the smallest share and the one with the largest.
        let small = load(&mut shares, 1, 1_000);
        let large = load(&mut shares, MAX_SHARE, 1_000);
        // While the large group has no work, the small group uses everything.
        shares.push(small.group, 0);
        for _ in 0..1_000 {
            assert_eq!(shares.pop(), Some(0));
            shares.charge(small.cost);
            shares.push(small.group, 0);
        }
        // Once the large group has work, they split by share. At 1:10000 the small group barely runs.
        shares.push(large.group, 1);
        let mut small_ran = 0;
        for _ in 0..1_000 {
            let at = shares.pop().unwrap();
            shares.charge(1_000);
            small_ran += usize::from(at == 0);
            shares.push([small.group, large.group][at], at);
        }
        assert!(small_ran <= 1, "the small group ran {small_ran} times");
        // When the large group's work ends, the small group uses everything again. One job of each group remains
        // in the queue.
        let mut left = [shares.pop().unwrap(), shares.pop().unwrap()];
        left.sort();
        assert_eq!(left, [0, 1]);
        shares.push(small.group, 0);
        for _ in 0..1_000 {
            assert_eq!(shares.pop(), Some(0));
            shares.charge(small.cost);
            shares.push(small.group, 0);
        }
    }

    #[test]
    fn idle_group_hoards_no_credit() {
        let mut shares = Shares::new();
        let loads = [load(&mut shares, 100, 1_000), load(&mut shares, 100, 1_000)];
        // Only one group works for a long time. The other group has no work meanwhile.
        shares.push(loads[0].group, 0);
        for _ in 0..1_000_000 {
            assert_eq!(shares.pop(), Some(0));
            shares.charge(loads[0].cost);
            shares.push(loads[0].group, 0);
        }
        // The resting group gets work. It cannot make up for its idle time all at once; from then on they split
        // in half. `run` checks after each job that neither side is ahead by more than one job.
        shares.push(loads[1].group, 1);
        let got = run(&mut shares, &loads, 1_000);
        assert_eq!(got, [500_000, 500_000]);
    }

    #[test]
    fn overdrawn_group_does_not_shed_its_debt_by_going_idle() {
        let mut shares = Shares::new();
        let heavy = shares.create(100).unwrap();
        let light = shares.create(100).unwrap();
        shares.push(heavy, 0);
        shares.push(light, 1);
        // One heavy job costs as much as 100 light jobs. After that job, the heavy group's queue is empty.
        assert_eq!(shares.pop(), Some(0));
        shares.charge(100_000);
        // Even if the heavy group gets work again right away, the light group runs until it has used as much.
        for _ in 0..100 {
            assert_eq!(shares.pop(), Some(1));
            shares.charge(1_000);
            shares.push(light, 1);
            if shares.queued() == 1 {
                shares.push(heavy, 0);
            }
        }
        // Now both have used the same amount. On equal virtual times, the group with the smaller slot number goes
        // first.
        assert_eq!(shares.pop(), Some(0));
    }

    #[test]
    fn work_that_costs_nothing_does_not_starve_another_group() {
        let mut shares = Shares::new();
        let first = shares.create(100).unwrap();
        let second = shares.create(100).unwrap();
        shares.push(first, 0);
        shares.push(second, 1);
        // The clock is not fine-grained, so the cost always measured as 0. The two groups still take turns.
        for round in 0..100 {
            let at = shares.pop().unwrap();
            assert_eq!(at, round % 2);
            shares.charge(0);
            shares.push([first, second][at], at);
        }
    }

    #[test]
    fn share_change_takes_effect_from_then_on() {
        let mut shares = Shares::new();
        let mut loads = [
            load(&mut shares, 100, 30_000),
            load(&mut shares, 100, 30_000),
        ];
        start(&mut shares, &loads);
        let got = run(&mut shares, &loads, 10_000);
        assert_close(fractions(&got)[1], 0.5);

        shares.set_share(loads[1].group, 300).unwrap();
        loads[1].share = 300;
        let got = run(&mut shares, &loads, 10_000);
        assert_close(fractions(&got)[1], 0.75);
    }

    #[test]
    fn items_of_one_group_leave_in_the_order_they_came() {
        let mut shares = Shares::new();
        let group = Group::default();
        for item in [3, 1, 2] {
            shares.push(group, item);
        }
        assert_eq!(shares.queued(), 3);
        assert_eq!(shares.pop(), Some(3));
        shares.charge(1_000);
        // What is pushed again goes behind what was already queued.
        shares.push(group, 3);
        assert_eq!(shares.pop(), Some(1));
        assert_eq!(shares.pop(), Some(2));
        assert_eq!(shares.pop(), Some(3));
        assert_eq!(shares.pop(), None);
        assert_eq!(shares.queued(), 0);
    }

    #[test]
    fn group_with_sources_is_not_removed_and_keeps_its_queue() {
        let mut shares = Shares::new();
        let group = shares.create(100).unwrap();
        shares.join(group).unwrap();
        shares.push(group, 7);

        let refused = shares.remove(group).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::ResourceBusy);
        // Even after the refusal, the group and its queued jobs are unchanged.
        assert_eq!(shares.queued(), 1);
        assert_eq!(shares.pop(), Some(7));
        shares.charge(1_000);
        assert_eq!(shares.groups(), 2);

        let refused = shares.remove(Group::default()).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::InvalidInput);
        shares.push(Group::default(), 1);
        assert_eq!(shares.pop(), Some(1));
    }

    #[test]
    fn removed_group_drops_its_queue_and_its_id_is_dead() {
        let mut shares = Shares::new();
        let group = shares.create(100).unwrap();
        // The source was unregistered while queued. Its number remains in the queue.
        shares.join(group).unwrap();
        shares.push(group, 7);
        shares.push(group, 8);
        shares.leave(group);
        shares.push(Group::default(), 1);

        shares.remove(group).unwrap();
        assert_eq!(shares.queued(), 1);
        assert_eq!(shares.groups(), 1);
        for result in [
            shares.remove(group),
            shares.set_share(group, 100),
            shares.join(group),
        ] {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::NotFound);
        }

        // A new group reusing the same slot does not equal the old number and does not inherit the old group's
        // queue.
        let reused = shares.create(100).unwrap();
        assert_ne!(reused, group);
        shares.push(reused, 9);
        assert_eq!(shares.pop(), Some(1));
        assert_eq!(shares.pop(), Some(9));
        assert_eq!(shares.pop(), None);
    }

    #[test]
    fn group_removed_while_its_item_runs_is_not_charged() {
        let mut shares = Shares::new();
        let group = shares.create(100).unwrap();
        shares.push(group, 7);
        shares.push(Group::default(), 1);
        // On equal virtual times, the default group, with the smaller slot number, goes first.
        assert_eq!(shares.pop(), Some(1));
        shares.charge(1_000);
        assert_eq!(shares.pop(), Some(7));
        // The handler running that job removed the group. Even if a new group appears in the same slot, the job's
        // cost is not charged to it. If it were, the new group would count as having used as much as the default
        // group and would run after the default group.
        shares.remove(group).unwrap();
        let reused = shares.create(100).unwrap();
        shares.charge(1_000);
        shares.push(Group::default(), 1);
        shares.push(reused, 9);
        assert_eq!(shares.pop(), Some(9));
        assert_eq!(shares.pop(), Some(1));
        assert_eq!(shares.pop(), None);
    }

    #[test]
    fn share_outside_the_range_is_refused() {
        let mut shares = Shares::<usize>::new();
        for share in [0, MAX_SHARE + 1, u32::MAX] {
            assert_eq!(
                shares.create(share).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
            let refused = shares.set_share(Group::default(), share).unwrap_err();
            assert_eq!(refused.kind(), ErrorKind::InvalidInput);
        }
        // The group created after the refusal is the first group. The refusal did not use a slot.
        let lowest = shares.create(1).unwrap();
        let highest = shares.create(MAX_SHARE).unwrap();
        assert_eq!((lowest.slot(), highest.slot()), (1, 2));
        shares.set_share(Group::default(), MAX_SHARE).unwrap();
    }

    #[test]
    fn virtual_time_overflow_keeps_the_distance_between_groups() {
        let mut shares = Shares::new();
        // With a share of 1, virtual time advances at 10000 times the cost. Using `edge` reaches the end of u64.
        let edge = u64::MAX / u64::from(MAX_SHARE);
        let first = shares.create(1).unwrap();
        let second = shares.create(1).unwrap();
        shares.push(first, 0);
        shares.push(second, 1);
        // Sends both groups close to the end of u64. The first group has used 1 more.
        assert_eq!(shares.pop(), Some(0));
        shares.charge(edge - 1);
        shares.push(first, 0);
        assert_eq!(shares.pop(), Some(1));
        shares.charge(edge - 2);
        shares.push(second, 1);
        // The second group, having used less, runs, and its cost overflows the virtual time. Now the second has
        // used 9 more.
        assert_eq!(shares.pop(), Some(1));
        shares.charge(10);
        shares.push(second, 1);
        // The difference stays the same after the overflow, so the first group runs until it makes up the 9.
        for _ in 0..3 {
            assert_eq!(shares.pop(), Some(0));
            shares.charge(3);
            shares.push(first, 0);
        }
        // They are equal. The first group, with the smaller slot number, runs once more, then the second.
        assert_eq!(shares.pop(), Some(0));
        shares.charge(3);
        shares.push(first, 0);
        assert_eq!(shares.pop(), Some(1));
        // A group that gets work after resting cannot use up its share all at once even after the overflow. After
        // it runs once, the turn goes to the group that used less.
        shares.set_share(Group::default(), 1).unwrap();
        shares.push(Group::default(), 2);
        shares.charge(10);
        shares.push(second, 1);
        assert_eq!(shares.pop(), Some(2));
        shares.charge(10);
        shares.push(Group::default(), 2);
        assert_eq!(shares.pop(), Some(0));
    }
}
