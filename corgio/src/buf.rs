//! The runtime buffer [`Buf`], the per-buffer state [`BufState`], and the handle [`Buffers`] used outside
//! callbacks.
//!
//! Buffer storage differs by path (`poll::pool` on the poll path, `uring::pool` on the io_uring path). Whether a
//! buffer is taken, whether it is sending, and how many are left are tracked by a single [`BufState`]
//! regardless of the path.

use crate::poll;
use crate::shares::Group;
use std::cell::{Ref, RefMut};
use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::rc::Rc;

/// The default size of one buffer ([`Builder::buffer_size`](crate::Builder::buffer_size)).
pub(crate) const DEFAULT_BUFFER_SIZE: usize = 16 * 1024;

/// The default number of bytes read at once ([`Builder::read_size`](crate::Builder::read_size)).
pub(crate) const DEFAULT_READ_SIZE: usize = 64 * 1024;

/// The default buffer memory per thread ([`Builder::buffer_memory`](crate::Builder::buffer_memory)).
pub(crate) const DEFAULT_BUFFER_MEMORY: usize = 128 * 1024 * 1024;

/// The range of the size of one buffer. The upper end is the bytes of one round in which shares are divided
/// (`flows::R`). If one buffer or one read were larger, there would be no unit left to divide a round by share.
pub(crate) const MIN_BUFFER_SIZE: usize = 16 * 1024;
pub(crate) const MAX_BUFFER_SIZE: usize = crate::flows::R;

/// The range of the buffer count per thread. The upper end is because buffer numbers are `u16` (the buffer number
/// in an io_uring receive buffer ring entry is 16 bits too, `bid` in the kernel's `struct io_uring_buf`). It has
/// nothing to do with the number of entries in a group ring.
const MIN_BUFFER_COUNT: usize = 64;
const MAX_BUFFER_COUNT: usize = 1 << 16;

/// The buffer size and count per thread, and the bytes read at once. They are validated and set when the runtime
/// starts ([`Sizes::new`]) and do not change while the thread runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Sizes {
    /// The bytes of one buffer. One receive completion carries at most this much.
    pub(crate) buffer: usize,
    /// The buffer count per thread. If it is too small, receives end with `ENOBUFS` and [`Context::alloc`]
    /// returns `None`, but nothing goes wrong.
    ///
    /// [`Context::alloc`]: crate::Context::alloc
    pub(crate) count: usize,
    /// The bytes read at once on the poll path after a full read (`read / buffer` buffers).
    pub(crate) read: usize,
}

impl Sizes {
    /// Validates the settings. A broken rule gives an `InvalidInput` stating that rule.
    pub(crate) fn new(buffer: usize, read: usize, memory: usize) -> io::Result<Sizes> {
        let invalid = |message: String| Err(io::Error::new(io::ErrorKind::InvalidInput, message));
        if !(MIN_BUFFER_SIZE..=MAX_BUFFER_SIZE).contains(&buffer) || !buffer.is_power_of_two() {
            return invalid(format!(
                "buffer_size is {buffer} but must be a power of two from {MIN_BUFFER_SIZE} to {MAX_BUFFER_SIZE} bytes"
            ));
        }
        if read < buffer || !read.is_multiple_of(buffer) || read > MAX_BUFFER_SIZE {
            return invalid(format!(
                "read_size is {read} but must be a multiple of buffer_size ({buffer}) up to {MAX_BUFFER_SIZE} bytes"
            ));
        }
        let count = memory / buffer;
        if !(MIN_BUFFER_COUNT..=MAX_BUFFER_COUNT).contains(&count) {
            return invalid(format!(
                "buffer_memory is {memory} bytes, {count} buffers of {buffer} bytes, but must hold {MIN_BUFFER_COUNT} to {MAX_BUFFER_COUNT} buffers"
            ));
        }
        Ok(Sizes {
            buffer,
            count,
            read,
        })
    }

    /// Buffer numbers `0..count`.
    pub(crate) fn bids(&self) -> impl DoubleEndedIterator<Item = u16> {
        (0..self.count).map(|bid| bid as u16)
    }
}

impl Default for Sizes {
    fn default() -> Sizes {
        Sizes::new(
            DEFAULT_BUFFER_SIZE,
            DEFAULT_READ_SIZE,
            DEFAULT_BUFFER_MEMORY,
        )
        .expect("the defaults are valid")
    }
}

/// The used range `[start, end)` of one runtime buffer.
///
/// A receive completion hands it over holding the received bytes ([`Completion::Recv`]), or [`Context::alloc`]
/// gives it as an empty buffer. When done with it, return it with [`Context::release`]. It is returned only by
/// value, so it cannot be returned twice. Dropping it without returning it leaves the thread with that many fewer
/// buffers.
///
/// It cannot be cloned or sent outside its thread (`!Send`, `!Sync`). A buffer number means something only in
/// that thread's buffer pool.
///
/// On the io_uring path, when the kernel uses one buffer for several consecutive receives (`IOU_PBUF_RING_INC`,
/// Linux 6.12 or later), a received `Buf` is one piece of that buffer. A piece's empty space is 0 bytes, so it
/// cannot be filled further with [`fill`](Buf::fill) (it would overwrite the following piece). Pieces of the same
/// buffer count as the same buffer under the borrowing rules ([`Buffers`], "Borrowing").
///
/// [`Completion::Recv`]: crate::Completion::Recv
/// [`Context::alloc`]: crate::Context::alloc
/// [`Context::release`]: crate::Context::release
#[derive(Debug)]
pub struct Buf {
    pub(crate) bid: u16,
    pub(crate) start: u32,
    pub(crate) end: u32,
    // The size of one buffer (the thread's `Sizes::buffer`).
    cap: u32,
    // Size 0. Makes `Buf` `!Send` and `!Sync`.
    _thread: PhantomData<*const ()>,
}

impl Buf {
    pub(crate) fn new(bid: u16, end: usize, cap: usize) -> Buf {
        Buf::piece(bid, 0, end, cap)
    }

    /// `[start, end)` of buffer `bid`. `cap` is the end up to which [`fill`](Buf::fill) can fill.
    pub(crate) fn piece(bid: u16, start: usize, end: usize, cap: usize) -> Buf {
        Buf {
            bid,
            start: start as u32,
            end: end as u32,
            cap: cap as u32,
            _thread: PhantomData,
        }
    }

    /// The end up to which [`fill`](Buf::fill) can fill.
    pub(crate) fn cap(&self) -> usize {
        self.cap as usize
    }

    /// The number of bytes in the used range.
    pub fn len(&self) -> usize {
        (self.end - self.start) as usize
    }

    /// Whether the used range is empty.
    pub fn is_empty(&self) -> bool {
        self.start == self.end
    }

    /// Treats the first `n` bytes as consumed. Use it to send the rest after a partial send.
    ///
    /// # Panics
    ///
    /// Panics if `n` is greater than [`len`](Buf::len).
    pub fn advance(&mut self, n: usize) {
        assert!(n <= self.len(), "advance past the end of the buffer");
        self.start += n as u32;
    }

    /// Adds the first `n` bytes of the empty space at the back of the buffer
    /// ([`Context::spare`](crate::Context::spare)) to the used range. Call it after writing bytes into that space.
    ///
    /// # Panics
    ///
    /// Panics if `n` is greater than the empty space.
    pub fn fill(&mut self, n: usize) {
        assert!(
            n <= (self.cap - self.end) as usize,
            "fill past the end of the buffer"
        );
        self.end += n as u32;
    }
}

/// The per-buffer state: the count the caller holds (1 for a taken buffer, 1 per piece for INC pieces on the
/// io_uring path) and the count sending.
///
/// If a buffer is returned before its send ends, another receive can write into it and another connection's
/// bytes can go out mixed in (the io_uring path). So [`give`](BufState::give) panics even in release builds.
pub(crate) struct BufState {
    taken: Box<[u32]>,
    sending: Box<[u32]>,
}

impl BufState {
    /// The state of `count` buffers with none taken.
    pub(crate) fn new(count: usize) -> BufState {
        BufState {
            taken: vec![0; count].into_boxed_slice(),
            sending: vec![0; count].into_boxed_slice(),
        }
    }

    /// Takes one remaining buffer for the caller.
    pub(crate) fn take(&mut self, bid: u16) {
        let taken = &mut self.taken[bid as usize];
        assert!(*taken == 0, "buffer {bid} is already taken");
        *taken = 1;
    }

    /// Hands one more piece of buffer `bid` in the receive buffer ring to the caller (INC on the io_uring path).
    #[cfg(all(target_os = "linux", feature = "uring"))]
    pub(crate) fn take_piece(&mut self, bid: u16) {
        self.taken[bid as usize] += 1;
    }

    /// Takes back one buffer (piece) from the caller. `true` if nothing more of that buffer is held. Panics if
    /// everything held is sending.
    pub(crate) fn give(&mut self, bid: u16) -> bool {
        let (taken, sending) = (self.taken[bid as usize], self.sending[bid as usize]);
        assert!(
            sending < taken || taken == 0,
            "buffer {bid} released while being sent"
        );
        assert!(taken > 0, "buffer {bid} is not taken");
        self.taken[bid as usize] = taken - 1;
        taken == 1
    }

    /// Whether the caller holds anything.
    #[cfg(all(target_os = "linux", feature = "uring"))]
    pub(crate) fn taken(&self, bid: u16) -> bool {
        self.taken[bid as usize] > 0
    }

    /// Checks that the buffer is held by the caller.
    pub(crate) fn check(&self, bid: u16) {
        assert!(self.taken[bid as usize] > 0, "buffer {bid} is not taken");
    }

    /// Starts a send. Panics if it sends more than is held (each completion lowers the count by one, so with
    /// overlapping sends the buffer could be returned after the first completion).
    pub(crate) fn start_send(&mut self, bid: u16) {
        self.check(bid);
        let sending = &mut self.sending[bid as usize];
        assert!(
            *sending < self.taken[bid as usize],
            "buffer {bid} is already being sent"
        );
        *sending += 1;
    }

    /// The send has ended. Called right before delivering the `Sent` completion.
    pub(crate) fn end_send(&mut self, bid: u16) {
        self.sending[bid as usize] -= 1;
    }
}

/// Receive buffer metrics: the receive buffer count, limit, and deferred receive count of one group or the whole
/// thread. Given by [`Context::buffer_stats`](crate::Context::buffer_stats) and
/// [`Context::buffer_stats_total`](crate::Context::buffer_stats_total).
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BufferStats {
    /// The number of buffers handed over by receives and not yet returned. The io_uring path also counts buffers
    /// put into the group's receive buffer ring (which the kernel will soon use for receiving). Buffers for
    /// sending ([`Context::alloc`](crate::Context::alloc)) are not counted.
    pub held: usize,
    /// The limit on `held`. For the whole thread it is the thread's buffer count.
    pub limit: usize,
    /// The number of times a receive was deferred for lack of buffers: it could not read (fill) because the group
    /// was at the limit, or the shared pool ran out and the receive ended with `ENOBUFS`. Receives pushed to the
    /// next round by share division are not counted.
    pub deferred: u64,
}

// The receive buffer count of one group slot. `group` is the group currently using the slot.
#[derive(Clone, Copy)]
struct Count {
    group: Group,
    held: usize,
    deferred: u64,
    // A receive is at the limit. When a buffer comes back, the group is put into `returned`.
    blocked: bool,
}

/// The per-group receive buffer accounting: for each buffer handed over by a receive, its group (slot and
/// generation), and per group the held count and the deferred count. The pools of both paths share it.
///
/// A buffer's owner is recorded down to the generation, so if a group is removed and a new group is created in the
/// same slot, a buffer of the old group coming back does not lower the new group's held count.
pub(crate) struct GroupBufs {
    // For each buffer, the group it was handed to by a receive.
    owner: Box<[Option<Group>]>,
    // The count for each group slot number.
    counts: Vec<Option<Count>>,
    // The total of buffers handed over by receives and not returned.
    held: usize,
    // The total of deferred receives (including those of removed groups).
    deferred: u64,
    // Groups that had a receive at the limit and then got a buffer back.
    returned: Vec<Group>,
    // The number of groups with a receive at the limit (`Count::blocked`). If 0, group slots are not scanned.
    blocked: usize,
}

impl GroupBufs {
    pub(crate) fn new(count: usize) -> GroupBufs {
        GroupBufs {
            owner: vec![None; count].into_boxed_slice(),
            counts: Vec::new(),
            held: 0,
            deferred: 0,
            returned: Vec::new(),
            blocked: 0,
        }
    }

    // The group's count. If an old group was using the slot, it starts over.
    fn count_mut(&mut self, group: Group) -> &mut Count {
        let slot = group.slot();
        if self.counts.len() <= slot {
            self.counts.resize(slot + 1, None);
        }
        let blocked = &mut self.blocked;
        let count = self.counts[slot].get_or_insert(Count {
            group,
            held: 0,
            deferred: 0,
            blocked: false,
        });
        if count.group != group {
            if count.blocked {
                *blocked -= 1;
            }
            *count = Count {
                group,
                held: 0,
                deferred: 0,
                blocked: false,
            };
        }
        count
    }

    fn count(&self, group: Group) -> Option<&Count> {
        self.counts
            .get(group.slot())
            .and_then(Option::as_ref)
            .filter(|count| count.group == group)
    }

    /// Buffer `bid` was handed to group `group` by a receive.
    pub(crate) fn received(&mut self, bid: u16, group: Group) {
        debug_assert!(self.owner[bid as usize].is_none());
        self.owner[bid as usize] = Some(group);
        self.count_mut(group).held += 1;
        self.held += 1;
    }

    /// Buffer `bid` came back. If it was handed over by a receive, lowers that group's held count (skipped if the
    /// group is already removed).
    pub(crate) fn released(&mut self, bid: u16) {
        let Some(group) = self.owner[bid as usize].take() else {
            return;
        };
        self.held -= 1;
        let Some(count) = self.counts.get_mut(group.slot()).and_then(Option::as_mut) else {
            return;
        };
        if count.group != group {
            return;
        }
        count.held -= 1;
        if std::mem::take(&mut count.blocked) {
            self.blocked -= 1;
            self.returned.push(group);
        }
    }

    /// The group's receive was deferred for lack of buffers (the group limit or an empty shared pool). Call it
    /// only when a receive is first deferred.
    pub(crate) fn defer(&mut self, group: Group) {
        self.count_mut(group).deferred += 1;
        self.deferred += 1;
    }

    /// The group's receive waits at the group limit. When the group's buffers come back or the limit rises, the
    /// group goes into `returned`.
    pub(crate) fn block(&mut self, group: Group) {
        if !std::mem::replace(&mut self.count_mut(group).blocked, true) {
            self.blocked += 1;
        }
    }

    /// The limit rose (the sum of shares of groups with receives dropped). Puts every group waiting at the limit
    /// into `returned` so it is looked at again.
    pub(crate) fn wake_blocked(&mut self) {
        if self.blocked == 0 {
            return;
        }
        for count in self.counts.iter_mut().flatten() {
            if std::mem::take(&mut count.blocked) {
                self.returned.push(count.group);
            }
        }
        self.blocked = 0;
    }

    /// Whether any group is waiting at the limit.
    pub(crate) fn any_blocked(&self) -> bool {
        self.blocked > 0
    }

    /// The number of buffers the group holds for receiving.
    pub(crate) fn held(&self, group: Group) -> usize {
        self.count(group).map_or(0, |count| count.held)
    }

    /// The number of the group's deferred receives.
    pub(crate) fn deferred(&self, group: Group) -> u64 {
        self.count(group).map_or(0, |count| count.deferred)
    }

    /// The total of buffers handed over by receives and not returned, and the total of deferred receives.
    pub(crate) fn totals(&self) -> (usize, u64) {
        (self.held, self.deferred)
    }

    /// Takes the groups that got buffers back after being at the limit and appends them to `into`.
    pub(crate) fn take_returned(&mut self, into: &mut Vec<Group>) {
        into.append(&mut self.returned);
    }

    /// Whether any group got buffers back after being at the limit. If so, the loop does not wait and continues
    /// that group's receives in the next round.
    pub(crate) fn has_returned(&self) -> bool {
        !self.returned.is_empty()
    }

    /// The group of a buffer handed over by a receive (test builds on the io_uring path).
    #[cfg(all(test, target_os = "linux", feature = "uring"))]
    pub(crate) fn owner(&self, bid: u16) -> Option<Group> {
        self.owner[bid as usize]
    }
}

/// A handle for working with this thread's buffers outside handler callbacks. Given by [`Context::buffers`].
///
/// It takes, reads, writes, and returns buffers where a [`Context`] is not available. A clone points to the same
/// buffer pool. It cannot be sent outside its thread (`!Send`).
///
/// # Borrowing
///
/// [`bytes`](Buffers::bytes) and [`spare`](Buffers::spare) borrow each buffer slot separately. Two different
/// buffers can be borrowed at the same time (holding a received buffer's `bytes` while copying into a new
/// buffer's `spare`). Borrowing **the same buffer** again while it is borrowed with `spare`, or borrowing it with
/// `spare` while it is borrowed with `bytes`, panics. Returning a buffer ([`release`](Buffers::release)) while
/// holding a borrow of it panics.
///
/// [`Context::buffers`]: crate::Context::buffers
/// [`Context`]: crate::Context
#[derive(Clone)]
pub struct Buffers {
    pub(crate) store: Store,
}

/// The buffer storage, which differs by path.
#[derive(Clone)]
pub(crate) enum Store {
    /// The poll path: a `Box<[u8]>` per buffer.
    Poll(Rc<poll::pool::Pool>),
    /// The io_uring path: the shared buffer pool. Each group's receive buffer ring reuses this pool's buffers.
    #[cfg(all(target_os = "linux", feature = "uring"))]
    Uring(Rc<crate::uring::pool::Pool>),
}

// Calls the method of the same name on the storage. Both storages' methods have the same names and signatures.
macro_rules! on_store {
    ($store:expr, $pool:ident => $body:expr) => {
        match $store {
            Store::Poll($pool) => $body,
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Store::Uring($pool) => $body,
        }
    };
}

impl Buffers {
    /// Takes an empty buffer to hold bytes to send. `None` if no buffers are left. In that case, retry after the
    /// next completion arrives (usually `Sent`, or after returning a received buffer).
    pub fn alloc(&self) -> Option<Buf> {
        on_store!(&self.store, pool => pool.take().map(|bid| Buf::new(bid, 0, pool.sizes().buffer)))
    }

    /// The buffer's used range. Panics if the same buffer is borrowed with [`spare`](Buffers::spare)
    /// ([Borrowing](Buffers#borrowing)).
    pub fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        on_store!(&self.store, pool => pool.bytes(buf))
    }

    /// The empty space at the back of the buffer (from the end of the used range to the end of the buffer). Write
    /// bytes here and add them to the used range with [`Buf::fill`]. Panics if the same buffer is already borrowed
    /// ([Borrowing](Buffers#borrowing)).
    pub fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        on_store!(&self.store, pool => pool.spare(buf))
    }

    /// Returns the buffer.
    ///
    /// # Panics
    ///
    /// Panics if the buffer is sending (before that send's `Sent` completion has arrived). Also panics if a borrow
    /// of the buffer ([`bytes`](Buffers::bytes), [`spare`](Buffers::spare)) is alive
    /// ([Borrowing](Buffers#borrowing)).
    pub fn release(&self, buf: Buf) {
        on_store!(&self.store, pool => pool.give(buf.bid));
    }

    /// The number of free buffers in the shared pool. Receives and [`alloc`](Buffers::alloc) share this pool. If
    /// it is 0, a receive can end with `ENOBUFS`.
    ///
    /// The io_uring path leaves out buffers put into group rings (which the kernel will soon use for receiving).
    pub fn free(&self) -> usize {
        on_store!(&self.store, pool => pool.free())
    }
}

impl fmt::Debug for Buffers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Buffers")
            .field("free", &self.free())
            .finish()
    }
}
