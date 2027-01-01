//! The runtime buffer [`Buf`], the per-buffer state [`BufState`], and the handle [`Buffers`] used outside
//! callbacks.
//!
//! Buffers are stored in `poll::pool`. Whether a buffer is taken and whether it is sending are tracked by
//! [`BufState`].

use crate::engine::BufferStore;
use crate::poll;
use std::cell::{Ref, RefMut};
use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::num::NonZeroU32;
use std::rc::Rc;
use std::time::Instant;

/// The default size of one buffer ([`Builder::buffer_size`](crate::Builder::buffer_size)).
pub(crate) const DEFAULT_BUFFER_SIZE: usize = 16 * 1024;

/// The default number of bytes read at once ([`Builder::read_size`](crate::Builder::read_size)).
pub(crate) const DEFAULT_READ_SIZE: usize = 64 * 1024;

/// The default buffer memory per thread ([`Builder::buffer_memory`](crate::Builder::buffer_memory)).
pub(crate) const DEFAULT_BUFFER_MEMORY: usize = 128 * 1024 * 1024;

/// The range of the size of one buffer. The upper end is also the upper bound of the bytes read at once.
pub(crate) const MIN_BUFFER_SIZE: usize = 16 * 1024;
pub(crate) const MAX_BUFFER_SIZE: usize = 512 * 1024;

/// The range of the buffer count per thread. The upper end is because buffer numbers are `u16`.
const MIN_BUFFER_COUNT: usize = 64;
const MAX_BUFFER_COUNT: usize = 1 << 16;

/// The number of free buffers receives leave to [`Context::alloc`](crate::Context::alloc): a receive reads only
/// while more than this many buffers are free, and otherwise waits. A thread always has more buffers than this.
pub(crate) const RESERVED_BUFS: usize = 4;

const _: () = assert!(MIN_BUFFER_COUNT > RESERVED_BUFS);

/// The buffer size and count per thread, and the number of buffers read at once after a full read. They are
/// validated and set when the runtime starts ([`Sizes::new`]) and do not change while the thread runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Sizes {
    /// The bytes of one buffer. One receive completion carries at most this much.
    pub(crate) buffer: usize,
    /// The buffer count per thread. If it is too small, receives wait for buffers and [`Context::alloc`]
    /// returns `None`, but nothing goes wrong.
    ///
    /// [`Context::alloc`]: crate::Context::alloc
    pub(crate) count: usize,
    /// The number of buffers one read fills after a full read (`read_size / buffer_size`).
    pub(crate) read_bufs: usize,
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
            read_bufs: read / buffer,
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
/// buffers; such a buffer stays counted in [`BufferStats::in_use`].
///
/// It cannot be cloned or sent outside its thread (`!Send`, `!Sync`). A buffer number means something only in
/// that thread's buffer pool.
///
/// `Option<Buf>` is the same size as `Buf`.
///
/// [`Completion::Recv`]: crate::Completion::Recv
/// [`Context::alloc`]: crate::Context::alloc
/// [`Context::release`]: crate::Context::release
#[derive(Debug)]
pub struct Buf {
    pub(crate) bid: u16,
    pub(crate) start: u32,
    pub(crate) end: u32,
    // The size of one buffer (the thread's `Sizes::buffer`). Never 0, which leaves `Option<Buf>` a spare value.
    cap: NonZeroU32,
    // Size 0. Makes `Buf` `!Send` and `!Sync`.
    _thread: PhantomData<*const ()>,
}

/// The input to [`Context::send`](crate::Context::send). Pass a buffer reference or a byte literal
/// directly. The runtime keeps the buffer number or static slice, not a copy of the bytes.
#[derive(Debug)]
pub enum SendData<'a> {
    /// The used range of a runtime buffer.
    Buffer(&'a Buf),
    /// Bytes that live for the whole program, even if the send has to wait.
    Static(&'static [u8]),
}

impl<'a> From<&'a Buf> for SendData<'a> {
    fn from(buf: &'a Buf) -> Self {
        Self::Buffer(buf)
    }
}

impl<'a> From<&'a mut Buf> for SendData<'a> {
    fn from(buf: &'a mut Buf) -> Self {
        Self::Buffer(buf)
    }
}

impl From<&'static [u8]> for SendData<'_> {
    fn from(bytes: &'static [u8]) -> Self {
        Self::Static(bytes)
    }
}

impl<const N: usize> From<&'static [u8; N]> for SendData<'_> {
    fn from(bytes: &'static [u8; N]) -> Self {
        Self::Static(bytes)
    }
}

impl Buf {
    /// `[0, end)` of buffer `bid`. `cap` is the end up to which [`fill`](Buf::fill) can fill. It is a buffer size
    /// ([`Sizes::buffer`]), so it is not 0 and fits in `u32`.
    pub(crate) fn new(bid: u16, end: usize, cap: usize) -> Buf {
        Buf {
            bid,
            start: 0,
            end: end as u32,
            cap: NonZeroU32::new(cap as u32).expect("a buffer size is not 0"),
            _thread: PhantomData,
        }
    }

    /// The end up to which [`fill`](Buf::fill) can fill.
    pub(crate) fn cap(&self) -> usize {
        self.cap.get() as usize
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

    /// Keeps only the first `len` bytes of the used range. The bytes after them are no longer part of it, and the
    /// space they took counts as empty again ([`Context::spare`](crate::Context::spare)), except bytes still being
    /// sent, which count as empty only once that send's `Sent` arrives. Use it to send the front of a buffer
    /// without copying it.
    ///
    /// # Panics
    ///
    /// Panics if `len` is greater than [`len`](Buf::len).
    pub fn truncate(&mut self, len: usize) {
        assert!(len <= self.len(), "truncate past the end of the buffer");
        self.end = self.start + len as u32;
    }

    /// Adds the first `n` bytes of the empty space at the back of the buffer
    /// ([`Context::spare`](crate::Context::spare)) to the used range. Call it after writing bytes into that space.
    ///
    /// # Panics
    ///
    /// Panics if `n` is greater than the empty space.
    pub fn fill(&mut self, n: usize) {
        assert!(
            n <= (self.cap.get() - self.end) as usize,
            "fill past the end of the buffer"
        );
        self.end += n as u32;
    }
}

/// The per-buffer state: whether the caller holds the buffer (it is taken), whether it is sending, and up to where
/// its bytes are being sent.
///
/// If a buffer is returned before its send ends, another receive can write into it and another connection's
/// bytes can go out mixed in. So [`give`](BufState::give) panics even in release builds.
pub(crate) struct BufState {
    taken: Box<[bool]>,
    sending: Box<[bool]>,
    // The end of the range a sending buffer's send reads. The space before it is not empty while the buffer is
    // sending, even if the caller cut the used range back ([`Buf::truncate`]).
    sent_end: Box<[u32]>,
}

impl BufState {
    /// The state of `count` buffers with none taken.
    pub(crate) fn new(count: usize) -> BufState {
        BufState {
            taken: vec![false; count].into_boxed_slice(),
            sending: vec![false; count].into_boxed_slice(),
            sent_end: vec![0; count].into_boxed_slice(),
        }
    }

    /// Takes one remaining buffer for the caller.
    pub(crate) fn take(&mut self, bid: u16) {
        let taken = &mut self.taken[bid as usize];
        assert!(!*taken, "buffer {bid} is already taken");
        *taken = true;
    }

    /// Takes back the buffer from the caller. Panics if it is sending.
    pub(crate) fn give(&mut self, bid: u16) {
        let (taken, sending) = (self.taken[bid as usize], self.sending[bid as usize]);
        assert!(
            !(taken && sending),
            "buffer {bid} released while being sent"
        );
        assert!(taken, "buffer {bid} is not taken");
        self.taken[bid as usize] = false;
    }

    /// Checks that the buffer is held by the caller.
    pub(crate) fn check(&self, bid: u16) {
        assert!(self.taken[bid as usize], "buffer {bid} is not taken");
    }

    /// Starts a send that reads the buffer up to `end`. Panics if the buffer is already sending (with overlapping
    /// sends the buffer could be returned after the first completion).
    pub(crate) fn start_send(&mut self, bid: u16, end: u32) {
        self.check(bid);
        let sending = &mut self.sending[bid as usize];
        assert!(!*sending, "buffer {bid} is already being sent");
        *sending = true;
        self.sent_end[bid as usize] = end;
    }

    /// The send has ended. Called right before delivering the `Sent` completion.
    pub(crate) fn end_send(&mut self, bid: u16) {
        self.sending[bid as usize] = false;
    }

    /// Whether the empty space of a buffer whose used range ends at `end` would overlap bytes being sent.
    pub(crate) fn overlaps_send(&self, bid: u16, end: u32) -> bool {
        self.sending[bid as usize] && end < self.sent_end[bid as usize]
    }
}

/// Whether this thread can release unused buffer memory. This does not affect returning a buffer to the
/// pool for reuse with [`Context::release`](crate::Context::release).
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReleaseStatus {
    /// The thread can release unused memory, even if there is nothing to release right now.
    Enabled,
    /// The OS page is larger than a buffer, so the thread cannot release individual buffers.
    Unsupported,
    /// A release failed. The thread no longer tries to release buffer memory.
    Failed,
}

/// A snapshot of the thread's buffer pool from [`Context::buffer_stats`](crate::Context::buffer_stats).
/// Counts are in buffers, not bytes. They describe the pool, not the process's resident memory.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BufferStats {
    /// The number of buffers handed over by receives and not yet returned. Buffers for sending
    /// ([`Context::alloc`](crate::Context::alloc)) are not counted.
    pub held: usize,
    /// The limit on `held`: the thread's buffer count.
    pub limit: usize,
    /// The number of times a receive went into the thread's wait queue for buffers: it was about to read when
    /// only the reserve (4 buffers) or fewer were free.
    pub deferred: u64,
    /// The number of receives waiting for buffers now. They read, in the order they started waiting, once more
    /// than the reserve (4 buffers) is free. A value that stays above 0 while the thread is idle means the
    /// handler holds the buffers those receives wait for, or dropped them without
    /// [`Context::release`](crate::Context::release).
    pub waiting: usize,
    /// When the current uninterrupted wait for buffers began on this thread, or `None` if `waiting` is zero.
    /// This measures how long the queue has been nonempty, not the wait of any one socket. Removing its head
    /// does not restart the clock while another receive waits.
    pub waiting_since: Option<Instant>,
    /// Total buffers returned to this thread's pool through [`Buffers::release`] or
    /// [`Context::release`](crate::Context::release), including buffers returned by the TLS and send helpers.
    /// Does not count unused space offered to a read or memory released to the OS. Take differences between
    /// snapshots to measure turnover; the same buffer can come back many times.
    pub returned: u64,
    /// The number of the thread's buffers that are not free right now, whoever has them: handed out by a
    /// receive, taken with [`Context::alloc`](crate::Context::alloc), or being sent. It is the thread's buffer
    /// count minus the free count. A value that does not come back down when the thread is idle counts buffers
    /// the handler still holds or dropped without [`Context::release`](crate::Context::release).
    pub in_use: usize,
    /// Buffers in use plus free buffers the pool has used and not yet released. Taking a buffer counts it
    /// as warm even before the first write. `warm - in_use` counts the warm buffers available for reuse.
    pub warm: usize,
    /// The target number of warm buffers after releasing excess memory. Starts at `limit` and is updated
    /// after each measurement window. It does not cause allocations. Ignore it unless `release` is
    /// [`ReleaseStatus::Enabled`].
    pub keep: usize,
    /// Whether the thread can release unused buffer memory.
    pub release: ReleaseStatus,
}

/// The receive buffer accounting of the thread: which buffers were handed over by receives, how many of them are
/// held, and how many times a receive went into the wait queue.
pub(crate) struct RecvBufs {
    // For each buffer, whether it was handed over by a receive and not returned.
    received: Box<[bool]>,
    // The total of buffers handed over by receives and not returned.
    held: usize,
    // The number of times a receive went into the wait queue.
    deferred: u64,
}

impl RecvBufs {
    pub(crate) fn new(count: usize) -> RecvBufs {
        RecvBufs {
            received: vec![false; count].into_boxed_slice(),
            held: 0,
            deferred: 0,
        }
    }

    /// Buffer `bid` was handed over by a receive.
    pub(crate) fn received(&mut self, bid: u16) {
        debug_assert!(!self.received[bid as usize]);
        self.received[bid as usize] = true;
        self.held += 1;
    }

    /// Buffer `bid` came back. If it was handed over by a receive, lowers the held count.
    pub(crate) fn released(&mut self, bid: u16) {
        if std::mem::take(&mut self.received[bid as usize]) {
            self.held -= 1;
        }
    }

    /// A receive went into the wait queue for buffers.
    pub(crate) fn defer(&mut self) {
        self.deferred += 1;
    }

    /// The total of buffers handed over by receives and not returned, and the number of times a receive went
    /// into the wait queue.
    pub(crate) fn totals(&self) -> (usize, u64) {
        (self.held, self.deferred)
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
    pub(crate) pool: Rc<poll::pool::Pool>,
}

impl Buffers {
    /// Takes an empty buffer to hold bytes to send. It may take the last buffers, which receives leave free
    /// ([`Context`](crate::Context), "Receiving", item 2). `None` if no buffers are left. In that case, retry
    /// after the next completion arrives (usually `Sent`, or after returning a received buffer).
    pub fn alloc(&self) -> Option<Buf> {
        self.pool
            .take()
            .map(|bid| Buf::new(bid, 0, self.pool.sizes().buffer))
    }

    /// The buffer's used range. Panics if the same buffer is borrowed with [`spare`](Buffers::spare)
    /// ([Borrowing](Buffers#borrowing)).
    pub fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        self.pool.bytes(buf)
    }

    /// The empty space at the back of the buffer (from the end of the used range to the end of the buffer). Write
    /// bytes here and add them to the used range with [`Buf::fill`]. Panics if the same buffer is already borrowed
    /// ([Borrowing](Buffers#borrowing)).
    ///
    /// While the buffer is sending, the bytes being sent are not empty space: while the used range ends inside
    /// them (after [`Buf::truncate`]), the empty space has length 0 until the send's `Sent` arrives, so the bytes
    /// on their way out cannot be changed. A send made while this borrow is alive ends with `ResourceBusy` and
    /// sends nothing ([`Context::send`](crate::Context::send)).
    pub fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        self.pool.spare(buf)
    }

    /// Returns the buffer.
    ///
    /// # Panics
    ///
    /// Panics if the buffer is sending (before that send's `Sent` completion has arrived). Also panics if a borrow
    /// of the buffer ([`bytes`](Buffers::bytes), [`spare`](Buffers::spare)) is alive
    /// ([Borrowing](Buffers#borrowing)).
    pub fn release(&self, buf: Buf) {
        self.pool.give(buf.bid);
    }

    /// The number of free buffers in the shared pool. Receives and [`alloc`](Buffers::alloc) share this pool. If
    /// it is 4 or less, receives wait for buffers.
    pub fn free(&self) -> usize {
        self.pool.free()
    }
}

impl fmt::Debug for Buffers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Buffers")
            .field("free", &self.free())
            .finish()
    }
}
