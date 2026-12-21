//! The buffer pool: the memory of `Sizes::count` buffers and a stack of free buffers (the buffer returned last is
//! reused first).
//!
//! The memory differs by OS. On Linux and macOS it is `mem::BufMem` (one anonymous mmap; real memory is attached
//! on use). On Windows it is a `Box<[u8]>` per buffer, created when the buffer is first taken. Either way, a
//! thread that holds few buffers at a time uses only that much memory.
//!
//! The stack of free buffers is [`FreeBufs`], which releases unused memory. When releasing, Linux and macOS
//! release that buffer's range with `BufMem::release` (taking a buffer without memory again calls
//! `BufMem::reuse`), and Windows drops that buffer's `Box` (taking it again creates a new one).
//!
//! It panics only when the same buffer is borrowed overlappingly ("Borrowing" in `Buffers`). Two different
//! buffers can be borrowed together.

use crate::buf::{Buf, BufState, BufferStats, RecvBufs, Sizes};
use crate::engine::BufferStore;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use crate::mem::{self, BufMem};
use crate::release::FreeBufs;
use std::cell::{Ref, RefCell, RefMut};
use std::io;
use std::time::Instant;

pub(crate) struct Pool {
    sizes: Sizes,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    mem: BufMem,
    // A `Box` per buffer. Empty if not created yet or if its memory was released.
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    bufs: Box<[RefCell<Box<[u8]>>]>,
    inner: RefCell<Inner>,
}

struct Inner {
    state: BufState,
    // Free buffers. Taken from the end and put at the end.
    free: FreeBufs,
    returned: u64,
    // The accounting of receive buffers.
    recv_bufs: RecvBufs,
}

impl Pool {
    /// Creates the buffer memory. On Linux and macOS, if the address space cannot be reserved, returns that OS
    /// error. If a page is larger than a buffer, memory is not released.
    pub(crate) fn new(sizes: Sizes) -> io::Result<Pool> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let releases = mem::page_size() <= sizes.buffer;
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let releases = true;
        Ok(Pool {
            sizes,
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            mem: BufMem::new(sizes)?,
            #[cfg(not(any(target_os = "linux", target_os = "macos")))]
            bufs: sizes.bids().map(|_| RefCell::default()).collect(),
            inner: RefCell::new(Inner {
                state: BufState::new(sizes.count),
                free: FreeBufs::new(sizes, releases),
                returned: 0,
                recv_bufs: RecvBufs::new(sizes.count),
            }),
        })
    }

    /// The accounting of receive buffers. Records the buffers handed out by receives (`received`), reports how
    /// many are held, and counts how many times a receive went into the wait queue.
    pub(crate) fn recv_bufs(&self) -> RefMut<'_, RecvBufs> {
        RefMut::map(self.inner.borrow_mut(), |inner| &mut inner.recv_bufs)
    }

    /// The earliest time the loop must read the clock and call [`release_due`](Pool::release_due). `None` if the
    /// clock is not needed.
    pub(crate) fn release_deadline(&self) -> Option<Instant> {
        self.inner.borrow().free.deadline()
    }

    /// Releases unused buffer memory if it is time to (`release::FreeBufs::due`).
    /// If releasing failed and this thread's releasing was turned off, returns that error.
    pub(crate) fn release_due(&self, now: Instant) -> io::Result<()> {
        self.inner
            .borrow_mut()
            .free
            .due(now, |bid| self.release(bid))
    }

    /// Keep the snapshot inline so callers that read only one counter need not build the whole struct.
    #[inline]
    pub(crate) fn stats(&self, waiting: usize, waiting_since: Option<Instant>) -> BufferStats {
        let inner = self.inner.borrow();
        let (held, deferred) = inner.recv_bufs.totals();
        let free = &inner.free;
        BufferStats {
            held,
            limit: self.sizes.count,
            deferred,
            waiting,
            waiting_since,
            returned: inner.returned,
            in_use: self.sizes.count - free.len(),
            warm: free.warm(),
            keep: free.keep,
            release: free.release,
        }
    }

    pub(crate) fn start_send(&self, bid: u16, end: u32) {
        self.inner.borrow_mut().state.start_send(bid, end);
    }

    pub(crate) fn end_send(&self, bid: u16) {
        self.inner.borrow_mut().state.end_send(bid);
    }

    /// A buffer reserved for a read but never handed out as a `Buf` is not a return by a consumer.
    pub(crate) fn unused(&self, bid: u16) {
        self.put(bid, false);
    }

    fn put(&self, bid: u16, handed_out: bool) {
        assert!(self.unborrowed(bid), "buffer {bid} released while borrowed");
        let mut inner = self.inner.borrow_mut();
        inner.state.give(bid);
        if handed_out {
            inner.recv_bufs.released(bid);
            inner.returned += 1;
        }
        inner.free.push(bid);
    }

    /// Whether buffer `bid` is borrowed to write it (`Buffers::spare`, or the runtime reading into it).
    pub(crate) fn borrowed_mut(&self, bid: u16) -> bool {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let borrowed = self.mem.borrowed_mut(bid);
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let borrowed = self.bufs[bid as usize].try_borrow().is_err();
        borrowed
    }
}

impl BufferStore for Pool {
    fn sizes(&self) -> Sizes {
        self.sizes
    }

    fn take(&self) -> Option<u16> {
        let (bid, cold) = {
            let mut inner = self.inner.borrow_mut();
            let (bid, cold) = inner.free.pop()?;
            inner.state.take(bid);
            (bid, cold)
        };
        self.attach(bid, cold);
        Some(bid)
    }

    fn give(&self, bid: u16) {
        self.put(bid, true);
    }

    fn free(&self) -> usize {
        self.inner.borrow().free.len()
    }

    fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        self.inner.borrow().state.check(buf.bid);
        let (start, end) = (buf.start as usize, buf.end as usize);
        Ref::map(self.whole(buf.bid), |bytes| &bytes[start..end])
    }

    fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        let overlaps = {
            let inner = self.inner.borrow();
            inner.state.check(buf.bid);
            inner.state.overlaps_send(buf.bid, buf.end)
        };
        let end = buf.end as usize;
        // The bytes being sent are not empty space: the space is empty until the send ends.
        let cap = if overlaps { end } else { buf.cap() };
        RefMut::map(self.whole_mut(buf.bid), |bytes| &mut bytes[end..cap])
    }
}

// Linux and macOS: the memory is `BufMem`.
#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Pool {
    // Attaches memory to a taken buffer. mmap attaches memory on use, so only a buffer that had no memory
    // (`cold`) calls `reuse` to correct the kernel's count (macOS).
    fn attach(&self, bid: u16, cold: bool) {
        if cold {
            self.mem.reuse(bid);
        }
    }

    // Releases the memory of one buffer (`BufMem::release`).
    fn release(&self, bid: u16) -> io::Result<()> {
        self.mem.release(bid)
    }

    // Whether buffer `bid` is not borrowed.
    fn unborrowed(&self, bid: u16) -> bool {
        self.mem.unborrowed(bid)
    }

    /// Borrows one whole buffer to read it. The runtime uses this when sending.
    pub(crate) fn whole(&self, bid: u16) -> Ref<'_, [u8]> {
        self.mem.get(bid)
    }

    /// Borrows one whole buffer to write it. The runtime uses this when reading in.
    pub(crate) fn whole_mut(&self, bid: u16) -> RefMut<'_, [u8]> {
        self.mem.get_mut(bid)
    }

    /// The bytes of buffer memory with real memory attached (Linux test builds).
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn resident(&self) -> usize {
        self.mem.resident()
    }
}

// Windows: a `Box` per buffer.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl Pool {
    // Creates the `Box` of a taken buffer if it has none (the first time, or after it was released).
    fn attach(&self, bid: u16, _cold: bool) {
        let mut storage = self.bufs[bid as usize].borrow_mut();
        if storage.is_empty() {
            *storage = vec![0; self.sizes.buffer].into_boxed_slice();
        }
    }

    // Drops the `Box` of one buffer.
    fn release(&self, bid: u16) -> io::Result<()> {
        *self.bufs[bid as usize].borrow_mut() = Box::default();
        Ok(())
    }

    // Whether buffer `bid` is not borrowed.
    fn unborrowed(&self, bid: u16) -> bool {
        self.bufs[bid as usize].try_borrow_mut().is_ok()
    }

    /// Borrows one whole buffer to read it. The runtime uses this when sending.
    pub(crate) fn whole(&self, bid: u16) -> Ref<'_, [u8]> {
        Ref::map(self.bufs[bid as usize].borrow(), |storage| {
            debug_assert!(!storage.is_empty(), "buffer {bid} used without memory");
            &storage[..]
        })
    }

    /// Borrows one whole buffer to write it. The runtime uses this when reading in.
    pub(crate) fn whole_mut(&self, bid: u16) -> RefMut<'_, [u8]> {
        RefMut::map(self.bufs[bid as usize].borrow_mut(), |storage| {
            debug_assert!(!storage.is_empty(), "buffer {bid} used without memory");
            &mut storage[..]
        })
    }
}
