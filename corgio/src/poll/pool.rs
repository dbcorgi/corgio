//! The buffer pool of the poll path: the memory of `Sizes::count` buffers and a stack of free buffers (the buffer
//! returned last is reused first).
//!
//! The memory differs by OS. On Linux and macOS it is `mem::BufMem`, the same as on the io_uring path (one
//! anonymous mmap; real memory is attached on use). On Windows it is a `Box<[u8]>` per buffer, created when the
//! buffer is first taken. Either way, a thread that holds few buffers at a time uses only that much memory.
//!
//! The stack of free buffers is [`FreeBufs`], which releases unused memory. When releasing, Linux and macOS
//! release that buffer's range with `BufMem::release` (taking a buffer without memory again calls
//! `BufMem::reuse`), and Windows drops that buffer's `Box` (taking it again creates a new one).
//!
//! It panics only when the same buffer is borrowed overlappingly ("Borrowing" in `Buffers`). Two different
//! buffers can be borrowed together.

use crate::buf::{Buf, BufState, GroupBufs, Sizes};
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
    // The per-group accounting of receive buffers.
    groups: GroupBufs,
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
                groups: GroupBufs::new(sizes.count),
            }),
        })
    }

    pub(crate) fn sizes(&self) -> Sizes {
        self.sizes
    }

    /// The per-group accounting of receive buffers. Records the buffers handed out by receives (`received`),
    /// reports how many are held, and counts deferred receives.
    pub(crate) fn groups(&self) -> RefMut<'_, GroupBufs> {
        RefMut::map(self.inner.borrow_mut(), |inner| &mut inner.groups)
    }

    /// Takes one remaining buffer. `None` if there is none.
    pub(crate) fn take(&self) -> Option<u16> {
        let (bid, cold) = {
            let mut inner = self.inner.borrow_mut();
            let (bid, cold) = inner.free.pop()?;
            inner.state.take(bid);
            (bid, cold)
        };
        self.attach(bid, cold);
        Some(bid)
    }

    /// Returns a buffer to the free stack. If it was handed out by a receive, lowers its group's held count.
    pub(crate) fn give(&self, bid: u16) {
        // As on the io_uring path, returning a buffer while holding a borrow panics on the spot.
        assert!(self.unborrowed(bid), "buffer {bid} released while borrowed");
        let mut inner = self.inner.borrow_mut();
        inner.state.give(bid);
        inner.groups.released(bid);
        inner.free.push(bid);
    }

    pub(crate) fn free(&self) -> usize {
        self.inner.borrow().free.len()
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

    /// The stack of free buffers (test builds).
    #[cfg(test)]
    pub(crate) fn free_bufs(&self) -> Ref<'_, FreeBufs> {
        Ref::map(self.inner.borrow(), |inner| &inner.free)
    }

    pub(crate) fn start_send(&self, bid: u16) {
        self.inner.borrow_mut().state.start_send(bid);
    }

    pub(crate) fn end_send(&self, bid: u16) {
        self.inner.borrow_mut().state.end_send(bid);
    }

    pub(crate) fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        self.inner.borrow().state.check(buf.bid);
        let (start, end) = (buf.start as usize, buf.end as usize);
        Ref::map(self.whole(buf.bid), |bytes| &bytes[start..end])
    }

    pub(crate) fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        self.inner.borrow().state.check(buf.bid);
        let (end, cap) = (buf.end as usize, buf.cap());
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
        self.mem.get(bid, 0, self.sizes.buffer)
    }

    /// Borrows one whole buffer to write it. The runtime uses this when reading in.
    pub(crate) fn whole_mut(&self, bid: u16) -> RefMut<'_, [u8]> {
        self.mem.get_mut(bid, 0, self.sizes.buffer)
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
