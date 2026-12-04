//! The shared buffer pool of the io_uring path: the memory of `Sizes::count` buffers (`mem::BufMem`, one
//! anonymous mmap), the free list, and the location of each buffer.
//!
//! Receives and buffers to send (`alloc`) use the same pool. The per-group receive buffer rings (`rings`) cycle
//! through this pool's buffers. At the end of a round only as many buffers as a ring will use are taken from the
//! free list and put in, and a buffer carried by a receive completion becomes caller-owned and returns to the
//! free list when given back. The shared pool is not registered with the kernel (only the rings' entry arrays
//! are).
//!
//! A buffer is always in exactly one location ([`Loc`]): the free list, caller-owned (held by the handler or
//! sending), or one ring. The kernel does not check this, so every move checks the previous location with a
//! debug assertion. The free list is LIFO (taken from the end and put at the end), so recently used buffers are
//! reused.
//!
//! Whether a buffer was taken and whether it is sending is tracked by `BufState`, the same as on the poll path.
//! So the checks and panic messages are the same on both paths. Borrowing the same buffer overlappingly makes the
//! `BufMem` cell panic ("Borrowing" in `Buffers`).
//!
//! The free list is [`FreeBufs`], which releases unused memory. Buffers put into rings are not on the free list,
//! so their memory is not released.
//!
//! **INC** (`IOU_PBUF_RING_INC`): When the kernel fills one buffer across several receives, each receive
//! completion hands over a piece `[start, end)` of that buffer. The cumulative bytes the kernel wrote are counted
//! per buffer, and the buffer returns to the free list only when both conditions hold (no pieces are held, and the
//! kernel is done with it). The kernel is done with it when the completion lacks `IORING_CQE_F_BUF_MORE`, when
//! the cumulative count reaches the buffer size (liburing discussion #1566, issue #1433: the flag alone is not
//! trusted), or when the ring is unregistered. A partially used buffer or one with pieces held does not go into
//! the free list, so its memory is not released.

use crate::buf::{Buf, BufState, GroupBufs, Sizes};
use crate::mem::{self, BufMem};
use crate::release::FreeBufs;
use crate::shares::Group;
use std::cell::{Ref, RefCell, RefMut};
use std::io;
use std::time::Instant;

/// Where a buffer is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Loc {
    /// The free list.
    Free,
    /// Caller-owned: held by the handler or sending.
    Held,
    /// The receive buffer ring with this number (bgid). No piece has been handed over yet.
    Ring(u16),
    /// In the receive buffer ring with this number (bgid), and the kernel is still filling it. Earlier pieces
    /// were handed over by receives (INC).
    Partial(u16),
}

/// A piece handed over by one receive completion.
pub(crate) struct Piece {
    /// Where the piece starts in its buffer (the cumulative bytes the kernel wrote before it).
    pub(crate) start: usize,
    /// It is the first piece of its buffer.
    pub(crate) first: bool,
    /// The kernel is done with its buffer.
    pub(crate) done: bool,
}

pub(crate) struct Pool {
    sizes: Sizes,
    mem: BufMem,
    inner: RefCell<Inner>,
}

struct Inner {
    state: BufState,
    // Free buffers. Taken from the end and put at the end.
    free: FreeBufs,
    loc: Box<[Loc]>,
    // The cumulative bytes the kernel wrote, per buffer. Reset to 0 when the buffer is put into a ring.
    written: Box<[u32]>,
    // The number of buffers put into rings that have not handed over any piece yet.
    ringed: usize,
    // The buffers in each bgid's ring (`Loc::Ring`, `Loc::Partial`). Only these are scanned when reclaiming.
    in_ring: Vec<Vec<u16>>,
    // For each buffer in a ring, its position in the `in_ring` list.
    ring_at: Box<[u16]>,
    // The per-group accounting of receive buffers. Giving a buffer back lowers its group's held count.
    groups: GroupBufs,
    // Buffers taken at least once (test builds).
    #[cfg(test)]
    touched: Box<[bool]>,
}

impl Pool {
    /// Creates the buffer memory. Every buffer is on the free list. If a page is larger than a buffer, memory is
    /// not released.
    pub(crate) fn new(sizes: Sizes) -> io::Result<Pool> {
        Ok(Pool {
            sizes,
            mem: BufMem::new(sizes)?,
            inner: RefCell::new(Inner {
                state: BufState::new(sizes.count),
                free: FreeBufs::new(sizes, mem::page_size() <= sizes.buffer),
                loc: vec![Loc::Free; sizes.count].into_boxed_slice(),
                written: vec![0; sizes.count].into_boxed_slice(),
                ringed: 0,
                in_ring: Vec::new(),
                ring_at: vec![0; sizes.count].into_boxed_slice(),
                groups: GroupBufs::new(sizes.count),
                #[cfg(test)]
                touched: vec![false; sizes.count].into_boxed_slice(),
            }),
        })
    }

    pub(crate) fn sizes(&self) -> Sizes {
        self.sizes
    }

    /// The per-group accounting of receive buffers.
    pub(crate) fn groups(&self) -> RefMut<'_, GroupBufs> {
        RefMut::map(self.inner.borrow_mut(), |inner| &mut inner.groups)
    }

    /// The number of buffers put into rings that have not handed over any piece yet.
    pub(crate) fn ringed(&self) -> usize {
        self.inner.borrow().ringed
    }

    /// The start address of buffer `bid`. Written into a ring entry.
    pub(crate) fn buffer(&self, bid: u16) -> *mut u8 {
        self.mem.ptr(bid)
    }

    /// Takes a free buffer to send. `None` if the free list is empty.
    pub(crate) fn take(&self) -> Option<u16> {
        let mut inner = self.inner.borrow_mut();
        let (bid, cold) = inner.free.pop()?;
        if cold {
            self.mem.reuse(bid);
        }
        debug_assert_eq!(inner.loc[bid as usize], Loc::Free);
        inner.state.take(bid);
        inner.loc[bid as usize] = Loc::Held;
        #[cfg(test)]
        {
            inner.touched[bid as usize] = true;
        }
        Some(bid)
    }

    /// Takes a free buffer to put into ring `bgid`. `None` if the free list is empty.
    ///
    /// A buffer put into a kernel ring must have no borrows (the kernel writes to it once it is in). So it checks
    /// again that the cell is free.
    pub(crate) fn take_for_ring(&self, bgid: u16) -> Option<u16> {
        let mut inner = self.inner.borrow_mut();
        let (bid, cold) = inner.free.pop()?;
        if cold {
            self.mem.reuse(bid);
        }
        debug_assert_eq!(inner.loc[bid as usize], Loc::Free);
        assert!(
            self.mem.unborrowed(bid),
            "buffer {bid} released while borrowed"
        );
        inner.loc[bid as usize] = Loc::Ring(bgid);
        inner.written[bid as usize] = 0;
        inner.ringed += 1;
        let at = bgid as usize;
        if inner.in_ring.len() <= at {
            inner.in_ring.resize_with(at + 1, Vec::new);
        }
        inner.ring_at[bid as usize] = inner.in_ring[at].len() as u16;
        inner.in_ring[at].push(bid);
        #[cfg(test)]
        {
            inner.touched[bid as usize] = true;
        }
        Some(bid)
    }

    /// Hands the `len`-byte piece of buffer `bid`, carried by a receive completion of ring `bgid`, over to the
    /// caller for group `group`. `more` is the completion's `IORING_CQE_F_BUF_MORE`. On the first piece the buffer
    /// is counted in the group's held count.
    pub(crate) fn received(
        &self,
        bid: u16,
        bgid: u16,
        group: Group,
        len: usize,
        more: bool,
    ) -> Piece {
        let mut inner = self.inner.borrow_mut();
        let at = bid as usize;
        let first = inner.loc[at] == Loc::Ring(bgid);
        debug_assert!(first || inner.loc[at] == Loc::Partial(bgid), "buffer {bid}");
        if first {
            inner.state.take(bid);
            inner.ringed -= 1;
            inner.groups.received(bid, group);
        } else {
            inner.state.take_piece(bid);
        }
        let start = inner.written[at] as usize;
        let end = start + len;
        inner.written[at] = end as u32;
        let done = !more || end >= self.sizes.buffer;
        if done {
            let inner = &mut *inner;
            inner.loc[at] = Loc::Held;
            // Remove it from the ring's list. The last one moves into its position.
            let list = &mut inner.in_ring[bgid as usize];
            let index = inner.ring_at[at] as usize;
            list.swap_remove(index);
            if let Some(&moved) = list.get(index) {
                inner.ring_at[moved as usize] = index as u16;
            }
        } else {
            inner.loc[at] = Loc::Partial(bgid);
        }
        Piece { start, first, done }
    }

    /// Takes a buffer (piece) back. If the buffer has no more pieces held and the kernel is done with it, it is
    /// put at the end of the free list, and if it was handed out by a receive, its group's held count is lowered.
    /// Panics if the buffer is sending (if the kernel reused a returned buffer for another receive, the send
    /// would put out another connection's bytes). Also panics if a borrow ([`bytes`](Pool::bytes),
    /// [`spare`](Pool::spare)) is alive when the buffer goes to the free list (if the kernel used that buffer
    /// for a receive, the live borrow and the kernel's write would overlap).
    pub(crate) fn give(&self, bid: u16) {
        let mut inner = self.inner.borrow_mut();
        if !inner.state.give(bid) {
            return;
        }
        match inner.loc[bid as usize] {
            Loc::Held => {
                assert!(
                    self.mem.unborrowed(bid),
                    "buffer {bid} released while borrowed"
                );
                to_free(&mut inner, bid);
            }
            // The kernel is still filling it. It returns when the final piece comes or when the ring is
            // unregistered.
            Loc::Partial(_) => {}
            loc => unreachable!("buffer {bid} given back from {loc:?}"),
        }
    }

    /// Reclaims the buffers left in ring `bgid` after it is unregistered. Buffers that handed over no piece return
    /// to the free list. A partially used buffer is treated as done by the kernel; it goes to the free list if no
    /// pieces are held, and otherwise when the last piece comes back.
    pub(crate) fn reclaim(&self, bgid: u16) {
        let mut inner = self.inner.borrow_mut();
        let Some(list) = inner.in_ring.get_mut(bgid as usize) else {
            return;
        };
        let mut list = std::mem::take(list);
        for &bid in &list {
            let loc = inner.loc[bid as usize];
            if loc == Loc::Ring(bgid) {
                inner.ringed -= 1;
                to_free(&mut inner, bid);
            } else {
                debug_assert_eq!(loc, Loc::Partial(bgid), "buffer {bid}");
                inner.loc[bid as usize] = Loc::Held;
                if !inner.state.taken(bid) {
                    to_free(&mut inner, bid);
                }
            }
        }
        // The list's allocation is reused by the next ring with that bgid.
        list.clear();
        inner.in_ring[bgid as usize] = list;
    }

    /// The number of buffers on the free list (the number available to receives and `alloc`). Buffers put into
    /// rings are not counted.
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
        let mut inner = self.inner.borrow_mut();
        inner.free.due(now, |bid| self.mem.release(bid))
    }

    /// The bytes of buffer memory with real memory attached (test builds).
    #[cfg(test)]
    pub(crate) fn resident(&self) -> usize {
        self.mem.resident()
    }

    /// The stack of free buffers (test builds).
    #[cfg(test)]
    pub(crate) fn free_bufs(&self) -> Ref<'_, FreeBufs> {
        Ref::map(self.inner.borrow(), |inner| &inner.free)
    }

    /// The number of buffers taken at least once (test builds).
    #[cfg(test)]
    pub(crate) fn touched(&self) -> usize {
        self.inner.borrow().touched.iter().filter(|&&t| t).count()
    }

    /// The group of a buffer handed out by a receive (test builds). It is the group of the ring that carried the
    /// buffer.
    #[cfg(test)]
    pub(crate) fn owner(&self, bid: u16) -> Option<Group> {
        self.inner.borrow().groups.owner(bid)
    }

    /// Where a buffer is (test builds).
    #[cfg(test)]
    pub(crate) fn loc(&self, bid: u16) -> Loc {
        self.inner.borrow().loc[bid as usize]
    }

    /// Starts a send and returns the start address of `buf`'s used range. It goes into the send request.
    pub(crate) fn start_send(&self, buf: &Buf) -> *const u8 {
        self.inner.borrow_mut().state.start_send(buf.bid);
        assert!(
            buf.end as usize <= self.sizes.buffer,
            "range out of the buffer"
        );
        // SAFETY: start <= end <= the buffer size, so it is inside that buffer.
        unsafe { self.buffer(buf.bid).add(buf.start as usize) }
    }

    /// The send ended. Called right before delivering the `Sent` completion.
    pub(crate) fn end_send(&self, bid: u16) {
        self.inner.borrow_mut().state.end_send(bid);
    }

    /// The buffer's used range.
    pub(crate) fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        self.inner.borrow().state.check(buf.bid);
        // `check` saw that it is caller-owned, so the kernel does not write to this range: the buffer is outside
        // any ring, or it is a piece the kernel already wrote in an INC ring (the kernel only continues after the
        // piece; `io_kbuf_commit` in kernel 6.12 `io_uring/kbuf.h` 141-155 moves the entry address forward by the
        // amount received). The borrow covers only this range. While the borrow lives, this buffer does not go to
        // the free list: `give`, which sends it to the free list, and putting it into a ring (`take_for_ring`)
        // check that the cell is free and panic otherwise.
        self.mem.get(buf.bid, buf.start as usize, buf.end as usize)
    }

    /// The free space at the back of the buffer (from the end of the used range to the end [`Buf::fill`] can
    /// fill; 0 bytes for an INC piece).
    pub(crate) fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        self.inner.borrow().state.check(buf.bid);
        // `check` saw that it is caller-owned. An INC piece has 0 bytes of free space, so this does not borrow
        // where the kernel continues writing. While the borrow lives, this buffer does not go to the free list
        // (`give` and `take_for_ring` check the cell).
        self.mem.get_mut(buf.bid, buf.end as usize, buf.cap())
    }

    /// The ring's Drop could not unregister a buffer ring. The kernel may write to this memory, so the mapping is
    /// deliberately leaked.
    pub(crate) fn leak(&self) {
        self.mem.leak();
    }
}

// Sends a buffer to the free list; it has no pieces held and the kernel does not write to it. If it was handed
// out by a receive, lowers its group's held count.
fn to_free(inner: &mut Inner, bid: u16) {
    debug_assert!(!inner.state.taken(bid), "buffer {bid} has pieces held");
    debug_assert!(
        matches!(inner.loc[bid as usize], Loc::Held | Loc::Ring(_)),
        "buffer {bid} is still written by the kernel: {:?}",
        inner.loc[bid as usize]
    );
    inner.loc[bid as usize] = Loc::Free;
    inner.free.push(bid);
    inner.groups.released(bid);
}
