//! Buffer memory on Linux and macOS: one anonymous mmap block holding `Sizes::count` buffers. The pools of both
//! paths use it.
//!
//! The whole address space is reserved up front, and real memory is attached when a buffer is first written.
//! The memory of unused buffers is released to the OS with [`release`](BufMem::release).
//!
//! - Linux: `MADV_DONTNEED`. The mapping is anonymous and private, so writing to a released buffer again attaches
//!   a new zero-filled page.
//! - macOS: `MADV_FREE_REUSABLE` (`MADV_DONTNEED` if that fails). When a buffer without memory is taken out
//!   again, [`reuse`](BufMem::reuse) calls `MADV_FREE_REUSE` to keep the kernel's count right. What shrinks is the
//!   memory Activity Monitor shows (phys_footprint); the RSS in `ps` does not shrink. The contents of a released
//!   buffer may not be cleared right away. The Go runtime (`runtime/mem_darwin.go`), mimalloc
//!   (`prim/unix/prim.c`), and Chromium PartitionAlloc use the same pair.
//!
//! Each buffer has a borrow cell (`RefCell<()>`), so overlapping borrows of the same buffer panic. The side that
//! passes a buffer's address ([`ptr`](BufMem::ptr)) to the kernel (the receive buffer ring on the io_uring path)
//! neither borrows nor releases that buffer while the kernel owns it (`uring::pool` checks the buffer's location
//! and enforces this).

use crate::buf::Sizes;
use std::cell::{Cell, Ref, RefCell, RefMut};
use std::io;
use std::ptr::{self, NonNull};

pub(crate) struct BufMem {
    // The start of the mmap. Buffer `bid` starts at `bid * buffer`.
    base: NonNull<u8>,
    // The bytes of one buffer.
    buffer: usize,
    // A borrow cell per buffer. `get` borrows shared, `get_mut` borrows exclusively.
    cells: Box<[RefCell<()>]>,
    // The kernel may still use this memory. If so, the mapping is left in place.
    leaked: Cell<bool>,
}

/// The page size of this system in bytes.
pub(crate) fn page_size() -> usize {
    // SAFETY: the call takes only an argument.
    let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    usize::try_from(size).expect("sysconf(_SC_PAGESIZE)")
}

impl BufMem {
    /// Reserves the address space of the buffer memory. If it cannot be reserved, returns that OS error.
    pub(crate) fn new(sizes: Sizes) -> io::Result<BufMem> {
        // SAFETY: an anonymous mapping with no address given does not touch existing memory. Failure is checked
        // through MAP_FAILED.
        let addr = unsafe {
            libc::mmap(
                ptr::null_mut(),
                sizes.count * sizes.buffer,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if addr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(BufMem {
            base: NonNull::new(addr.cast::<u8>()).expect("mmap returned null"),
            buffer: sizes.buffer,
            cells: sizes.bids().map(|_| RefCell::new(())).collect(),
            leaked: Cell::new(false),
        })
    }

    fn len(&self) -> usize {
        self.cells.len() * self.buffer
    }

    /// The start address of buffer `bid`.
    pub(crate) fn ptr(&self, bid: u16) -> *mut u8 {
        assert!(
            (bid as usize) < self.cells.len(),
            "buffer {bid} out of range"
        );
        // SAFETY: bid < count, so it is inside the mapping.
        unsafe { self.base.as_ptr().add(bid as usize * self.buffer) }
    }

    /// Whether buffer `bid` is not borrowed.
    pub(crate) fn unborrowed(&self, bid: u16) -> bool {
        self.cells[bid as usize].try_borrow_mut().is_ok()
    }

    /// Borrows `[start, end)` of buffer `bid` shared. Panics if the same buffer is borrowed with `get_mut`. The
    /// borrow covers only that range: with INC on the io_uring path, the kernel still writes to the later part of
    /// the same buffer.
    pub(crate) fn get(&self, bid: u16, start: usize, end: usize) -> Ref<'_, [u8]> {
        assert!(
            start <= end && end <= self.buffer,
            "range out of the buffer"
        );
        // SAFETY: start <= the buffer size, so it is inside that buffer.
        let (base, len) = (unsafe { self.ptr(bid).add(start) }, end - start);
        Ref::map(self.cells[bid as usize].borrow(), |_| {
            // SAFETY: a range of one buffer inside the mapping. The cell prevents an exclusive borrow of the same
            // buffer. This is not called for a range the kernel writes to (module docs).
            unsafe { std::slice::from_raw_parts(base, len) }
        })
    }

    /// Borrows `[start, end)` of buffer `bid` exclusively. Panics if the same buffer is already borrowed.
    pub(crate) fn get_mut(&self, bid: u16, start: usize, end: usize) -> RefMut<'_, [u8]> {
        assert!(
            start <= end && end <= self.buffer,
            "range out of the buffer"
        );
        // SAFETY: start <= the buffer size, so it is inside that buffer.
        let (base, len) = (unsafe { self.ptr(bid).add(start) }, end - start);
        RefMut::map(self.cells[bid as usize].borrow_mut(), |_| {
            // SAFETY: a range of one buffer inside the mapping. The cell prevents overlapping borrows of the same
            // buffer. This is not called for a range the kernel writes to (module docs).
            unsafe { std::slice::from_raw_parts_mut(base, len) }
        })
    }

    /// Releases the memory of buffer `bid` to the OS (Linux `MADV_DONTNEED`; macOS `MADV_FREE_REUSABLE`, or
    /// `MADV_DONTNEED` if that fails). On failure, returns the error of the last `madvise`. Panics if a borrow is
    /// still alive.
    pub(crate) fn release(&self, bid: u16) -> io::Result<()> {
        assert!(self.unborrowed(bid), "buffer {bid} released while borrowed");
        #[cfg(target_os = "linux")]
        let released = self.advise(bid, libc::MADV_DONTNEED);
        #[cfg(target_os = "macos")]
        let released =
            self.advise(bid, libc::MADV_FREE_REUSABLE) || self.advise(bid, libc::MADV_DONTNEED);
        if released {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    /// Called before reusing buffer `bid`, which has no memory. On macOS, `MADV_FREE_REUSE` keeps the kernel's
    /// count right (it does nothing for a buffer never released). On Linux there is nothing to do.
    pub(crate) fn reuse(&self, bid: u16) {
        #[cfg(target_os = "macos")]
        self.advise(bid, libc::MADV_FREE_REUSE);
        #[cfg(target_os = "linux")]
        let _ = bid;
    }

    // Calls `madvise` on the range of buffer `bid`. Returns `true` on success.
    fn advise(&self, bid: u16, advice: libc::c_int) -> bool {
        // SAFETY: one buffer inside the mapping. The callers (`release`, `reuse`) call it only on free buffers
        // that are not borrowed and not owned by the kernel (module docs). On the next access a released range
        // becomes a new page (zero-filled on Linux) or keeps its contents; either way the mapping stays, so reads
        // and writes are safe.
        unsafe { libc::madvise(self.ptr(bid).cast(), self.buffer, advice) == 0 }
    }

    /// Deliberately leaves the mapping in place because the kernel may write to this memory (when the ring on the
    /// io_uring path could not unregister a buffer ring).
    #[cfg(all(target_os = "linux", feature = "uring"))]
    pub(crate) fn leak(&self) {
        self.leaked.set(true);
    }

    /// The bytes with real memory attached (test builds). Counts resident pages with `mincore`.
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn resident(&self) -> usize {
        let page = page_size();
        let mut pages = vec![0u8; self.len().div_ceil(page)];
        // SAFETY: the whole mapping, and `pages` has one byte per page.
        let result =
            unsafe { libc::mincore(self.base.as_ptr().cast(), self.len(), pages.as_mut_ptr()) };
        assert_eq!(result, 0, "mincore: {}", io::Error::last_os_error());
        pages.iter().filter(|&&page| page & 1 != 0).count() * page
    }
}

impl Drop for BufMem {
    fn drop(&mut self) {
        if self.leaked.get() {
            return;
        }
        // SAFETY: the mapping was made in new with the same length. On the io_uring path this is dropped after
        // the ring's Drop finishes all pending requests and unregisters every buffer ring, and if it could not
        // unregister them, `leak` leaves the mapping in place. So the kernel no longer uses this memory.
        unsafe { libc::munmap(self.base.as_ptr().cast(), self.len()) };
    }
}

/// This process's phys_footprint (the memory Activity Monitor shows, in bytes). Read with `RUSAGE_INFO_V2` of
/// `proc_pid_rusage` (macOS test builds).
#[cfg(all(test, target_os = "macos"))]
pub(crate) fn phys_footprint() -> u64 {
    let mut info = std::mem::MaybeUninit::<libc::rusage_info_v2>::zeroed();
    // SAFETY: `info` has room for exactly one structure that `RUSAGE_INFO_V2` fills.
    let result = unsafe {
        libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V2,
            info.as_mut_ptr().cast(),
        )
    };
    assert_eq!(result, 0, "proc_pid_rusage: {}", io::Error::last_os_error());
    // SAFETY: the call succeeded and filled the structure.
    unsafe { info.assume_init() }.ri_phys_footprint
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::{phys_footprint, BufMem};
    use crate::buf::Sizes;

    // Defects caught: phys_footprint does not shrink because release does not use `MADV_FREE_REUSABLE`, and
    // reused memory is not counted in phys_footprint because reuse does not call `MADV_FREE_REUSE` (the kernel's
    // count goes wrong).
    #[test]
    fn released_memory_leaves_the_footprint_and_reuse_brings_it_back() {
        const MIB: u64 = 1 << 20;
        let sizes = Sizes::new(16 << 10, 64 << 10, 64 << 20).unwrap();
        let mem = BufMem::new(sizes).unwrap();
        for bid in sizes.bids() {
            mem.get_mut(bid, 0, sizes.buffer).fill(0xa5);
        }
        let written = phys_footprint();
        for bid in sizes.bids() {
            mem.release(bid)
                .unwrap_or_else(|error| panic!("buffer {bid}: {error}"));
        }
        let released = phys_footprint();
        for bid in sizes.bids().take(sizes.count / 2) {
            mem.reuse(bid);
            mem.get_mut(bid, 0, sizes.buffer).fill(0x5a);
        }
        let reused = phys_footprint();
        eprintln!(
            "phys_footprint: written {} MiB, released {} MiB, half reused {} MiB",
            written / MIB,
            released / MIB,
            reused / MIB
        );
        assert!(
            written.saturating_sub(released) >= 32 * MIB,
            "releasing 64 MiB left the footprint at {released} from {written}"
        );
        assert!(
            reused.saturating_sub(released) >= 16 * MIB,
            "reusing 32 MiB moved the footprint from {released} to {reused}"
        );
    }
}
