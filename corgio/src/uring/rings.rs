//! The receive buffer ring (buf ring) of each group. Each group has one buffer ring (number bgid), and receives on
//! that group's sockets always pick buffers from it. A buffer ring gets only as many buffers from the shared pool
//! (`pool`) as it uses (the fill at the end of a round, `socks::fill_round`).
//!
//! A buffer ring is one page of entry array ([`RING_ENTRIES`] entries, an anonymous mmap). Only this page is
//! registered with the kernel; buffer memory is not. The kernel takes an entry from the head of the ring, receives
//! into its address, and puts the entry's bid in the completion.
//!
//! bgids are handed out separately, not as the group's slot number. This is because if a new group in the same
//! slot registered the same number while a ring being removed is still registered, the result would be `EEXIST`.
//! A buffer ring is released after every receive armed with its bgid has finished (cancel → last completion →
//! release).
//!
//! A thread that supports INC (`IOU_PBUF_RING_INC`, Linux 6.12) registers every buffer ring with that flag
//! (`probe::incremental`). The kernel then uses one buffer across several receives. A partially used buffer counts
//! as being in the ring (`inring`).

use super::pool::Pool;
use crate::shares::Group;
use crate::sock::Sock;
use io_uring::types::BufRingEntry;
use io_uring::IoUring;
use std::io;
use std::mem::size_of;
use std::ptr::{self, NonNull};

/// The number of entries in one buffer ring. The entry array is one page (16 B × 256 = 4 KiB). A buffer ring
/// cannot hold more buffers than this.
pub(crate) const RING_ENTRIES: u16 = 256;

/// The upper limit of a buffer ring's target in single mode.
pub(crate) const TARGET_MAX: usize = 256;

const PAGE_LEN: usize = RING_ENTRIES as usize * size_of::<BufRingEntry>();

/// The receive buffer ring of one group.
pub(crate) struct GroupRing {
    pub(crate) group: Group,
    page: NonNull<BufRingEntry>,
    // The tail where the next entry is written. Equal to the value published to the kernel.
    tail: u16,
    /// The number of buffers put in that the kernel has not used up yet. Includes buffers of completions the
    /// kernel wrote but that have not been reaped yet, and, with INC, buffers whose earlier pieces were handed
    /// over and that the kernel keeps writing into (`partial`).
    pub(crate) inring: usize,
    /// Of `inring`, the number of buffers whose earlier pieces were handed over as receives and that the kernel
    /// keeps writing into (INC). Those buffers also count toward the group's held count.
    pub(crate) partial: usize,
    /// The number of receive requests armed with this bgid (including those of closing sockets).
    pub(crate) armed: usize,
    /// The number of buffers the kernel used up since the last fill.
    pub(crate) used: usize,
    /// Since the last fill, a receive on this buffer ring ended for lack of buffers (`ENOBUFS`).
    pub(crate) dry: bool,
    /// In share mode the round's budget ran out, so no buffers could be put in for receives waiting to be
    /// re-armed. Cleared when buffers are put in. Even though it used nothing, this buffer ring is not idle, so it
    /// does not get a standby buffer (outside the budget). Not used when computing the target.
    pub(crate) short: bool,
    /// Of the receives waiting at the limit, the number of sockets already counted in `deferred` (from the front
    /// of `starved`). Becomes 0 when buffers are put in or a receive ends with `ENOBUFS` (the next look does not
    /// count them again and counts only newly added sockets).
    pub(crate) counted: usize,
    /// Sockets whose receive ended with `ENOBUFS` and that wait to be re-armed. Appended only at the back.
    pub(crate) starved: Vec<Sock>,
    /// The group is gone. Released once every armed receive has finished.
    pub(crate) retiring: bool,
    // It is in the fill queue of buffer rings (`Rings::dirty`).
    queued: bool,
}

impl GroupRing {
    /// The target of this fill: as much as was used in the last round (twice that if it ran out of buffers),
    /// between 1 and [`TARGET_MAX`]. If nothing was used, it is 1 standby buffer.
    pub(crate) fn target(&self) -> usize {
        let wanted = self.used * if self.dry { 2 } else { 1 };
        wanted.clamp(1, TARGET_MAX)
    }

    /// The number of buffers put in the buffer ring that have not handed over any piece as a receive yet.
    pub(crate) fn unreceived(&self) -> usize {
        self.inring - self.partial
    }
}

pub(crate) struct Rings {
    // The flag buffer rings are registered with: `IOU_PBUF_RING_INC` on a thread that supports INC, otherwise 0.
    flags: u16,
    // The buffer ring of each bgid.
    rings: Vec<Option<GroupRing>>,
    // bgids that were released and can be reused.
    free: Vec<u16>,
    // The bgid of each group, by the group's slot number.
    by_group: Vec<u16>,
    // The buffer rings to fill this round.
    dirty: Vec<u16>,
}

fn unavailable_group() -> io::Error {
    io::Error::new(io::ErrorKind::OutOfMemory, "too many groups on this thread")
}

impl Rings {
    /// With `inc`, every buffer ring is registered with `IOU_PBUF_RING_INC`.
    pub(crate) fn new(inc: bool) -> Rings {
        Rings {
            flags: if inc {
                io_uring::types::IOU_PBUF_RING_INC as u16
            } else {
                0
            },
            rings: Vec::new(),
            free: Vec::new(),
            by_group: Vec::new(),
            dirty: Vec::new(),
        }
    }

    /// Whether buffer rings are registered with INC.
    pub(crate) fn inc(&self) -> bool {
        self.flags != 0
    }

    /// Creates the buffer ring of group `group`, registers it with `ring`, and returns its bgid. If bgids run out,
    /// the error is `OutOfMemory`.
    pub(crate) fn add(&mut self, ring: &IoUring, group: Group) -> io::Result<u16> {
        let bgid = match self.free.pop() {
            Some(bgid) => bgid,
            None if self.rings.len() <= u16::MAX as usize => self.rings.len() as u16,
            None => return Err(unavailable_group()),
        };
        // SAFETY: An anonymous mapping without a given address, so it does not touch existing memory. Failure is
        // checked as MAP_FAILED.
        let addr = unsafe {
            libc::mmap(
                ptr::null_mut(),
                PAGE_LEN,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        let registered = if addr == libc::MAP_FAILED {
            Err(io::Error::last_os_error())
        } else {
            // SAFETY: A page-aligned mapping just created, the size of RING_ENTRIES entries. The tail (resv of
            // entry 0) is 0, so the kernel has no entries to take. The mapping is unmapped only after release
            // (`retire`, `release_all`) unregisters it.
            let result = unsafe {
                ring.submitter().register_buf_ring_with_flags(
                    addr as u64,
                    RING_ENTRIES,
                    bgid,
                    self.flags,
                )
            };
            if result.is_err() {
                // SAFETY: The mapping was created above and is not registered.
                unsafe { libc::munmap(addr, PAGE_LEN) };
            }
            result
        };
        if let Err(error) = registered {
            if bgid as usize != self.rings.len() {
                self.free.push(bgid);
            }
            return Err(error);
        }
        let page = NonNull::new(addr.cast::<BufRingEntry>()).expect("mmap returned null");
        let entry = GroupRing {
            group,
            page,
            tail: 0,
            inring: 0,
            partial: 0,
            armed: 0,
            used: 0,
            dry: false,
            short: false,
            counted: 0,
            starved: Vec::new(),
            retiring: false,
            queued: false,
        };
        if bgid as usize == self.rings.len() {
            self.rings.push(Some(entry));
        } else {
            self.rings[bgid as usize] = Some(entry);
        }
        let slot = group.slot();
        if self.by_group.len() <= slot {
            self.by_group.resize(slot + 1, 0);
        }
        self.by_group[slot] = bgid;
        Ok(bgid)
    }

    /// The bgid of a live group.
    pub(crate) fn bgid(&self, group: Group) -> u16 {
        self.by_group[group.slot()]
    }

    /// The group's buffer ring number. `None` if that group is gone (there is no buffer ring, or it belongs to
    /// another group in the same slot).
    pub(crate) fn bgid_of(&self, group: Group) -> Option<u16> {
        let bgid = *self.by_group.get(group.slot())?;
        self.rings
            .get(bgid as usize)
            .and_then(Option::as_ref)
            .filter(|ring| ring.group == group && !ring.retiring)
            .map(|_| bgid)
    }

    pub(crate) fn get(&self, bgid: u16) -> &GroupRing {
        self.rings[bgid as usize].as_ref().expect("live group ring")
    }

    pub(crate) fn get_mut(&mut self, bgid: u16) -> &mut GroupRing {
        self.rings[bgid as usize].as_mut().expect("live group ring")
    }

    /// Puts the buffer ring in the fill queue for this round.
    pub(crate) fn mark(&mut self, bgid: u16) {
        let ring = self.get_mut(bgid);
        if !ring.queued && !ring.retiring {
            ring.queued = true;
            self.dirty.push(bgid);
        }
    }

    /// Takes out the fill queue of buffer rings (emptying it). Also clears the mark on the taken buffer rings.
    pub(crate) fn take_dirty(&mut self, into: &mut Vec<u16>) {
        into.append(&mut self.dirty);
        for &bgid in into.iter() {
            if let Some(ring) = self.rings[bgid as usize].as_mut() {
                ring.queued = false;
            }
        }
    }

    /// Whether the buffer ring is live and not being removed.
    pub(crate) fn live(&self, bgid: u16) -> bool {
        self.rings
            .get(bgid as usize)
            .and_then(Option::as_ref)
            .is_some_and(|ring| !ring.retiring)
    }

    /// Whether there are buffer rings to fill at the end of the next round. A buffer ring with receives waiting to
    /// be re-armed stays in the fill queue.
    pub(crate) fn pending(&self) -> bool {
        !self.dirty.is_empty()
    }

    /// Takes one buffer from the free list and puts it at the tail of buffer ring `bgid`. `false` if the free list
    /// is empty.
    pub(crate) fn publish(&mut self, pool: &Pool, bgid: u16) -> bool {
        let ring = self.rings[bgid as usize].as_mut().expect("live group ring");
        debug_assert!(ring.inring < RING_ENTRIES as usize);
        let Some(bid) = pool.take_for_ring(bgid) else {
            return false;
        };
        let index = ring.tail & (RING_ENTRIES - 1);
        // SAFETY: A buffer ring holds at most RING_ENTRIES - 1 buffers (`inring` < RING_ENTRIES), so the tail slot
        // is not an entry the kernel has yet to take. The caller upholds this limit (the fill's target is at most
        // RING_ENTRIES, and filling stops when it reaches the target). The `debug_assert` above only checks it.
        // The kernel does not read this slot before the tail is advanced. Only the entry's addr, len, and bid are
        // written, so the tail (resv) overlapping entry 0 is not touched. The buffer was just taken from the free
        // list and is only in this buffer ring.
        unsafe {
            let entry = &mut *ring.page.as_ptr().add(index as usize);
            entry.set_addr(pool.buffer(bid) as u64);
            entry.set_len(pool.sizes().buffer as u32);
            entry.set_bid(bid);
        }
        ring.tail = ring.tail.wrapping_add(1);
        // SAFETY: This is the first entry of a registered buffer ring, and the entries between the old tail and
        // the new tail were filled right above. publish_tail writes the tail with Release ordering, so when the
        // kernel sees the new tail it also sees the entries' contents.
        unsafe { BufRingEntry::publish_tail(ring.page.as_ptr(), ring.tail) };
        ring.inring += 1;
        ring.short = false;
        ring.counted = 0;
        true
    }

    /// Withdraws every buffer left in a buffer ring with no armed receives (`armed == 0`) to the free list.
    /// Unregisters the buffer ring (the kernel discards the remaining entries) and registers the same page, with
    /// the tail set to 0, under the same bgid again.
    ///
    /// It does not withdraw by rolling back the tail. The kernel keeps the head on its side only and counts what
    /// remains by the difference from the tail, so if the accounting is off by even one, the kernel reads the
    /// wrong entry. If unregistering fails, the kernel may still use those buffers, so they are left as they are
    /// and not withdrawn. If registering again fails, that error is returned (the group can receive no more).
    pub(crate) fn withdraw(&mut self, ring: &IoUring, pool: &Pool, bgid: u16) -> io::Result<()> {
        let flags = self.flags;
        let entry = self.rings[bgid as usize].as_mut().expect("live group ring");
        debug_assert_eq!(entry.armed, 0);
        if ring.submitter().unregister_buf_ring(bgid).is_err() {
            return Ok(());
        }
        pool.reclaim(bgid);
        entry.inring = 0;
        entry.partial = 0;
        entry.tail = 0;
        // SAFETY: It is unregistered, so the kernel does not read this page. Sets the tail overlapping the first
        // entry to 0.
        unsafe { BufRingEntry::publish_tail(entry.page.as_ptr(), 0) };
        // SAFETY: A page-aligned mapping created in add, the size of RING_ENTRIES entries. The tail is 0, so the
        // kernel has no entries to take. The mapping is unmapped only after release (`retire`, `release_all`)
        // unregisters it.
        // Registering again fails only when the kernel fails to allocate memory, so there is no recovery path (the
        // thread ends with that error).
        unsafe {
            ring.submitter().register_buf_ring_with_flags(
                entry.page.as_ptr() as u64,
                RING_ENTRIES,
                bgid,
                flags,
            )
        }
    }

    /// The group is gone. If no receives are armed, releases the buffer ring right away and returns `true`.
    /// Otherwise it is released when the last receive finishes ([`retire`](Rings::retire)).
    pub(crate) fn remove_group(&mut self, ring: &IoUring, pool: &Pool, group: Group) -> bool {
        let bgid = self.bgid(group);
        let entry = self.get_mut(bgid);
        entry.retiring = true;
        if entry.armed == 0 {
            self.retire(ring, pool, bgid);
            return true;
        }
        false
    }

    /// Releases the buffer ring of a removed group: unregisters it, reclaims the buffers in it to the free list,
    /// unmaps the page, and frees the bgid for reuse. If unregistering fails, the kernel may still read that page and
    /// those buffers, so both are deliberately left behind.
    pub(crate) fn retire(&mut self, ring: &IoUring, pool: &Pool, bgid: u16) {
        let entry = self.rings[bgid as usize].take().expect("live group ring");
        debug_assert!(entry.retiring && entry.armed == 0);
        #[cfg(test)]
        super::run::UNREGISTERS.with(|count| count.set(count.get() + 1));
        if ring.submitter().unregister_buf_ring(bgid).is_err() {
            pool.leak();
            return;
        }
        pool.reclaim(bgid);
        // SAFETY: The mapping was created in add with the same length, and it is unregistered, so the kernel reads
        // it no more.
        unsafe { libc::munmap(entry.page.as_ptr().cast(), PAGE_LEN) };
        self.free.push(bgid);
    }

    /// When the ring is dropped (after every armed request has finished), releases every live buffer ring. On
    /// failure, returns `false` and leaves those pages behind.
    pub(crate) fn release_all(&mut self, ring: &IoUring) -> bool {
        let mut all = true;
        for (bgid, entry) in self.rings.iter_mut().enumerate() {
            let Some(entry) = entry.take() else {
                continue;
            };
            if ring.submitter().unregister_buf_ring(bgid as u16).is_err() {
                all = false;
                continue;
            }
            // SAFETY: The mapping was created in add with the same length, and it is unregistered, so the kernel
            // reads it no more.
            unsafe { libc::munmap(entry.page.as_ptr().cast(), PAGE_LEN) };
        }
        all
    }
}
