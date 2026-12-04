//! The ring of one thread: putting in requests, submitting and waiting with one `io_uring_enter`, reaping
//! completions, and on drop cancelling all pending requests and waiting for them.
//!
//! The "Memory a request points to" rule: the memory a request put in the ring points to lives until that
//! request's last completion comes. Receives and sends point to the buffer pool (`Pool`, which the ring holds
//! through an `Rc`), the eventfd read to 8 bytes the ring holds, and connect to an address (`Box`) the request table
//! holds. The ring is the first field of the socket table, so it is dropped before the request table, and when
//! dropped it finishes all pending requests. The other requests do not point to memory.

use super::pool::Pool;
use super::rings::Rings;
use crate::shares::Group;
use io_uring::types::{CancelBuilder, SubmitArgs, Timespec};
use io_uring::{cqueue, opcode, squeue, EnterFlags, IoUring};
use std::io;
use std::rc::Rc;
use std::time::Duration;

// The `user_data` of the cancel request Drop puts in. A request table number cannot have u32::MAX as its slot
// number part, so they do not overlap (`slab::Slab::insert`).
const DROP_CANCEL: u64 = u64::MAX;

pub(crate) struct Ring {
    ring: IoUring,
    // The buffer pool registered with the ring. Drop drops this reference after all pending requests have ended
    // and the registration is undone.
    pool: Rc<Pool>,
    // The number of requests whose completions have not all come. A request has ended when a completion comes
    // without `IORING_CQE_F_MORE`.
    inflight: usize,
    // The number of `io_uring_enter` calls.
    enters: u64,
    // The 8 bytes the eventfd read uses. If Drop cannot finish the pending requests, it leaks them on purpose.
    wake_buf: Option<Box<u64>>,
    /// The receive buffer ring of each group. Drop frees them all after all pending requests have ended.
    pub(crate) rings: Rings,
}

impl Ring {
    /// If `inc`, every receive buffer ring is registered with `IOU_PBUF_RING_INC` ([`Rings::new`]).
    pub(crate) fn new(ring: IoUring, pool: Rc<Pool>, inc: bool) -> Ring {
        Ring {
            ring,
            pool,
            inflight: 0,
            enters: 0,
            wake_buf: Some(Box::new(0)),
            rings: Rings::new(inc),
        }
    }

    pub(crate) fn enters(&self) -> u64 {
        self.enters
    }

    /// The address of the 8 bytes the eventfd read uses. It lives until the ring is dropped.
    pub(crate) fn wake_buf(&mut self) -> *mut u8 {
        let buf = self.wake_buf.as_mut().expect("the ring is alive");
        (&mut **buf as *mut u64).cast()
    }

    /// Puts a request in the submission queue. If the queue is full, submits first (that enter is counted too).
    /// Panics if that submission fails.
    ///
    /// Every request put in follows the "Memory a request points to" rule in the module documentation.
    pub(crate) fn push(&mut self, entry: squeue::Entry) {
        loop {
            // SAFETY: the "Memory a request points to" rule in the module documentation: the memory a request
            // points to lives until that request's last completion comes. The caller (`socks`) builds requests
            // by that rule.
            if unsafe { self.ring.submission().push(&entry) }.is_ok() {
                self.inflight += 1;
                return;
            }
            self.enters += 1;
            match self.ring.submit() {
                Ok(_) => {}
                Err(e) if e.raw_os_error() == Some(libc::EINTR) => {}
                Err(e) => panic!("io_uring_enter: {e}"),
            }
        }
    }

    /// Puts linked requests in the submission queue together. If there is not enough room, it puts nothing in,
    /// submits first, and then puts them in. So linked requests are never split across submissions (if split, a
    /// link head left at the end of a submission could move to io-wq and run later than the following request).
    /// Every request linked with `IO_LINK` or `IO_HARDLINK` is put in through this.
    pub(crate) fn push_linked(&mut self, entries: &[squeue::Entry]) {
        loop {
            // SAFETY: the same as `push`. The requests are built by the "Memory a request points to" rule in the
            // module documentation.
            if unsafe { self.ring.submission().push_multiple(entries) }.is_ok() {
                self.inflight += entries.len();
                return;
            }
            self.enters += 1;
            match self.ring.submit() {
                Ok(_) => {}
                Err(e) if e.raw_os_error() == Some(libc::EINTR) => {}
                Err(e) => panic!("io_uring_enter: {e}"),
            }
        }
    }

    /// The number of requests queued in the submission queue and not yet submitted (test build).
    #[cfg(test)]
    pub(crate) fn sq_len(&mut self) -> usize {
        self.ring.submission().len()
    }

    /// Submits the queued requests and waits. In every case there is one `io_uring_enter`.
    ///
    /// - `None`: waits with no deadline until one completion comes (`submit_and_wait(1)`).
    /// - `Some(0)` (work remains): does not wait. The task work of `DEFER_TASKRUN` runs and new completions enter
    ///   the queue only with `GETEVENTS`, so it calls `enter` directly instead of `submit()` (no `GETEVENTS`).
    /// - `Some(d)`: waits until one completion comes or `d` passes (EXT_ARG). When time runs out it is `ETIME`.
    ///
    /// `ETIME`, `EINTR`, and `EBUSY` or `EAGAIN` (the completion queue overflowed and the kernel cannot take
    /// more) are not failures. It waits again after reaping the completions that can be reaped. Other errors are
    /// returned.
    pub(crate) fn enter(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        self.enters += 1;
        let result = match timeout {
            None => self.ring.submit_and_wait(1),
            Some(wait) if wait.is_zero() => {
                let pending = self.ring.submission().len() as u32;
                let getevents = EnterFlags::GETEVENTS.bits();
                // SAFETY: every request in the submission queue follows the "Memory a request points to" rule
                // (`push`). No argument struct is passed.
                unsafe {
                    self.ring
                        .submitter()
                        .enter::<libc::sigset_t>(pending, 0, getevents, None)
                }
            }
            Some(wait) => {
                let timespec = Timespec::from(wait);
                let args = SubmitArgs::new().timespec(&timespec);
                self.ring.submitter().submit_with_args(1, &args)
            }
        };
        match result {
            Ok(_) => Ok(()),
            Err(e)
                if matches!(
                    e.raw_os_error(),
                    Some(libc::ETIME | libc::EINTR | libc::EBUSY | libc::EAGAIN)
                ) =>
            {
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Takes one completion out of the completion queue. Whether the request has ended (no `more`) is counted
    /// here: even if the handler panics in the middle of a batch, every reaped completion must already be counted
    /// so that Drop does not hang waiting for completions that have already come.
    pub(crate) fn next(&mut self) -> Option<cqueue::Entry> {
        let entry = self.ring.completion().next()?;
        if !cqueue::more(entry.flags()) {
            self.inflight -= 1;
        }
        Some(entry)
    }
}

impl Drop for Ring {
    // Pending requests can point to the buffer pool, the 8 bytes of the eventfd read, and connect addresses, so
    // it cancels them all and unregisters the buffer rings after every completion has come. If waiting or
    // unregistering fails, it leaks that memory on purpose (if freed, the kernel could write to it). It gets
    // here when the thread ends (on stop, on error, or when unwinding from a handler panic).
    fn drop(&mut self) {
        if self.inflight > 0 {
            let cancel = opcode::AsyncCancel2::new(CancelBuilder::any())
                .build()
                .user_data(DROP_CANCEL);
            // SAFETY: the request points to no memory.
            if unsafe { self.ring.submission().push(&cancel) }.is_err() {
                // If the submission queue is full, submits first and tries putting it in once more.
                let pushed = self.ring.submit().is_ok()
                    // SAFETY: the same as above.
                    && unsafe { self.ring.submission().push(&cancel) }.is_ok();
                if !pushed {
                    return self.leak();
                }
            }
            self.inflight += 1;
            while self.inflight > 0 {
                match self.ring.submit_and_wait(1) {
                    Ok(_) => {}
                    Err(e) if e.raw_os_error() == Some(libc::EINTR) => {}
                    Err(_) => return self.leak(),
                }
                while self.next().is_some() {}
            }
        }
        if !self.rings.release_all(&self.ring) {
            self.leak();
        }
    }
}

impl Ring {
    /// Creates and registers the receive buffer ring of group `group` and returns its bgid ([`Rings::add`]).
    pub(crate) fn add_group(&mut self, group: Group) -> io::Result<u16> {
        self.rings.add(&self.ring, group)
    }

    /// The group is gone ([`Rings::remove_group`]). `true` if the buffer ring was freed right away.
    pub(crate) fn remove_group(&mut self, group: Group) -> bool {
        self.rings.remove_group(&self.ring, &self.pool, group)
    }

    /// Frees the buffer ring of a removed group after its last receive ends ([`Rings::retire`]).
    pub(crate) fn retire(&mut self, bgid: u16) {
        self.rings.retire(&self.ring, &self.pool, bgid);
    }

    /// Puts one free buffer in buffer ring `bgid` ([`Rings::publish`]).
    pub(crate) fn publish(&mut self, bgid: u16) -> bool {
        self.rings.publish(&self.pool, bgid)
    }

    /// Withdraws the buffers of a buffer ring with no armed receive to the free list ([`Rings::withdraw`]).
    pub(crate) fn withdraw(&mut self, bgid: u16) -> io::Result<()> {
        self.rings.withdraw(&self.ring, &self.pool, bgid)
    }
}

impl Ring {
    // The pending requests could not be finished or a buffer ring could not be unregistered. Leaks the memory the
    // kernel may write to.
    fn leak(&mut self) {
        self.pool.leak();
        if let Some(buf) = self.wake_buf.take() {
            Box::leak(buf);
        }
    }
}
