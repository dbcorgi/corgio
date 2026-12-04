//! The io_uring path (the `uring` feature, Linux 6.1 or later in a version with the multishot receive wakeup bug
//! fixed): puts requests into the ring, reaps the results from the completion queue, and hands them to the
//! handler.
//!
//! - `kernel`: the kernel version check. Rules out kernels that lose multishot receive wakeups.
//! - `probe`: choosing the path. Checks with a test ring whether io_uring can be used (`check`), and decides the
//!   chosen path and the line to print (`resolve`).
//! - `ring`: one thread's ring. Putting in requests, submitting and waiting with one `io_uring_enter`, reaping
//!   completions, and on drop cancelling all armed requests and waiting for them.
//! - `pool`: the shared buffer pool (one mmap of `mem::BufMem`, the free list, the location of each buffer).
//!   Receives and `alloc` use it together.
//! - `rings`: the receive buffer ring of each group (bgid, one page of entry array). At the end of a round it is
//!   filled from the shared pool with only as much as it uses.
//! - `socks`: the socket table and the request table (`user_data` is the number in the request table),
//!   completions and `NOP`s the runtime finishes on the spot, receives (multishot, one-shot receive), the fill
//!   at the end of a round (single, share), and closing records.
//! - `listen`: an SO_REUSEPORT listening socket opened per thread, and multishot accept.
//! - `run`: one thread's setup (eventfd, message queue, ring and buffer rings) and loop.
//!
//! **Kernel requirements.** The ring is created with `SINGLE_ISSUER|DEFER_TASKRUN` (6.1), and it uses EXT_ARG
//! (5.11) to put a time limit on waiting, receive buffer rings (5.19), multishot accept (5.19) and multishot recv
//! (6.0), and `AsyncCancel2` (5.19) to cancel all requests of a socket. The 6.1 requirement is enforced by
//! `DEFER_TASKRUN` when the ring is created. Multishot recv is a flag on the same opcode, so Probe cannot detect
//! it. The kernel bug where multishot recv loses wakeups is ruled out by version number (`kernel`).
//!
//! **What differs from the poll path.** The kernel spreads connections across threads with SO_REUSEPORT
//! (`Balance` is not used). Continuous receive is multishot and one-shot receive is a single `Recv`; both take
//! buffers from the group's buffer ring, so the amount received is set by the number of buffers filled into that
//! ring. When splitting by share, each filled buffer is counted as the buffer size. The accept retry is 0.5
//! seconds on both paths.
//!
//! **unsafe.** This module opens `unsafe`: the mmap of the buffer ring's entry array and writing to the entry
//! ring, submitting requests that point to memory, taking fds from the kernel, and reading and writing the
//! eventfd. The mmap of buffer memory is in `mem`, which both paths share.

pub(crate) mod kernel;
pub(crate) mod listen;
pub(crate) mod pool;
pub(crate) mod probe;
pub(crate) mod ring;
pub(crate) mod rings;
pub(crate) mod run;
pub(crate) mod socks;

use std::io;
use std::os::fd::{AsRawFd, OwnedFd};

/// Prefixes the reason the ring cannot be used with its stage. The error kind stays that of the cause.
pub(crate) fn unavailable(stage: &str, error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("io_uring unavailable: {stage}: {error}"),
    )
}

/// Wakes the thread by writing 1 to its eventfd. The thread keeps a `Read` armed on the eventfd and checks the
/// message queue when it gets the completion. `EAGAIN` (the count has piled up enough to overflow) means it will
/// wake anyway, so it counts as success.
pub(crate) fn wake(fd: &OwnedFd) -> io::Result<()> {
    let one: u64 = 1;
    // SAFETY: It points to an 8-byte local value and the length is 8. write reads only that range. fd is a live
    // OwnedFd.
    let written = unsafe {
        libc::write(
            fd.as_raw_fd(),
            (&one as *const u64).cast(),
            std::mem::size_of::<u64>(),
        )
    };
    if written >= 0 {
        return Ok(());
    }
    match io::Error::last_os_error() {
        error if error.raw_os_error() == Some(libc::EAGAIN) => Ok(()),
        error => Err(error),
    }
}
