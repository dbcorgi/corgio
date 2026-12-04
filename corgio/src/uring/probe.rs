//! Choosing the path: checks with a test ring whether io_uring can be used, and decides the chosen path and the
//! line to print to standard error.
//!
//! The test ring and the threads' rings are built the same way (`new_ring`). So on a kernel where the test ring
//! works, the threads' rings work too. Still, if a thread cannot build its ring or buffer pool, the whole start
//! fails (this keeps the same settings from running on different paths in different threads).

use super::unavailable;
use crate::builder::Io;
use io_uring::{opcode, IoUring, Probe};
use std::io;
use std::ptr;

// Submission queue length. If a round puts in more requests than this, it submits once more midway.
const SQ_ENTRIES: u32 = 256;
// Completion queue length. A multishot request has many completions per request, so this is larger than the
// submission queue. On overflow the kernel holds them separately (IORING_FEAT_NODROP) and puts them in on the
// next enter.
const CQ_ENTRIES: u32 = 4096;

// The name of the ring creation stage. It appears in the failure message.
const SETUP: &str = "io_uring_setup(SINGLE_ISSUER|DEFER_TASKRUN, Linux 6.1+)";

/// Builds one ring (SQ 256, CQ 4096, `SINGLE_ISSUER|DEFER_TASKRUN`). Only the thread that built the ring can
/// submit to it.
///
/// `EPERM` if seccomp or the like blocks it, `ENOSYS` if the kernel lacks it, `EINVAL` on a kernel that does not
/// know `DEFER_TASKRUN` (before 6.1), and the message is `io_uring unavailable: io_uring_setup(...): <reason>`.
pub(crate) fn new_ring() -> io::Result<IoUring> {
    IoUring::builder()
        .setup_cqsize(CQ_ENTRIES)
        .setup_single_issuer()
        .setup_defer_taskrun()
        .build(SQ_ENTRIES)
        .map_err(|e| unavailable(SETUP, e))
}

/// Checks whether the io_uring path can be used. A failure at any stage is
/// `io_uring unavailable: <stage>: <reason>`.
///
/// 0. `kernel`: The kernel must not be one that loses multishot receive wakeups
///    ([`kernel::check`](super::kernel::check)). Checked before building the test ring.
/// 1. Building the ring ([`new_ring`]).
/// 2. `probe`: Every opcode used must be present. A missing one is `<name> not supported`.
/// 3. `ext_arg`: `IORING_FEAT_EXT_ARG`, which gives waiting a timeout.
/// 4. `register_buf_ring`: Registers and then unregisters a buffer ring with one entry (one page).
///
/// The test ring is built on a short-lived thread that is then discarded. When the kernel tears down a ring, it
/// sends task work with `TWA_SIGNAL` to the thread that built the ring (`io_ring_exit_work`), which interrupts
/// that thread's next blocking system call. A socket read with a timeout is not restarted and ends with
/// `EINTR`. This keeps the thread that called `Builder::start` from hitting that (moved here after a test's
/// `read` was seen ending with `EINTR` on Linux 6.12).
pub(crate) fn check() -> io::Result<()> {
    super::kernel::check()?;
    let probe = std::thread::Builder::new()
        .name("corgio-probe".to_string())
        .spawn(check_here)?;
    probe
        .join()
        .unwrap_or_else(|_| Err(io::Error::other("the io_uring check panicked")))
}

// Tries building the test ring on this thread ([`check`]).
fn check_here() -> io::Result<()> {
    let ring = new_ring()?;
    let mut probe = Probe::new();
    ring.submitter()
        .register_probe(&mut probe)
        .map_err(|e| unavailable("probe", e))?;
    for (code, name) in [
        (opcode::AcceptMulti::CODE, "ACCEPT"),
        (opcode::Connect::CODE, "CONNECT"),
        (opcode::RecvMulti::CODE, "RECV"),
        (opcode::Send::CODE, "SEND"),
        (opcode::Shutdown::CODE, "SHUTDOWN"),
        (opcode::Close::CODE, "CLOSE"),
        (opcode::AsyncCancel::CODE, "ASYNC_CANCEL"),
        (opcode::Read::CODE, "READ"),
        (opcode::Nop::CODE, "NOP"),
    ] {
        if !probe.is_supported(code) {
            return Err(unavailable(
                "probe",
                io::Error::new(io::ErrorKind::Unsupported, format!("{name} not supported")),
            ));
        }
    }
    if !ring.params().is_feature_ext_arg() {
        return Err(unavailable(
            "ext_arg",
            io::Error::new(
                io::ErrorKind::Unsupported,
                "IORING_FEAT_EXT_ARG not supported",
            ),
        ));
    }
    register_one(&ring, 0).map_err(|e| unavailable("register_buf_ring", e))
}

/// Checks whether this ring can register a receive buffer ring with `IOU_PBUF_RING_INC` (Linux 6.12). Registers
/// a test buffer ring with that flag and unregisters it right away (the same approach as Netty's
/// `Native.isRegisterBufferRingSupported`). If the kernel does not know the flag, it is `EINVAL` (kernel v6.12
/// `io_uring/kbuf.c` line 694) and the result is `false`. Any other failure is that error. Called once per
/// thread, at first (when the thread has no buffer ring yet; the test buffer ring briefly uses bgid 0).
pub(crate) fn incremental(ring: &IoUring) -> io::Result<bool> {
    match register_one(ring, io_uring::types::IOU_PBUF_RING_INC as u16) {
        Ok(()) => Ok(true),
        Err(error) if error.raw_os_error() == Some(libc::EINVAL) => Ok(false),
        Err(error) => Err(error),
    }
}

// Registers a buffer ring with one entry using `flags`, unregisters it, and releases its memory.
fn register_one(ring: &IoUring, flags: u16) -> io::Result<()> {
    const LEN: usize = 4096;
    // SAFETY: An anonymous mapping with no address given, so it touches no existing memory. Failure is checked
    // as MAP_FAILED.
    let addr = unsafe {
        libc::mmap(
            ptr::null_mut(),
            LEN,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    if addr == libc::MAP_FAILED {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: A page-aligned mapping just created, larger than one entry (16 bytes). The tail is 0, so the
    // kernel has no buffer to take and does not use this memory as a buffer. The mapping is unmapped only after
    // unregistering below.
    let registered = unsafe {
        ring.submitter()
            .register_buf_ring_with_flags(addr as u64, 1, 0, flags)
    };
    if registered.is_ok() {
        // If registering worked but unregistering failed, the kernel may still point to this memory, so one page
        // is deliberately leaked.
        ring.submitter().unregister_buf_ring(0)?;
    }
    // SAFETY: The mapping created above, and registering failed or was undone, so the kernel does not point to
    // this memory.
    unsafe { libc::munmap(addr, LEN) };
    registered
}

/// Decides the path to choose and the line to print to standard error. `check` is the test ring ([`check`]). It
/// is a pure function, so tests call it with a fake `check`.
///
/// - [`Io::Poll`]: The poll path. Builds no test ring and prints nothing.
/// - [`Io::Uring`]: If `check` works, the io_uring path and `corgio: io: io_uring`; otherwise that error.
/// - [`Io::Auto`]: If `check` works, the io_uring path and `corgio: io: io_uring`; otherwise the poll path and
///   `corgio: io: poll (<error>)`.
pub(crate) fn resolve(
    io: Io,
    check: impl FnOnce() -> io::Result<()>,
) -> io::Result<(Io, Option<String>)> {
    const URING: &str = "corgio: io: io_uring";
    match io {
        Io::Poll => Ok((Io::Poll, None)),
        Io::Uring => {
            check()?;
            Ok((Io::Uring, Some(URING.to_string())))
        }
        Io::Auto => match check() {
            Ok(()) => Ok((Io::Uring, Some(URING.to_string()))),
            Err(error) => Ok((Io::Poll, Some(format!("corgio: io: poll ({error})")))),
        },
    }
}
