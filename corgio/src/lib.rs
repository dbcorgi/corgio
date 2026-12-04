//! A completion-based runtime with one thread per core and one event loop per thread. By default it runs on
//! `mio` (the poll path: epoll on Linux, kqueue on macOS, IOCP on Windows), and on Linux with the `uring` feature
//! it also runs on io_uring (the io_uring path). Supported targets are Linux, macOS, and Windows with 64-bit
//! pointers. Differences between OSes are collected in [Platform](#platform) below.
//!
//! The public API has no `mio` types. The runtime owns the sockets and the handler holds only their numbers
//! ([`Sock`]). So the public API stays the same even when the major version of `mio` this crate uses changes.
//!
//! # Features
//!
//! No features are enabled by default. Without features there is only the core runtime used through handlers.
//!
//! - `aws-lc-rs`, `ring`: Enable the [`tls`] module, a TLS stream, and choose its crypto backend. Enable only
//!   one of the two.
//! - `tls12`, `logging`: Enable TLS 1.2 and `rustls` logging. They do not enable the TLS module.
//! - `tls`: Enables only the `tls` module, without a backend. The program sets the backend (see the `tls` module
//!   documentation).
//! - `uring`: The io_uring path (Linux 6.1 or later, the `io-uring` crate). At startup it checks the kernel
//!   version and builds a test ring to see whether io_uring can be used. It is used only on kernel versions
//!   with the fix for the kernel bug where multishot receive loses wakeups (6.1.175, 6.6.140, 6.12.86, 6.18.20,
//!   6.19.10 or later, or 7.0 or later).
//!   The default, [`Io::Auto`], chooses the io_uring path when it works and prints `corgio: io: io_uring` to
//!   standard error; otherwise it falls back to the poll path and prints
//!   `corgio: io: poll (io_uring unavailable: <stage>: <reason>)`. Enabled on other OSes, it pulls in nothing
//!   and the build is the same as one with only the poll path.
//!
//! # Model
//!
//! - All N threads are created at startup, and none are added or removed while running.
//! - Each thread uses its own `Poll` (a ring on the io_uring path) alone and runs one event loop. Threads do
//!   not share them.
//! - A connection is handled to the end on the thread that first took it. The runtime never moves a
//!   connection to another thread (work stealing). To move one, user code detaches it with
//!   [`Context::detach`], passes it over in a message, and attaches it with [`Context::attach`].
//! - The handler puts requests (receive, send, close, and so on) into [`Context`], and the runtime carries them
//!   out and passes the results to [`Handler::completed`]. The runtime owns the sockets, and the handler holds
//!   only their numbers ([`Sock`]: a slot number and a generation). The number of a closed socket dies, and even
//!   when the same slot is reused the generation differs, so an old number cannot touch the new socket.
//! - Received and sent bytes travel in runtime buffers ([`Buf`]). The size of one buffer and the buffer memory
//!   per thread are settings ([`Builder::buffer_size`], [`Builder::buffer_memory`]). The default is 8192 buffers
//!   of 16 KiB (128 MiB).
//! - Requests carry a user token (`0..=`[`MAX_TOKEN`]). The runtime does not know its meaning and returns it
//!   unchanged with the completion.
//! - The work in one round has a limit. Each socket is read once per round of the loop (one buffer, or several
//!   buffers worth [`Builder::read_size`] if the previous read filled its buffers), and a round delivers at
//!   most 256 completions (the io_uring path differs; see item 3 of "What differs by path" below).
//! - Sockets can be put into groups ([`Group`]), and each group has a share. When two or more groups have
//!   receives armed, the received bytes are split in proportion to their shares; with one or none, they are
//!   not split. Without creating groups, every socket is in the one default group ("Groups and shares" in
//!   [`Context`]).
//! - Timers are per thread and fire only on the thread that set them ([`Context::set_timer`]).
//! - A thread with nothing to do sleeps in Poll (`io_uring_enter` on the io_uring path). It does not spin and
//!   does not wake periodically. If timers are set, it sleeps only until the nearest deadline.
//!   However, while more than 4 MiB of buffers have real memory attached, it wakes once every 10 seconds to look
//!   for unused memory, and every 10 ms while it has memory to release. Once that drops to 4 MiB or less, it no
//!   longer wakes ([`Builder::buffer_memory`]).
//!
//! Which path runs (the poll path: the runtime reads and writes on top of epoll, kqueue, or IOCP; the io_uring
//! path: requests go into a ring and the results the kernel finished are collected) is chosen with
//! [`Builder::io`] and reported by [`Runtime::io`]. The two paths make the same behavioral guarantees. What
//! differs is in "What differs by path" below.
//!
//! # What differs by path
//!
//! 1. **Connection distribution.** On the poll path the thread that owns the listening socket accepts and hands
//!    connections over according to [`Balance`]. On the io_uring path each thread opens an SO_REUSEPORT
//!    listening socket on the same address and the kernel distributes them (`Balance` is not used).
//! 2. **Accept retry.** On both paths, when an accept fails, it waits 0.5 seconds and accepts again.
//! 3. **Receiving in one round.**
//!    - One group with flow or none: the poll path reads each socket once (one buffer, or
//!      `read_size / buffer_size` buffers if the previous read filled its buffers). The io_uring path receives
//!      as much as was filled into that group's buffer ring (as much as was used last round, doubled when the
//!      ring runs empty, up to 256), and one socket can receive several buffers of that ring in one round.
//!    - Two or more: the poll path counts the bytes read, up to 512 KiB per round. The io_uring path counts the
//!      buffers filled, up to `512 KiB / buffer_size` buffers (32 by default) per round. A buffer can hold less
//!      than the buffer size, so for bytes only the upper bound is kept. A group ring with a receive armed
//!      that used nothing last round gets one standby buffer outside this budget (a short request of an idle
//!      group does not wait for the budget). A ring left unfilled because the budget ran out gets no standby
//!      buffer.
//!    - On the io_uring path the buffers put into a group ring return to the shared pool at the end of the round
//!      once every receive armed on that ring has ended (cancel, close, EOF). However, with INC (item 7), a
//!      buffer the kernel was filling stays in the ring so the group's next receive continues filling it (at
//!      most one per ring; it returns when the group is removed).
//! 4. **Group count.** On the io_uring path a thread can create 65535 groups (the default group aside, one
//!    receive buffer ring per group). [`Context::create_group`] beyond that returns
//!    [`OutOfMemory`](std::io::ErrorKind::OutOfMemory). Each group with a receive armed holds one standby
//!    buffer, so the number of groups with receives armed at once cannot exceed the thread's buffer count (the
//!    receives of groups beyond it end with `ENOBUFS`). The poll path has no limit.
//! 5. **Bytes read at once** ([`Builder::read_size`]). It has a per-socket effect only on the poll path. On the
//!    io_uring path the kernel picks buffers from the group's ring and one multishot receive keeps receiving as
//!    long as the ring has buffers, so the number of buffers a socket receives at once cannot be set.
//! 6. **Releasing memory** ([`Builder::buffer_memory`]). On Linux both paths release the memory of unused
//!    buffers to the OS with `MADV_DONTNEED` (the tests check this). On macOS it is released with
//!    `MADV_FREE_REUSABLE`. What shrinks is the memory Activity Monitor shows (phys_footprint); the RSS in `ps`
//!    does not shrink. On Windows the buffers are only dropped, and whether that memory goes back to the OS was
//!    not measured. A thread whose page is larger than its buffer (for example, 16 KiB buffers on a kernel with
//!    64 KiB pages) does not release memory. If releasing fails (for example, in a process locked with
//!    `mlockall`), that thread stops releasing (with the `logging` feature on, it prints one line to standard
//!    error).
//! 7. **Continuing to fill receive buffers (INC).** On the io_uring path each thread tries once, at first, to
//!    register a receive buffer ring with `IOU_PBUF_RING_INC` (Linux 6.12 or later), and if that works the
//!    kernel fills one buffer across several receives. A [`Buf`] received then is a piece of a buffer and cannot
//!    be filled further, and the buffer returns to the shared pool after all its pieces come back and the kernel
//!    is done with it. Group limits and [`BufferStats::held`] count buffers, not pieces. If it does not work,
//!    each receive uses one buffer (with the `logging` feature on, one line to standard error). There is no
//!    setting to turn it off, so the path without INC is tested only on kernels 6.11 or earlier.
//!    The poll path always uses one buffer per read.
//!
//! On both paths receives and [`Context::alloc`] use the same shared pool, and [`Context::free_buffers`] is the
//! number of free buffers in the shared pool (on the io_uring path, not counting the buffers put into group
//! rings).
//!
//! Other differences on the io_uring path:
//!
//! - **Connect failure.** The poll path calls `connect(2)` on the spot and, if that fails on the spot, returns
//!   a dead number. The io_uring path only creates the socket on the spot, so a connect failure comes as
//!   `Done(Err)` on a live number.
//! - **Order of completions.** The completions within a round come in the order the kernel produced them. It is
//!   not "accept before read" as on the poll path.
//! - **Accept limit.** io_uring's accept reads the file descriptor limit (RLIMIT_NOFILE) when the request is
//!   armed. If the limit is lowered after the runtime starts, accepts use the old limit.
//! - **Receive cancellation.** Even after [`Context::cancel_recv`], data received before the cancellation
//!   reaches the kernel can come as a completion of the old receive.
//! - **Detaching.** [`Context::detach`] returns [`ResourceBusy`](std::io::ErrorKind::ResourceBusy) even right
//!   after cancelling a receive or right after [`Context::shutdown_write`]. A cancelled receive is a pending
//!   request until its last completion comes, and a write shutdown until its completion comes. On the poll
//!   path both end on the spot, so the socket can be detached right away.
//! - **Failure to re-register a receive buffer ring.** If a group ring whose receives have all ended has its
//!   buffers reclaimed and then cannot be registered again (kernel memory allocation failure), that thread ends
//!   with that error and the whole runtime stops ([`Runtime::join`] returns that error).
//!
//! The error of a cancelled request is the OS's `ECANCELED` (`ERROR_OPERATION_ABORTED` on Windows), and the
//! error of a receive that ended for lack of buffers is `ENOBUFS` (`WSAENOBUFS` on Windows). Compare them with
//! [`std::io::Error::raw_os_error`]. A request on a closed or detached [`Sock`] does not panic; it ends with
//! [`NotFound`](std::io::ErrorKind::NotFound).
//!
//! # Usage
//!
//! Implement [`Handler`] and start the runtime with [`Builder`]. There is one handler per thread, created on
//! that thread and called only on that thread. So the handler's state need not be `Send`, and nothing needs
//! locking.
//!
//! # Delivery guarantees
//!
//! - Every request ends with exactly one last completion: [`Completion::Recv`] with `more` false, or
//!   [`Completion::Sent`], [`Completion::Done`].
//! - Completions are delivered after the request method returns. The handler is never called again from inside
//!   a request method.
//! - A round of the loop delivers at most 256 completions, and the rest are delivered in the next round without
//!   waiting. Due timers, messages, and stop are not delayed however many completions pile up.
//!
//! Work between threads is done with messages sent by [`Handle::send`]. Below is the smallest example, which
//! only exchanges messages without sockets. An example that accepts and handles connections is in the
//! repository's `README.md` and `examples/redis_relay.rs`.
//!
//! ```
//! use corgio::{Builder, Completion, Context, Handler, Sock};
//! use std::sync::mpsc;
//! use std::time::Duration;
//!
//! /// A handler that returns the number it received, with its own thread number, to outside the runtime.
//! struct Reply(mpsc::Sender<(usize, u32)>);
//!
//! impl Handler for Reply {
//!     type Message = u32;
//!
//!     // There is no listening socket, so no connection or request comes.
//!     fn accepted(&mut self, _cx: &mut Context<'_, u32>, _listener: usize, _sock: Sock) {}
//!
//!     fn completed(&mut self, _cx: &mut Context<'_, u32>, _token: u64, _completion: Completion) {}
//!
//!     fn message(&mut self, cx: &mut Context<'_, u32>, number: u32) {
//!         self.0.send((cx.thread(), number)).unwrap();
//!     }
//! }
//!
//! # fn main() -> std::io::Result<()> {
//! let (tx, rx) = mpsc::channel();
//! // The function is called once per thread to create that thread's handler.
//! let runtime = Builder::new().threads(2).start(move |_cx| Reply(tx.clone()))?;
//!
//! runtime.handle().send(1, 7).unwrap();
//! assert_eq!(rx.recv_timeout(Duration::from_secs(10)).unwrap(), (1, 7));
//!
//! runtime.stop();
//! runtime.join()
//! # }
//! ```
//!
//! # Platform
//!
//! Tested on Linux, macOS, and Windows. It does not compile on targets whose pointers are not 64-bit, or on
//! targets that are neither Unix nor Windows. It compiles on other Unixes but is not tested there. Below are the
//! differences between OSes. Anything not listed here is the same on all three.
//!
//! | | Linux | macOS | Windows |
//! |---|---|---|---|
//! | What `mio` uses | epoll | kqueue | IOCP. `mio` emulates readiness events for sockets on top of it |
//! | Time to wait in Poll | Rounded up to milliseconds | Used as is | Rounded up to milliseconds, and wakes on the tick of the system timer (usually 15.6 milliseconds) |
//! | Connections that failed to be accepted | Stay in the backlog queue | Dropped by the OS | Not verified |
//! | Signals interrupting Poll | Yes | Yes | No |
//! | io_uring path | `uring` feature, kernel 6.1.175, 6.6.140, 6.12.86, 6.18.20, 6.19.10 or later, or 7.0 or later | No | No |
//!
//! - **Readiness events.** On Windows, `mio` re-enables every registered direction each time a socket's read or
//!   write returns `WouldBlock`, so retrying a blocked direction before an event for that direction arrives
//!   spins. The runtime is what reads and writes the sockets, so the runtime keeps this rule. Handlers have
//!   nothing to uphold for it.
//! - **Timers.** On every OS a timer never fires before its deadline. How late it fires differs. A thread with
//!   nothing to do sleeps in Poll until the deadline, and wakes late by the rounding of less than 1 millisecond
//!   on Linux, and by up to the tick of the system timer (usually up to 15.6 milliseconds) on Windows.
//! - **When writes block.** A non-blocking write on Windows can accept far more than the socket's send buffer
//!   (`SO_SNDBUF`). In a test, a socket whose buffer was reduced to 4 KiB accepted 40 KiB at once toward a peer
//!   that was not reading. So on Windows the send buffer size is not an upper bound on how much piles up in the
//!   kernel when the peer does not read.
//! - **Refused connections.** When a non-blocking connect goes to a port nothing listens on, on Windows the
//!   refusal showed up only about 3 seconds later (a value seen in CI). A handler whose connect timeout is
//!   shorter than that ends with "timed out" rather than "refused" on Windows.
//! - **Accept errors.** The errors treated as affecting only one connection and skipped without pausing (errors
//!   for which [`Handler::accept_error`] is not called) differ by OS. On Linux and macOS they are ECONNABORTED,
//!   ECONNRESET, ECONNREFUSED, EPERM, and the network errors of that connection that Linux returns from accept;
//!   on Windows they are WSAECONNRESET, WSAECONNABORTED, and WSAECONNREFUSED.
//! - **Error numbers.** The values of `std::io::Error::raw_os_error` differ by OS. Compare with `ErrorKind`. The
//!   numbers for cancellation and buffer shortage are given above.
//! - **io_uring.** Available only on Linux 6.1 or later with the `uring` feature. On kernel versions among those
//!   without the fix for the kernel bug where multishot receive loses wakeups, and in environments where seccomp
//!   blocks io_uring (such as Docker's default profile), [`Io::Auto`] falls back to the poll path and prints one
//!   line to standard error.
//! - **CPU pinning.** Pinning threads to CPUs with [`Placement::Cpus`] and [`Placement::Auto`] works only on
//!   Linux and Windows. On macOS the threads run unpinned. How CPUs are numbered also differs by OS
//!   ([`Placement`]). [`Placement::Auto`] reads the CPU layout from sysfs (`/sys/devices/system`) on Linux and
//!   with `GetLogicalProcessorInformationEx` on Windows. In this crate `unsafe` code appears only in the OS calls
//!   for pinning and reading the CPU layout, the Linux and macOS buffer memory (`src/mem.rs`: mmap, `madvise`),
//!   and `src/uring` of the `uring` feature (mmap of the receive buffer ring, ring submissions, taking fds from
//!   the kernel, reading and writing the eventfd).

#![deny(unsafe_code)]
#![warn(missing_docs)]

#[cfg(not(any(unix, windows)))]
compile_error!("corgio supports Unix (epoll, kqueue) and Windows (IOCP) only");

mod affinity;
mod buf;
mod builder;
mod flows;
mod handle;
mod handler;
mod listen;
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[allow(unsafe_code)]
mod mem;
mod poll;
mod release;
mod runtime;
mod shares;
mod slab;
mod sock;
mod timers;
#[cfg(feature = "tls")]
pub mod tls;
mod topology;
#[cfg(all(target_os = "linux", feature = "uring"))]
#[allow(unsafe_code)]
mod uring;

pub use buf::{Buf, BufferStats, Buffers};
pub use builder::{Balance, Builder, Io, Numa, Placement};
pub use handle::{Handle, SendError};
pub use handler::{Completion, Context, Handler};
pub use runtime::Runtime;
pub use shares::{Group, DEFAULT_SHARE, MAX_SHARE};
pub use sock::{Sock, MAX_TOKEN};
pub use timers::TimerId;

// Compiles and runs the README examples as doctests so they do not drift from the code.
#[cfg(doctest)]
#[doc = include_str!("../../README.md")]
struct ReadmeDoctests;
