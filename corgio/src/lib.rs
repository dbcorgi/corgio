//! A completion-based runtime with one thread per core and one event loop per thread. It runs on `mio` (epoll on
//! Linux, kqueue on macOS, IOCP on Windows). Supported targets are Linux, macOS, and Windows with 64-bit pointers.
//! Differences between OSes are collected in [Platform](#platform) below.
//!
//! The public API has no `mio` types. The runtime owns the sockets and the handler holds only their numbers
//! ([`Sock`]). So the public API stays the same even when the major version of `mio` this crate uses changes.
//!
//! # Features
//!
//! No features are enabled by default. Without features there is only the core runtime used through handlers.
//!
//! The [`tls`] module, a TLS stream, exists when at least one TLS engine is enabled. The two engines can be
//! enabled together, and the handler picks one for each connection.
//!
//! - `aws-lc-rs`, `ring`: Enable the rustls engine and choose its crypto backend. Enable only one of the two.
//! - `rustls`: Enables the rustls engine without a backend. The program sets the backend (see the `tls` module
//!   documentation).
//! - `openssl`: Enables the OpenSSL engine, linked to the OpenSSL installed on the system.
//! - `openssl-vendored`: Enables the OpenSSL engine with OpenSSL built from source, including the algorithms old
//!   peers may need.
//! - `logging`: Enables `rustls` logging. It does not enable the TLS module.
//! - `loop-profile`: Adds `Context::loop_profile` and clock reads around I/O and handler callbacks.
//!
//! # Model
//!
//! - All N event-loop threads are created at startup, and none are added or removed while running. A thread
//!   that makes a file request starts its one file thread then (below).
//! - Each thread uses its own `Poll` alone and runs one event loop. Threads do not share them.
//! - A connection is handled to the end on the thread that first took it. The runtime never moves a
//!   connection to another thread (work stealing). To move one, user code detaches it with
//!   [`Context::detach`], passes it over in a message, and attaches it with [`Context::attach_nonblocking`]
//!   (or [`Context::attach`] for a stream that may be blocking).
//! - The handler puts requests (receive, send, close, and so on) into [`Context`], and the runtime carries them
//!   out and passes the results to [`Handler::completed`]. The runtime owns the sockets, and the handler holds
//!   only their numbers ([`Sock`]: a slot number and a generation). The number of a closed socket dies, and even
//!   when the same slot is reused the generation differs, so an old number cannot touch the new socket.
//! - Received and sent bytes travel in runtime buffers ([`Buf`]). The size of one buffer and the buffer memory
//!   per thread are settings ([`Builder::buffer_size`], [`Builder::buffer_memory`]). The default is 8192 buffers
//!   of 16 KiB (128 MiB).
//! - Requests carry a user token (`0..=`[`MAX_TOKEN`]). The runtime does not know its meaning and returns it
//!   unchanged with the completion.
//! - Files are opened, written, read, synced, asked about, and closed through [`Context`] too ([`FileId`],
//!   [`FileOptions`]).
//!   A file takes one request at a time; one made before the completion of the one before is delivered is
//!   refused with `Err(`[`FileBusy`]`)`.
//!   A thread starts a file thread at its first [`Context::open_file`], [`Context::sync_dir`], or
//!   [`Context::stat_path`], and that thread does the blocking file calls, so the loop never waits on a file.
//!   Open, directory sync, and path stat requests made before their completions arrive queue on that thread
//!   without bound, like messages to a thread; a handler that must not let a slow file system pile them up
//!   waits for completions.
//! - The work in one round has a limit. Each socket is read at most once per round of the loop (up to
//!   [`Builder::read_size`] according to [`ReadPolicy`]), and a round delivers at
//!   most 256 completions and fires at most 256 timers.
//! - Timers are per thread and fire only on the thread that set them ([`Context::set_timer`]).
//! - A thread with nothing to do sleeps in Poll. It does not spin and does not wake periodically. If timers are
//!   set, it sleeps only until the nearest deadline.
//!   However, while more than 4 MiB of buffers have real memory attached, it wakes once every 10 seconds to look
//!   for unused memory, and every 10 ms while it has memory to release. Once that drops to 4 MiB or less, it no
//!   longer wakes ([`Builder::buffer_memory`]).
//!
//! Receives and [`Context::alloc`] use the same shared pool, and [`Context::free_buffers`] is the number of free
//! buffers in the shared pool.
//!
//! The error of a cancelled request is the OS's `ECANCELED` (`ERROR_OPERATION_ABORTED` on Windows). Compare it
//! with [`std::io::Error::raw_os_error`]. A receive that finds no buffer waits for one instead of ending
//! ([`Context`], "Receiving", item 2). A request on a closed or detached [`Sock`] does not panic; it ends with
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
//!   [`Completion::Sent`], [`Completion::Opened`], [`Completion::Written`], [`Completion::Read`],
//!   [`Completion::Synced`], [`Completion::Stat`], or [`Completion::Done`]. A file request refused with
//!   [`FileBusy`] was not made and gets none. A receive taken back with [`Context::disarm_recv`] gets none
//!   either, and neither does a request still open when the runtime stops: a thread delivers nothing once it
//!   has seen the stop.
//! - Completions are delivered after the request method returns. The handler is never called again from inside
//!   a request method.
//! - A round of the loop delivers at most 256 completions, and the rest are delivered in order from the next
//!   round on, without waiting. Due timers, messages, and stop are not delayed however many completions pile up.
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
//!
//! - **Readiness events.** On Windows, `mio` re-enables every registered direction each time a socket's read or
//!   write returns `WouldBlock`, so retrying a blocked direction before an event for that direction arrives
//!   spins. The runtime is what reads and writes the sockets, so the runtime keeps this rule. Handlers have
//!   nothing to uphold for it.
//! - **Timers.** On every OS a timer never fires before its deadline. How late it fires differs. A thread with
//!   nothing to do sleeps in Poll until the deadline, and wakes late by the rounding of less than 1 millisecond
//!   on Linux, and by up to the tick of the system timer (usually up to 15.6 milliseconds) on Windows.
//! - **Files.** [`Context::sync_file`] calls `fdatasync` on Linux, `F_FULLFSYNC` on macOS, and
//!   `FlushFileBuffers` on Windows, where the file must be opened with [`FileOptions::write`].
//!   [`Context::sync_dir`] does nothing and succeeds on Windows. [`FileOptions::mode`] and
//!   [`FileOptions::nonblocking`] are ignored on Windows. The device and inode numbers of
//!   [`Completion::Stat`] are read through the standard library's Unix extension and have no stable counterpart
//!   on Windows.
//!   The error kind of a request the file was not opened for differs between the three.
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
//!   on Windows they are WSAECONNRESET, WSAECONNABORTED, and WSAECONNREFUSED. A connection the peer reset before
//!   it was accepted also shows differently: Linux accepts it and its first receive fails, macOS accepts it in a
//!   state the runtime recognises and drops without calling the handler (with any bytes sent before the reset),
//!   and Windows fails the accept with WSAECONNRESET.
//! - **Error numbers.** The values of `std::io::Error::raw_os_error` differ by OS. Compare with `ErrorKind`. The
//!   numbers for cancellation and buffer shortage are given above.
//! - **CPU pinning.** Pinning threads to CPUs with [`Placement::Cpus`] and [`Placement::Auto`] works only on
//!   Linux and Windows. On macOS the threads run unpinned. How CPUs are numbered also differs by OS
//!   ([`Placement`]). [`Placement::Auto`] reads the CPU layout from sysfs (`/sys/devices/system`) on Linux and
//!   with `GetLogicalProcessorInformationEx` on Windows. In this crate `unsafe` code appears only in the OS calls
//!   for pinning, reading the CPU layout and growing the Linux descriptor table, and in the Linux and
//!   macOS buffer memory (`src/mem.rs`: mmap, `madvise`).

#![deny(unsafe_code)]
#![warn(missing_docs)]

#[cfg(not(any(unix, windows)))]
compile_error!("corgio supports Unix (epoll, kqueue) and Windows (IOCP) only");

mod affinity;
mod buf;
mod builder;
mod engine;
mod fds;
mod file;
mod handle;
mod handler;
#[cfg(feature = "loop-profile")]
mod loop_profile;
mod loop_stats;
#[cfg(any(target_os = "linux", target_os = "macos"))]
#[allow(unsafe_code)]
mod mem;
mod poll;
mod release;
mod runtime;
mod send_queue;
mod slab;
mod sock;
mod timers;
#[cfg(any(feature = "rustls", feature = "openssl"))]
pub mod tls;
mod topology;

pub use buf::{Buf, BufferStats, Buffers, ReleaseStatus};
pub use builder::{Balance, Builder, Numa, Placement, ReadPolicy};
pub use fds::preallocate_fds;
pub use file::{FileBusy, FileId, FileOptions};
pub use handle::{Handle, SendError};
pub use handler::{Completion, Context, Handler};
#[cfg(feature = "loop-profile")]
pub use loop_profile::LoopProfile;
pub use loop_stats::LoopStats;
pub use runtime::Runtime;
pub use send_queue::SendQueue;
pub use sock::{AttachError, DetachError, Sock, SocketRef, MAX_SEND_BUFS, MAX_TOKEN};
pub use timers::TimerId;

// Compiles and runs the README examples as doctests so they do not drift from the code.
#[cfg(doctest)]
#[doc = include_str!("../../README.md")]
struct ReadmeDoctests;
