//! Listening sockets: accept connections and distribute them to threads.

use crate::builder::Balance;
use crate::handle::{Handle, Mail};
use mio::net::{TcpListener, TcpStream};
use mio::{Interest, Registry, Token};
use socket2::{Domain, Protocol, Socket, Type};
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::time::Duration;

// The upper bound on connections a listening socket accepts in one turn. Keeps other work on the same thread from
// being delayed when connections flood in.
pub(crate) const ACCEPT_BATCH: usize = 64;

// The pause before trying to accept again after an accept failed with an error not limited to one connection
// (running out of file descriptors and the like). Accepting again right away spins on the same error, and
// waiting only for the next readiness event leaves the connections in the backlog queue forever unless a new
// connection arrives (edge-triggered). It is the same value as the default of accept_mutex_delay (500ms,
// ngx_event_accept.c), which nginx uses between disabling and re-enabling accept on EMFILE/ENFILE.
pub(crate) const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(500);

/// The `listen` backlog when [`Builder::listen_backlog`](crate::Builder::listen_backlog) is not called: the
/// longest queue the kernel allows.
///
/// - Linux, macOS, FreeBSD, OpenBSD: -1. The kernel compares the backlog as an unsigned number (Linux) or treats
///   a negative one as too large (the BSDs, macOS), and uses its limit instead: `net.core.somaxconn` on Linux,
///   `kern.ipc.somaxconn` on macOS. The standard library passes -1 for Unix domain sockets on these OSes for the
///   same purpose.
/// - Windows: `SOMAXCONN` (0x7fffffff), which Winsock reads as "the largest reasonable value".
/// - Other OSes: 128, the value mio and the standard library use, because what they do with -1 was not checked.
#[cfg(any(
    target_os = "linux",
    target_os = "freebsd",
    target_os = "openbsd",
    target_vendor = "apple"
))]
pub(crate) const DEFAULT_BACKLOG: i32 = -1;
#[cfg(windows)]
pub(crate) const DEFAULT_BACKLOG: i32 = i32::MAX;
#[cfg(not(any(
    target_os = "linux",
    target_os = "freebsd",
    target_os = "openbsd",
    target_vendor = "apple",
    windows
)))]
pub(crate) const DEFAULT_BACKLOG: i32 = 128;

/// The thread that owns listening socket number `listener`. Several listening sockets are placed on threads in
/// turn.
pub(crate) fn home(listener: usize, threads: usize) -> usize {
    listener % threads
}

/// The thread that takes the connection the runtime accepted as number `sequence` (from 0)
/// (`Balance::RoundRobin`).
fn assign(sequence: usize, threads: usize) -> usize {
    sequence % threads
}

/// Among `threads` threads, the one with the smallest counted socket count (`count(thread number)`)
/// (`Balance::FewestSources`). If several share the smallest value, it is the first one found scanning in number
/// order from thread `start` (wrapping from the end to 0). Calls `count` only once per thread.
fn fewest(threads: usize, start: usize, count: impl Fn(usize) -> usize) -> usize {
    let mut chosen = start;
    let mut least = usize::MAX;
    for offset in 0..threads {
        let thread = (start + offset) % threads;
        let value = count(thread);
        if value < least {
            chosen = thread;
            least = value;
        }
    }
    chosen
}

/// The errno values of accept errors limited to the one connection being accepted.
///
/// Linux's accept(2) returns network errors pending on the connection being accepted as accept errors, and says
/// to treat them like EAGAIN and accept again: ENETDOWN, EPROTO, ENOPROTOOPT, EHOSTDOWN, ENONET, EHOSTUNREACH,
/// EOPNOTSUPP, ENETUNREACH. To these we add connections the peer closed before they were accepted
/// (ECONNABORTED) and connections a firewall blocked (EPERM). ECONNRESET and ECONNREFUSED are not listed in
/// accept(2), but if they occur they concern only one connection and must not pause the listening socket, so
/// they are included as a precaution (hyper does the same). The standard library does not distinguish several of
/// these, so they are told apart by errno. The numbers differ by OS, so they are written per target OS, and the
/// tests check that they match the values in `libc`.
#[cfg(target_os = "linux")]
mod errno {
    /// Operation not permitted. A firewall rule blocked the connection.
    pub(super) const EPERM: i32 = 1;
    /// The machine is not on the network.
    pub(super) const ENONET: i32 = 64;
    /// Protocol error.
    pub(super) const EPROTO: i32 = 71;
    /// Protocol not available.
    pub(super) const ENOPROTOOPT: i32 = 92;
    /// Operation not supported.
    pub(super) const EOPNOTSUPP: i32 = 95;
    /// The network is down.
    pub(super) const ENETDOWN: i32 = 100;
    /// The network is unreachable.
    pub(super) const ENETUNREACH: i32 = 101;
    /// The connection was aborted before it was accepted.
    pub(super) const ECONNABORTED: i32 = 103;
    /// The peer reset the connection. Not in accept(2), but included as a precaution.
    pub(super) const ECONNRESET: i32 = 104;
    /// The connection was refused. Not in accept(2), but included as a precaution.
    pub(super) const ECONNREFUSED: i32 = 111;
    /// The host is down.
    pub(super) const EHOSTDOWN: i32 = 112;
    /// The host is unreachable.
    pub(super) const EHOSTUNREACH: i32 = 113;

    pub(super) const PER_CONNECTION: &[i32] = &[
        EPERM,
        ENONET,
        EPROTO,
        ENOPROTOOPT,
        EOPNOTSUPP,
        ENETDOWN,
        ENETUNREACH,
        ECONNABORTED,
        ECONNRESET,
        ECONNREFUSED,
        EHOSTDOWN,
        EHOSTUNREACH,
    ];
}

/// macOS has no ENONET. The rest are the same errors as on Linux; only the numbers differ.
#[cfg(target_os = "macos")]
mod errno {
    /// Operation not permitted.
    pub(super) const EPERM: i32 = 1;
    /// Protocol not available.
    pub(super) const ENOPROTOOPT: i32 = 42;
    /// The network is down.
    pub(super) const ENETDOWN: i32 = 50;
    /// The network is unreachable.
    pub(super) const ENETUNREACH: i32 = 51;
    /// The connection was aborted before it was accepted.
    pub(super) const ECONNABORTED: i32 = 53;
    /// The peer reset the connection. Not in accept(2), but included as a precaution.
    pub(super) const ECONNRESET: i32 = 54;
    /// The connection was refused. Not in accept(2), but included as a precaution.
    pub(super) const ECONNREFUSED: i32 = 61;
    /// The host is down.
    pub(super) const EHOSTDOWN: i32 = 64;
    /// The host is unreachable.
    pub(super) const EHOSTUNREACH: i32 = 65;
    /// Protocol error.
    pub(super) const EPROTO: i32 = 100;
    /// Operation not supported.
    pub(super) const EOPNOTSUPP: i32 = 102;

    pub(super) const PER_CONNECTION: &[i32] = &[
        EPERM,
        ENOPROTOOPT,
        ENETDOWN,
        ENETUNREACH,
        ECONNABORTED,
        ECONNRESET,
        ECONNREFUSED,
        EHOSTDOWN,
        EHOSTUNREACH,
        EPROTO,
        EOPNOTSUPP,
    ];
}

/// Unlike Linux, accept on Windows does not return network errors pending on the connection being accepted.
/// Among the errors listed in Microsoft's accept documentation, the only one limited to one connection is
/// WSAECONNRESET ("An incoming connection was indicated, but was subsequently terminated by the remote peer
/// prior to accepting the call"). WSAECONNABORTED and WSAECONNREFUSED are not in that documentation, but are
/// included as a precaution for the same reason as on Unix. WSAENETDOWN ("The network subsystem has failed"),
/// WSAEMFILE, and WSAENOBUFS from the same documentation do not concern only one connection, so they are not
/// here; accepting pauses and then resumes. The tests check that the numbers match the values in `windows-sys`.
#[cfg(windows)]
mod errno {
    /// The connection was aborted before it was accepted. Not in the accept documentation, but included as a
    /// precaution.
    pub(super) const WSAECONNABORTED: i32 = 10053;
    /// The peer closed the connection before it was accepted.
    pub(super) const WSAECONNRESET: i32 = 10054;
    /// The connection was refused. Not in the accept documentation, but included as a precaution.
    pub(super) const WSAECONNREFUSED: i32 = 10061;

    pub(super) const PER_CONNECTION: &[i32] = &[WSAECONNABORTED, WSAECONNRESET, WSAECONNREFUSED];
}

/// The numbers were not verified on other Unixes. Every error is treated as "pause, then accept again", so
/// accepting does not stop.
#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
mod errno {
    pub(super) const PER_CONNECTION: &[i32] = &[];
}

/// Whether an error from accept is limited to the one connection being accepted. If so, only that connection is
/// skipped and the next connection is accepted right away. Otherwise (running out of file descriptors or memory,
/// and the like), accepting pauses and then resumes.
///
/// The same list judges the pending error (`SO_ERROR`) of a connection whose `TCP_NODELAY` failed right after
/// the accept (`Socks::adopt`): accept(2) documents these as network errors pending on the new socket, which is
/// what that value is.
pub(crate) fn is_per_connection(error: &io::Error) -> bool {
    error
        .raw_os_error()
        .is_some_and(|code| errno::PER_CONNECTION.contains(&code))
}

/// The result of one accept ([`Listener::accept_one`]).
pub(crate) enum Accept {
    /// A connection this thread takes.
    Local(TcpStream),
    /// A connection to hand to thread number `thread`.
    Remote { thread: usize, stream: TcpStream },
    /// No more connections to accept (WouldBlock).
    Drained,
    /// Interrupted by a signal, or an error limited to one connection occurred and that connection was skipped.
    /// Accepting again right away is fine.
    Skipped,
    /// An error not limited to one connection (running out of file descriptors and the like). Accepting again
    /// right away may give the same result.
    Failed(io::Error),
}

pub(crate) struct Listener {
    // The listening socket's number: its place among the Builder::listen and Builder::listen_with calls, or
    // the number Handle::listen gave it.
    index: usize,
    balance: Balance,
    inner: TcpListener,
}

impl Listener {
    /// Binds to the address and starts listening with `backlog` as the argument of `listen`, placing its
    /// connections by `balance`. The socket is non-blocking.
    ///
    /// The socket is made here and not with mio's `TcpListener::bind`, which fixes the backlog at 128 (the value
    /// the standard library uses for TCP). Apart from the backlog it is set up the way mio does it: close-on-exec
    /// (not inherited on Windows), and `SO_REUSEADDR` on every OS but Windows, so that the address can be bound
    /// again right after a restart. On Windows `SO_REUSEADDR` would let another process bind the same address
    /// while this one listens on it, so it stays off there. This is the one place that makes listening sockets;
    /// an option that must be set before `bind` (`SO_REUSEPORT`, for example) belongs here.
    pub(crate) fn bind(
        index: usize,
        addr: SocketAddr,
        balance: Balance,
        backlog: i32,
    ) -> io::Result<Listener> {
        let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
        #[cfg(not(windows))]
        socket.set_reuse_address(true)?;
        socket.bind(&addr.into())?;
        socket.listen(backlog)?;
        socket.set_nonblocking(true)?;
        Ok(Listener {
            index,
            balance,
            inner: TcpListener::from_std(socket.into()),
        })
    }

    pub(crate) fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }

    /// The listening socket's number: its place among the [`Builder::listen`](crate::Builder::listen) and
    /// [`Builder::listen_with`](crate::Builder::listen_with) calls, or the number
    /// [`Handle::listen`](crate::Handle::listen) gave it.
    pub(crate) fn index(&self) -> usize {
        self.index
    }

    /// Registers the listening socket for reads with this token.
    pub(crate) fn register_token(&mut self, registry: &Registry, token: Token) -> io::Result<()> {
        registry.register(&mut self.inner, token, Interest::READABLE)
    }

    /// Deregisters the listening socket. A failure is ignored: dropping the listener closes the socket, and
    /// closing it removes the registration too.
    pub(crate) fn deregister(&mut self, registry: &Registry) {
        let _ = registry.deregister(&mut self.inner);
    }

    /// Accepts one connection and picks the thread to take it by the listening socket's balance.
    /// `RoundRobin` picks in turn by the sequence number of the connections placed in turn (`assign`).
    /// `FewestSources` scans from the thread of that sequence number and picks the thread with the smallest
    /// count (`fewest`). `Handler` picks the thread `place` returns for the peer address, or in turn if it
    /// returns `None`. If the picked thread is `thread` (this thread), it is [`Accept::Local`]; otherwise
    /// [`Accept::Remote`].
    ///
    /// When socket counts are tracked (`count_sources`, always so for a `FewestSources` socket), the
    /// connection is added to the picked thread's count here, whatever the balance. The caller must pass it on
    /// to [`Context::adopt`](crate::Context::adopt) or [`hand_over`], which subtract it again if it does not
    /// reach that thread's socket table.
    ///
    /// Handing over the connection, calling the handler, the retry timer, and the next turn are up to the caller.
    ///
    /// # Panics
    ///
    /// Panics if `place` returns a thread number that is not less than the thread count.
    pub(crate) fn accept_one<M>(
        &self,
        handle: &Handle<M>,
        thread: usize,
        count_sources: bool,
        place: impl FnOnce(SocketAddr) -> Option<usize>,
    ) -> Accept {
        match self.inner.accept() {
            Ok((stream, peer)) => {
                let chosen = match self.balance {
                    Balance::RoundRobin => assign(handle.next_accepted(), handle.threads()),
                    Balance::FewestSources => {
                        let start = assign(handle.next_accepted(), handle.threads());
                        // A value another thread changes while this one reads is accepted as is (the value is
                        // approximate).
                        let sources = handle.sources();
                        fewest(sources.len(), start, |thread| {
                            sources[thread].load(Ordering::Relaxed)
                        })
                    }
                    Balance::Handler => match place(peer) {
                        Some(chosen) => {
                            let threads = handle.threads();
                            assert!(
                                chosen < threads,
                                "Handler::place returned thread {chosen}, but the runtime has {threads} threads"
                            );
                            chosen
                        }
                        None => assign(handle.next_accepted(), handle.threads()),
                    },
                };
                // Counted right after it is chosen, so every choice that starts after this line sees it. A choice
                // another thread makes between this choice and this line does not (the value is approximate).
                if count_sources {
                    handle.add_source(chosen);
                }
                if chosen == thread {
                    Accept::Local(stream)
                } else {
                    Accept::Remote {
                        thread: chosen,
                        stream,
                    }
                }
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => Accept::Drained,
            // A call interrupted by a signal is retried, and an error limited to one connection skips only that
            // connection.
            Err(error) if error.kind() == ErrorKind::Interrupted => Accept::Skipped,
            Err(error) if is_per_connection(&error) => Accept::Skipped,
            // macOS returns no peer address for an IPv6 connection the peer reset before it was accepted. `mio`
            // reports that as `InvalidInput` without an OS error, after closing the connection, so only that
            // connection is affected. An error of the listening socket itself always carries an OS error.
            #[cfg(target_os = "macos")]
            Err(error)
                if error.raw_os_error().is_none() && error.kind() == ErrorKind::InvalidInput =>
            {
                Accept::Skipped
            }
            Err(error) => Accept::Failed(error),
        }
    }
}

/// Puts an accepted connection into the message queue of thread number `thread`. When socket counts are tracked,
/// [`Listener::accept_one`] already added it to that thread's count, so a connection the receiving thread has
/// not taken out yet still counts when the next connection's thread is picked. If the target thread has already
/// ended (the runtime is stopping), the connection comes back, is closed here, and is subtracted from the count
/// again.
pub(crate) fn hand_over<M>(
    handle: &Handle<M>,
    count_sources: bool,
    thread: usize,
    listener: usize,
    stream: TcpStream,
) {
    let posted = handle.post(thread, Mail::Accepted { listener, stream });
    if posted.is_err() && count_sources {
        handle.remove_source(thread);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Picks by the values in the slice.
    fn pick(counts: &[usize], start: usize) -> usize {
        fewest(counts.len(), start, |thread| counts[thread])
    }

    #[test]
    fn fewest_picks_the_smallest_count() {
        assert_eq!(pick(&[3, 1, 2], 0), 1);
        // Regardless of the starting point, if only one has the smallest value, it is that thread.
        assert_eq!(pick(&[3, 1, 2], 2), 1);
        assert_eq!(pick(&[5, 4, 0, 4], 3), 2);
    }

    #[test]
    fn fewest_breaks_ties_from_the_start() {
        let counts = [2, 1, 3, 1];
        assert_eq!(pick(&counts, 0), 1);
        assert_eq!(pick(&counts, 1), 1);
        assert_eq!(pick(&counts, 2), 3);
        assert_eq!(pick(&counts, 3), 3);
        // If all are equal, the starting point is picked as is, so shifting the starting point by one picks in
        // turn.
        for start in 0..3 {
            assert_eq!(pick(&[4, 4, 4], start), start);
        }
    }

    #[test]
    fn fewest_with_one_thread_is_that_thread() {
        assert_eq!(pick(&[0], 0), 0);
        assert_eq!(pick(&[7], 0), 0);
    }

    // The hand-written numbers must match this platform's values.
    #[test]
    #[cfg(target_os = "linux")]
    fn errno_numbers_match_the_platform() {
        assert_eq!(errno::EPERM, libc::EPERM);
        assert_eq!(errno::ENONET, libc::ENONET);
        assert_eq!(errno::EPROTO, libc::EPROTO);
        assert_eq!(errno::ENOPROTOOPT, libc::ENOPROTOOPT);
        assert_eq!(errno::EOPNOTSUPP, libc::EOPNOTSUPP);
        assert_eq!(errno::ENETDOWN, libc::ENETDOWN);
        assert_eq!(errno::ENETUNREACH, libc::ENETUNREACH);
        assert_eq!(errno::ECONNABORTED, libc::ECONNABORTED);
        assert_eq!(errno::ECONNRESET, libc::ECONNRESET);
        assert_eq!(errno::ECONNREFUSED, libc::ECONNREFUSED);
        assert_eq!(errno::EHOSTDOWN, libc::EHOSTDOWN);
        assert_eq!(errno::EHOSTUNREACH, libc::EHOSTUNREACH);
        assert_eq!(errno::PER_CONNECTION.len(), 12);
    }

    #[test]
    #[cfg(target_os = "macos")]
    fn errno_numbers_match_the_platform() {
        assert_eq!(errno::EPERM, libc::EPERM);
        assert_eq!(errno::ENOPROTOOPT, libc::ENOPROTOOPT);
        assert_eq!(errno::ENETDOWN, libc::ENETDOWN);
        assert_eq!(errno::ENETUNREACH, libc::ENETUNREACH);
        assert_eq!(errno::ECONNABORTED, libc::ECONNABORTED);
        assert_eq!(errno::ECONNRESET, libc::ECONNRESET);
        assert_eq!(errno::ECONNREFUSED, libc::ECONNREFUSED);
        assert_eq!(errno::EHOSTDOWN, libc::EHOSTDOWN);
        assert_eq!(errno::EHOSTUNREACH, libc::EHOSTUNREACH);
        assert_eq!(errno::EPROTO, libc::EPROTO);
        assert_eq!(errno::EOPNOTSUPP, libc::EOPNOTSUPP);
        assert_eq!(errno::PER_CONNECTION.len(), 11);
    }

    #[test]
    #[cfg(windows)]
    fn errno_numbers_match_the_platform() {
        use windows_sys::Win32::Networking::WinSock;

        assert_eq!(errno::WSAECONNABORTED, WinSock::WSAECONNABORTED);
        assert_eq!(errno::WSAECONNRESET, WinSock::WSAECONNRESET);
        assert_eq!(errno::WSAECONNREFUSED, WinSock::WSAECONNREFUSED);
        assert_eq!(errno::PER_CONNECTION.len(), 3);
    }

    #[test]
    #[cfg(unix)]
    fn errors_of_one_connection_do_not_pause_accepting() {
        // A connection the peer closed before it was accepted, a connection a firewall blocked, and the network
        // errors of that connection that Linux returns from accept.
        for code in [
            libc::ECONNABORTED,
            libc::ECONNRESET,
            libc::ECONNREFUSED,
            libc::EPERM,
            libc::ENETDOWN,
            libc::EPROTO,
            libc::ENOPROTOOPT,
            libc::EHOSTDOWN,
            libc::EHOSTUNREACH,
            libc::EOPNOTSUPP,
            libc::ENETUNREACH,
            #[cfg(target_os = "linux")]
            libc::ENONET,
        ] {
            let error = io::Error::from_raw_os_error(code);
            assert!(is_per_connection(&error), "{error}");
        }
    }

    #[test]
    #[cfg(windows)]
    fn errors_of_one_connection_do_not_pause_accepting() {
        use windows_sys::Win32::Networking::WinSock;

        // A connection the peer closed before it was accepted.
        for code in [
            WinSock::WSAECONNRESET,
            WinSock::WSAECONNABORTED,
            WinSock::WSAECONNREFUSED,
        ] {
            let error = io::Error::from_raw_os_error(code);
            assert!(is_per_connection(&error), "{error}");
        }
    }

    #[test]
    #[cfg(unix)]
    fn resource_errors_pause_accepting() {
        // Running out of file descriptors, buffers, or memory gives the same error when accepting again right
        // away.
        for code in [libc::EMFILE, libc::ENFILE, libc::ENOBUFS, libc::ENOMEM] {
            let error = io::Error::from_raw_os_error(code);
            assert!(!is_per_connection(&error), "{error}");
        }
        // Other errors, and errors without an errno, also pause and then accept again. EACCES looks like the same
        // kind as EPERM (PermissionDenied), but it does not concern only one connection.
        for error in [
            io::Error::from_raw_os_error(libc::EACCES),
            io::Error::from_raw_os_error(libc::EINVAL),
            io::Error::from(ErrorKind::PermissionDenied),
            io::Error::from(ErrorKind::ConnectionAborted),
        ] {
            assert!(!is_per_connection(&error), "{error}");
        }
    }

    #[test]
    #[cfg(windows)]
    fn resource_errors_pause_accepting() {
        use windows_sys::Win32::Networking::WinSock;

        // Running out of socket handles or buffers, and the whole network being down, give the same error when
        // accepting again right away.
        for code in [
            WinSock::WSAEMFILE,
            WinSock::WSAENOBUFS,
            WinSock::WSAENETDOWN,
        ] {
            let error = io::Error::from_raw_os_error(code);
            assert!(!is_per_connection(&error), "{error}");
        }
        // Other errors, and errors without an OS error number, also pause and then accept again.
        for error in [
            io::Error::from_raw_os_error(WinSock::WSAEACCES),
            io::Error::from_raw_os_error(WinSock::WSAEINVAL),
            io::Error::from(ErrorKind::ConnectionReset),
            io::Error::from(ErrorKind::ConnectionAborted),
        ] {
            assert!(!is_per_connection(&error), "{error}");
        }
    }
}
