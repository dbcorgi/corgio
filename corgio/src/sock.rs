//! [`Sock`], the number of a socket the runtime owns, user tokens, and the errors carried in completions.

use crate::slab::Key;
use std::fmt;
use std::io;
use std::num::NonZeroU64;
#[cfg(unix)]
use std::os::fd::{AsFd, BorrowedFd};
#[cfg(windows)]
use std::os::windows::io::{AsSocket, BorrowedSocket};

/// The largest user token value (48 bits). A request method panics if given a larger token.
pub const MAX_TOKEN: u64 = (1 << 48) - 1;

/// The most buffers one [`Context::send_vectored`](crate::Context::send_vectored) takes: the most buffers one
/// read can deliver (the largest `read_size` divided by the smallest `buffer_size`).
pub const MAX_SEND_BUFS: usize = crate::poll::socks::MAX_READ_BUFS;

/// Failure to attach a connection. Match on ownership, not the OS error number.
/// Dropping a rejection closes the returned connection.
#[derive(Debug)]
pub enum AttachError<T = std::net::TcpStream> {
    /// No registration remains on this thread. The caller owns the connection again.
    Rejected {
        /// Why the runtime rejected the connection.
        error: io::Error,
        /// The connection to return or retry.
        stream: T,
    },
    /// The runtime could not rule out a partial registration and closed the connection.
    Closed(io::Error),
}

impl<T> AttachError<T> {
    /// The reason the connection could not be attached.
    pub fn error(&self) -> &io::Error {
        match self {
            Self::Rejected { error, .. } | Self::Closed(error) => error,
        }
    }
}

impl<T> fmt::Display for AttachError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error().fmt(f)
    }
}

impl<T: fmt::Debug> std::error::Error for AttachError<T> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.error())
    }
}

/// Failure to detach a TCP socket from its owning thread.
#[derive(Debug)]
pub enum DetachError {
    /// The same number is still live on this thread. Pending requests stay armed.
    Retained(io::Error),
    /// The number was dead already, or restoring the registration failed and the socket was closed.
    Closed(io::Error),
}

impl DetachError {
    /// The reason the socket could not be detached.
    pub fn error(&self) -> &io::Error {
        match self {
            Self::Retained(error) | Self::Closed(error) => error,
        }
    }
}

impl fmt::Display for DetachError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error().fmt(f)
    }
}

impl std::error::Error for DetachError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.error())
    }
}

/// A number that refers to one TCP socket the runtime owns.
///
/// [`Handler::accepted`](crate::Handler::accepted), [`Context::connect`](crate::Context::connect), and
/// [`Context::attach`](crate::Context::attach) give it out. A number has meaning only on the thread that made it.
/// When the socket leaves its slot through [`Context::close`](crate::Context::close) or
/// [`Context::detach`](crate::Context::detach), the number dies, and a request made with a dead number ends with
/// [`NotFound`](io::ErrorKind::NotFound).
///
/// `Option<Sock>` is the same size as `Sock`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Sock(NonZeroU64);

impl Sock {
    /// A number that is dead from the start. Its slot number part is `u32::MAX`, so it matches no slot
    /// (`slab::Slab::insert`).
    pub(crate) const DEAD: Sock = Sock(NonZeroU64::MAX);

    // A slab number is never 0: generations start at 1.
    pub(crate) fn from_key(key: Key) -> Sock {
        Sock(NonZeroU64::new(key.as_usize() as u64).expect("a slab number is not 0"))
    }

    pub(crate) fn key(self) -> Key {
        Key::from_usize(self.0.get() as usize)
    }

    pub(crate) fn token(self) -> mio::Token {
        mio::Token(self.0.get() as usize)
    }

    // Only tokens of sockets come here (`Sock::token`), and those are not 0.
    pub(crate) fn from_token(token: mio::Token) -> Sock {
        Sock(NonZeroU64::new(token.0 as u64).expect("a socket token is not 0"))
    }
}

/// Checks that the token is within [`MAX_TOKEN`].
pub(crate) fn check_token(token: u64) {
    assert!(token <= MAX_TOKEN, "token {token} does not fit in 48 bits");
}

/// The OS socket of a live [`Sock`], lent for setting socket options. Returned by
/// [`Context::socket`](crate::Context::socket).
///
/// It implements `AsFd` on Unix and `AsSocket` on Windows, so `socket2::SockRef::from(&socket)` and the
/// standard library's borrowed handles work with it. Use it for socket options only: reading, writing, closing,
/// or changing the blocking mode through it breaks the runtime's handling of the socket.
#[derive(Debug)]
pub struct SocketRef<'a> {
    stream: &'a mio::net::TcpStream,
}

impl<'a> SocketRef<'a> {
    pub(crate) fn new(stream: &'a mio::net::TcpStream) -> SocketRef<'a> {
        SocketRef { stream }
    }
}

#[cfg(unix)]
impl AsFd for SocketRef<'_> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.stream.as_fd()
    }
}

#[cfg(windows)]
impl AsSocket for SocketRef<'_> {
    fn as_socket(&self) -> BorrowedSocket<'_> {
        self.stream.as_socket()
    }
}

/// The error of a cancelled request.
pub(crate) fn canceled() -> io::Error {
    errno::error(errno::CANCELED, "operation canceled")
}

/// The error of TLS work that found no free buffer.
#[cfg(any(feature = "rustls", feature = "openssl", test))]
pub(crate) fn no_buffers() -> io::Error {
    errno::error(errno::NO_BUFFERS, "no free buffer")
}

/// Whether the error is the OS's lack of buffer memory (`ENOBUFS`, `WSAENOBUFS` on Windows).
pub(crate) fn is_no_buffers(error: &io::Error) -> bool {
    matches!(errno::NO_BUFFERS, Some(code) if error.raw_os_error() == Some(code))
}

/// The error of a request made with a dead [`Sock`].
pub(crate) fn not_found() -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, "socket is closed or detached")
}

/// The error of a send of a buffer whose empty space is still borrowed (`Buffers::spare`).
pub(crate) fn buffer_borrowed() -> io::Error {
    io::Error::new(
        io::ErrorKind::ResourceBusy,
        "a buffer of the send is borrowed (Buffers::spare)",
    )
}

/// OS error numbers carried in completions. The numbers differ by OS, so they are written per target OS, and
/// tests check that they match the platform's values.
mod errno {
    use std::io;

    #[cfg(target_os = "linux")]
    pub(super) const CANCELED: Option<i32> = Some(125);
    #[cfg(target_os = "linux")]
    pub(super) const NO_BUFFERS: Option<i32> = Some(105);

    #[cfg(target_os = "macos")]
    pub(super) const CANCELED: Option<i32> = Some(89);
    #[cfg(target_os = "macos")]
    pub(super) const NO_BUFFERS: Option<i32> = Some(55);

    /// ERROR_OPERATION_ABORTED: the value IOCP returns for cancelled I/O.
    #[cfg(windows)]
    pub(super) const CANCELED: Option<i32> = Some(995);
    /// WSAENOBUFS.
    #[cfg(windows)]
    pub(super) const NO_BUFFERS: Option<i32> = Some(10055);

    /// The numbers were not checked on other Unixes. An error without a number is carried.
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    pub(super) const CANCELED: Option<i32> = None;
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    pub(super) const NO_BUFFERS: Option<i32> = None;

    pub(super) fn error(code: Option<i32>, message: &'static str) -> io::Error {
        match code {
            Some(code) => io::Error::from_raw_os_error(code),
            None => io::Error::other(message),
        }
    }

    #[cfg(test)]
    mod tests {
        #[test]
        #[cfg(unix)]
        fn numbers_match_the_platform() {
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            {
                assert_eq!(super::CANCELED, Some(libc::ECANCELED));
                assert_eq!(super::NO_BUFFERS, Some(libc::ENOBUFS));
            }
        }

        #[test]
        #[cfg(windows)]
        fn numbers_match_the_platform() {
            use windows_sys::Win32::Foundation::ERROR_OPERATION_ABORTED;

            assert_eq!(super::CANCELED, Some(ERROR_OPERATION_ABORTED as i32));
            assert_eq!(
                super::NO_BUFFERS,
                Some(windows_sys::Win32::Networking::WinSock::WSAENOBUFS)
            );
        }

        // The check matches the OS's own error for lack of buffer memory and no other.
        #[test]
        #[cfg(any(target_os = "linux", target_os = "macos", windows))]
        fn is_no_buffers_matches_only_the_platform_error() {
            use crate::sock::is_no_buffers;
            use std::io;

            #[cfg(unix)]
            let (no_buffers, others) = (libc::ENOBUFS, [libc::EAGAIN, libc::EPIPE]);
            #[cfg(windows)]
            let (no_buffers, others) = {
                use windows_sys::Win32::Networking::WinSock::{
                    WSAECONNRESET, WSAENOBUFS, WSAEWOULDBLOCK,
                };
                (WSAENOBUFS, [WSAEWOULDBLOCK, WSAECONNRESET])
            };
            assert!(is_no_buffers(&io::Error::from_raw_os_error(no_buffers)));
            for code in others {
                assert!(!is_no_buffers(&io::Error::from_raw_os_error(code)));
            }
            assert!(!is_no_buffers(&io::Error::other("no number")));
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{Buf, Sock, TimerId};
    use std::mem::size_of;

    // Defect caught: a number or a buffer that loses its spare value, so that every `Option` of it in a
    // handler's per-connection state grows.
    #[test]
    fn an_option_of_a_number_or_a_buffer_takes_no_more_space() {
        assert_eq!(size_of::<Option<Sock>>(), size_of::<Sock>());
        assert_eq!(size_of::<Option<TimerId>>(), size_of::<TimerId>());
        assert_eq!(size_of::<Option<Buf>>(), size_of::<Buf>());
    }
}
