//! The error when a stream could not be started, [`StartError`], and the error when a stream could not be
//! detached, [`DetachError`].

use crate::sock::Sock;
use crate::tls::TlsStream;
use std::error::Error;
use std::fmt;
use std::io;

/// The error the `TlsStream` constructors (`server`, `client`, `openssl_server`, `openssl_client`) return when
/// they could not start the stream. It holds the cause together with the [`Sock`] they were given.
///
/// The constructors take the socket number by value, so if they did not return it on failure, the handler would
/// lose the way to close that socket. It has the same shape as the standard library's
/// [`std::io::IntoInnerError`].
///
/// The handler takes the number out with [`into_sock`](StartError::into_sock) or
/// [`into_parts`](StartError::into_parts) and closes it with [`Context::close`](crate::Context::close). The
/// constructors put no requests on the socket, so no requests are pending.
#[derive(Debug)]
pub struct StartError {
    error: io::Error,
    sock: Sock,
}

impl StartError {
    pub(crate) fn new(error: io::Error, sock: Sock) -> StartError {
        StartError { error, sock }
    }

    /// Why the stream could not be started.
    ///
    /// - [`InvalidInput`](io::ErrorKind::InvalidInput): The rustls configuration accepts 0-RTT data
    ///   (`ServerConfig::max_early_data_size` is not 0).
    /// - [`InvalidData`](io::ErrorKind::InvalidData): If the engine could not create a session from the
    ///   configuration or could not read `prefix` as TLS, it wraps the engine's error (`rustls::Error`, or
    ///   `openssl::ssl::Error` / `openssl::error::ErrorStack`); if the session did not take `prefix` to the end,
    ///   it wraps a message stating the reason.
    pub fn error(&self) -> &io::Error {
        &self.error
    }

    /// The socket number that was given. The constructors put no requests on the socket, so it is as it was when
    /// given.
    pub fn into_sock(self) -> Sock {
        self.sock
    }

    /// Splits into the cause and the socket number.
    pub fn into_parts(self) -> (io::Error, Sock) {
        (self.error, self.sock)
    }
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}

impl Error for StartError {}

/// Keeps only the cause. The [`Sock`] is dropped, but the socket is not closed and stays in that thread's table.
/// So before propagating with `?`, take the number out and close it with
/// [`Context::close`](crate::Context::close).
impl From<StartError> for io::Error {
    fn from(error: StartError) -> io::Error {
        error.error
    }
}

/// The error [`TlsStream::detach`] returns.
#[derive(Debug)]
pub enum DetachError {
    /// Nothing was changed; the stream, given back in a box, goes on as before. It is not idle, or it has ended
    /// (see [`TlsStream::detach`] for which refusals are temporary).
    Busy(Box<TlsStream>),
    /// [`Context::detach`](crate::Context::detach) failed with this error: the number was already dead
    /// ([`NotFound`](io::ErrorKind::NotFound)), or the socket could not be deregistered and was closed. Either way
    /// the number is dead.
    Closed(io::Error),
}

impl fmt::Display for DetachError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DetachError::Busy(_) => f.write_str("the TLS stream is not idle or has ended"),
            DetachError::Closed(error) => error.fmt(f),
        }
    }
}

impl Error for DetachError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            DetachError::Busy(_) => None,
            DetachError::Closed(error) => Some(error),
        }
    }
}
