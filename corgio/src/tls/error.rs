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
    /// The stream is not idle: a send or a write shutdown of it is in flight, it holds ciphertext the session had
    /// no room for, or a completion of its receive waits for delivery. Nothing was changed; the stream, given back
    /// in a box, goes on as before, and a later call can succeed ([`TlsStream::detach`] says when).
    Busy(Box<TlsStream>),
    /// The stream saw the end of receiving (EOF, a receive error, bytes after the peer's `close_notify`, a TLS
    /// error), or a send of it failed. Nothing was changed and the stream is given back in a box, but calling
    /// again will not succeed: [`read`](TlsStream::read) (or [`write`](TlsStream::write) /
    /// [`flush`](TlsStream::flush) for a send error) reports what happened, and the handler closes the socket.
    Ended(Box<TlsStream>),
    /// The socket remains registered on this thread. Any receive disarmed for the move is armed again.
    Retained {
        /// Why the socket could not be detached.
        error: io::Error,
        /// The stream to continue driving with its original token.
        stream: Box<TlsStream>,
    },
    /// The number was dead already or restoring the registration failed and the socket was closed.
    Closed(io::Error),
}

impl fmt::Display for DetachError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DetachError::Busy(_) => f.write_str("the TLS stream is not idle"),
            DetachError::Ended(_) => f.write_str("the TLS stream has ended"),
            DetachError::Retained { error, .. } | DetachError::Closed(error) => error.fmt(f),
        }
    }
}

impl Error for DetachError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            DetachError::Busy(_) | DetachError::Ended(_) => None,
            DetachError::Retained { error, .. } | DetachError::Closed(error) => Some(error),
        }
    }
}
