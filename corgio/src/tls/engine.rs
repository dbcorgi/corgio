//! The TLS engines a [`TlsStream`](super::TlsStream) drives, and the public views of an engine's session,
//! [`SessionRef`] and [`Session`].
//!
//! The stream does everything that talks to the runtime (receives, held ciphertext, sends, completions,
//! progress). An engine only takes ciphertext in, yields plaintext, takes plaintext in, and yields ciphertext,
//! all in memory. [`Engine`] puts the two engines behind one set of calls with the same meaning.

use std::io;

#[cfg(feature = "openssl")]
use crate::tls::openssl::ssl::SslRef;
#[cfg(feature = "openssl")]
use crate::tls::openssl_engine::OpensslSession;
#[cfg(feature = "rustls")]
use crate::tls::rustls::{self, Connection};
#[cfg(feature = "rustls")]
use std::io::{ErrorKind, Read, Write};

/// The session of a stream, borrowed. Returned by [`TlsStream::connection`](super::TlsStream::connection). Read
/// the results of the handshake (protocol version, cipher suite, ALPN, peer certificates, and so on) here.
///
/// There is one variant for each enabled engine. More variants appear when more engine features are enabled, so
/// a `match` needs a wildcard arm; `rustls` and `openssl` avoid
/// the `match`.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum SessionRef<'a> {
    /// A stream made by [`server`](super::TlsStream::server) or [`client`](super::TlsStream::client).
    #[cfg(feature = "rustls")]
    Rustls(&'a rustls::Connection),
    /// A stream made by [`openssl_server`](super::TlsStream::openssl_server) or
    /// [`openssl_client`](super::TlsStream::openssl_client).
    #[cfg(feature = "openssl")]
    Openssl(&'a SslRef),
}

impl<'a> SessionRef<'a> {
    /// The rustls session, if the stream runs on rustls.
    #[cfg(feature = "rustls")]
    pub fn rustls(self) -> Option<&'a rustls::Connection> {
        match self {
            SessionRef::Rustls(session) => Some(session),
            #[allow(unreachable_patterns)]
            _ => None,
        }
    }

    /// The OpenSSL session, if the stream runs on OpenSSL.
    #[cfg(feature = "openssl")]
    pub fn openssl(self) -> Option<&'a SslRef> {
        match self {
            SessionRef::Openssl(ssl) => Some(ssl),
            #[allow(unreachable_patterns)]
            _ => None,
        }
    }
}

/// The session of a stream, taken out by [`TlsStream::into_parts`](super::TlsStream::into_parts). Plaintext the
/// handler did not read and ciphertext not yet sent stay in it.
///
/// Like [`SessionRef`], it has one variant for each enabled engine, and a `match` needs a wildcard arm.
// The rustls session is much larger than the OpenSSL one. It stays inline, as in `Engine`.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
#[non_exhaustive]
pub enum Session {
    /// The rustls session.
    #[cfg(feature = "rustls")]
    Rustls(rustls::Connection),
    /// The OpenSSL session.
    #[cfg(feature = "openssl")]
    Openssl(OpensslSession),
}

impl Session {
    /// The rustls session, if the stream ran on rustls.
    #[cfg(feature = "rustls")]
    pub fn into_rustls(self) -> Option<rustls::Connection> {
        match self {
            Session::Rustls(session) => Some(session),
            #[allow(unreachable_patterns)]
            _ => None,
        }
    }

    /// The OpenSSL session, if the stream ran on OpenSSL.
    #[cfg(feature = "openssl")]
    pub fn into_openssl(self) -> Option<OpensslSession> {
        match self {
            Session::Openssl(session) => Some(session),
            #[allow(unreachable_patterns)]
            _ => None,
        }
    }
}

/// What an engine did with received ciphertext offered to it.
pub(super) enum Take {
    /// It took this many bytes (more than 0) and processed nothing yet.
    Took(usize),
    /// Its plaintext queue is full. It takes more after the plaintext is read.
    Full,
    /// It received the peer's `close_notify` and takes nothing more.
    Closed,
}

/// The state after processing: the plaintext bytes the engine holds, and whether the peer's `close_notify` came.
pub(super) struct State {
    pub(super) plaintext: usize,
    pub(super) peer_closed: bool,
}

/// One TLS session in memory.
///
/// The rustls session (over 1 KiB) is much larger than the OpenSSL one (a pointer and buffers). It stays inline,
/// as before there was a second engine: boxing it would add an allocation per stream and an indirection to every
/// call on the rustls path. An OpenSSL stream carries the unused space instead.
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub(super) enum Engine {
    #[cfg(feature = "rustls")]
    Rustls(Connection),
    #[cfg(feature = "openssl")]
    Openssl(OpensslSession),
}

impl Engine {
    /// Offers received ciphertext. Call [`process`](Engine::process) after each `Took`.
    pub(super) fn take(&mut self, bytes: &[u8]) -> io::Result<Take> {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => {
                let mut rest = bytes;
                match session.read_tls(&mut rest) {
                    Ok(0) => Ok(Take::Closed),
                    Ok(n) => Ok(Take::Took(n)),
                    // Reading from a slice does not fail, so Other only means rustls's plaintext queue is full.
                    Err(error) if error.kind() == ErrorKind::Other => Ok(Take::Full),
                    // A message larger than the session can buffer.
                    Err(error) => Err(error),
                }
            }
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => Ok(session.take(bytes)),
        }
    }

    /// Processes the ciphertext taken in: advances the handshake and decrypts. Replies (handshake messages,
    /// alerts) become ciphertext to send. A TLS error comes wrapped in `InvalidData`.
    pub(super) fn process(&mut self) -> io::Result<State> {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => {
                let state = session.process_new_packets().map_err(tls_error)?;
                Ok(State {
                    plaintext: state.plaintext_bytes_to_read(),
                    peer_closed: state.peer_has_closed(),
                })
            }
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => session.process(),
        }
    }

    /// Records that the TCP stream ended. A later [`read`](Engine::read) reports the end after the plaintext.
    pub(super) fn end_of_stream(&mut self) {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => {
                // An empty slice records the end of the TCP stream in the session.
                let _ = session.read_tls(&mut io::empty());
            }
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => session.end_of_stream(),
        }
    }

    pub(super) fn is_handshaking(&self) -> bool {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => session.is_handshaking(),
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => session.is_handshaking(),
        }
    }

    /// Reads plaintext: `Ok(0)` after the peer's `close_notify`, `WouldBlock` when there is none, and
    /// `UnexpectedEof` when the TCP stream ended without `close_notify`.
    pub(super) fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => session.reader().read(buf),
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => session.read(buf),
        }
    }

    /// Takes plaintext to send. `Ok(0)` when the ciphertext to send is at the buffer limit.
    pub(super) fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => session.writer().write(buf),
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => session.write(buf),
        }
    }

    /// Whether there is ciphertext to send.
    pub(super) fn wants_write(&self) -> bool {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => session.wants_write(),
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => session.wants_write(),
        }
    }

    /// Whether plaintext or `close_notify` the engine took waits to become ciphertext. Only OpenSSL holds them, while
    /// a renegotiation the peer started is not done; rustls encrypts everything it takes at once.
    pub(super) fn holds_unsent(&self) -> bool {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(_) => false,
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => session.holds_unsent(),
        }
    }

    /// Moves ciphertext to send into `into`. Returns how many bytes it moved.
    pub(super) fn write_tls(&mut self, into: &mut [u8]) -> usize {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => {
                let mut into = into;
                session
                    .write_tls(&mut into)
                    .expect("writing into a buffer does not fail")
            }
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => session.write_tls(into),
        }
    }

    /// Queues `close_notify`.
    pub(super) fn send_close_notify(&mut self) -> io::Result<()> {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => {
                session.send_close_notify();
                Ok(())
            }
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => session.send_close_notify(),
        }
    }

    /// Whether the engine wants more ciphertext: its plaintext is empty, the peer's `close_notify` has not come,
    /// and during the handshake, there is no ciphertext to send.
    pub(super) fn wants_read(&self) -> bool {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => session.wants_read(),
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => session.wants_read(),
        }
    }

    pub(super) fn set_buffer_limit(&mut self, limit: usize) {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => session.set_buffer_limit(Some(limit)),
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => session.set_buffer_limit(limit),
        }
    }

    pub(super) fn session(&self) -> SessionRef<'_> {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => SessionRef::Rustls(session),
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => SessionRef::Openssl(session.ssl()),
        }
    }

    pub(super) fn into_session(self) -> Session {
        match self {
            #[cfg(feature = "rustls")]
            Engine::Rustls(session) => Session::Rustls(session),
            #[cfg(feature = "openssl")]
            Engine::Openssl(session) => Session::Openssl(session),
        }
    }

    pub(super) fn from_session(session: Session) -> Engine {
        match session {
            #[cfg(feature = "rustls")]
            Session::Rustls(session) => Engine::Rustls(session),
            #[cfg(feature = "openssl")]
            Session::Openssl(session) => Engine::Openssl(session),
        }
    }
}

// Wraps a TLS error in an io::Error. Uses the same kind as rustls's `complete_io` (InvalidData).
#[cfg(feature = "rustls")]
pub(super) fn tls_error(error: rustls::Error) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, error)
}

// A session goes to another thread in a message (`TlsStream::from_parts`). These fail to compile if a session of
// either engine stops being `Send`.
#[cfg(test)]
mod tests {
    const fn send<T: Send>() {}

    const _: () = send::<super::Session>();
    #[cfg(feature = "rustls")]
    const _: () = send::<super::rustls::Connection>();
    #[cfg(feature = "openssl")]
    const _: () = send::<super::OpensslSession>();
}
