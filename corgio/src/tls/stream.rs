//! The TLS stream on runtime buffers, [`TlsStream`], and the progress reported to the handler, [`Progress`].

use crate::engine::{BufferStore, Detach};
use crate::sock::{is_no_buffers, no_buffers, Sock};
#[cfg(feature = "rustls")]
use crate::tls::engine::tls_error;
use crate::tls::engine::{Engine, Session, SessionRef, Take};
use crate::tls::error::{DetachError, StartError};
#[cfg(feature = "openssl")]
use crate::tls::openssl::ssl::Ssl;
#[cfg(feature = "openssl")]
use crate::tls::openssl_engine::OpensslSession;
#[cfg(feature = "rustls")]
use crate::tls::rustls::pki_types::ServerName;
#[cfg(feature = "rustls")]
use crate::tls::rustls::{ClientConfig, ClientConnection, ServerConfig, ServerConnection};
#[cfg(feature = "rustls")]
use crate::tls::DEFAULT_BUFFER_LIMIT;
use crate::{AttachError, Buf, Context};
use std::collections::VecDeque;
use std::io::{self, ErrorKind};
#[cfg(feature = "rustls")]
use std::sync::Arc;

#[cfg(test)]
thread_local! {
    /// How many times a received ciphertext `Buf` was held because the plaintext queue was full. Tests check that
    /// this path was actually taken.
    pub(crate) static TLS_HELD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many times a receive was armed while ciphertext was held. Must always be 0.
    pub(crate) static TLS_RECV_WHILE_HELD: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn count(counter: &'static std::thread::LocalKey<std::cell::Cell<usize>>) {
    counter.with(|count| count.set(count.get() + 1));
}

/// The progress reported to the handler. Returned by [`TlsStream::start`], [`on_recv`](TlsStream::on_recv),
/// [`on_sent`](TlsStream::on_sent), and [`resume`](TlsStream::resume).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Progress {
    /// The handshake finished in this call. Call [`read`](TlsStream::read) and any deferred
    /// [`write`](TlsStream::write) right there.
    pub established_now: bool,
    /// There is plaintext to take out with [`read`](TlsStream::read), or an end to report (`close_notify`, an
    /// error). True only after the handshake has finished. Call `read` until
    /// [`WouldBlock`](ErrorKind::WouldBlock), then call [`resume`](TlsStream::resume).
    pub readable: bool,
    /// A send was deferred for lack of buffers. Call [`resume`](TlsStream::resume) after buffers come back.
    pub needs_buffers: bool,
}

// How far the sending side has closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sending {
    // Accepts plaintext.
    Open,
    // close_notify is in the session. Once all ciphertext has gone out, the write shutdown is put in.
    Closing,
    // The write shutdown has been put in.
    Closed,
}

/// A TLS stream on one runtime socket. The server side and the client side, on rustls
/// (`server`, `client`) or on OpenSSL
/// (`openssl_server`, `openssl_client`), are all the
/// same type, and every other method behaves the same for both engines. The differences that remain are noted
/// where they apply.
///
/// The stream puts only receives, sends ([`send`](Context::send)), and
/// write shutdowns ([`shutdown_write`](Context::shutdown_write)) on its socket, all carrying the token given at
/// creation. The handler passes completions that come with that token on: `Recv` to
/// [`on_recv`](TlsStream::on_recv), `Sent` to [`on_sent`](TlsStream::on_sent), and `Done` to
/// [`on_done`](TlsStream::on_done). The handler closes the socket ([`close`](Context::close)) with another token.
/// The four things the handler must uphold are in the [module docs](super#what-the-handler-must-uphold).
///
/// # Receiving
///
/// Receives are armed for one read at a time, and only when all four conditions below hold. One read fills one
/// buffer, or several up to [`read_size`](crate::Builder::read_size) as the
/// [read policy](crate::Builder::read_policy) decides: what one read of
/// [`recv_vectored`](Context::recv_vectored) fills. Each buffer of the read arrives as its own `Recv`, with `more`
/// true on all but the last. So one stream holds at most one read's worth of buffers on the receiving side
/// (`read_size / buffer_size`, 4 by default): those the armed receive fills, or the ciphertext of the last read
/// that is not in the session yet.
///
/// - No ciphertext is held.
/// - No receive is armed, and every buffer of the last read has been passed to `on_recv`.
/// - The session wants to receive more (`wants_read`: the plaintext is empty, `close_notify` has not been
///   received, and during the handshake, the ciphertext to send is empty).
/// - The end of receiving (EOF, an error) has not been seen yet.
///
/// Received ciphertext is fed to the session and processed, buffer by buffer in the order received. If the
/// session's plaintext queue (16 KiB for both engines) is full and takes no more, the stream holds the rest (what
/// is left of that buffer, then the buffers of the read that come after it) and reports [`Progress::readable`].
/// The [`resume`](TlsStream::resume) the handler calls after taking out the plaintext feeds in the rest of what
/// is held. Replies to what was received (handshake messages, alerts, replies to KeyUpdate) are sent right where
/// they were received.
///
/// Bytes that come after the peer's `close_notify` are silently discarded, as rustls and OpenSSL do (RFC 8446
/// 6.1: data after `close_notify` is ignored). No further receive is armed after that.
///
/// # Sending
///
/// When the session has ciphertext to send and nothing is being sent, the stream puts it into a buffer from
/// [`alloc`](Context::alloc) and sends it. Ciphertext that did not fit goes into a second buffer, sent with the
/// first as one send ([`send_vectored`](Context::send_vectored)): a full record is a little larger than a 16 KiB
/// buffer, and its tail would otherwise go out as a second, small write. The second buffer is taken only while
/// more than half of the thread's buffers are free, so when buffers get scarce a stream whose peer does not read
/// holds one buffer for sending, not two. This type keeps the guarantee of one send per socket. After a short
/// send it sends the rest again from the same buffers. Without a buffer it leaves the send pending and reports
/// [`Progress::needs_buffers`].
///
/// The ciphertext the session queues for sending has a limit ([`set_buffer_limit`](TlsStream::set_buffer_limit),
/// initially [`DEFAULT_BUFFER_LIMIT`](super::DEFAULT_BUFFER_LIMIT)). When it is at the limit because the
/// peer does not read, [`write`](TlsStream::write) returns [`WouldBlock`](ErrorKind::WouldBlock).
///
/// # Errors
///
/// TLS errors come wrapped in [`InvalidData`](ErrorKind::InvalidData): a `rustls::Error` from the rustls engine,
/// an `openssl::ssl::Error` from the OpenSSL engine. When received bytes cause a TLS error, the stream makes one
/// attempt to send the alert the engine queued, and
/// [`on_recv`](TlsStream::on_recv) or [`resume`](TlsStream::resume) returns the error instead of `Progress`.
/// Earlier completions of the same read may already have delivered plaintext from valid records. Handshake
/// failures come here too. The socket is still alive, so the handler closes it.
///
/// Other errors are reported late.
///
/// - **Receiving side**: receive errors, and the TCP stream ending without `close_notify`
///   ([`UnexpectedEof`](ErrorKind::UnexpectedEof)). [`read`](TlsStream::read) returns them after yielding
///   all remaining plaintext. A receive error or TCP end before the handshake finishes cannot be reported
///   through `read`, so `on_recv` returns it right away.
/// - **Sending side**: send errors. The next [`write`](TlsStream::write), [`flush`](TlsStream::flush), or
///   [`close_write`](TlsStream::close_write) returns them. `read` does not. So the plaintext and `close_notify`
///   the peer sent before disconnecting can all be read first.
///
/// An error reported late is returned once. A stream that has returned an error other than `WouldBlock` can no
/// longer be used. The handler closes the socket. After a send fails, nothing more is sent, and writing calls
/// give [`BrokenPipe`](ErrorKind::BrokenPipe).
///
/// # Closing
///
/// - If the peer sent `close_notify`, `read` returns `Ok(0)` after yielding all plaintext that came before it.
///   This side can keep writing.
/// - This side's sending ends with [`close_write`](TlsStream::close_write). After `close_notify` and the
///   ciphertext before it have all gone out, the write shutdown (TCP FIN) is put in, and its result comes to
///   `on_done`.
///
/// # Shutting down
///
/// 1. The handler [`close`](Context::close)s the socket with a token other than the stream token.
/// 2. It keeps passing all completions with the stream token to `on_recv`, `on_sent`, and `on_done`. These
///    calls can put in new requests whose completions arrive after the close's `Done`.
/// 3. Once the close's `Done` has arrived and [`in_flight`](TlsStream::in_flight) is 0, it takes out the buffers with
///    [`into_parts`](TlsStream::into_parts) and [`release`](Context::release)s them. A `Buf` being sent can be
///    returned only after its `Sent` comes, so calling `into_parts` while sending panics.
///
/// Step 2 matters after an error from `on_recv` too: the other buffers of the same read still come, each in its
/// own `Recv`, and the stream returns them when they are passed on.
///
/// Dropping the stream without following this order leaves that thread with fewer buffers (the held ones are
/// lost).
///
/// # Not covered
///
/// TLS 1.3 0-RTT data is not accepted. With a config that accepts 0-RTT data, `server`
/// does not start. The OpenSSL engine does not read early data either (it never calls `SSL_read_early_data`).
#[derive(Debug)]
pub struct TlsStream {
    sock: Sock,
    session: Engine,
    token: u64,
    // The number of plaintext bytes the session has decrypted and holds.
    plaintext: usize,
    // The peer's close_notify was received.
    peer_closed: bool,
    // Received ciphertext not in the session yet because the plaintext queue was full, in the order received: what
    // is left of one buffer, then the buffers of the same read that came after it. Empty, and without an
    // allocation, while the handler keeps up.
    held: VecDeque<Buf>,
    // The buffer being sent.
    out: Option<Buf>,
    // The second buffer of the send, sent after `out` in the same send. `None` whenever `out` is `None`.
    tail: Option<Buf>,
    // A receive is armed.
    receiving: bool,
    // A write shutdown is pending.
    shutting: bool,
    // The end of receiving (EOF, an error, bytes after the peer's close_notify, a TLS error) was seen. No more
    // receiving.
    recv_ended: bool,
    sending: Sending,
    // A receiving-side error not yet reported.
    recv_error: Option<io::Error>,
    // A sending-side error not yet reported.
    send_error: Option<io::Error>,
    // A send has failed. Nothing more is sent.
    send_failed: bool,
}

/// A socket and its TLS state in transit between threads. Created only by [`TlsStream::detach`].
/// It owns no thread-local buffers. Dropping it closes the connection.
#[derive(Debug)]
pub struct DetachedTls {
    stream: std::net::TcpStream,
    session: Engine,
    plaintext: usize,
    peer_closed: bool,
    sending: Sending,
}

impl DetachedTls {
    /// Peeks at the non-blocking TCP socket without consuming bytes or running the TLS engine.
    /// Like [`TcpStream::peek`](std::net::TcpStream::peek), this returns the number of bytes copied
    /// into `buf`. With a nonempty buffer, `Ok(0)` means TCP EOF.
    ///
    /// These are wire bytes, not plaintext. They may be part of a record, a session ticket, a key
    /// update or `close_notify`. Only TLS processing after [`attach`](Self::attach) can tell. This
    /// does not report data already held by the session.
    ///
    /// # Errors
    ///
    /// Returns [`WouldBlock`](ErrorKind::WouldBlock) if no bytes or EOF are available now, or the
    /// socket error. `WouldBlock` does not guarantee that the connection will stay open.
    pub fn peek(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.stream.peek(buf)
    }

    /// Registers the connection and binds its TLS state to the new number and token. This neither
    /// runs the TLS engine nor issues any I/O. Call [`TlsStream::start`] once ready to take over.
    ///
    /// # Errors
    ///
    /// [`AttachError::Rejected`] returns the entire connection, including unread plaintext and unsent
    /// ciphertext, for another attach attempt. [`AttachError::Closed`] is final.
    pub fn attach<M>(
        self,
        cx: &mut Context<'_, M>,
        token: u64,
    ) -> Result<TlsStream, AttachError<Box<Self>>> {
        let sock = match cx.attach_nonblocking(self.stream) {
            Ok(sock) => sock,
            Err(AttachError::Rejected { error, stream }) => {
                return Err(AttachError::Rejected {
                    error,
                    stream: Box::new(Self { stream, ..self }),
                });
            }
            Err(AttachError::Closed(error)) => return Err(AttachError::Closed(error)),
        };
        let mut tls = TlsStream::unstarted(sock, self.session, token);
        tls.plaintext = self.plaintext;
        tls.peer_closed = self.peer_closed;
        tls.sending = self.sending;
        Ok(tls)
    }

    /// Splits the connection for use outside the runtime. For a move between runtime threads use
    /// [`attach`](Self::attach) instead: the raw session does not carry the stream's write shutdown state.
    pub fn into_parts(self) -> (std::net::TcpStream, Session) {
        (self.stream, self.session.into_session())
    }
}

impl TlsStream {
    /// Creates the TLS server side on the accepted connection `sock`. This call puts no requests on the socket.
    /// After creating it, call [`start`](TlsStream::start).
    ///
    /// `prefix` is the peer's TLS bytes that the handler already received on that socket before starting TLS. In
    /// protocols that start in plaintext and switch to TLS on the same connection, the last plaintext and the
    /// first TLS bytes can arrive together in one receive. TLS bytes given here go into the session before the
    /// socket's bytes. If there are none, pass `&[]`. An empty slice is not fed to the session (the session takes
    /// an empty slice as the end of the TCP stream).
    ///
    /// `token` is carried by every request the stream puts on that socket. If it is larger than
    /// [`MAX_TOKEN`](crate::MAX_TOKEN), the first call that puts in a request panics.
    ///
    /// # Errors
    ///
    /// Returns a [`StartError`] in the cases below. It contains the `sock` that was passed in. The handler takes
    /// it out and closes it.
    ///
    /// - `config` is set to accept 0-RTT data (`max_early_data_size` is not 0):
    ///   [`InvalidInput`](ErrorKind::InvalidInput).
    /// - A session could not be created from `config`, or `prefix` does not read as TLS:
    ///   [`InvalidData`](ErrorKind::InvalidData).
    /// - The session does not take all of `prefix`: [`InvalidData`](ErrorKind::InvalidData).
    #[cfg(feature = "rustls")]
    pub fn server(
        sock: Sock,
        config: Arc<ServerConfig>,
        prefix: &[u8],
        token: u64,
    ) -> Result<TlsStream, StartError> {
        if config.max_early_data_size > 0 {
            let error = io::Error::new(
                ErrorKind::InvalidInput,
                "TLS 1.3 early data is not supported: ServerConfig::max_early_data_size must be 0",
            );
            return Err(StartError::new(error, sock));
        }
        match ServerConnection::new(config) {
            Ok(mut session) => {
                session.set_buffer_limit(Some(DEFAULT_BUFFER_LIMIT));
                TlsStream::new(sock, Engine::Rustls(session.into()), prefix, token)
            }
            Err(error) => Err(StartError::new(tls_error(error), sock)),
        }
    }

    /// Creates the TLS client side on socket `sock`. This call puts no requests on the socket.
    ///
    /// `name` is the name to verify in the peer's certificate; if it is a DNS name, it is also sent as SNI.
    /// `prefix` and `token` are the same as for [`server`](TlsStream::server).
    ///
    /// For a socket made with [`Context::connect`], call [`start`](TlsStream::start) after receiving its
    /// `Done(Ok)`.
    ///
    /// # Errors
    ///
    /// The same as [`server`](TlsStream::server), except that the 0-RTT data case does not apply.
    #[cfg(feature = "rustls")]
    pub fn client(
        sock: Sock,
        config: Arc<ClientConfig>,
        name: ServerName<'static>,
        prefix: &[u8],
        token: u64,
    ) -> Result<TlsStream, StartError> {
        match ClientConnection::new(config, name) {
            Ok(mut session) => {
                session.set_buffer_limit(Some(DEFAULT_BUFFER_LIMIT));
                TlsStream::new(sock, Engine::Rustls(session.into()), prefix, token)
            }
            Err(error) => Err(StartError::new(tls_error(error), sock)),
        }
    }

    /// Creates the TLS server side on the accepted connection `sock` with OpenSSL. This call puts no requests on
    /// the socket. After creating it, call [`start`](TlsStream::start).
    ///
    /// `ssl` is made by the application from its own `SslContext` (`Ssl::new(&context)`). This crate sets no
    /// versions, cipher suites, or security level on it; it only puts it in the server state. `prefix` and
    /// `token` are the same as for `server`.
    ///
    /// # Errors
    ///
    /// Returns a [`StartError`] holding `sock` when OpenSSL could not set the session up or `prefix` does not
    /// read as TLS ([`InvalidData`](ErrorKind::InvalidData), wrapping an OpenSSL error), or when the session
    /// does not take all of `prefix` ([`InvalidData`](ErrorKind::InvalidData)).
    #[cfg(feature = "openssl")]
    pub fn openssl_server(
        sock: Sock,
        ssl: Ssl,
        prefix: &[u8],
        token: u64,
    ) -> Result<TlsStream, StartError> {
        match OpensslSession::new(ssl, true) {
            Ok(session) => TlsStream::new(sock, Engine::Openssl(session), prefix, token),
            Err(error) => Err(StartError::new(error, sock)),
        }
    }

    /// Creates the TLS client side on socket `sock` with OpenSSL. This call puts no requests on the socket.
    ///
    /// `ssl` is made by the application from its own `SslContext`, with the name to send as SNI
    /// (`set_hostname`) and the name to verify (`param_mut().set_host`) set on it if they are wanted. This crate
    /// only puts it in the client state. `prefix` and `token` are the same as for `server`.
    ///
    /// The certificate is checked only as the context says. `SslContext::builder` verifies nothing by default, so
    /// such a client accepts any server; the context needs `set_verify(SslVerifyMode::PEER)` and trust roots
    /// (`set_default_verify_paths()`, `set_ca_file`, or `cert_store_mut().add_cert`), and `set_host` matters only
    /// with those.
    /// The ClientHello is made here and sent by [`start`](TlsStream::start).
    ///
    /// For a socket made with [`Context::connect`], call [`start`](TlsStream::start) after receiving its
    /// `Done(Ok)`.
    ///
    /// # Errors
    ///
    /// The same as `openssl_server`; a context OpenSSL cannot make a ClientHello
    /// from (for example, no usable cipher suite) fails here too.
    #[cfg(feature = "openssl")]
    pub fn openssl_client(
        sock: Sock,
        ssl: Ssl,
        prefix: &[u8],
        token: u64,
    ) -> Result<TlsStream, StartError> {
        match OpensslSession::new(ssl, false) {
            Ok(session) => TlsStream::new(sock, Engine::Openssl(session), prefix, token),
            Err(error) => Err(StartError::new(error, sock)),
        }
    }

    /// Makes a stream from a socket number and a session, to carry a connection to another thread. This call puts
    /// no requests on the socket. After it, call [`start`](TlsStream::start).
    ///
    /// For idle streams use [`TlsStream::detach`] and [`DetachedTls::attach`] instead. They keep the socket and
    /// session together on a rejected attach and do not reprocess the session.
    ///
    /// A stream that is not idle (it holds ciphertext the session had no room for, or its peer keeps sending) is
    /// moved with these steps, on the thread that has the stream:
    ///
    /// 1. Drain the ciphertext the stream holds: [`read`](TlsStream::read) until
    ///    [`WouldBlock`](ErrorKind::WouldBlock), then [`resume`](TlsStream::resume), and repeat while `resume`
    ///    reports [`Progress::readable`]. Keep the plaintext read here with the connection's own data.
    /// 2. Cancel the receive the stream armed with [`cancel_recv`](Context::cancel_recv) (with a token other than
    ///    the stream token), keep passing the completions with the stream token on as usual, and wait for the
    ///    cancel's `Done` and for any send in progress to end with its `Sent`.
    /// 3. If [`in_flight`](TlsStream::in_flight) is not 0 or
    ///    [`buffered_plaintext`](TlsStream::buffered_plaintext) is above 0, go back to step 1: a receive that
    ///    completed before the cancellation brought data, and the stream armed the next one.
    /// 4. Split it with [`into_parts`](TlsStream::into_parts), take the socket out with
    ///    [`detach`](Context::detach), and send the `TcpStream` and the [`Session`] to the other thread in a
    ///    message.
    ///
    /// While the peer keeps sending, steps 1 to 3 repeat, so move a stream when its peer is quiet.
    ///
    /// After these steps `into_parts` returns no held buffer. If it does, the stream was split while it held
    /// ciphertext that the session had no room for: those bytes cannot go into a session again, so the stream
    /// cannot continue on another thread; release the buffers and close the socket.
    ///
    /// For these raw parts only, on the other thread, attach the `TcpStream` with
    /// [`attach_nonblocking`](Context::attach_nonblocking) and pass its number as `sock` with the session.
    /// `token` is the new stream token.
    ///
    /// The session keeps everything it had: plaintext not yet read, ciphertext not yet sent, plaintext the
    /// OpenSSL engine holds back during a renegotiation, the peer's `close_notify` if it came, and the buffer limit.
    /// `start` sends pending ciphertext and arms a receive if the session wants input. When the handshake finished before
    /// the move, `start` does not report [`Progress::established_now`]; it reports [`Progress::readable`] when
    /// the session holds plaintext or the peer's `close_notify`.
    ///
    /// Pass a session from a stream on which [`close_write`](TlsStream::close_write) was not called. The new
    /// stream knows only the session. What the old stream recorded outside it is not carried over: a receive
    /// error it was holding to report late (such as the cancellation of step 2) and a send error are dropped, and
    /// the new stream receives again. Its sending side counts as open too, but a session that sent
    /// `close_notify` cannot send again: a rustls session takes plaintext and its send fails, because the
    /// socket's sending side was shut down, and an OpenSSL session refuses it with an error wrapped in
    /// [`InvalidData`](ErrorKind::InvalidData).
    ///
    /// The end of the TCP stream and a TLS error are recorded in the session and stay there. A rustls session
    /// that saw the TCP stream end is accepted, and its `read` returns [`UnexpectedEof`](ErrorKind::UnexpectedEof)
    /// after the plaintext it holds; an OpenSSL session that saw it makes `from_parts` fail (see below). Either
    /// way the handler closes the socket.
    ///
    /// # Errors
    ///
    /// Returns a [`StartError`] holding `sock` in the cases below. The session is dropped, together with the
    /// plaintext it held; the handler closes the socket.
    ///
    /// - The session failed with a TLS error before the move: that error again, wrapped in
    ///   [`InvalidData`](ErrorKind::InvalidData).
    /// - An OpenSSL session whose stream saw the TCP stream end without `close_notify`: OpenSSL's error,
    ///   wrapped in [`InvalidData`](ErrorKind::InvalidData).
    pub fn from_parts(sock: Sock, session: Session, token: u64) -> Result<TlsStream, StartError> {
        TlsStream::new(sock, Engine::from_session(session), &[], token)
    }

    fn unstarted(sock: Sock, session: Engine, token: u64) -> Self {
        Self {
            sock,
            session,
            token,
            plaintext: 0,
            peer_closed: false,
            held: VecDeque::new(),
            out: None,
            tail: None,
            receiving: false,
            shutting: false,
            recv_ended: false,
            sending: Sending::Open,
            recv_error: None,
            send_error: None,
            send_failed: false,
        }
    }

    // A new session or raw parts need processing. A detached stream already carries the processed state.
    fn new(
        sock: Sock,
        session: Engine,
        prefix: &[u8],
        token: u64,
    ) -> Result<TlsStream, StartError> {
        let mut stream = Self::unstarted(sock, session, token);
        // The session takes only a little at a time, so this feeds and processes until everything is in.
        let mut rest = prefix;
        while !rest.is_empty() {
            let fed = match stream.session.take(rest) {
                Ok(Take::Took(n)) => {
                    rest = &rest[n..];
                    stream.process()
                }
                // After receiving the peer's close_notify, or with a full plaintext queue, the session takes no
                // more bytes. Do not loop waiting for it to take them.
                Ok(Take::Closed | Take::Full) => Err(io::Error::new(
                    ErrorKind::InvalidData,
                    "the TLS session accepts no more of the prefix",
                )),
                Err(error) => Err(error),
            };
            if let Err(error) = fed {
                return Err(StartError::new(error, stream.sock));
            }
        }
        // Processing once more makes the first flight: OpenSSL makes the ClientHello only when it processes.
        // For rustls, it has nothing new to process.
        if let Err(error) = stream.process() {
            return Err(StartError::new(error, stream.sock));
        }
        Ok(stream)
    }

    /// Starts the stream. Sends the first flight (the client's ClientHello, or the server's reply to `prefix`),
    /// and arms the first receive if it can receive. Call it once after creating the stream.
    ///
    /// # Errors
    ///
    /// Currently returns no errors. Work deferred for lack of buffers is reported with
    /// [`Progress::needs_buffers`].
    pub fn start<M>(&mut self, cx: &mut Context<'_, M>) -> io::Result<Progress> {
        Ok(self.progress(cx, self.session.is_handshaking()))
    }

    /// Passes in a [`Recv`](crate::Completion::Recv) completion that came with the stream token: its result and
    /// its `more`. One read of the stream's receive can fill several buffers, each of which comes in its own
    /// completion, and `more` tells the stream that another buffer of the read is still to come.
    ///
    /// Feeds the received ciphertext to the session (or holds it behind ciphertext already held), sends the
    /// replies, and arms the next receive if the conditions hold. EOF (`Ok(None)`) tells the session that the TCP
    /// stream ended. A buffer that comes after receiving ended in the same read (bytes after the peer's
    /// `close_notify`, a TLS error) is returned to the pool.
    ///
    /// # Errors
    ///
    /// If the received bytes cause a TLS error (handshake failures included), makes one attempt to send the alert
    /// and returns the engine's error wrapped in [`InvalidData`](ErrorKind::InvalidData). Before the handshake
    /// finishes, a receive error is returned as is, and the end of the TCP stream as
    /// [`UnexpectedEof`](ErrorKind::UnexpectedEof). A receive error after the handshake finishes is reported late
    /// by [`read`](TlsStream::read).
    pub fn on_recv<M>(
        &mut self,
        cx: &mut Context<'_, M>,
        result: io::Result<Option<Buf>>,
        more: bool,
    ) -> io::Result<Progress> {
        self.receiving = more;
        let handshaking = self.session.is_handshaking();
        match result {
            Ok(Some(buf)) if self.recv_ended => cx.release(buf),
            Ok(Some(buf)) => self.feed(cx, buf)?,
            Ok(None) => {
                self.recv_ended = true;
                // A later read reports the end after the plaintext.
                self.session.end_of_stream();
                if handshaking {
                    return Err(io::Error::new(
                        ErrorKind::UnexpectedEof,
                        "peer closed the connection during the TLS handshake",
                    ));
                }
            }
            Err(error) => {
                self.recv_ended = true;
                if handshaking {
                    return Err(error);
                }
                self.recv_error.get_or_insert(error);
            }
        }
        Ok(self.progress(cx, handshaking))
    }

    /// Passes in the result of a [`Sent`](crate::Completion::Sent) completion that came with the stream token.
    ///
    /// After a short send, sends the rest again from the same buffers. After a full send, returns the buffers and
    /// sends the next ciphertext. If [`close_write`](TlsStream::close_write) was called and nothing remains, puts
    /// in the write shutdown. On a send error (including a cancellation because we closed the socket), returns
    /// the buffers and records the error to report late.
    ///
    /// # Panics
    ///
    /// Panics if no send of this stream is pending.
    pub fn on_sent<M>(&mut self, cx: &mut Context<'_, M>, result: io::Result<usize>) -> Progress {
        let mut buf = self
            .out
            .take()
            .expect("on_sent without a send of this TLS stream");
        match result {
            // The count runs across `out`, then `tail`.
            Ok(n) => {
                let first = n.min(buf.len());
                buf.advance(first);
                if !buf.is_empty() {
                    self.out = Some(buf);
                } else {
                    cx.release(buf);
                    if let Some(mut tail) = self.tail.take() {
                        tail.advance(n - first);
                        if tail.is_empty() {
                            cx.release(tail);
                        } else {
                            self.out = Some(tail);
                        }
                    }
                }
                if self.out.is_some() {
                    self.put(cx);
                }
            }
            Err(error) => {
                cx.release(buf);
                if let Some(tail) = self.tail.take() {
                    cx.release(tail);
                }
                self.send_failed = true;
                self.send_error.get_or_insert(send_error(error));
            }
        }
        self.progress(cx, self.session.is_handshaking())
    }

    /// Passes in a [`Done`](crate::Completion::Done) completion (the result of the write shutdown) that came
    /// with the stream token. Returns the result as received. `Ok(())` means the write shutdown finished after
    /// `close_notify` and the ciphertext before it had all gone out.
    ///
    /// # Errors
    ///
    /// The error of the write shutdown.
    pub fn on_done<M>(
        &mut self,
        cx: &mut Context<'_, M>,
        result: io::Result<()>,
    ) -> io::Result<()> {
        let _ = cx;
        self.shutting = false;
        result
    }

    /// Reads plaintext. Takes no `cx` and does not touch the socket.
    ///
    /// - `Ok(n)` (`n > 0`): `n` bytes of plaintext.
    /// - `Ok(0)`: the peer finished sending with `close_notify` (it is also 0 when `buf` is empty).
    /// - [`WouldBlock`](ErrorKind::WouldBlock): the session has no plaintext. Call [`resume`](TlsStream::resume).
    ///
    /// # Errors
    ///
    /// [`NotConnected`](ErrorKind::NotConnected) before the handshake finishes. When the plaintext is empty and a
    /// receiving-side error is waiting to be reported late, returns that error once instead of `Ok(0)` or
    /// `WouldBlock`. If the peer closed TCP without `close_notify`, the error is
    /// [`UnexpectedEof`](ErrorKind::UnexpectedEof).
    pub fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.established()?;
        let result = self.session.read(buf);
        match result {
            Ok(n) if n > 0 || buf.is_empty() => {
                self.plaintext = self.plaintext.saturating_sub(n);
                Ok(n)
            }
            Ok(_) => self.recv_error.take().map_or(Ok(0), Err),
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                self.recv_error.take().map_or(Err(e), Err)
            }
            Err(e) => Err(e),
        }
    }

    /// Feeds the rest of the held ciphertext to the session, sends the replies and deferred sends, and arms a
    /// receive if the conditions hold. Call it after `read` returns [`WouldBlock`](ErrorKind::WouldBlock), and,
    /// for work deferred for lack of buffers ([`Progress::needs_buffers`]), after buffers come back.
    ///
    /// # Errors
    ///
    /// If the held ciphertext causes a TLS error, the same as [`on_recv`](TlsStream::on_recv).
    pub fn resume<M>(&mut self, cx: &mut Context<'_, M>) -> io::Result<Progress> {
        let handshaking = self.session.is_handshaking();
        self.feed_held(cx)?;
        Ok(self.progress(cx, handshaking))
    }

    /// Writes plaintext. Puts what it accepts into the session and tries to send. `Ok(n)` means `n` bytes of
    /// plaintext were accepted, not that their ciphertext has all gone out.
    ///
    /// Both engines accept plaintext while a renegotiation or other post-handshake exchange the peer started is
    /// in progress. The OpenSSL engine holds it until OpenSSL can encrypt it again (it counts against the buffer
    /// limit), and its ciphertext goes out from the same call that sees the renegotiation finish.
    ///
    /// # Errors
    ///
    /// - [`NotConnected`](ErrorKind::NotConnected) before the handshake finishes, and
    ///   [`BrokenPipe`](ErrorKind::BrokenPipe) after [`close_write`](TlsStream::close_write) was called.
    /// - If a send error was recorded, returns it.
    /// - If what waits in the session is at the limit and not a single byte can be accepted,
    ///   [`WouldBlock`](ErrorKind::WouldBlock). A send is in progress (or starts when a renegotiation finishes), so
    ///   write again after the next [`on_sent`](TlsStream::on_sent).
    /// - If nothing is being sent and no buffers are left, accepts no plaintext and returns `ENOBUFS`
    ///   (`WSAENOBUFS` on Windows). Call [`resume`](TlsStream::resume) after buffers come back, then write again.
    pub fn write<M>(&mut self, cx: &mut Context<'_, M>, buf: &[u8]) -> io::Result<usize> {
        self.established()?;
        self.send_failure()?;
        if self.sending != Sending::Open {
            return Err(io::Error::new(
                ErrorKind::BrokenPipe,
                "close_write() was called on this TLS stream",
            ));
        }
        if buf.is_empty() {
            return Ok(0);
        }
        // Plaintext is accepted only if there is a buffer to send it in. If a send is in progress, it is sent
        // after that `Sent`.
        if self.out.is_none() && cx.free_buffers() == 0 {
            return Err(no_buffers());
        }
        let taken = self.session.write(buf)?;
        self.send(cx);
        match taken {
            0 => Err(ErrorKind::WouldBlock.into()),
            taken => Ok(taken),
        }
    }

    /// Returns `Ok(())` if nothing waits to be sent (no ciphertext, no buffer being sent, and no plaintext the
    /// session holds until a renegotiation finishes). Otherwise tries to send and returns
    /// [`WouldBlock`](ErrorKind::WouldBlock). It may be called during the handshake too.
    ///
    /// # Errors
    ///
    /// If a send error was recorded, returns it. If nothing could be sent for lack of buffers, `ENOBUFS`
    /// ([`write`](TlsStream::write)).
    pub fn flush<M>(&mut self, cx: &mut Context<'_, M>) -> io::Result<()> {
        self.send_failure()?;
        if self.out.is_none() && !self.session.wants_write() && !self.session.holds_unsent() {
            return Ok(());
        }
        match self.send(cx) {
            true => Err(no_buffers()),
            false => Err(ErrorKind::WouldBlock.into()),
        }
    }

    /// Ends sending. Puts `close_notify` into the session only once and tries to send. After the remaining
    /// ciphertext has all gone out, puts in the write shutdown (TCP FIN), and its result comes to
    /// [`on_done`](TlsStream::on_done). Even if called several times, `close_notify` goes out only once. Reading
    /// can continue as before. During a renegotiation the peer started, the OpenSSL engine sends `close_notify`
    /// once the renegotiation is done and the plaintext it held has gone out.
    ///
    /// # Errors
    ///
    /// Before the handshake finishes, returns [`NotConnected`](ErrorKind::NotConnected) and does nothing. If a
    /// send error was recorded, returns it. If nothing could be sent for lack of buffers, `ENOBUFS`. Even then
    /// `close_notify` is in the session, and the [`resume`](TlsStream::resume) after buffers come back sends the
    /// rest. With the OpenSSL engine, an error OpenSSL gives for `close_notify` (after the session failed with a
    /// TLS error) comes wrapped in [`InvalidData`](ErrorKind::InvalidData).
    pub fn close_write<M>(&mut self, cx: &mut Context<'_, M>) -> io::Result<()> {
        self.established()?;
        self.send_failure()?;
        if self.sending == Sending::Open {
            self.session.send_close_notify()?;
            self.sending = Sending::Closing;
        }
        match self.send(cx) {
            true => Err(no_buffers()),
            false => Ok(()),
        }
    }

    /// The number of requests put in with the stream token whose last completion has not come yet (receive,
    /// send, write shutdown; 0 to 3).
    pub fn in_flight(&self) -> usize {
        usize::from(self.receiving) + usize::from(self.out.is_some()) + usize::from(self.shutting)
    }

    /// Whether this stream's receive is still armed, including while it waits for a buffer.
    /// Pass the context of the thread that owns the stream.
    ///
    /// Unlike [`in_flight`](Self::in_flight), this excludes a read whose completions are queued,
    /// even if only part of the read has been delivered. It is also false after the socket closes.
    /// This query leaves the receive and its place in the buffer queue unchanged. It does not check
    /// for bytes in the OS socket or tell whether the connection is safe to reuse.
    pub fn recv_armed<M>(&self, cx: &Context<'_, M>) -> bool {
        self.receiving && cx.read_armed(self.sock, self.token)
    }

    /// Whether the handshake has not finished yet.
    pub fn is_handshaking(&self) -> bool {
        self.session.is_handshaking()
    }

    /// The number of plaintext bytes the session has decrypted and holds, not yet yielded by
    /// [`read`](TlsStream::read).
    pub fn buffered_plaintext(&self) -> usize {
        self.plaintext
    }

    /// Sets the limit, in bytes, on how much ciphertext to send the session queues. Initially
    /// [`DEFAULT_BUFFER_LIMIT`](super::DEFAULT_BUFFER_LIMIT). rustls counts the limit in plaintext bytes, the
    /// OpenSSL engine in ciphertext bytes. Both take whole `write` calls up to the limit, so the queue can pass it
    /// by about one call's worth of record overhead, and handshake messages and alerts are queued regardless of
    /// the limit.
    ///
    /// # Panics
    ///
    /// Panics if `limit` is 0. With 0, [`write`](TlsStream::write) could never accept plaintext.
    pub fn set_buffer_limit(&mut self, limit: usize) {
        assert!(limit > 0, "the buffer limit must be at least 1 byte");
        self.session.set_buffer_limit(limit);
    }

    /// The TLS session of the engine the stream runs on. Read the results of the handshake (protocol version,
    /// cipher suite, ALPN, peer certificates, and so on) here.
    pub fn connection(&self) -> SessionRef<'_> {
        self.session.session()
    }

    /// The socket number. The handler uses it to close the socket or ask for addresses. Putting a receive or send
    /// on this socket directly breaks the TLS stream.
    pub fn sock(&self) -> Sock {
        self.sock
    }

    /// Splits the stream into the socket number, the session, and the held ciphertext buffers (none, or up to
    /// one read's worth, in the order received). The handler returns the held buffers ("Shutting down" in
    /// [`TlsStream`]). If a receive is pending, its completions may carry buffers, so call this when
    /// [`in_flight`](TlsStream::in_flight) is 0.
    ///
    /// [`from_parts`](TlsStream::from_parts) makes a stream again from the socket and the session, on this
    /// thread or another. An idle stream is carried to another thread with [`detach`](TlsStream::detach), which
    /// splits it and takes the socket out in one call. `from_parts` takes no held ciphertext: before splitting a
    /// stream that is not idle to continue it, drain it with [`read`](TlsStream::read) and
    /// [`resume`](TlsStream::resume) and cancel its receive, as `from_parts` describes, so that this returns no
    /// held buffer.
    ///
    /// # Panics
    ///
    /// Panics while sending. A `Buf` being sent can be returned only after its `Sent` comes.
    pub fn into_parts(self) -> (Sock, Session, Vec<Buf>) {
        assert!(
            self.out.is_none(),
            "into_parts while a send of this TLS stream is pending"
        );
        (self.sock, self.session.into_session(), self.held.into())
    }

    /// Detaches an idle stream, taking back any armed receive only when the socket leaves this thread.
    /// Send the [`DetachedTls`] to the other thread, call
    /// [`DetachedTls::attach`] there and then [`start`](TlsStream::start).
    ///
    /// Plaintext the session holds does not make it refuse: the session carries it, and the new stream's `start`
    /// reports [`Progress::readable`]. A stream whose session does not want to read has no receive armed and is
    /// detached directly; so is a stream that got the peer's `close_notify` while the TCP stream has not ended:
    /// the session carries the `close_notify`, the new stream's `start` reports it as readable, and its `read`
    /// returns `Ok(0)`.
    ///
    /// # Errors
    ///
    /// [`DetachError::Ended`] gives the stream back with nothing changed when the stream saw the end of receiving
    /// (EOF, a receive error, bytes after the peer's `close_notify`, a TLS error) or a send of it failed, even if
    /// something of it is also in flight. This refusal is final: the connection is over.
    /// [`read`](TlsStream::read) reports the end or the receive error after the plaintext before it,
    /// [`write`](TlsStream::write) or [`flush`](TlsStream::flush) reports the send error, and the handler closes
    /// the socket. Such a stream can still be split with [`into_parts`](TlsStream::into_parts), as `from_parts`
    /// describes; what it records outside the session (that end or error) is dropped then.
    ///
    /// [`DetachError::Busy`] gives the stream back with nothing changed (its receive stays armed) when it is not
    /// idle, until the completion named here is passed on:
    ///
    /// - a send of the stream is in flight, or a write shutdown is pending: until its `Sent` or `Done` is passed
    ///   to [`on_sent`](TlsStream::on_sent) or [`on_done`](TlsStream::on_done);
    /// - the stream holds ciphertext the session had no room for: until [`read`](TlsStream::read) and
    ///   [`resume`](TlsStream::resume) feed it in;
    /// - the runtime already read data, EOF, or an error for the stream's receive and a completion of it waits
    ///   for delivery (a read that filled several buffers brings one for each): until the last of them is passed
    ///   to [`on_recv`](TlsStream::on_recv).
    ///
    /// These refusals are temporary: pass on the completions with the stream token as usual, read the plaintext
    /// they bring if the handler wants it here, and call again; the next call can also give `Ended` if what was
    /// passed on ended the stream. The receive the stream arms after `on_recv` can complete before the next call,
    /// so with a peer that keeps sending, it may keep refusing.
    ///
    /// [`DetachError::Retained`] keeps the original socket, receive and position in the buffer wait queue.
    /// Continue driving it with the same token; do not call `start` again.
    ///
    /// [`DetachError::Closed`] means the number was already dead or the registration could not be restored.
    /// Either way the number is dead, and the stream and its session are dropped.
    /// A dead number gives `Closed` only when the handler closed the socket while nothing of the stream was armed.
    /// If its receive was armed, the close ends that receive with `ECANCELED`: until that completion is passed to
    /// `on_recv`, the receive cannot be disarmed and `detach` gives `Busy`; after it, the stream has ended and
    /// `detach` gives `Ended`. A send in flight at the close ends the same way, through `on_sent`.
    pub fn detach<M>(self, cx: &mut Context<'_, M>) -> Result<DetachedTls, DetachError> {
        // A receive error is recorded only with `recv_ended`, and a send error only with `send_failed`.
        if self.recv_ended || self.send_failed {
            return Err(DetachError::Ended(Box::new(self)));
        }
        if self.out.is_some() || self.shutting || !self.held.is_empty() {
            return Err(DetachError::Busy(Box::new(self)));
        }
        match cx.detach_inner(self.sock, self.receiving.then_some(self.token)) {
            Detach::Detached(stream) => Ok(DetachedTls {
                stream,
                session: self.session,
                plaintext: self.plaintext,
                peer_closed: self.peer_closed,
                sending: self.sending,
            }),
            // A read has already ended but its last completion (possibly from close) is still queued.
            Detach::Dead if self.receiving => Err(DetachError::Busy(Box::new(self))),
            Detach::Dead => Err(DetachError::Closed(crate::sock::not_found())),
            Detach::Busy => Err(DetachError::Busy(Box::new(self))),
            Detach::Retained(error) => Err(DetachError::Retained {
                error,
                stream: Box::new(self),
            }),
            Detach::Closed(error) => Err(DetachError::Closed(error)),
        }
    }

    // Checks whether the handshake has finished.
    fn established(&self) -> io::Result<()> {
        if self.session.is_handshaking() {
            return Err(io::Error::new(
                ErrorKind::NotConnected,
                "the TLS handshake is not complete",
            ));
        }
        Ok(())
    }

    // The send error to report late. After it is returned once, BrokenPipe.
    fn send_failure(&mut self) -> io::Result<()> {
        if let Some(error) = self.send_error.take() {
            return Err(error);
        }
        if self.send_failed {
            return Err(io::Error::new(
                ErrorKind::BrokenPipe,
                "an earlier send on this TLS stream failed",
            ));
        }
        Ok(())
    }

    // Feeds a received buffer to the session, or holds it: whole behind the ciphertext already held (the plaintext
    // queue is full until the handler reads, and the order must be kept), or what is left of it once the queue
    // fills.
    fn feed<M>(&mut self, cx: &mut Context<'_, M>, buf: Buf) -> io::Result<()> {
        if !self.held.is_empty() {
            self.held.push_back(buf);
            return Ok(());
        }
        if let Some(rest) = self.take_in(cx, buf)? {
            self.held.push_back(rest);
        }
        Ok(())
    }

    // Feeds the held ciphertext to the session in order, until all of it is in or the plaintext queue fills again.
    // Once receiving has ended (bytes after `close_notify`, a TLS error), what is still held is returned.
    fn feed_held<M>(&mut self, cx: &mut Context<'_, M>) -> io::Result<()> {
        let mut fed = Ok(());
        while !self.recv_ended {
            let Some(buf) = self.held.pop_front() else {
                break;
            };
            match self.take_in(cx, buf) {
                Ok(Some(rest)) => {
                    self.held.push_front(rest);
                    break;
                }
                Ok(None) => {}
                // `take_in` ended receiving.
                Err(error) => fed = Err(error),
            }
        }
        if self.recv_ended {
            for buf in self.held.drain(..) {
                cx.release(buf);
            }
        }
        fed
    }

    // Feeds one buffer of ciphertext to the session and processes it until all of it is in; the buffer is then
    // returned to the pool. If the plaintext queue fills first, gives back what is left of the buffer. An error
    // ends receiving.
    fn take_in<M>(&mut self, cx: &mut Context<'_, M>, mut buf: Buf) -> io::Result<Option<Buf>> {
        while !buf.is_empty() {
            let taken = self.session.take(&cx.bytes(&buf));
            match taken {
                // A session that received the peer's close_notify takes no more. Bytes remaining after it are
                // silently discarded, as rustls does (RFC 8446 6.1, rustls-0.23.46 `conn.rs` 949-958) and
                // OpenSSL does. Repeating would spin, so this stops here. With rustls, this is reached when bytes
                // remain past the boundary of the piece (4096 bytes) one take covers; rustls itself discards those
                // that came in the same piece as `close_notify`.
                Ok(Take::Closed) => {
                    self.recv_ended = true;
                    break;
                }
                Ok(Take::Took(n)) => {
                    buf.advance(n);
                    if let Err(error) = self.process() {
                        cx.release(buf);
                        self.recv_ended = true;
                        // Makes one attempt to send the alert the engine queued. The connection is already over.
                        self.send(cx);
                        return Err(error);
                    }
                }
                // The plaintext queue is full. It is not an error. The rest is held; no further receive is armed.
                // rustls reports a full queue before a `close_notify` it already processed (rustls-0.23.46
                // `conn.rs` 784-794); past `close_notify` the rest is discarded instead.
                Ok(Take::Full) => {
                    if self.peer_closed {
                        self.recv_ended = true;
                        break;
                    }
                    #[cfg(test)]
                    count(&TLS_HELD);
                    return Ok(Some(buf));
                }
                Err(error) => {
                    cx.release(buf);
                    self.recv_ended = true;
                    return Err(error);
                }
            }
        }
        cx.release(buf);
        Ok(None)
    }

    // Processes the ciphertext fed in, and records the amount of plaintext the session holds and the peer's
    // close_notify.
    fn process(&mut self) -> io::Result<()> {
        let state = self.session.process()?;
        self.plaintext = state.plaintext;
        self.peer_closed = state.peer_closed;
        Ok(())
    }

    // Tries the deferred send, arms a receive if the conditions hold, and builds the progress.
    fn progress<M>(&mut self, cx: &mut Context<'_, M>, was_handshaking: bool) -> Progress {
        let needs_buffers = self.send(cx);
        self.arm(cx);
        let established = !self.session.is_handshaking();
        Progress {
            established_now: was_handshaking && established,
            readable: established
                && (self.plaintext > 0
                    || !self.held.is_empty()
                    || self.peer_closed
                    || self.recv_ended),
            needs_buffers,
        }
    }

    // Sends if there is ciphertext to send and nothing is being sent. If close_write was called and nothing
    // remains (no ciphertext, and nothing the session still holds back), puts in the write shutdown. Returns true
    // if it deferred for lack of buffers.
    fn send<M>(&mut self, cx: &mut Context<'_, M>) -> bool {
        if self.out.is_some() || self.send_failed {
            return false;
        }
        if self.session.wants_write() {
            let Some(mut buf) = cx.alloc() else {
                return true;
            };
            let written = self.session.write_tls(&mut cx.spare(&mut buf));
            buf.fill(written);
            self.out = Some(buf);
            // What did not fit, usually the tail of a full record, goes out in the same send.
            if self.session.wants_write() && plenty(cx) {
                if let Some(mut tail) = cx.alloc() {
                    let written = self.session.write_tls(&mut cx.spare(&mut tail));
                    tail.fill(written);
                    self.tail = Some(tail);
                }
            }
            self.put(cx);
        } else if self.sending == Sending::Closing && !self.session.holds_unsent() {
            cx.shutdown_write(self.sock, self.token);
            self.sending = Sending::Closed;
            self.shutting = true;
        }
        false
    }

    // Puts in one send of `out`, and of `tail` after it if there is one.
    fn put<M>(&mut self, cx: &mut Context<'_, M>) {
        let out = self.out.take().expect("a buffer to send");
        match self.tail.take() {
            None => {
                cx.send(self.sock, &out, self.token);
                self.out = Some(out);
            }
            Some(tail) => {
                let bufs = [out, tail];
                cx.send_vectored(self.sock, &bufs, None, self.token);
                let [out, tail] = bufs;
                self.out = Some(out);
                self.tail = Some(tail);
            }
        }
    }

    // Arms a receive of one read if no ciphertext is held, no receive is armed and no buffer of the last read is
    // still to come, the session wants to receive more, and the end of receiving has not been seen.
    fn arm<M>(&mut self, cx: &mut Context<'_, M>) {
        if self.held.is_empty() && !self.receiving && !self.recv_ended && self.session.wants_read()
        {
            #[cfg(test)]
            if !self.held.is_empty() {
                count(&TLS_RECV_WHILE_HELD);
            }
            cx.recv_read(self.sock, self.token);
            self.receiving = true;
        }
    }
}

// The error a failed send leaves on the stream for `write`, `flush` and `close_write`. The OS's lack of buffer
// memory is wrapped (its source kept): its number is the one those calls give for "no free buffer, retry",
// while after such a send the connection's byte stream is unknown ([`Context::send`]).
fn send_error(error: io::Error) -> io::Error {
    if is_no_buffers(&error) {
        io::Error::other(error)
    } else {
        error
    }
}

// Whether a send may take a second buffer: only while more than half of the thread's buffers are free. A stream
// whose peer does not read holds the buffers of its send, so once buffers get scarce a send takes one, as before
// the second buffer existed.
fn plenty<M>(cx: &Context<'_, M>) -> bool {
    cx.free_buffers() > cx.buffers.pool.sizes().count / 2
}

#[cfg(all(test, feature = "rustls"))]
mod tests {
    use super::*;
    use crate::poll::run::POLL_WAKEUPS;
    use crate::tls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use crate::tls::rustls::{self, ClientConfig, ClientConnection, ServerConfig};
    use crate::tls::rustls::{RootCertStore, StreamOwned, SupportedProtocolVersion};
    use crate::{Builder, Runtime};
    use crate::{Completion, Handler};
    use std::io::Write;
    use std::net::TcpStream;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    // Defect caught: a send that failed for lack of the OS's buffer memory comes back from `write`, `flush` and
    // `close_write` with the number they use for "no free buffer, retry", so the handler retries a stream whose
    // byte stream is unknown.
    #[test]
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    fn a_send_failed_for_lack_of_os_buffer_memory_is_not_reported_as_no_free_buffer() {
        let wrapped = send_error(no_buffers());
        assert!(!is_no_buffers(&wrapped));
        let source = wrapped
            .get_ref()
            .and_then(|source| source.downcast_ref::<io::Error>());
        assert!(source.is_some_and(is_no_buffers), "{wrapped:?}");
        // Other errors are kept as they are.
        let reset = send_error(io::Error::from(ErrorKind::ConnectionReset));
        assert_eq!(reset.kind(), ErrorKind::ConnectionReset);
    }

    const TIMEOUT: Duration = Duration::from_secs(10);
    const TOKEN: u64 = 1;
    // The upper bound on loop wakeups allowed in one test, including the idle time after it finishes. A spinning
    // loop wakes thousands of times.
    const WAKEUPS: usize = 20;

    type Versions = &'static [&'static SupportedProtocolVersion];

    fn versions() -> Vec<Versions> {
        static TLS13: Versions = &[&rustls::version::TLS13];
        static TLS12: Versions = &[&rustls::version::TLS12];
        vec![TLS13, TLS12]
    }

    // How the probe accepts: the config of one engine.
    #[derive(Clone)]
    enum Accept {
        Rustls(Arc<ServerConfig>),
        #[cfg(feature = "openssl")]
        Openssl(crate::tls::openssl::ssl::SslContext),
    }

    impl Accept {
        fn stream(&self, sock: Sock) -> Result<TlsStream, StartError> {
            match self {
                Accept::Rustls(config) => TlsStream::server(sock, Arc::clone(config), &[], TOKEN),
                #[cfg(feature = "openssl")]
                Accept::Openssl(context) => {
                    let ssl = crate::tls::openssl::ssl::Ssl::new(context).unwrap();
                    TlsStream::openssl_server(sock, ssl, &[], TOKEN)
                }
            }
        }
    }

    // A server config of each enabled engine with a self-signed certificate made fresh for each test, and a
    // client config that trusts only that certificate.
    fn configs(versions: Versions) -> Vec<(Accept, Arc<ClientConfig>)> {
        let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let certificate: CertificateDer<'static> = certified.cert.der().clone();
        let key = PrivateKeyDer::try_from(certified.signing_key.serialize_der()).unwrap();
        let mut roots = RootCertStore::empty();
        roots.add(certificate.clone()).unwrap();
        let server = ServerConfig::builder_with_protocol_versions(versions)
            .with_no_client_auth()
            .with_single_cert(vec![certificate.clone()], key)
            .unwrap();
        let client = ClientConfig::builder_with_protocol_versions(versions)
            .with_root_certificates(roots)
            .with_no_client_auth();
        #[allow(unused_mut)]
        let mut accepts = vec![Accept::Rustls(Arc::new(server))];
        #[cfg(feature = "openssl")]
        {
            use crate::tls::openssl::{pkey::PKey, ssl, x509::X509};
            let version = match versions[0].version {
                rustls::ProtocolVersion::TLSv1_3 => ssl::SslVersion::TLS1_3,
                _ => ssl::SslVersion::TLS1_2,
            };
            let mut builder = ssl::SslContext::builder(ssl::SslMethod::tls_server()).unwrap();
            builder.set_min_proto_version(Some(version)).unwrap();
            builder.set_max_proto_version(Some(version)).unwrap();
            builder
                .set_certificate(&X509::from_der(&certificate).unwrap())
                .unwrap();
            let key = certified.signing_key.serialize_der();
            builder
                .set_private_key(&PKey::private_key_from_pkcs8(&key).unwrap())
                .unwrap();
            accepts.push(Accept::Openssl(builder.build()));
        }
        let client = Arc::new(client);
        accepts
            .into_iter()
            .map(|accept| (accept, Arc::clone(&client)))
            .collect()
    }

    type Work = dyn for<'a> FnOnce(&mut Probe, &mut Context<'a, Job>) + Send;

    struct Job(Box<Work>);

    // A handler that puts the TLS server side on one accepted connection and collects plaintext, reading only once
    // per turn.
    struct Probe {
        accept: Accept,
        // The upper bound on plaintext read at a time.
        chunk: usize,
        // When `read` gives `WouldBlock`, do not `resume` right away; send a one-byte reply and `resume` after its
        // `Sent` comes.
        ack: bool,
        tls: Option<TlsStream>,
        got: Vec<u8>,
        // The result, if `read` ended with the end (`Ok(0)`) or an error.
        end: Option<io::Result<()>>,
        // A reply was sent and `resume` deferred. When `Sent` comes, this becomes `acked`.
        acking: bool,
        acked: bool,
        // Leave plaintext in the engine during a move.
        pause_reads: bool,
        // Read more on the next turn.
        more: bool,
    }

    impl Probe {
        fn apply(&mut self, cx: &mut Context<'_, Job>, progress: Progress) {
            assert!(!progress.needs_buffers, "the pool never runs dry here");
            if (progress.established_now || progress.readable) && !self.acking && !self.pause_reads
            {
                self.pump(cx);
            }
        }

        // Reads once. If something was read, requests the next turn; on `WouldBlock`, calls `resume` (or sends a
        // reply and defers it).
        fn pump(&mut self, cx: &mut Context<'_, Job>) {
            let Some(tls) = self.tls.as_mut() else { return };
            let mut buf = vec![0; self.chunk];
            while self.end.is_none() {
                match tls.read(&mut buf) {
                    Ok(0) => self.end = Some(Ok(())),
                    Ok(n) => {
                        self.got.extend_from_slice(&buf[..n]);
                        self.more = true;
                        cx.request_turn();
                        return;
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock && self.ack => {
                        tls.write(cx, b"k").unwrap();
                        self.acking = true;
                        return;
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => match tls.resume(cx) {
                        Ok(progress) if progress.readable => {}
                        Ok(_) => return,
                        Err(e) => self.end = Some(Err(e)),
                    },
                    Err(e) => self.end = Some(Err(e)),
                }
            }
        }
    }

    impl Handler for Probe {
        type Message = Job;

        fn accepted(&mut self, cx: &mut Context<'_, Job>, _listener: usize, sock: Sock) {
            let mut tls = self.accept.stream(sock).unwrap();
            let progress = tls.start(cx).unwrap();
            self.tls = Some(tls);
            self.apply(cx, progress);
        }

        fn completed(&mut self, cx: &mut Context<'_, Job>, token: u64, completion: Completion) {
            assert_eq!(token, TOKEN);
            let tls = self.tls.as_mut().unwrap();
            match completion {
                Completion::Recv(result, more) => match tls.on_recv(cx, result, more) {
                    Ok(progress) => self.apply(cx, progress),
                    Err(e) => self.end = Some(Err(e)),
                },
                Completion::Sent(result, None) => {
                    let progress = tls.on_sent(cx, result);
                    self.acked |= self.acking;
                    self.apply(cx, progress);
                }
                Completion::Done(result) => tls.on_done(cx, result).unwrap(),
                // A variant this handler never requests.
                other => panic!("unexpected completion: {other:?}"),
            }
        }

        fn after_completions(&mut self, cx: &mut Context<'_, Job>) {
            if std::mem::take(&mut self.acked) {
                self.acking = false;
                match self.tls.as_mut().unwrap().resume(cx) {
                    Ok(progress) => self.apply(cx, progress),
                    Err(e) => self.end = Some(Err(e)),
                }
            } else if std::mem::take(&mut self.more) {
                self.pump(cx);
            }
        }

        fn message(&mut self, cx: &mut Context<'_, Job>, job: Job) {
            (job.0)(self, cx);
        }
    }

    // `buffer` is the size in bytes of one runtime buffer.
    fn start(accept: Accept, chunk: usize, ack: bool, buffer: usize) -> Runtime<Job> {
        Builder::new()
            .threads(1)
            .listen("127.0.0.1:0".parse().unwrap())
            .buffer_size(buffer)
            .read_size(buffer)
            .start(move |_cx| Probe {
                accept: accept.clone(),
                chunk,
                ack,
                tls: None,
                got: Vec::new(),
                end: None,
                acking: false,
                acked: false,
                pause_reads: false,
                more: false,
            })
            .unwrap()
    }

    fn call<R: Send + 'static>(
        runtime: &Runtime<Job>,
        f: impl FnOnce(&mut Probe, &mut Context<'_, Job>) -> R + Send + 'static,
    ) -> R {
        let (reply, answer) = mpsc::channel();
        let job = Job(Box::new(move |probe, cx| reply.send(f(probe, cx)).unwrap()));
        assert!(runtime.handle().send(0, job).is_ok());
        answer.recv_timeout(TIMEOUT).unwrap()
    }

    // Asks the runtime thread until `done` is true.
    fn wait_for(runtime: &Runtime<Job>, done: fn(&Probe) -> bool) {
        let deadline = Instant::now() + TIMEOUT;
        while !call(runtime, move |probe, _cx| done(probe)) {
            assert!(Instant::now() < deadline, "timed out");
            thread::sleep(Duration::from_millis(5));
        }
    }

    // Connects with a blocking TLS client and finishes the handshake.
    fn client(
        addr: std::net::SocketAddr,
        config: Arc<ClientConfig>,
    ) -> StreamOwned<ClientConnection, TcpStream> {
        let sock = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
        sock.set_read_timeout(Some(TIMEOUT)).unwrap();
        sock.set_write_timeout(Some(TIMEOUT)).unwrap();
        let name = ServerName::try_from("localhost").unwrap();
        let mut stream = StreamOwned::new(ClientConnection::new(config, name).unwrap(), sock);
        while stream.conn.is_handshaking() {
            stream.conn.complete_io(&mut stream.sock).unwrap();
        }
        stream
    }

    #[test]
    fn rejected_tls_handoff_restores_the_receive_and_returns_unread_plaintext() {
        use crate::poll::socks::{Fail, FAIL};
        use std::io::Read;

        for version in versions() {
            for (accept, config) in configs(version) {
                let source = start(accept.clone(), 1024, false, 16 << 10);
                let destination = start(accept, 1024, false, 16 << 10);
                let mut peer = client(source.local_addrs()[0], config);
                wait_for(&source, |probe| {
                    probe.tls.as_ref().is_some_and(|tls| {
                        !tls.is_handshaking() && tls.receiving && tls.out.is_none()
                    })
                });
                call(&source, |probe, cx| {
                    let tls = probe.tls.take().unwrap();
                    let old = tls.sock();
                    FAIL.set(Some(Fail::Deregister));
                    let Err(DetachError::Retained { stream, .. }) = tls.detach(cx) else {
                        panic!("failed to retain original TLS connection");
                    };
                    assert_eq!(stream.sock(), old);
                    probe.tls = Some(*stream);
                    probe.pause_reads = true;
                });
                peer.write_all(b"a").unwrap();
                peer.flush().unwrap();
                wait_for(&source, |probe| {
                    let tls = probe.tls.as_ref().unwrap();
                    tls.buffered_plaintext() == 1 && tls.in_flight() == 0
                });
                let stream = call(&source, |probe, cx| {
                    probe.tls.take().unwrap().detach(cx).unwrap()
                });
                let returned = call(&destination, move |_, cx| {
                    FAIL.set(Some(Fail::Register));
                    let Err(AttachError::Rejected { stream, .. }) = stream.attach(cx, TOKEN + 1)
                    else {
                        panic!("rejected attach lost the TLS session");
                    };
                    stream
                });
                call(&source, move |probe, cx| {
                    let mut tls = returned.attach(cx, TOKEN).unwrap();
                    let progress = tls.start(cx).unwrap();
                    assert!(progress.readable);
                    probe.tls = Some(tls);
                    probe.pause_reads = false;
                    probe.apply(cx, progress);
                });
                peer.write_all(b"b").unwrap();
                peer.flush().unwrap();
                wait_for(&source, |probe| probe.got.len() >= 2);
                call(&source, |probe, cx| {
                    assert_eq!(probe.got, b"ab");
                    assert_eq!(probe.tls.as_mut().unwrap().write(cx, b"y").unwrap(), 1);
                });
                let mut reply = [0];
                peer.read_exact(&mut reply).unwrap();
                assert_eq!(&reply, b"y");
                source.stop();
                destination.stop();
                source.join().unwrap();
                destination.join().unwrap();
            }
        }
    }

    fn payload(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 % 251) as u8).collect()
    }

    // A byte string of plaintext, `close_notify`, and 16 non-TLS bytes joined together, plus that plaintext. The
    // plaintext length is set so that the `close_notify` record ends at 4096 bytes (the amount the session takes
    // in one `read_tls`). So the 16 bytes are left for the next `read_tls` and take the `Ok(0)` branch of `feed`.
    // The overhead added to a record does not depend on the plaintext length, so it is measured on the first
    // record.
    fn close_notify_then_junk(conn: &mut ClientConnection) -> (Vec<u8>, Vec<u8>) {
        const FIRST: usize = 1000;
        let mut plain = payload(FIRST);
        conn.writer().write_all(&plain).unwrap();
        let mut wire = Vec::new();
        while conn.wants_write() {
            conn.write_tls(&mut wire).unwrap();
        }
        let overhead = wire.len() - FIRST;
        // Adds the second record (plaintext rest) and the close_notify record (a 2-byte alert) to make 4096.
        let rest = 4096 - wire.len() - overhead - (overhead + 2);
        let second = vec![b'p'; rest];
        conn.writer().write_all(&second).unwrap();
        plain.extend_from_slice(&second);
        conn.send_close_notify();
        while conn.wants_write() {
            conn.write_tls(&mut wire).unwrap();
        }
        assert_eq!(wire.len(), 4096, "records grow by a fixed size");
        wire.extend_from_slice(&[0xab; 16]);
        (wire, plain)
    }

    // Defect this test catches: arming a receive while ciphertext is held, so that one stream holds two or more
    // buffers on the receiving side.
    // The peer sends 200 KiB of plaintext at once and the handler reads only 1 KiB per turn, so the plaintext
    // queue fills and the stream holds ciphertext.
    // On `WouldBlock` from `read`, the handler sends a reply and calls `resume` after its `Sent` comes, so there
    // is a moment when `on_sent` decides whether to arm a receive while the plaintext is empty and ciphertext is
    // held.
    // Use a single 64 KiB buffer per read to fill rustls's 16 KiB plaintext queue within that buffer.
    #[test]
    fn a_held_buffer_blocks_the_next_receive() {
        const LEN: usize = 200 * 1024;
        for (server, client_config) in versions().into_iter().flat_map(configs) {
            let runtime = start(server, 1024, true, 64 * 1024);
            let addr = runtime.local_addrs()[0];
            let (finished, finish) = mpsc::channel::<()>();
            let peer = thread::spawn(move || {
                let mut stream = client(addr, client_config);
                stream.write_all(&payload(LEN)).unwrap();
                stream.flush().unwrap();
                let _ = finish.recv_timeout(TIMEOUT);
            });
            wait_for(&runtime, |probe| {
                probe.got.len() >= LEN || probe.end.is_some()
            });
            let (got, end, held, recv_while_held) = call(&runtime, |probe, _cx| {
                let counters = (TLS_HELD.get(), TLS_RECV_WHILE_HELD.get());
                (
                    probe.got.clone(),
                    probe.end.is_some(),
                    counters.0,
                    counters.1,
                )
            });
            // Arming a receive over held ciphertext also breaks the order after it, so that count is checked
            // first.
            assert_eq!(recv_while_held, 0, "a receive was armed over a held buffer");
            assert!(held > 0, "the plaintext line never filled");
            assert!(!end, "the connection ended");
            assert!(got == payload(LEN), "the plaintext differs");
            finished.send(()).unwrap();
            peer.join().unwrap();
            runtime.stop();
            runtime.join().unwrap();
        }
    }

    // Defects this test catches: spinning on bytes after `close_notify` by repeating `read_tls`'s `Ok(0)`, and
    // losing the plaintext before it. The peer sends plaintext, `close_notify`, and 16 non-TLS bytes in one write
    // (`close_notify_then_junk`). The trailing bytes are silently discarded as rustls does, so the read ends with
    // `Ok(0)`.
    #[test]
    fn bytes_after_close_notify_end_the_read_once() {
        for (server, client_config) in versions().into_iter().flat_map(configs) {
            let runtime = start(server, 64 * 1024, false, crate::buf::DEFAULT_BUFFER_SIZE);
            let addr = runtime.local_addrs()[0];
            let (go, ready) = mpsc::channel::<()>();
            let (plain_tx, plain_rx) = mpsc::channel();
            let (finished, finish) = mpsc::channel::<()>();
            let peer = thread::spawn(move || {
                let mut stream = client(addr, client_config);
                ready.recv_timeout(TIMEOUT).unwrap();
                let (wire, plain) = close_notify_then_junk(&mut stream.conn);
                plain_tx.send(plain).unwrap();
                stream.sock.write_all(&wire).unwrap();
                let _ = finish.recv_timeout(TIMEOUT);
            });
            wait_for(&runtime, |probe| {
                probe.tls.as_ref().is_some_and(|tls| !tls.is_handshaking())
            });
            let before = call(&runtime, |_probe, _cx| POLL_WAKEUPS.get());
            go.send(()).unwrap();
            let plain = plain_rx.recv_timeout(TIMEOUT).unwrap();
            wait_for(&runtime, |probe| probe.end.is_some());
            thread::sleep(Duration::from_millis(200));
            let (got, end, woke) = call(&runtime, move |probe, _cx| {
                let end = probe
                    .end
                    .as_ref()
                    .unwrap()
                    .as_ref()
                    .map_err(|e| e.kind())
                    .copied();
                let woke = POLL_WAKEUPS.get() - before;
                (probe.got.clone(), end, woke)
            });
            assert!(got == plain, "the plaintext differs");
            assert_eq!(end, Ok(()));
            assert!(woke < WAKEUPS, "woke {woke} times");
            finished.send(()).unwrap();
            peer.join().unwrap();
            runtime.stop();
            runtime.join().unwrap();
        }
    }

    // A handler that writes `writes` pieces of 16 KiB of plaintext to the one TLS stream it accepts, each only
    // once nothing of the stream is being sent, and counts the sends that carried no more than the tail of a
    // record.
    struct Lockstep {
        accept: Accept,
        tls: Option<TlsStream>,
        writes: usize,
        // Sends after the first write of plaintext that wrote fewer than `TAIL` bytes.
        tails: usize,
        // Take half of the thread's buffers when the connection is accepted, and keep them.
        scarce: bool,
        held: Vec<Buf>,
    }

    // More than what a full record's ciphertext is longer than a 16 KiB buffer (22 bytes in TLS 1.3, 29 in TLS 1.2
    // with AES-GCM). The end of the handshake can be a send this small too, so sends are counted only once
    // plaintext was written.
    const TAIL: usize = 64;

    type LockstepWork = dyn for<'a> FnOnce(&mut Lockstep, &mut Context<'a, LockstepJob>) + Send;

    struct LockstepJob(Box<LockstepWork>);

    impl Lockstep {
        fn pump(&mut self, cx: &mut Context<'_, LockstepJob>) {
            let Some(tls) = self.tls.as_mut() else { return };
            if tls.is_handshaking() {
                return;
            }
            while self.writes > 0 && tls.flush(cx).is_ok() {
                assert_eq!(tls.write(cx, &[7; 16 * 1024]).unwrap(), 16 * 1024);
                self.writes -= 1;
            }
        }
    }

    impl Handler for Lockstep {
        type Message = LockstepJob;

        fn accepted(&mut self, cx: &mut Context<'_, LockstepJob>, _listener: usize, sock: Sock) {
            if self.scarce {
                for _ in 0..cx.buffer_stats().limit / 2 {
                    self.held.push(cx.alloc().unwrap());
                }
            }
            let mut tls = self.accept.stream(sock).unwrap();
            assert!(!tls.start(cx).unwrap().needs_buffers);
            self.tls = Some(tls);
            self.pump(cx);
        }

        fn completed(
            &mut self,
            cx: &mut Context<'_, LockstepJob>,
            token: u64,
            completion: Completion,
        ) {
            assert_eq!(token, TOKEN);
            let tls = self.tls.as_mut().unwrap();
            let progress = match completion {
                Completion::Recv(result, more) => tls.on_recv(cx, result, more).unwrap(),
                Completion::Sent(result, None) => {
                    let tail = matches!(result, Ok(n) if n < TAIL) && self.writes < WRITES;
                    self.tails += usize::from(tail);
                    tls.on_sent(cx, result)
                }
                Completion::Done(result) => {
                    tls.on_done(cx, result).unwrap();
                    return;
                }
                other => panic!("unexpected completion: {other:?}"),
            };
            assert!(!progress.needs_buffers, "the pool never runs dry here");
            self.pump(cx);
        }

        fn message(&mut self, cx: &mut Context<'_, LockstepJob>, job: LockstepJob) {
            (job.0)(self, cx);
        }
    }

    // Sends `WRITES` full records over each engine and version and gives the sends of a tail counted for each.
    fn tails_of_full_records(scarce: bool) -> Vec<usize> {
        let mut counts = Vec::new();
        for (accept, client_config) in versions().into_iter().flat_map(configs) {
            let runtime = Builder::new()
                .threads(1)
                .listen("127.0.0.1:0".parse().unwrap())
                .start(move |_cx| Lockstep {
                    accept: accept.clone(),
                    tls: None,
                    writes: WRITES,
                    tails: 0,
                    scarce,
                    held: Vec::new(),
                })
                .unwrap();
            let mut stream = client(runtime.local_addrs()[0], client_config);
            let mut got = vec![0; WRITES * 16 * 1024];
            std::io::Read::read_exact(&mut stream, &mut got).unwrap();
            assert!(got.iter().all(|&byte| byte == 7), "the plaintext differs");
            let (reply, answer) = mpsc::channel();
            let job = LockstepJob(Box::new(move |lockstep, _cx| {
                reply.send(lockstep.tails).unwrap()
            }));
            assert!(runtime.handle().send(0, job).is_ok());
            counts.push(answer.recv_timeout(TIMEOUT).unwrap());
            runtime.stop();
            runtime.join().unwrap();
        }
        counts
    }

    const WRITES: usize = 32;

    // Defect caught: the tail of a full record (a little larger than one 16 KiB buffer) sent by itself after the
    // record's first buffer, which doubled the writes and the completions of a stream that writes 16 KiB at a
    // time and waits for it to go out. A write the socket cut short can leave a rest that small too, by chance,
    // so a few are allowed; with the defect there is one for each record.
    #[test]
    fn a_full_record_goes_out_with_one_send() {
        for tails in tails_of_full_records(false) {
            assert!(tails <= 2, "{tails} sends of a tail for {WRITES} records");
        }
    }

    // Defect caught: a send taking a second buffer while the thread is short of buffers, so that streams whose
    // peers do not read hold twice the buffers they held before. With half of the buffers taken, each record
    // goes out from one buffer at a time: its first 16 KiB, then its tail.
    #[test]
    fn a_send_takes_one_buffer_when_buffers_are_scarce() {
        for tails in tails_of_full_records(true) {
            assert!(
                tails >= WRITES - 2,
                "{tails} sends of a tail for {WRITES} records"
            );
        }
    }
}
