//! [`Handler`], the [`Context`] through which the handler makes requests, and a request's result, [`Completion`].

use crate::buf::{Buf, BufferStats, Buffers, SendData};
use crate::engine::{Arm, Detach, Engine};
use crate::file::{FileBusy, FileId, FileOptions, Files};
use crate::handle::Handle;
use crate::loop_stats::{LoopMeter, LoopStats};
use crate::poll::socks::Socks;
use crate::sock::{check_token, AttachError, DetachError, Sock, SocketRef};
use crate::timers::{Owner, TimerId, Timers};
use std::cell::{Cell, Ref, RefMut};
use std::fmt;
use std::fs::Metadata;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::{Duration, Instant};

/// The result of one request. Each request method's documentation says which variant it gets.
/// More variants may be added in later versions, so a `match` on it needs a wildcard arm.
#[non_exhaustive]
#[derive(Debug)]
pub enum Completion {
    /// The result of a receive ([`Context::recv`], [`Context::recv_vectored`]). `Ok(Some(buf))` is a buffer holding
    /// the received bytes; return it with [`Context::release`] when done with it. `Ok(None)` means the peer
    /// finished sending (EOF). If the second value (`more`) is false, that receive request has ended.
    Recv(io::Result<Option<Buf>>, bool),
    /// The result of a send ([`Context::send`], [`Context::send_vectored`]). It is the
    /// number of bytes sent, counted across the send's buffers in order, which can be less than their used ranges
    /// together; the handler sends the rest ([`Context::send_vectored`] shows how to find it). Once this
    /// completion arrives, the send's buffers can be returned or sent again.
    /// `Err` with the OS's lack of buffer memory (`ENOBUFS` on Linux and macOS, `WSAENOBUFS` on Windows) comes
    /// even after part of the send was written: the connection's byte stream is then unknown and the handler
    /// closes it ([`Context::send`]).
    /// The second field returns the original vector from [`Context::send_vectored`], even on error or
    /// cancellation. It is `None` for sends without a vector.
    Sent(io::Result<usize>, Option<Vec<u8>>),
    /// The result of [`Context::open_file`]: the new file's number.
    Opened(io::Result<FileId>),
    /// The result of [`Context::write_file`]: the bytes written, and the bytes given to the request, handed
    /// back for reuse. On success the count is the whole length. `Err` comes after part may have been written;
    /// what follows the written part in the file is then unknown.
    Written(io::Result<usize>, Vec<u8>),
    /// The result of [`Context::read_file`]: the bytes read, and the buffer given to the request, handed back. The
    /// bytes read are at the front of the buffer; they are fewer than the buffer's length only when the file ended
    /// first, and 0 when `offset` is at or past the end. The rest of the buffer is left as it was given. With an
    /// error the buffer comes back too; what it holds is then unknown.
    Read(io::Result<usize>, Vec<u8>),
    /// The result of [`Context::sync_file`] and [`Context::sync_dir`].
    Synced(io::Result<()>),
    /// The result of [`Context::stat_file`] and [`Context::stat_path`]: what the OS reports about the file, as
    /// the standard library's [`Metadata`]. It is boxed so that this type stays as small as it is for the other
    /// completions.
    Stat(io::Result<Box<Metadata>>),
    /// The result of the other requests ([`Context::connect`], [`Context::cancel_recv`],
    /// [`Context::shutdown_write`], [`Context::close`], [`Context::close_file`]).
    Done(io::Result<()>),
}

/// The user code of one thread.
/// The function given to [`Builder::start`](crate::Builder::start) makes one per thread, and every method is
/// called from that thread's loop. So it does not need to be `Send`.
///
/// # Delivery guarantees
///
/// - Every request gets exactly one final completion: a [`Completion::Recv`] with `more` false, or a
///   [`Completion::Sent`], [`Completion::Opened`], [`Completion::Written`], [`Completion::Read`],
///   [`Completion::Synced`], [`Completion::Stat`], or [`Completion::Done`]. A file request refused with
///   [`FileBusy`] was not made and gets none. A successful [`Context::disarm_recv`] or [`Context::finish_recv`]
///   ends a receive without a final completion. A thread delivers nothing once it has seen the runtime stop.
/// - Completions are delivered after the request method returns. The handler is never called again from inside
///   a request method.
/// - One round of the loop delivers at most 256 completions; the rest are delivered in order from the next round
///   on, without waiting. Due timers, messages, and stop are not held back however many completions pile up.
pub trait Handler {
    /// The type of message sent to this thread with [`Handle::send`](crate::Handle::send).
    type Message: Send + 'static;

    /// Return `true` to deliver queued completions after each socket read, even a short one.
    /// By default the loop delivers after full reads and at the end of reading.
    ///
    /// A relay can then forward a small message before the loop reads the next ready socket.
    /// This also lets a callback disarm that socket's receive before it reads anything.
    /// The loop checks this once per thread. FIFO order and the 256-completion limit still apply.
    fn deliver_after_read() -> bool
    where
        Self: Sized,
    {
        false
    }

    /// This thread took connection `sock`, accepted on listening socket number `listener` (its place among the
    /// [`Builder::listen`](crate::Builder::listen) and [`Builder::listen_with`](crate::Builder::listen_with)
    /// calls, from 0, or the number [`Handle::listen`](crate::Handle::listen) returned). `TCP_NODELAY` is on.
    /// Closing it is the handler's job ([`Context::close`]). Get the peer address with [`Context::peer_addr`].
    ///
    /// A receive armed here joins the read queue on the connection's first read event. If the peer's bytes
    /// are already there, the thread gets that event in the next round without sleeping. No read is tried
    /// before that event, so a protocol where the server speaks first pays no empty read per connection.
    /// On Windows the receive can join the queue in this round.
    fn accepted(&mut self, cx: &mut Context<'_, Self::Message>, listener: usize, sock: Sock);

    /// Picks the thread that takes a connection accepted on listening socket number `listener`, whose peer
    /// address is `peer`. It is called only for a listening socket whose balance is [`Balance::Handler`]
    /// ([`Builder::listen_with`], [`Builder::balance`], [`Handle::listen`](crate::Handle::listen)), once per
    /// connection, before [`accepted`](Handler::accepted), on the thread that owns the listening socket.
    ///
    /// - `Some(thread)`: thread `thread` takes the connection. `Some(cx.thread())` keeps it on this thread
    ///   without a message between threads.
    /// - `None`: the connection is placed in turn, as with [`Balance::RoundRobin`].
    ///
    /// [`accepted`](Handler::accepted) does not always follow: if the thread that takes the connection cannot
    /// put it in its socket table, it gets [`accept_error`](Handler::accept_error) instead, and a runtime that is
    /// stopping may deliver nothing. Nothing follows either for a connection the peer reset before it was
    /// accepted, where the OS shows that only after the accept (macOS).
    ///
    /// The default implementation returns `None`.
    ///
    /// # Panics
    ///
    /// The runtime panics on this thread if the returned thread number is [`cx.threads()`](Context::threads) or
    /// more, with the message `Handler::place returned thread <thread>, but the runtime has <threads> threads`.
    /// The panic stops the runtime, and [`Runtime::join`](crate::Runtime::join) raises it.
    ///
    /// [`Balance::Handler`]: crate::Balance::Handler
    /// [`Balance::RoundRobin`]: crate::Balance::RoundRobin
    /// [`Builder::listen_with`]: crate::Builder::listen_with
    /// [`Builder::balance`]: crate::Builder::balance
    fn place(
        &mut self,
        cx: &mut Context<'_, Self::Message>,
        listener: usize,
        peer: SocketAddr,
    ) -> Option<usize> {
        let _ = (cx, listener, peer);
        None
    }

    /// A connection could not be accepted on listening socket number `listener`. It is called in three cases.
    ///
    /// - An accept on the listening socket failed. It is called on the thread that owns the listening socket. The
    ///   runtime does not stop listening; it pauses accepting on that listening socket briefly (0.5 seconds) and
    ///   then accepts again. Connections left in the backlog queue are accepted then, even if no new connection
    ///   arrives. While the error persists, as when file descriptors run out, it is called on every retry, that
    ///   is, once every 0.5 seconds. What happens to the connection that failed to be accepted depends on the
    ///   OS. When file descriptors run out, Linux leaves the connection in the backlog queue, but macOS drops it.
    ///   What happens on Windows has not been verified.
    /// - An accepted connection could not be put into this thread's socket table (`TCP_NODELAY` or registration
    ///   failed). It is called on the thread that took the connection, and only that connection is dropped.
    ///   Accepting does not pause.
    /// - A listening socket opened with [`Handle::listen`](crate::Handle::listen) could not be registered with
    ///   the Poll of the thread that owns it. It is called on that thread once, and the listening socket is
    ///   closed.
    ///
    /// It is not called for accept errors that affect only the one connection being accepted (such as a
    /// connection the peer dropped before it was accepted). The runtime skips that connection and accepts the
    /// next one without pausing. What a connection the peer reset before it was accepted looks like depends on
    /// the OS, but it is never an accept error:
    ///
    /// - Linux accepts it: [`accepted`](Handler::accepted) is called and its first receive fails.
    /// - macOS accepts it and then refuses its socket options (IPv4), or returns no peer address for it (IPv6).
    ///   The runtime drops it, with any bytes the client sent before the reset, and calls nothing.
    /// - Windows reports it from the accept, and the runtime skips it.
    ///
    /// The default implementation does nothing.
    fn accept_error(
        &mut self,
        cx: &mut Context<'_, Self::Message>,
        listener: usize,
        error: io::Error,
    ) {
        let _ = (cx, listener, error);
    }

    /// The result of a request made with `token` has arrived.
    fn completed(
        &mut self,
        cx: &mut Context<'_, Self::Message>,
        token: u64,
        completion: Completion,
    );

    /// Called once at the end of a round of the loop if that round delivered anything to the handler
    /// (completions, accepts, [`place`](Handler::place) calls, messages, timers) or there was a
    /// [`Context::request_turn`]. Do work that is needed only once per round here (processing batched work,
    /// retrying sends that found no buffer with `alloc`).
    ///
    /// The default implementation does nothing.
    fn after_completions(&mut self, cx: &mut Context<'_, Self::Message>) {
        let _ = cx;
    }

    /// A message sent to this thread with [`Handle::send`](crate::Handle::send) has arrived.
    ///
    /// The default implementation drops the message.
    fn message(&mut self, cx: &mut Context<'_, Self::Message>, message: Self::Message) {
        let _ = (cx, message);
    }

    /// A timer set with [`Context::set_timer`] has fired. It is called at most once per timer, and never before
    /// the deadline. `data` is the value given when the timer was set.
    ///
    /// When it is called, `timer` is already a dead number. To make it fire again, set a new one.
    ///
    /// The current runtime fires due timers before other work (events, accepts, messages, completions) in a
    /// round of the loop. This order is not a guarantee. The only guarantee is that every round fires due
    /// timers, at most 256 of them and earliest deadline first, whatever other work the thread has.
    ///
    /// The default implementation does nothing.
    fn timer(&mut self, cx: &mut Context<'_, Self::Message>, timer: TimerId, data: usize) {
        let _ = (cx, timer, data);
    }
}

/// Where the handler makes requests to the runtime. Each handler method receives its thread's context.
///
/// The request methods (`connect`, `recv`, `recv_vectored`, `cancel_recv`, `send`, `send_vectored`,
/// `shutdown_write`, `close`, `open_file`, `write_file`, `read_file`, `sync_file`, `sync_dir`, `stat_file`,
/// `stat_path`, `close_file`) all take a user token and hand it back to [`Handler::completed`] with that
/// request's completion.
///
/// # Panics
///
/// The request methods panic if the token is greater than [`MAX_TOKEN`](crate::MAX_TOKEN).
///
/// # Receiving
///
/// 1. **How reading works.** Each socket with a receive armed is read at most once per round of the loop.
///    [`ReadPolicy`](crate::ReadPolicy) chooses the buffer count for continuous receives up to
///    [`Builder::read_size`](crate::Builder::read_size). The handler gets one completion per received buffer.
///    After two full reads' worth of buffers from multi-buffer reads, the thread checks for events again.
///    Newly readable sockets whose last read was short can then go ahead of queued sockets. The thread
///    gives the backlog a turn before letting another group go first. Receives waiting for buffers still
///    take precedence.
///
///    The handler gets at most 256 completions per round; the rest are delivered first in the following
///    rounds. Reading stops for a round while 256 completions wait to be delivered, and the round after that
///    reads whatever waits. Timers and messages are not held back by receiving.
/// 2. **Out of buffers.** Receives and [`alloc`](Context::alloc) take buffers from the thread's shared pool.
///    Receives leave the last 4 buffers to `alloc` (a thread has at least 64). A receive about to read when 4 or
///    fewer buffers are free stays armed and goes to the back of the thread's wait queue. Once more than 4
///    buffers are free, waiting receives read in the order they started waiting, at the round's reading step. A
///    waiting receive sees the peer's end or a reset only once a buffer comes back and it reads. A thread whose
///    receives all wait sleeps until buffers come back. [`buffer_stats`](Context::buffer_stats) gives the
///    thread's buffer use, receive waits and memory release status.
///
///    **Do not hold a received [`Buf`] while waiting for the rest of a message.** Copy large messages into
///    application memory and return the `Buf` right away. If you wait while holding buffers, the pool runs out
///    and receives wait without end. A `waiting` that stays above 0 means this state; only the handler can end it
///    by returning buffers or closing connections. If the pool is not enough, raise
///    [`Builder::buffer_memory`](crate::Builder::buffer_memory).
pub struct Context<'a, M> {
    pub(crate) socks: &'a mut Socks,
    pub(crate) files: &'a mut Files,
    pub(crate) buffers: &'a Buffers,
    pub(crate) timers: &'a mut Timers,
    pub(crate) meter: &'a mut LoopMeter,
    pub(crate) handle: &'a Handle<M>,
    pub(crate) thread: usize,
    pub(crate) cpu: Option<usize>,
    // Whether to count this thread's sockets (a listening socket uses Balance::FewestSources).
    pub(crate) count_sources: bool,
    // The time this round read from the clock (`Context::now`). A new `Context` is made each round, so it starts
    // empty each round.
    pub(crate) now: Cell<Option<Instant>>,
}

impl<M> Context<'_, M> {
    fn add_source(&self) {
        if self.count_sources {
            self.handle.add_source(self.thread);
        }
    }

    fn remove_source(&self) {
        if self.count_sources {
            self.handle.remove_source(self.thread);
        }
    }

    /// Puts an accepted connection into this thread's socket table (`TCP_NODELAY`, registration).
    ///
    /// This thread's socket count already includes the connection: the accepting thread counts it when it
    /// chooses the thread to take it. So the count is not touched here unless the connection cannot be put in,
    /// or is dropped because it is dead already (`Ok(None)`), in which case it is subtracted. The count is never
    /// taken back in between, so a choice made after the connection was counted does not miss it.
    pub(crate) fn adopt(&mut self, stream: mio::net::TcpStream) -> io::Result<Option<Sock>> {
        let adopted = self.socks.adopt(stream);
        if !matches!(adopted, Ok(Some(_))) {
            self.remove_source();
        }
        adopted
    }

    /// Starts a non-blocking connection to `addr` and returns the socket's number. When the connection is
    /// established or fails, [`Completion::Done`] arrives. Once established, `TCP_NODELAY` is turned on (if it
    /// cannot be, that error arrives as `Done(Err)`).
    ///
    /// If creating the socket or `connect(2)` fails on the spot, it returns a number that is dead from the start,
    /// and that error arrives as `Done(Err)`. A socket that failed to connect later (a live number that got
    /// `Done(Err)`) must be closed by the handler with [`close`](Context::close).
    ///
    /// Receives and sends can be armed before the connection is established, but a send can fail before then.
    /// `Done(Ok)` tells that the connection is established.
    pub fn connect(&mut self, addr: SocketAddr, token: u64) -> Sock {
        check_token(token);
        let (sock, created) = self.socks.connect(addr, token);
        if created {
            self.add_source();
        }
        sock
    }

    /// Arms a continuous receive whose reads can fill several buffers at once, the receiving counterpart of
    /// [`send_vectored`](Context::send_vectored). Each buffer arrives as `Recv(Ok(Some(buf)), true)`.
    /// EOF, an error or cancellation ends the receive with `more` false. A successful [`Context::finish_recv`]
    /// ends it without another completion. The runtime reads a socket at most once per round, with one
    /// completion per received buffer. By default only a full read enables a multi-buffer read next time. See
    /// [`Builder::read_policy`](crate::Builder::read_policy).
    ///
    /// If no buffers are left for receives at read time, the receive stays armed and waits for buffers
    /// ([`Context`], "Receiving", item 2).
    ///
    /// # Panics
    ///
    /// Panics if a receive is already armed on the socket (a receive cancelled with
    /// [`cancel_recv`](Context::cancel_recv) counts as not armed).
    pub fn recv_vectored(&mut self, sock: Sock, token: u64) {
        check_token(token);
        self.socks.recv(sock, token, Arm::Continuing);
    }

    /// Arms a one-shot receive of one buffer. It ends with `Recv(Ok(Some(buf)), false)` after receiving one
    /// buffer. Otherwise it is the same as [`recv_vectored`](Context::recv_vectored). It does not use or train
    /// the adaptive read policy.
    ///
    /// # Panics
    ///
    /// Panics if a receive is already armed on the socket.
    pub fn recv(&mut self, sock: Sock, token: u64) {
        check_token(token);
        self.socks.recv(sock, token, Arm::Buffer);
    }

    /// Arms a receive that ends after one read. The read fills as many buffers as a read of
    /// [`recv_vectored`](Context::recv_vectored) would (one, or up to `read_size` by the read policy), and each
    /// arrives as `Recv(Ok(Some(buf)), more)` with `more` true on all but the last. EOF and errors end it as they
    /// end [`recv`](Context::recv), and [`disarm_recv`](Context::disarm_recv) takes it back before the read.
    ///
    /// The TLS stream receives with it: a handler that stops between reads, as with `recv`, and still takes a
    /// read's worth of ciphertext with one system call.
    #[cfg(any(feature = "rustls", feature = "openssl"))]
    pub(crate) fn recv_read(&mut self, sock: Sock, token: u64) {
        check_token(token);
        self.socks.recv(sock, token, Arm::Read);
    }

    /// Cancels the receive armed on the socket, waiting for buffers or not. The armed receive ends with
    /// `Recv(Err(ECANCELED), false)`, and this request ends with `Done(Ok(()))`. If no receive is armed, this
    /// request ends with `Done(Err(NotFound))`.
    ///
    /// A receive can be re-armed on the same socket right after this request.
    ///
    /// Buffers the runtime already read for the cancelled receive but has not yet delivered still arrive, as
    /// `Recv(Ok(Some(buf)), true)` with its token, before its `ECANCELED`.
    ///
    /// A one-shot receive for which the runtime already read its buffer, EOF, or error has ended: its completion
    /// arrives as usual, and this request ends with `Done(Err(NotFound))`. The completions the runtime queued
    /// before this request arrive even if the socket is [`detach`](Context::detach)ed right after it.
    /// [`disarm_recv`](Context::disarm_recv) tells on return whether the runtime read anything for a one-shot
    /// receive.
    ///
    /// If a socket error (such as a reset by the peer) occurs at the same time as the cancel, the old receive can
    /// end with that error instead of `ECANCELED`. A socket error is cleared once it is read, so
    /// the re-armed receive does not see the error again and can see EOF. In that case this request ends with
    /// `Done(Err(NotFound))` when the runtime had already read that end when `cancel_recv` was called (even if the
    /// end was not yet delivered to the handler), and with `Done(Ok(()))` otherwise.
    pub fn cancel_recv(&mut self, sock: Sock, token: u64) {
        check_token(token);
        self.socks.cancel_recv(sock, token);
    }

    /// Disarms the one-shot receive ([`recv`](Context::recv)) armed on the socket, waiting for buffers
    /// or not, and answers on return. It queues no completion, makes no system call, and allocates nothing, in
    /// every case.
    ///
    /// `Ok(())` means the receive was armed and is now disarmed: the runtime read nothing for it, and no
    /// completion comes for it. A receive can be armed again right after, and the socket can be
    /// [`detach`](Context::detach)ed right after if no send and no connection being established is armed.
    ///
    /// # Errors
    ///
    /// Nothing is changed in either case.
    ///
    /// - [`NotFound`](io::ErrorKind::NotFound) for a dead number, or when no receive is armed: none was armed, or
    ///   it has already ended (the runtime read its buffer, EOF, or error, and its completion is queued or was
    ///   delivered). A queued completion arrives as usual.
    /// - [`InvalidInput`](io::ErrorKind::InvalidInput) when the armed receive is a continuing one
    ///   ([`recv_vectored`](Context::recv_vectored)). It keeps receiving. Buffers it already read may wait for
    ///   delivery, so it has no "nothing was read" answer; [`cancel_recv`](Context::cancel_recv) ends it.
    pub fn disarm_recv(&mut self, sock: Sock) -> io::Result<()> {
        self.socks.disarm_recv(sock)
    }

    /// Ends the current [`recv_vectored`](Context::recv_vectored) on the spot if the socket is idle and
    /// `token` matches. On `true` no further completion arrives for that receive, not even a final one.
    /// The caller can rearm immediately and still owns any buffers already delivered.
    ///
    /// Returns `false` without changing anything if there is no match, this thread's completion queue is
    /// nonempty (even for unrelated work), or the socket has known read readiness, a read shutdown, a full
    /// last read, a queued read, a buffer wait, a pending send or a pending connect. On Windows a short read
    /// can still count as readable until the next read would block.
    ///
    /// Use this only at a protocol boundary established by the caller. No system call checks for unread
    /// bytes or a peer shutdown. Reusing a token on the same socket cannot distinguish successive receives.
    /// On `false`, use [`Context::cancel_recv`] only if you intend to cancel whatever receive is armed:
    /// its token identifies the cancellation request, not the receive.
    #[must_use]
    pub fn finish_recv(&mut self, sock: Sock, token: u64) -> bool {
        self.socks.finish_recv(sock, token)
    }

    /// Sends the used range of a [`Buf`] or a `&'static [u8]` without copying it. A byte literal such as
    /// `b"goodbye"` needs no pool buffer, so it can go out even when the pool is empty.
    ///
    /// The number sent arrives as [`Completion::Sent`] with no vector. For a partial send of `n` bytes,
    /// use [`Buf::advance`] or send `&bytes[n..]` next. Until the completion arrives a buffer is "sending"
    /// and cannot be returned. If the socket has room to write, it writes on the spot; otherwise it writes when
    /// room opens up. One request writes at most `max(read_size, 2 × buffer_size)` bytes in a round of the
    /// loop, so a large send can end with fewer bytes even while the socket has room to write; the handler sends
    /// the rest in a new request ([`Context::send_vectored`] shows how to find it). The limit is per request: a
    /// new request made from the `Sent` completion writes in the same round, so a handler that keeps sending from
    /// its completions can write more than that in a round, as many times as a round delivers completions. For a
    /// dead number it is `Sent(Err(NotFound), None)` and the buffer does not become sending. While the empty space of
    /// `buf` is borrowed ([`Buffers::spare`](crate::Buffers::spare)), it is `Sent(Err(ResourceBusy), None)` and nothing
    /// is sent: what is written through that borrow would otherwise go out in place of the bytes given.
    /// On Linux, macOS and Windows, a write the OS refuses for lack of buffer memory (`ENOBUFS`, `WSAENOBUFS`)
    /// ends the send with that error even after part of it was written, and is not retried: the connection's byte
    /// stream is then unknown, and the handler closes the socket.
    /// [`send_vectored`](Context::send_vectored) is the same request with several buffers.
    ///
    /// A borrowed slice that could expire before `Sent` cannot be sent directly:
    ///
    /// ```compile_fail
    /// fn send_temporary(cx: &mut corgio::Context<'_, ()>, sock: corgio::Sock, bytes: &[u8]) {
    ///     cx.send(sock, bytes, 1);
    /// }
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if a send is already armed on the socket (before the previous send's `Sent` has arrived),
    /// the same buffer is already sending, or the static slice is longer than `u32::MAX` bytes.
    pub fn send<'a>(&mut self, sock: Sock, data: impl Into<SendData<'a>>, token: u64) {
        check_token(token);
        self.socks.send(sock, data.into(), token);
    }

    /// Sends `bufs` in order, followed by `bytes[offset..]` if `owned` is `Some((bytes, offset))`.
    /// Pass `&[]` to send just the vector, without taking a pool buffer. The runtime takes ownership, not
    /// a copy. Its one `Sent` returns the entire unchanged vector, including the skipped prefix, on a full
    /// or partial write, error, or cancellation by `close`. As with any request, stopping the runtime can
    /// drop the request without a completion. The offset can equal the length to send an empty suffix.
    ///
    /// It is [`send`](Context::send) with several buffers: the socket has one send in progress, every buffer in
    /// `bufs` is "sending" until the request's one [`Completion::Sent`] arrives, it writes on the spot if the
    /// socket has room and otherwise when room opens up, and for a dead number it reports `NotFound` and no
    /// buffer becomes sending. As for `send`, while the empty space of any buffer in `bufs` is borrowed
    /// ([`Buffers::spare`](crate::Buffers::spare)) it reports `ResourceBusy`, nothing is sent, and no buffer
    /// becomes sending. Buffers whose used range is empty are skipped. A lack of the OS's buffer memory ends it
    /// with that error as for `send`, and the handler closes the socket.
    ///
    /// `Sent(Ok(n), bytes)` counts bytes written across the pool buffers and then the vector suffix.
    /// Advance the offset only by bytes written from the vector. For example, to retry a short send:
    ///
    /// ```
    /// use corgio::{Buf, Context, Sock};
    ///
    /// // Keep the offset with the request. On Sent(Ok(n), bytes):
    /// fn sent<M>(cx: &mut Context<'_, M>, sock: Sock, bufs: &mut Vec<Buf>, mut n: usize,
    ///            bytes: Option<Vec<u8>>, offset: &mut usize, token: u64) {
    ///     let mut whole = 0;
    ///     for buf in bufs.iter_mut() {
    ///         if n < buf.len() {
    ///             buf.advance(n);
    ///             n = 0;
    ///             break;
    ///         }
    ///         n -= buf.len();
    ///         whole += 1;
    ///     }
    ///     for buf in bufs.drain(..whole) {
    ///         cx.release(buf);
    ///     }
    ///     *offset += n;
    ///     if !bufs.is_empty() || bytes.as_ref().is_some_and(|v| *offset < v.len()) {
    ///         cx.send_vectored(sock, bufs, bytes.map(|v| (v, *offset)), token);
    ///     }
    /// }
    /// ```
    ///
    /// # Panics
    ///
    /// Panics unless there are 1 to [`MAX_SEND_BUFS`](crate::MAX_SEND_BUFS) buffers including the optional
    /// vector, if the vector exceeds `u32::MAX` bytes or the offset exceeds its length, or if the socket or
    /// any of the buffers is already sending.
    pub fn send_vectored(
        &mut self,
        sock: Sock,
        bufs: &[Buf],
        owned: Option<(Vec<u8>, usize)>,
        token: u64,
    ) {
        check_token(token);
        self.socks.send_vectored(sock, bufs, owned, token);
    }

    /// Ends sending (`shutdown(Write)`, FIN). The result arrives as [`Completion::Done`].
    ///
    /// # Panics
    ///
    /// Panics if a send is armed on the socket.
    pub fn shutdown_write(&mut self, sock: Sock, token: u64) {
        check_token(token);
        self.socks.shutdown_write(sock, token);
    }

    /// Closes the socket. It ends every armed request with `ECANCELED` and closes the socket, and then
    /// `Done(Ok(()))` arrives. Completions arrive in this order. The number dies on the spot. For a dead number it
    /// is `Done(Err(NotFound))`.
    pub fn close(&mut self, sock: Sock, token: u64) {
        check_token(token);
        if self.socks.close(sock, token) {
            self.remove_source();
        }
    }

    /// Opens or creates the file at `path` with `options`, without blocking this thread. The result arrives as
    /// [`Completion::Opened`].
    ///
    /// The file requests of this thread are carried out by a file thread that this thread starts at its first
    /// `open_file`, [`Context::sync_dir`], or [`Context::stat_path`]. It is pinned to this thread's CPU when this
    /// thread is pinned ([`Context::cpu`]). If it cannot be started, this request ends with `Opened(Err(_))` and
    /// a later request tries again.
    ///
    /// Requests made before their completions arrive queue on the file thread without bound, like messages to a
    /// thread. A handler that must keep a slow file system (a network mount, a spinning disk) from piling them up
    /// waits for completions before making more.
    ///
    /// When the runtime stops, the file thread drops its open files after the call it is in and ends. The runtime
    /// waits for that call: if it does not return (the open of a FIFO with no writer, a hung network file system),
    /// `join` (or dropping the runtime) waits until it does, and
    /// [`join_timeout`](crate::Runtime::join_timeout) bounds that wait. Requests not finished by then are dropped
    /// (a write among them may be partly written), and a request made after the stop is not started. A thread
    /// delivers no completion once it has seen the stop. The cycle in which a handler makes the stop still
    /// finishes, as [`Handle::stop`](crate::Handle::stop) says, and may deliver completions.
    pub fn open_file(&mut self, path: PathBuf, options: FileOptions, token: u64) {
        check_token(token);
        self.files.open(self.socks, path, options, token);
    }

    /// Writes `bytes` at `offset` in the file. A short write is continued until every byte is written or an
    /// error comes. The result arrives as [`Completion::Written`], which hands `bytes` back.
    ///
    /// The file must be opened with [`FileOptions::write`]; otherwise the request ends with the OS's error, whose
    /// kind differs between systems. A write that would end past offset `i64::MAX` ends with `InvalidInput`.
    /// Empty `bytes` end with `Ok(0)` without touching the file.
    ///
    /// A file takes one request at a time: write, read, sync, stat, and close must each be made after the
    /// completion of the one before is delivered. So a sync started after a write's completion covers that write.
    ///
    /// # Errors
    ///
    /// [`FileBusy`], handing `bytes` back, if a request is already pending on the file. The write is then not
    /// started and no completion arrives for `token`. A dead number is not this error: it ends with
    /// `Written(Err(NotFound), bytes)`.
    pub fn write_file(
        &mut self,
        file: FileId,
        offset: u64,
        bytes: Vec<u8>,
        token: u64,
    ) -> Result<(), FileBusy<Vec<u8>>> {
        check_token(token);
        self.files.write(self.socks, file, offset, bytes, token)
    }

    /// Reads from `offset` in the file into `buffer`, as many bytes as the buffer's length (`buffer.len()`, not its
    /// capacity). A short read is continued until the buffer is full, the file ends, or an error comes. The result
    /// arrives as [`Completion::Read`], which hands `buffer` back. An empty buffer ends with `Ok(0)` without
    /// touching the file.
    ///
    /// The file must be opened with [`FileOptions::read`]; otherwise the request ends with the OS's error, whose
    /// kind differs between systems. A read that would end past offset `i64::MAX` ends with `InvalidInput`. A
    /// file takes one request at a time, as in [`Context::write_file`].
    ///
    /// # Errors
    ///
    /// [`FileBusy`], handing `buffer` back, if a request is already pending on the file. The read is then not
    /// started and no completion arrives for `token`. A dead number is not this error: it ends with
    /// `Read(Err(NotFound), buffer)`.
    pub fn read_file(
        &mut self,
        file: FileId,
        offset: u64,
        buffer: Vec<u8>,
        token: u64,
    ) -> Result<(), FileBusy<Vec<u8>>> {
        check_token(token);
        self.files.read(self.socks, file, offset, buffer, token)
    }

    /// Makes the bytes written to the file durable: what the standard library's `File::sync_data` does:
    /// `fdatasync` on Linux, `F_FULLFSYNC` on macOS, `FlushFileBuffers` on Windows. Covers the writes whose
    /// completion arrived before this call. The result arrives as [`Completion::Synced`]. On Windows the file
    /// must be opened with [`FileOptions::write`].
    ///
    /// # Errors
    ///
    /// [`FileBusy`] if a request is already pending on the file. The sync is then not started and no completion
    /// arrives for `token`. A dead number is not this error: it ends with `Synced(Err(NotFound))`.
    pub fn sync_file(&mut self, file: FileId, token: u64) -> Result<(), FileBusy> {
        check_token(token);
        self.files.sync(self.socks, file, token)
    }

    /// Makes the entries of the directory at `path` durable, so that a file created in it survives a crash of
    /// the machine. On Windows it does nothing and succeeds. The result arrives as [`Completion::Synced`].
    ///
    /// It shares [`Context::open_file`]'s file thread: requests made before their completions arrive queue on it
    /// without bound. A start of the file thread that fails ends this request with `Synced(Err(_))`, and a later
    /// request tries again.
    pub fn sync_dir(&mut self, path: PathBuf, token: u64) {
        check_token(token);
        self.files.sync_dir(self.socks, path, token);
    }

    /// Asks the OS about the open file (its length, its type, and on Unix its device and inode numbers): what the
    /// standard library's `File::metadata` does. The result arrives as [`Completion::Stat`]. The file may be
    /// opened with any [`FileOptions`].
    ///
    /// # Errors
    ///
    /// [`FileBusy`] if a request is already pending on the file. The request is then not started and no
    /// completion arrives for `token`. A dead number is not this error: it ends with `Stat(Err(NotFound))`.
    pub fn stat_file(&mut self, file: FileId, token: u64) -> Result<(), FileBusy> {
        check_token(token);
        self.files.stat(self.socks, file, token)
    }

    /// Asks the OS about the file at `path`, following symbolic links: what the standard library's
    /// `std::fs::metadata` does (on Unix a `stat` call, which does not open the file). The result arrives as
    /// [`Completion::Stat`]. On Unix, device and inode numbers equal to those [`Context::stat_file`] gives for an
    /// open file say that the path still names that file.
    ///
    /// It shares [`Context::open_file`]'s file thread: requests made before their completions arrive queue on it
    /// without bound. A start of the file thread that fails ends this request with `Stat(Err(_))`, and a later
    /// request tries again.
    pub fn stat_path(&mut self, path: PathBuf, token: u64) {
        check_token(token);
        self.files.stat_path(self.socks, path, token);
    }

    /// Closes the file. The number is dead at once. The result arrives as [`Completion::Done`].
    ///
    /// # Errors
    ///
    /// [`FileBusy`] if a request is already pending on the file. The file is then not closed, its number stays
    /// alive, and no completion arrives for `token`. A dead number is not this error: it ends with
    /// `Done(Err(NotFound))`.
    pub fn close_file(&mut self, file: FileId, token: u64) -> Result<(), FileBusy> {
        check_token(token);
        self.files.close(self.socks, file, token)
    }

    /// Makes the next round start without waiting and makes sure [`Handler::after_completions`] is called in the
    /// next round. Use it to split work into pieces. Using it to retry when there are no buffers spins. When
    /// out of buffers, retry after the next completion arrives.
    pub fn request_turn(&mut self) {
        self.socks.request_turn();
    }

    /// Takes an empty buffer to hold bytes to send. `None` if no buffers are left ([`Buffers::alloc`]).
    pub fn alloc(&mut self) -> Option<Buf> {
        self.buffers.alloc()
    }

    /// The empty space at the back of the buffer ([`Buffers::spare`]). Different buffers can be borrowed at the
    /// same time; borrowing the same buffer twice at once panics ([`Buffers`], "Borrowing").
    pub fn spare(&self, buf: &mut Buf) -> RefMut<'_, [u8]> {
        self.buffers.spare(buf)
    }

    /// The buffer's used range ([`Buffers::bytes`]).
    pub fn bytes(&self, buf: &Buf) -> Ref<'_, [u8]> {
        self.buffers.bytes(buf)
    }

    /// Returns the buffer ([`Buffers::release`]).
    ///
    /// # Panics
    ///
    /// Panics if the buffer is sending.
    pub fn release(&mut self, buf: Buf) {
        self.buffers.release(buf);
    }

    /// The number of free buffers in the shared pool ([`Buffers::free`]).
    pub fn free_buffers(&self) -> usize {
        self.buffers.free()
    }

    /// A snapshot of this thread's buffer use, receive waits and memory release status. Reading the
    /// counters does not reset them. See [`BufferStats`] and [`Context`], "Receiving", item 2.
    pub fn buffer_stats(&self) -> BufferStats {
        self.socks.buffer_stats()
    }

    /// When this socket's current wait for receive buffers began, or `None` if it is not in the
    /// buffer wait queue. Waiting for network data does not count. Leaving the queue does not
    /// imply that data arrived: the read can still block, or the receive can be cancelled or
    /// disarmed. Check [`Completion::Recv`] for the result.
    ///
    /// To avoid scanning sockets on a healthy thread, check [`BufferStats::waiting`] first.
    /// The start can be later than this round's cached [`Self::now`]; use
    /// `cx.now().saturating_duration_since(start)` to measure the wait.
    ///
    /// # Errors
    ///
    /// [`NotFound`](io::ErrorKind::NotFound) for a closed or detached socket.
    pub fn recv_waiting_since(&self, sock: Sock) -> io::Result<Option<Instant>> {
        self.socks.recv_waiting_since(sock)
    }

    #[cfg(any(feature = "rustls", feature = "openssl"))]
    pub(crate) fn read_armed(&self, sock: Sock, token: u64) -> bool {
        self.socks.read_armed(sock, token)
    }

    /// The statistics of this thread's event loop: rounds run (`rounds`), total time waited in Poll (`asleep`),
    /// and the longest time one round worked since the previous call (`longest_round`), which this call sets back
    /// to zero. `rounds` and `asleep` only grow; take differences over an interval. Share of the time working =
    /// 1 - `asleep` difference / interval; average round = (interval - `asleep` difference) / `rounds` difference.
    ///
    /// Only clock reads around Poll for timers or buffer reclamation contribute to [`LoopStats`].
    /// In other rounds `asleep` and `longest_round` do not advance, even with adaptive receives.
    /// Keep a repeating timer to measure every round and read the statistics periodically.
    pub fn loop_stats(&mut self) -> LoopStats {
        self.meter.take()
    }

    /// A breakdown of work on this thread through the last completed round (`loop-profile` feature).
    /// This does not reset any counters, including [`LoopStats::longest_round`]. No timer is needed.
    /// Enabling the feature adds clock reads even when the profile is not queried.
    #[cfg(feature = "loop-profile")]
    pub fn loop_profile(&self) -> crate::LoopProfile {
        self.meter.completed
    }

    /// A handle for working with this thread's buffers outside callbacks.
    pub fn buffers(&self) -> Buffers {
        self.buffers.clone()
    }

    /// The peer's address. [`NotFound`](io::ErrorKind::NotFound) for a dead number.
    pub fn peer_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        self.socks.peer_addr(sock)
    }

    /// The local address. [`NotFound`](io::ErrorKind::NotFound) for a dead number.
    pub fn local_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        self.socks.local_addr(sock)
    }

    /// Lends the OS socket of `sock` for setting socket options (TCP keepalive, buffer sizes, and so on). It works
    /// for every live connection: accepted, connected (also while the connection is still being established), and
    /// attached.
    ///
    /// Use it for socket options only. Reading, writing, closing, or changing the blocking mode through it breaks
    /// the runtime's handling of the socket.
    ///
    /// ```
    /// use corgio::{Context, Sock};
    /// use socket2::{SockRef, TcpKeepalive};
    /// use std::io;
    /// use std::time::Duration;
    ///
    /// fn keepalive<M>(cx: &Context<'_, M>, sock: Sock) -> io::Result<()> {
    ///     let keepalive = TcpKeepalive::new().with_time(Duration::from_secs(60));
    ///     SockRef::from(&cx.socket(sock)?).set_tcp_keepalive(&keepalive)
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// [`NotFound`](io::ErrorKind::NotFound) for a dead number.
    pub fn socket(&self, sock: Sock) -> io::Result<SocketRef<'_>> {
        self.socks.socket(sock)
    }

    /// Removes the socket from this thread's table and returns it as a standard library connection. It is
    /// deregistered and the number dies. The socket stays non-blocking. Send it to another thread in a message
    /// and attach it there with [`attach_nonblocking`](Context::attach_nonblocking) (or
    /// [`attach`](Context::attach)).
    ///
    /// # Errors
    ///
    /// [`DetachError::Retained`] leaves `sock` live: a request is armed (receive, including one waiting for
    /// buffers, send, or connect: [`ResourceBusy`](io::ErrorKind::ResourceBusy)), or deregistration failed
    /// and the registration was restored. [`DetachError::Closed`] means the number was dead already
    /// ([`NotFound`](io::ErrorKind::NotFound)) or the runtime could not restore the registration and closed it.
    ///
    /// [`disarm_recv`](Context::disarm_recv) and [`cancel_recv`](Context::cancel_recv) disarm the receive on the
    /// spot, and [`shutdown_write`](Context::shutdown_write) leaves nothing armed, so the socket can be detached
    /// right after any of them. But buffers, EOF, or an error the runtime already read for a receive that
    /// `cancel_recv` ended still arrive after the detach, with that receive's token, for the dead number. A
    /// handler that moves the connection can wait for the cancel's `Done`, which comes after them. Alternatively,
    /// it can detach after `disarm_recv` succeeds for a one-shot receive or [`Context::finish_recv`] succeeds
    /// for a continuous receive.
    pub fn detach(&mut self, sock: Sock) -> Result<std::net::TcpStream, DetachError> {
        match self.detach_inner(sock, None) {
            Detach::Detached(stream) => Ok(stream),
            Detach::Dead => Err(DetachError::Closed(crate::sock::not_found())),
            Detach::Busy => Err(DetachError::Retained(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "socket has a pending request",
            ))),
            Detach::Retained(error) => Err(DetachError::Retained(error)),
            Detach::Closed(error) => Err(DetachError::Closed(error)),
        }
    }

    pub(crate) fn detach_inner(&mut self, sock: Sock, read: Option<u64>) -> Detach {
        let detached = self.socks.detach(sock, read);
        if matches!(detached, Detach::Detached(_) | Detach::Closed(_)) {
            self.remove_source();
        }
        detached
    }

    /// Attaches a standard library connection to this thread's table and returns its number. It switches the
    /// connection to non-blocking.
    ///
    /// # Errors
    ///
    /// [`AttachError::Rejected`] returns the connection if switching or registering failed. Its mode may
    /// already have changed. [`AttachError::Closed`] means registration could not be cleaned up safely.
    pub fn attach(&mut self, stream: std::net::TcpStream) -> Result<Sock, AttachError> {
        self.attach_stream(stream, true)
    }

    /// Attaches a standard library connection that is already non-blocking, such as one
    /// [`detach`](Context::detach) returned, and returns its number. It is [`attach`](Context::attach) without
    /// the system call that switches the connection to non-blocking.
    ///
    /// # A blocking connection
    ///
    /// The caller makes sure the connection is non-blocking. If it is not, the runtime's reads and writes on it
    /// wait for the peer, and this thread's loop stops for as long as they wait.
    ///
    /// # Errors
    ///
    /// [`AttachError::Rejected`] returns the connection without reading or writing it. It can be sent
    /// back to the original thread, which must attach it again under a new number. That can fail too.
    /// [`AttachError::Closed`] means registration could not be cleaned up safely.
    pub fn attach_nonblocking(&mut self, stream: std::net::TcpStream) -> Result<Sock, AttachError> {
        self.attach_stream(stream, false)
    }

    // `attach` and `attach_nonblocking`: the same path, switching the connection to non-blocking if `switch`.
    fn attach_stream(
        &mut self,
        stream: std::net::TcpStream,
        switch: bool,
    ) -> Result<Sock, AttachError> {
        let sock = self.socks.attach(stream, switch)?;
        self.add_source();
        Ok(sock)
    }

    /// Sets a timer on this thread that fires once at `deadline`. When it fires, [`Handler::timer`] is called with
    /// the returned number and `data`. A timer fires only on the thread that set it, and there is no way to touch
    /// another thread's timers.
    ///
    /// `data` is a value the runtime does not interpret and hands back as is. If it carries what the timer
    /// belongs to (such as a slot number in the connection table), the handler needs no separate table to look
    /// up state from the number. Moving the timer ([`reset_timer`](Context::reset_timer)) keeps the value.
    ///
    /// # Guarantees
    ///
    /// - It fires at most once. Once it fires or is cancelled, the number dies.
    /// - It never fires before the deadline. How late it fires is not guaranteed. However, the thread checks for
    ///   due timers on every round of the loop, so timers are not held back even on a thread busy with
    ///   completions or requested turns. The delay is as long as the work the thread does in one round, or
    ///   in one round for every 256 due timers ahead of it when more than 256 are due at once.
    /// - A timer for which [`cancel_timer`](Context::cancel_timer) returned `true` never fires.
    /// - These hold whichever handler method sets or moves the timer, including [`Handler::timer`]. A timer set
    ///   with a deadline already past fires after the thread's other work has had a chance to run.
    /// - Timers due in the same round fire in order of deadline, earliest first. The order among timers with
    ///   the same deadline is not guaranteed. A round fires at most 256 timers; the rest fire in the following
    ///   rounds, still in order of deadline. A due timer therefore waits behind every due timer with an earlier
    ///   deadline, including timers set later with a deadline further in the past.
    ///
    /// A thread with no timers set sleeps without a deadline when it has no work. With timers set, it sleeps only
    /// until the nearest deadline and does not wake up periodically. However, while buffers with real memory
    /// attached exceed 4 MiB, it wakes once every 10 seconds to check for unused memory, and while there is
    /// memory to release it wakes every 10 ms ([`Builder::buffer_memory`]).
    ///
    /// [`Builder::buffer_memory`]: crate::Builder::buffer_memory
    pub fn set_timer(&mut self, deadline: Instant, data: usize) -> TimerId {
        self.timers.set(Some(deadline), Owner::Handler(data))
    }

    /// The time of this round of the loop. The first call in a round reads the clock, unless the loop already read
    /// it this round to fire timers, and every later call in the same round returns that same time without
    /// reading the clock again. So it can be earlier than the real time by up to the work the thread has done in
    /// this round, and it never goes back across rounds. Use it where one reading per round is precise enough,
    /// such as to time out idle connections; `set_timer(cx.now() + delay, data)` sets a timer from it.
    /// [`set_timer_after`](Context::set_timer_after) reads the clock itself.
    pub fn now(&self) -> Instant {
        match self.now.get() {
            Some(now) => now,
            None => {
                let now = Instant::now();
                self.now.set(Some(now));
                now
            }
        }
    }

    /// Sets a timer that fires `delay` from now. Otherwise it is the same as [`set_timer`](Context::set_timer).
    ///
    /// If the current time plus `delay` is too large to represent as an [`Instant`] (such as `Duration::MAX`), it
    /// does not panic but sets a timer that never fires. The number is live, so it can be cancelled, and once
    /// it is given a deadline with [`reset_timer`](Context::reset_timer) it behaves like any other timer.
    pub fn set_timer_after(&mut self, delay: Duration, data: usize) -> TimerId {
        let deadline = Instant::now().checked_add(delay);
        self.timers.set(deadline, Owner::Handler(data))
    }

    /// Cancels the timer. If it has not fired yet, returns `true`, and the timer never fires.
    /// For a number that has already fired or been cancelled, does nothing and returns `false`.
    pub fn cancel_timer(&mut self, timer: TimerId) -> bool {
        self.owns(timer) && self.timers.cancel(timer)
    }

    /// Moves the deadline of a timer that has not fired yet to `deadline`. It can move earlier or later, and the
    /// number stays the same. The `data` given when it was set stays the same too. Returns `true` if it moved.
    /// For a number that has already fired or been cancelled, does nothing and returns `false`.
    ///
    /// It is cheaper than setting a new timer and cancelling the old one. However, if the deadline must be pushed
    /// back on every activity, as with an idle timeout, it is cheaper not to move it each time but to record only
    /// the last activity time and, when the timer fires, set it again for the remaining time.
    pub fn reset_timer(&mut self, timer: TimerId, deadline: Instant) -> bool {
        self.owns(timer) && self.timers.reset(timer, deadline)
    }

    /// This thread's number. From 0 to less than [`threads`](Context::threads).
    pub fn thread(&self) -> usize {
        self.thread
    }

    /// The runtime's thread count.
    pub fn threads(&self) -> usize {
        self.handle.threads()
    }

    /// The CPU this thread is pinned to. `None` if it was not pinned or pinning failed.
    pub fn cpu(&self) -> Option<usize> {
        self.cpu
    }

    /// A handle for sending messages to threads and stopping the runtime.
    pub fn handle(&self) -> &Handle<M> {
        self.handle
    }

    // Checks whether this is a timer the handler set that has not fired yet. The handler cannot touch timers the
    // runtime uses internally.
    fn owns(&mut self, timer: TimerId) -> bool {
        matches!(self.timers.owner(timer), Some(Owner::Handler(_)))
    }
}

impl<M> fmt::Debug for Context<'_, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Context")
            .field("thread", &self.thread)
            .field("threads", &self.threads())
            .field("cpu", &self.cpu)
            .finish_non_exhaustive()
    }
}
