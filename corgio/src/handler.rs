//! [`Handler`], the [`Context`] through which the handler makes requests, and a request's result, [`Completion`].

use crate::buf::{Buf, BufferStats, Buffers};
use crate::handle::Handle;
use crate::poll::socks::Socks;
use crate::shares::Group;
use crate::sock::{check_token, Sock};
use crate::timers::{Owner, TimerId, Timers};
use std::cell::{Ref, RefMut};
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// The result of one request. Each request method's documentation says which variant it gets.
#[derive(Debug)]
pub enum Completion {
    /// The result of a receive ([`Context::recv`], [`Context::recv_once`]). `Ok(Some(buf))` is a buffer holding
    /// the received bytes; return it with [`Context::release`] when done with it. `Ok(None)` means the peer
    /// finished sending (EOF). If the second value (`more`) is false, that receive request has ended.
    Recv(io::Result<Option<Buf>>, bool),
    /// The result of a send ([`Context::send`]). It is the number of bytes sent, which can be less than the
    /// buffer's used range. Once this completion arrives, the buffer can be returned or sent again.
    Sent(io::Result<usize>),
    /// The result of the other requests ([`Context::connect`], [`Context::cancel_recv`],
    /// [`Context::shutdown_write`], [`Context::close`]).
    Done(io::Result<()>),
}

/// The user code of one thread.
/// The function given to [`Builder::start`](crate::Builder::start) makes one per thread, and every method is
/// called from that thread's loop. So it does not need to be `Send`.
///
/// # Delivery guarantees
///
/// - Every request gets exactly one final completion: a [`Completion::Recv`] with `more` false, or a
///   [`Completion::Sent`] or [`Completion::Done`].
/// - Completions are delivered after the request method returns. The handler is never called again from inside
///   a request method.
/// - One round of the loop delivers at most 256 completions; the rest are delivered in the next round without
///   waiting. Due timers, messages, and stop are not held back however many completions pile up.
pub trait Handler {
    /// The type of message sent to this thread with [`Handle::send`](crate::Handle::send).
    type Message: Send + 'static;

    /// This thread took connection `sock`, accepted on listening socket number `listener` (the order in which
    /// [`Builder::listen`](crate::Builder::listen) was called, from 0). `TCP_NODELAY` is on. Closing it is the
    /// handler's job ([`Context::close`]). Get the peer address with [`Context::peer_addr`].
    fn accepted(&mut self, cx: &mut Context<'_, Self::Message>, listener: usize, sock: Sock);

    /// A connection could not be accepted on listening socket number `listener`. It is called in two cases.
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
    ///
    /// It is not called for accept errors that affect only the one connection being accepted (such as a
    /// connection the peer dropped before it was accepted). The runtime skips that connection and accepts the
    /// next one without pausing.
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
    /// (completions, accepts, messages, timers) or there was a [`Context::request_turn`]. Do work that is needed
    /// only once per round here (processing batched work, re-arming receives that were waiting for buffers).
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
    /// round of the loop. This order is not a guarantee. The only guarantee is that due timers are not held back
    /// by other work.
    ///
    /// The default implementation does nothing.
    fn timer(&mut self, cx: &mut Context<'_, Self::Message>, timer: TimerId, data: usize) {
        let _ = (cx, timer, data);
    }
}

/// The path that actually carries out requests.
pub(crate) enum Backend<'a> {
    /// The path on which the runtime reads and writes on top of epoll, kqueue, or IOCP.
    Poll(&'a mut Socks),
    /// The io_uring path: it puts requests on the ring and collects results from the completion queue.
    #[cfg(all(target_os = "linux", feature = "uring"))]
    Uring(&'a mut crate::uring::socks::Socks),
}

// Calls the method of the same name on the path's socket table. Both paths' socket tables have request methods
// with the same names and signatures.
macro_rules! on_backend {
    ($backend:expr, $socks:ident => $body:expr) => {
        match $backend {
            Backend::Poll($socks) => $body,
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Backend::Uring($socks) => $body,
        }
    };
}

/// Where the handler makes requests to the runtime. Each handler method receives its thread's context.
///
/// The request methods (`connect`, `recv`, `recv_once`, `cancel_recv`, `send`, `shutdown_write`, `close`) all
/// take a user token and hand it back to [`Handler::completed`] with that request's completion.
///
/// # Panics
///
/// The request methods panic if the token is greater than [`MAX_TOKEN`](crate::MAX_TOKEN).
///
/// # Groups and shares
///
/// The sockets a thread owns can be put into groups ([`Group`]) so that received bytes are divided by each
/// group's share ([`create_group`](Context::create_group), [`set_share`](Context::set_share),
/// [`remove_group`](Context::remove_group), [`set_group`](Context::set_group)).
///
/// 1. **Sockets and groups.** A socket joins the default group ([`Group::default`]) when it enters this
///    thread's table (a connection accepted through [`Handler::accepted`], a [`connect`](Context::connect)
///    that did not fail on the spot, [`attach`](Context::attach)), and leaves that group when it leaves its
///    slot through [`close`](Context::close) or [`detach`](Context::detach). Move it with
///    [`set_group`](Context::set_group) before arming a receive.
/// 2. **Flow.** A socket with a receive armed ([`recv`](Context::recv), [`recv_once`](Context::recv_once)) is
///    one flow of its group until that receive ends (EOF, error, out of buffers, the end of a one-shot receive,
///    cancel, close). A group with at least one flow is called "a group with flow". The default group is the
///    same. The number of groups created does not matter.
/// 3. **How reading works.** With at most one group with flow, shares are ignored and each socket with a
///    receive armed is read once per round of the loop. With two or more, the bytes read in a round are capped
///    at about 512 KiB (the last read can exceed it by less than one buffer), and those bytes are divided by
///    the groups' shares. A socket is read once per round. One read is one buffer, or `read_size / buffer_size`
///    buffers if the previous read filled its buffer ([`Builder::read_size`](crate::Builder::read_size)).
///    Sockets not read this round are read first in the next round. Either way, the completions the handler
///    receives look the same (one completion per received buffer), and switching modes does not end an armed
///    continuous receive.
///
///    On the io_uring path each group has a receive buffer ring, and a socket's receive always takes buffers
///    from that ring (the kernel's multishot receive). How much is received is set by the number of buffers
///    filled into the ring at the end of a round. With at most one group with flow, the ring is filled with as
///    many as were used last round (doubled when the ring ran empty, up to 256), so one socket can deliver
///    several buffers in a round. With two or more, `512 KiB ÷ buffer_size` buffers per round (32 by default)
///    are divided by share and filled. A group ring with a receive armed that used nothing last round gets one
///    standby buffer outside this budget. When a ring runs empty and receiving stops, the handler does not see
///    it; receiving continues after the fill. Switching modes leaves armed receives as they are. Buffers put
///    into a ring return to the shared pool once every receive armed on that ring has ended.
/// 4. **What is shared.** Received bytes. While shares are applied, if several groups have something to read,
///    the bytes received are proportional to the shares; if only one does, that group receives everything. An
///    idle group cannot save up its share.
///    However, a socket is read only once per round (at most `read_size`, 64 KiB by default). So shares take
///    effect when there are more sockets to read than it takes to fill a round's cap (512 KiB ÷ 64 KiB = 8 by
///    default), and a group without enough busy sockets to fill its share of bytes can receive less than its
///    share.
///
///    The io_uring path counts not received bytes but the number of buffers filled into the group's ring
///    (`buffer_size` each). A buffer can hold less than that, so for bytes only the upper bound holds.
/// 5. **What is not shared.** Time spent in handler calls is not measured. A group whose work per byte is heavy
///    (it uses TLS) uses more CPU than its share. Sends, timers, messages, and accepts are delivered regardless
///    of shares.
/// 6. **Group buffer limit.** The number of buffers a group can hold at once for receiving is
///    `buffer count × share ÷ sum of shares of groups with flow` (at least 1) (the io_uring path also counts
///    buffers put into the group's ring). With one group with flow, it is all buffers. A receive of a group at
///    the limit does not end; it waits quietly and continues receiving when the group's buffers come back or
///    the limit rises (every receive of another group ends or a group is removed). It ends with
///    `Recv(Err(ENOBUFS), false)` only when the shared pool itself runs out.
///    [`buffer_stats`](Context::buffer_stats) gives a group's `held`, `limit`, and `deferred`.
///
///    **Do not hold a received [`Buf`] while waiting for the rest of a message.** Copy large messages into
///    application memory and return the `Buf` right away. If you wait while holding buffers, the group's
///    receives stop at the limit and stay stopped until you return them. A growing `deferred` means this state.
///    HAProxy warns about the same mechanism (`tune.buffers.limit`): "if it is short for long, a task can stall
///    until its timeout".
///
///    The more groups receive, the smaller each group's limit. When groups with equal shares divide the default
///    8192 buffers (128 MiB ÷ 16 KiB):
///
///    | Receiving groups | Limit per group |
///    |---|---|
///    | 10 | 819 (about 12.8 MiB) |
///    | 100 | 81 (about 1.3 MiB) |
///
///    If that is not enough, raise [`Builder::buffer_memory`](crate::Builder::buffer_memory). The io_uring path
///    puts one standby buffer into the ring of each group with a receive armed, so the number of groups
///    receiving at once cannot exceed the number of buffers.
pub struct Context<'a, M> {
    pub(crate) backend: Backend<'a>,
    pub(crate) buffers: &'a Buffers,
    pub(crate) timers: &'a mut Timers,
    pub(crate) handle: &'a Handle<M>,
    pub(crate) thread: usize,
    pub(crate) cpu: Option<usize>,
    // Whether to count this thread's sockets (Balance::FewestSources).
    pub(crate) count_sources: bool,
}

impl<M> Context<'_, M> {
    /// The poll path's socket table. Only the poll path's loop calls it.
    pub(crate) fn socks(&mut self) -> &mut Socks {
        match &mut self.backend {
            Backend::Poll(socks) => socks,
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Backend::Uring(_) => unreachable!("the poll socket table on the io_uring path"),
        }
    }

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

    /// Puts an accepted connection into this thread's socket table (`TCP_NODELAY`, registration). Once it is in,
    /// adds it to the socket count.
    pub(crate) fn adopt(&mut self, stream: mio::net::TcpStream) -> io::Result<Sock> {
        let sock = match &mut self.backend {
            Backend::Poll(socks) => socks.adopt(stream)?,
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Backend::Uring(_) => {
                unreachable!("the io_uring path never hands a connection to another thread")
            }
        };
        self.add_source();
        Ok(sock)
    }

    /// Starts a non-blocking connection to `addr` and returns the socket's number. When the connection is
    /// established or fails, [`Completion::Done`] arrives. Once established, `TCP_NODELAY` is turned on (if it
    /// cannot be, that error arrives as `Done(Err)`).
    ///
    /// If the socket cannot be created (it fails on the spot), it returns a number that is dead from the start,
    /// and that error arrives as `Done(Err)`. A socket that failed to connect (a live number that got
    /// `Done(Err)`) must be closed by the handler with [`close`](Context::close).
    ///
    /// Receives and sends can be armed before the connection is established, but a send can fail before then.
    /// `Done(Ok)` tells that the connection is established.
    pub fn connect(&mut self, addr: SocketAddr, token: u64) -> Sock {
        check_token(token);
        let (sock, created) = on_backend!(&mut self.backend, socks => socks.connect(addr, token));
        if created {
            self.add_source();
        }
        sock
    }

    /// Arms a continuous receive. Each receive delivers `Recv(Ok(Some(buf)), true)`, and it ends when a completion
    /// with `more` false arrives (`Recv(Ok(None), false)` for EOF, an error, a cancel). The runtime reads a socket
    /// once per round of the loop (one buffer, or several buffers up to `read_size` if the previous read was
    /// full, one completion per received buffer). On the io_uring path several buffers can arrive in a round, as
    /// many as were filled into the group's ring ([`Context`], "Groups and shares", item 3).
    ///
    /// If the shared pool has no buffers left at read time, it ends with `Recv(Err(ENOBUFS), false)`. The runtime
    /// keeps the mark that the socket has data left to read, so re-arming after buffers come back receives right
    /// away even if no new data arrives. Re-arming right away with no buffers spins on `ENOBUFS` every round. On
    /// the io_uring path, an empty group ring alone does not end the receive (the runtime fills it and receiving
    /// continues).
    ///
    /// # Panics
    ///
    /// Panics if a receive is already armed on the socket (a receive cancelled with
    /// [`cancel_recv`](Context::cancel_recv) counts as not armed).
    pub fn recv(&mut self, sock: Sock, token: u64) {
        check_token(token);
        on_backend!(&mut self.backend, socks => socks.recv(sock, token, false));
    }

    /// Arms a one-shot receive. It ends with `Recv(Ok(Some(buf)), false)` after receiving one buffer. Otherwise it
    /// is the same as [`recv`](Context::recv).
    ///
    /// # Panics
    ///
    /// Panics if a receive is already armed on the socket.
    pub fn recv_once(&mut self, sock: Sock, token: u64) {
        check_token(token);
        on_backend!(&mut self.backend, socks => socks.recv(sock, token, true));
    }

    /// Cancels the receive armed on the socket. The armed receive ends with `Recv(Err(ECANCELED), false)`, and
    /// this request ends with `Done(Ok(()))`. If no receive is armed, this request ends with
    /// `Done(Err(NotFound))`.
    ///
    /// A receive can be re-armed on the same socket right after this request (on both paths). On the io_uring
    /// path, data already received before the cancel reaches the kernel can still arrive after `cancel_recv` as
    /// the old receive's `Recv(Ok(Some(buf)), true)` (not on the poll path), followed by `ECANCELED` and `Done`.
    /// The re-armed receive starts receiving after that, so byte order is preserved.
    ///
    /// If a socket error (such as a reset by the peer) occurs at the same time as the cancel, the old receive can
    /// end with that error instead of `ECANCELED` (on both paths). A socket error is cleared once it is read, so
    /// the re-armed receive does not see the error again and can see EOF. In that case this request ends with
    /// `Done(Err(NotFound))` on the poll path (the receive already ended with the error) and with `Done(Ok(()))`
    /// on the io_uring path.
    pub fn cancel_recv(&mut self, sock: Sock, token: u64) {
        check_token(token);
        on_backend!(&mut self.backend, socks => socks.cancel_recv(sock, token));
    }

    /// Sends the used range of `buf`. The number sent arrives as [`Completion::Sent`] (it can send less). Until
    /// that completion arrives the buffer is "sending" and cannot be returned. If the socket has room to write,
    /// it writes on the spot; otherwise it writes when room opens up. For a dead number it is
    /// `Sent(Err(NotFound))` and the buffer does not become sending.
    ///
    /// # Panics
    ///
    /// Panics if a send is already armed on the socket (before the previous send's `Sent` has arrived). Each
    /// socket has one send in progress. It also panics if the same buffer is already sending.
    pub fn send(&mut self, sock: Sock, buf: &Buf, token: u64) {
        check_token(token);
        on_backend!(&mut self.backend, socks => socks.send(sock, buf, token));
    }

    /// Ends sending (`shutdown(Write)`, FIN). The result arrives as [`Completion::Done`].
    ///
    /// # Panics
    ///
    /// Panics if a send is armed on the socket.
    pub fn shutdown_write(&mut self, sock: Sock, token: u64) {
        check_token(token);
        on_backend!(&mut self.backend, socks => socks.shutdown_write(sock, token));
    }

    /// Closes the socket. It ends every armed request with `ECANCELED`, deregisters, and closes the socket, and
    /// then `Done(Ok(()))` arrives. Completions arrive in this order. The number dies on the spot. For a dead
    /// number it is `Done(Err(NotFound))`.
    ///
    /// On the io_uring path it puts cancels for the armed requests and a request to close the socket on the ring.
    /// A send, connect, or write shutdown that finished before the cancel arrives ends with its own result, and a
    /// receive drops the data received in the meantime and ends with `ECANCELED` (or with EOF or an error if it
    /// ended with one before that). Completions arrive in the same order as on the poll path, and `Done` is the
    /// result of the close.
    pub fn close(&mut self, sock: Sock, token: u64) {
        check_token(token);
        if on_backend!(&mut self.backend, socks => socks.close(sock, token)) {
            self.remove_source();
        }
    }

    /// Makes the next round start without waiting and makes sure [`Handler::after_completions`] is called in the
    /// next round. Use it to split work into pieces. Using it to retry when there are no buffers spins. When
    /// out of buffers, retry after the next completion arrives.
    pub fn request_turn(&mut self) {
        on_backend!(&mut self.backend, socks => socks.request_turn());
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

    /// The number of free buffers in the shared pool ([`Buffers::free`]). The io_uring path leaves out buffers put
    /// into group rings.
    pub fn free_buffers(&self) -> usize {
        self.buffers.free()
    }

    /// The group's receive buffer metrics: the number of buffers the group holds for receiving (`held`), its
    /// limit (`limit`), and the number of receives deferred for lack of buffers (`deferred`). "Groups and
    /// shares", item 6.
    ///
    /// For a group without flow, `limit` is the limit the group would get if it armed a receive now.
    ///
    /// # Errors
    ///
    /// [`NotFound`](io::ErrorKind::NotFound) for a dead group number.
    pub fn buffer_stats(&self, group: Group) -> io::Result<BufferStats> {
        on_backend!(&self.backend, socks => socks.buffer_stats(group))
    }

    /// The receive buffer metrics of the whole thread. `limit` is the thread's buffer count, and `deferred` also
    /// counts removed groups.
    pub fn buffer_stats_total(&self) -> BufferStats {
        on_backend!(&self.backend, socks => socks.buffer_stats_total())
    }

    /// A handle for working with this thread's buffers outside callbacks.
    pub fn buffers(&self) -> Buffers {
        self.buffers.clone()
    }

    /// The peer's address. [`NotFound`](io::ErrorKind::NotFound) for a dead number.
    pub fn peer_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        on_backend!(&self.backend, socks => socks.peer_addr(sock))
    }

    /// The local address. [`NotFound`](io::ErrorKind::NotFound) for a dead number.
    pub fn local_addr(&self, sock: Sock) -> io::Result<SocketAddr> {
        on_backend!(&self.backend, socks => socks.local_addr(sock))
    }

    /// Removes the socket from this thread's table and returns it as a standard library connection. It is
    /// deregistered and the number dies. The socket stays non-blocking. Send it to another thread in a message
    /// and attach it there with [`attach`](Context::attach).
    ///
    /// # Errors
    ///
    /// [`NotFound`](io::ErrorKind::NotFound) for a dead number, and
    /// [`ResourceBusy`](io::ErrorKind::ResourceBusy) if requests are armed (receive, send, a connection being
    /// established); nothing is changed. If deregistration fails, the socket is closed, the number dies, and
    /// that error is returned.
    /// On the io_uring path it is `ResourceBusy` even right after cancelling a receive or shutting down writes,
    /// until that final completion arrives (on the poll path it ends on the spot).
    pub fn detach(&mut self, sock: Sock) -> io::Result<std::net::TcpStream> {
        let (detached, removed) = on_backend!(&mut self.backend, socks => socks.detach(sock));
        if removed {
            self.remove_source();
        }
        detached
    }

    /// Attaches a standard library connection to this thread's table and returns its number. It switches the
    /// connection to non-blocking.
    ///
    /// # Errors
    ///
    /// Returns the error if it cannot switch to non-blocking or cannot register. The socket is then closed.
    pub fn attach(&mut self, stream: std::net::TcpStream) -> io::Result<Sock> {
        let sock = on_backend!(&mut self.backend, socks => socks.attach(stream))?;
        self.add_source();
        Ok(sock)
    }

    /// Creates a group with share `share` on this thread. A share is from 1 to [`MAX_SHARE`](crate::MAX_SHARE).
    /// A group number means something only on the thread that created it. What is shared is received bytes
    /// ([`Context`], "Groups and shares"). A socket is read only once per round, so a group with few busy
    /// sockets can receive less than its share.
    ///
    /// # Errors
    ///
    /// [`InvalidInput`](io::ErrorKind::InvalidInput) if the share is out of range, and no group is created.
    /// On the io_uring path it is [`OutOfMemory`](io::ErrorKind::OutOfMemory) (message
    /// `too many groups on this thread`) if the thread has already created 65535 groups (not counting the default
    /// group), and the registration error if the group's receive buffer ring cannot be registered. Each group
    /// with a receive armed holds one standby buffer, so the number of groups with a receive armed at once
    /// cannot exceed the thread's buffer count.
    pub fn create_group(&mut self, share: u32) -> io::Result<Group> {
        on_backend!(&mut self.backend, socks => socks.create_group(share))
    }

    /// Changes the group's share. Bytes counted from now on are divided by the new share. The default group
    /// ([`Group::default`]) can be changed too.
    ///
    /// # Errors
    ///
    /// [`NotFound`](io::ErrorKind::NotFound) for a dead number, and
    /// [`InvalidInput`](io::ErrorKind::InvalidInput) if the share is out of range; nothing is changed.
    pub fn set_share(&mut self, group: Group, share: u32) -> io::Result<()> {
        on_backend!(&mut self.backend, socks => socks.set_share(group, share))
    }

    /// Removes the group. After this, `group` is a dead number.
    ///
    /// # Errors
    ///
    /// [`NotFound`](io::ErrorKind::NotFound) for a dead number,
    /// [`InvalidInput`](io::ErrorKind::InvalidInput) for the default group, and
    /// [`ResourceBusy`](io::ErrorKind::ResourceBusy) if sockets remain in the group; nothing is changed. A
    /// socket leaves a group only by leaving its slot through [`close`](Context::close) or
    /// [`detach`](Context::detach), or by moving with [`set_group`](Context::set_group).
    pub fn remove_group(&mut self, group: Group) -> io::Result<()> {
        on_backend!(&mut self.backend, socks => socks.remove_group(group))
    }

    /// Moves the socket to `group`. Does nothing if it is the same group. A socket starts in the default group.
    /// Call it before arming a receive.
    ///
    /// # Errors
    ///
    /// [`NotFound`](io::ErrorKind::NotFound) for a socket or group with a dead number, and
    /// [`ResourceBusy`](io::ErrorKind::ResourceBusy) if a receive is armed on the socket or it is still queued
    /// to be read this round (this can happen right after cancelling a receive); nothing is changed. This is
    /// because moving a socket with a receive armed would throw off each group's flow count, and a socket left in
    /// the old group's queue is dropped when that group is removed.
    /// Trying to move a socket with a receive armed to a dead group is `ResourceBusy`.
    pub fn set_group(&mut self, sock: Sock, group: Group) -> io::Result<()> {
        on_backend!(&mut self.backend, socks => socks.set_group(sock, group))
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
    ///   completions or requested turns. The delay is as long as the work the thread does in one round.
    /// - A timer for which [`cancel_timer`](Context::cancel_timer) returned `true` never fires.
    /// - These hold whichever handler method sets or moves the timer, including [`Handler::timer`]. A timer set
    ///   with a deadline already past fires after the thread's other work has had a chance to run.
    /// - Timers due in the same round fire in order of deadline, earliest first. The order among timers with
    ///   the same deadline is not guaranteed.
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

    /// The number of times this thread called `io_uring_enter`. 0 on the poll path. Tests use it to check that the
    /// loop does not spin.
    #[doc(hidden)]
    pub fn enters(&self) -> u64 {
        match &self.backend {
            Backend::Poll(_) => 0,
            #[cfg(all(target_os = "linux", feature = "uring"))]
            Backend::Uring(socks) => socks.enters(),
        }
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
